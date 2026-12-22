use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, TryLockError};
use std::time::Duration;

use serde_json::json;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};

use crate::runner::ObjServer;

const ADMIN_READ_TIMEOUT: Duration = Duration::from_secs(5);
const ADMIN_WRITE_TIMEOUT: Duration = Duration::from_secs(5);
const MAX_HEADER_LINES: usize = 64;

/// Shared lock-free liveness and status metadata observed by admin endpoints.
#[derive(Debug)]
pub struct AdminState {
    duckdb_version: String,
    quack_listen_uri: String,
    alive: AtomicBool,
    checkpointing: AtomicBool,
}

impl AdminState {
    /// Construct an initial live state for a started [`ObjServer`].
    pub fn new(duckdb_version: impl Into<String>, quack_listen_uri: impl Into<String>) -> Self {
        Self {
            duckdb_version: duckdb_version.into(),
            quack_listen_uri: quack_listen_uri.into(),
            alive: AtomicBool::new(true),
            checkpointing: AtomicBool::new(false),
        }
    }

    pub fn is_alive(&self) -> bool {
        self.alive.load(Ordering::Acquire)
    }

    pub fn set_alive(&self, alive: bool) {
        self.alive.store(alive, Ordering::Release);
    }

    pub fn is_checkpointing(&self) -> bool {
        self.checkpointing.load(Ordering::Acquire)
    }

    pub fn set_checkpointing(&self, checkpointing: bool) {
        self.checkpointing.store(checkpointing, Ordering::Release);
    }
}

/// Serve minimal read-only HTTP/1.1 observability endpoints on `listener`:
/// `/livez`, `/healthz`, `/metrics`, `/debug/memory`, `/debug/extensions`,
/// `/debug/databases`, and `/debug/connections`.
pub async fn serve(listener: TcpListener, server: Arc<Mutex<Option<ObjServer>>>) {
    let state = {
        let guard = server.lock().expect("server mutex poisoned");
        match guard.as_ref() {
            Some(srv) => Arc::new(AdminState::new(
                srv.duckdb_version().as_str(),
                &srv.quack_info().listen_uri,
            )),
            None => {
                let st = AdminState::new("", "");
                st.set_alive(false);
                Arc::new(st)
            }
        }
    };
    serve_with_state(listener, server, state).await;
}

/// Serve read-only admin HTTP endpoints using a shared [`AdminState`] so `/livez`
/// can report liveness without blocking on periodic `CHECKPOINT` or slow metric queries.
pub async fn serve_with_state(
    listener: TcpListener,
    server: Arc<Mutex<Option<ObjServer>>>,
    state: Arc<AdminState>,
) {
    loop {
        let (stream, peer) = match listener.accept().await {
            Ok(conn) => conn,
            Err(err) => {
                tracing::warn!(error = %err, "admin listener accept failed");
                continue;
            }
        };

        let server = Arc::clone(&server);
        let state = Arc::clone(&state);
        tokio::spawn(async move {
            if let Err(err) = handle_connection(stream, server, state).await {
                tracing::debug!(%peer, error = %err, "admin connection error");
            }
        });
    }
}

enum ReadRequestResult {
    Eof,
    RequestLine(String),
    TooManyHeaders,
}

async fn read_request_line(
    reader: &mut BufReader<TcpStream>,
) -> std::io::Result<ReadRequestResult> {
    let mut request_line = String::new();
    if reader.read_line(&mut request_line).await? == 0 {
        return Ok(ReadRequestResult::Eof);
    }

    // Drain remaining request headers until the empty line.
    let mut header = String::new();
    for _ in 0..MAX_HEADER_LINES {
        header.clear();
        let n = reader.read_line(&mut header).await?;
        if n == 0 || header == "\r\n" || header == "\n" {
            return Ok(ReadRequestResult::RequestLine(request_line));
        }
    }

    Ok(ReadRequestResult::TooManyHeaders)
}

async fn handle_connection(
    stream: TcpStream,
    server: Arc<Mutex<Option<ObjServer>>>,
    state: Arc<AdminState>,
) -> std::io::Result<()> {
    let mut reader = BufReader::new(stream);
    let request_line = match tokio::time::timeout(
        ADMIN_READ_TIMEOUT,
        read_request_line(&mut reader),
    )
    .await
    {
        Ok(Ok(ReadRequestResult::Eof)) => return Ok(()),
        Ok(Ok(ReadRequestResult::RequestLine(line))) => line,
        Ok(Ok(ReadRequestResult::TooManyHeaders)) => {
            return write_json_response(
                reader.into_inner(),
                "431 Request Header Fields Too Large",
                &json!({ "error": "too many request headers" }).to_string(),
            )
            .await;
        }
        Ok(Err(err)) => return Err(err),
        Err(_) => {
            return write_json_response(
                reader.into_inner(),
                "408 Request Timeout",
                &json!({ "error": "request read timed out" }).to_string(),
            )
            .await;
        }
    };

    let mut parts = request_line.split_whitespace();
    let method = parts.next().unwrap_or("");
    let raw_target = parts.next().unwrap_or("");
    let path = raw_target.split('?').next().unwrap_or(raw_target);

    let (status, body) = match (method, path) {
        ("GET", "/livez") => check_liveness(&server, &state),
        ("GET", "/healthz") => {
            let res = tokio::task::spawn_blocking(move || {
                let mut guard = server.lock().expect("server mutex poisoned");
                match guard.as_mut() {
                    Some(srv) => srv.health_check(),
                    None => Err(anyhow::anyhow!("server is shutting down")),
                }
            })
            .await;

            match res {
                Ok(Ok(payload)) => ("200 OK", payload.to_string()),
                Ok(Err(err)) => (
                    "503 Service Unavailable",
                    json!({ "status": "unhealthy", "error": err.to_string() }).to_string(),
                ),
                Err(err) => (
                    "500 Internal Server Error",
                    json!({ "status": "error", "error": err.to_string() }).to_string(),
                ),
            }
        }
        ("GET", "/metrics") => dispatch_collector(server, ObjServer::collect_metrics).await,
        ("GET", "/debug/memory") => dispatch_collector(server, ObjServer::collect_memory).await,
        ("GET", "/debug/extensions") => {
            dispatch_collector(server, ObjServer::collect_extensions).await
        }
        ("GET", "/debug/databases") => {
            dispatch_collector(server, ObjServer::collect_databases).await
        }
        ("GET", "/debug/connections") => {
            dispatch_collector(server, ObjServer::collect_connections).await
        }
        _ => ("404 Not Found", json!({ "error": "not found" }).to_string()),
    };

    write_json_response(reader.into_inner(), status, &body).await
}

fn check_liveness(
    server: &Mutex<Option<ObjServer>>,
    state: &AdminState,
) -> (&'static str, String) {
    if !state.is_alive() {
        return (
            "503 Service Unavailable",
            json!({ "status": "unhealthy", "error": "server is not alive" }).to_string(),
        );
    }

    match server.try_lock() {
        Ok(mut guard) => match guard.as_mut() {
            Some(srv) if srv.is_alive() => {}
            _ => {
                state.set_alive(false);
                return (
                    "503 Service Unavailable",
                    json!({ "status": "unhealthy", "error": "duckdb process is not running" })
                        .to_string(),
                );
            }
        },
        // Session mutex is held (e.g. during periodic CHECKPOINT or /metrics);
        // `state.is_alive()` is cleared before shutdown or on child exit.
        Err(TryLockError::WouldBlock) => {
            if !state.is_alive() {
                return (
                    "503 Service Unavailable",
                    json!({ "status": "unhealthy", "error": "server is not alive" }).to_string(),
                );
            }
        }
        Err(TryLockError::Poisoned(_)) => {
            state.set_alive(false);
            return (
                "503 Service Unavailable",
                json!({ "status": "unhealthy", "error": "server mutex poisoned" }).to_string(),
            );
        }
    }

    (
        "200 OK",
        json!({
            "status": "ok",
            "duckdb_version": state.duckdb_version,
            "quack_listen_uri": state.quack_listen_uri,
            "checkpointing": state.is_checkpointing(),
        })
        .to_string(),
    )
}

async fn write_json_response(
    mut stream: TcpStream,
    status: &str,
    body: &str,
) -> std::io::Result<()> {
    let response = format!(
        "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    match tokio::time::timeout(ADMIN_WRITE_TIMEOUT, async {
        stream.write_all(response.as_bytes()).await?;
        stream.flush().await
    })
    .await
    {
        Ok(res) => res,
        Err(_) => Err(std::io::Error::new(
            std::io::ErrorKind::TimedOut,
            "admin response write timed out",
        )),
    }
}

async fn dispatch_collector(
    server: Arc<Mutex<Option<ObjServer>>>,
    collect: fn(&mut ObjServer) -> serde_json::Value,
) -> (&'static str, String) {
    let res = tokio::task::spawn_blocking(move || {
        let mut guard = server.lock().expect("server mutex poisoned");
        guard.as_mut().map(collect)
    })
    .await;

    match res {
        Ok(Some(payload)) => ("200 OK", payload.to_string()),
        Ok(None) => (
            "503 Service Unavailable",
            json!({ "error": "server is shutting down" }).to_string(),
        ),
        Err(err) => (
            "500 Internal Server Error",
            json!({ "error": err.to_string() }).to_string(),
        ),
    }
}
