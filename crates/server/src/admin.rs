use std::sync::{Arc, Mutex};

use serde_json::json;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};

use crate::runner::ObjServer;

/// Serve minimal read-only HTTP/1.1 observability endpoints on `listener`:
/// `/healthz`, `/metrics`, `/debug/memory`, `/debug/extensions`,
/// `/debug/databases`, and `/debug/connections`.
pub async fn serve(listener: TcpListener, server: Arc<Mutex<Option<ObjServer>>>) {
    loop {
        let (stream, peer) = match listener.accept().await {
            Ok(conn) => conn,
            Err(err) => {
                tracing::warn!(error = %err, "admin listener accept failed");
                continue;
            }
        };

        let server = Arc::clone(&server);
        tokio::spawn(async move {
            if let Err(err) = handle_connection(stream, server).await {
                tracing::debug!(%peer, error = %err, "admin connection error");
            }
        });
    }
}

async fn handle_connection(
    stream: TcpStream,
    server: Arc<Mutex<Option<ObjServer>>>,
) -> std::io::Result<()> {
    let mut reader = BufReader::new(stream);
    let mut request_line = String::new();
    if reader.read_line(&mut request_line).await? == 0 {
        return Ok(());
    }

    // Drain remaining request headers until the empty line.
    let mut header = String::new();
    loop {
        header.clear();
        let n = reader.read_line(&mut header).await?;
        if n == 0 || header == "\r\n" || header == "\n" {
            break;
        }
    }

    let mut parts = request_line.split_whitespace();
    let method = parts.next().unwrap_or("");
    let raw_target = parts.next().unwrap_or("");
    let path = raw_target.split('?').next().unwrap_or(raw_target);

    let (status, body) = match (method, path) {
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

    let response = format!(
        "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    let mut stream = reader.into_inner();
    stream.write_all(response.as_bytes()).await?;
    stream.flush().await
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
