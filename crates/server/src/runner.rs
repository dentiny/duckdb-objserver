use std::future::Future;
use std::net::SocketAddr;
use std::process::ExitStatus;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::{Context, Result};
use duckdb_cli_wrapper::{query_duckdb_version, DuckdbSession, DuckdbVersion};
use duckdb_util::QuackServeInfo;
use serde_json::{json, Value};
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;

use crate::admin;
use crate::config::ServerConfig;
use crate::metrics::{
    default_metric_queries, MetricQuery, DATABASES_SQL, LOADED_EXTENSIONS_SQL, MEMORY_SQL,
    QUACK_ACTIVE_CONNECTIONS_SQL, TEMPORARY_FILES_SQL,
};

const PROCESS_POLL_INTERVAL: Duration = Duration::from_secs(1);

/// A running `duckdb-objserver` instance backed by a managed `duckdb` CLI session.
///
/// Dropping `ObjServer` automatically performs a graceful shutdown (`stop_quack`,
/// `CHECKPOINT`, `DETACH`, and subprocess exit). Call [`ObjServer::shutdown`] explicitly
/// only when you need to inspect any shutdown error.
pub struct ObjServer {
    session: Option<DuckdbSession>,
    duckdb_version: DuckdbVersion,
    db_alias: String,
    quack_info: QuackServeInfo,
    builtin_metrics: Vec<MetricQuery>,
    custom_metrics: Vec<MetricQuery>,
}

impl ObjServer {
    /// Spawn DuckDB, load extensions, configure storage, mount `duckdb_objfs://`, and start `quack_serve`.
    pub fn start(cfg: &ServerConfig) -> Result<Self> {
        tracing::info!(
            bin = %cfg.session.duckdb_bin.display(),
            "spawning duckdb session"
        );
        let mut session =
            DuckdbSession::spawn(&cfg.session).context("failed to spawn duckdb session")?;
        let duckdb_version =
            query_duckdb_version(&mut session).context("failed to detect server duckdb version")?;
        tracing::info!(
            pid = session.pid(),
            duckdb_version = %duckdb_version,
            "duckdb session started"
        );

        let extension_specs = cfg.extension_specs();
        for spec in &extension_specs {
            tracing::info!(extension = %spec.name, "loading duckdb extension");
            session
                .load_extension(spec)
                .with_context(|| format!("failed to load extension `{}`", spec.name))?;
        }

        if let Some(policy) = &cfg.cache_httpfs {
            let default_dir = cfg
                .session
                .temp_directory
                .as_ref()
                .map(|d| d.join("cache_httpfs"))
                .unwrap_or_else(|| std::env::temp_dir().join("duckdb-objserver-cache_httpfs"));
            tracing::info!(?policy, "configuring cache_httpfs");
            session
                .configure_cache_httpfs(policy, &default_dir)
                .context("failed to configure cache_httpfs")?;
        }

        if let Some(secret) = &cfg.s3_secret {
            tracing::info!(secret = %secret.name, "configuring S3 secret");
            session
                .configure_secret(secret)
                .context("failed to configure S3 secret")?;
        }

        tracing::info!(
            mount = %cfg.mount,
            alias = %cfg.mount.attach_alias,
            "mounting duckdb_object_storage database"
        );
        session
            .mount_object_storage(&cfg.mount, false)
            .context("failed to mount object storage database")?;

        for (idx, sql) in cfg.init_sql.iter().enumerate() {
            let trimmed = sql.trim();
            if trimmed.is_empty() {
                continue;
            }
            tracing::info!(index = idx, "executing server init_sql statement");
            session
                .execute(trimmed)
                .with_context(|| format!("failed to execute server init_sql[{idx}]"))?;
        }

        tracing::info!(listen_uri = %cfg.quack.listen_uri, "starting quack server");
        let quack_info = session
            .serve_quack(&cfg.quack)
            .context("failed to start quack server")?;
        tracing::info!(
            listen_uri = %quack_info.listen_uri,
            http_url = ?quack_info.http_url,
            "duckdb-objserver is ready"
        );

        Ok(Self {
            session: Some(session),
            duckdb_version,
            db_alias: cfg.mount.attach_alias.clone(),
            quack_info,
            builtin_metrics: default_metric_queries(&extension_specs),
            custom_metrics: cfg.metric_queries.clone(),
        })
    }

    fn session_mut(&mut self) -> Result<&mut DuckdbSession> {
        self.session
            .as_mut()
            .ok_or_else(|| anyhow::anyhow!("duckdb-objserver session is already shut down"))
    }

    /// Return the server's detected DuckDB version.
    pub fn duckdb_version(&self) -> &DuckdbVersion {
        &self.duckdb_version
    }

    /// Return the active Quack server listen info.
    pub fn quack_info(&self) -> &QuackServeInfo {
        &self.quack_info
    }

    /// Non-blocking check for whether the underlying `duckdb` child process has exited.
    pub fn try_wait(&mut self) -> Result<Option<ExitStatus>> {
        self.session_mut()?
            .try_wait()
            .context("failed to poll duckdb process status")
    }

    /// Return `true` if the underlying `duckdb` child process is still running.
    pub fn is_alive(&mut self) -> bool {
        matches!(self.session.as_mut(), Some(session) if session.is_alive())
    }

    /// Run a lightweight `SELECT 1;` health check against the DuckDB session.
    pub fn health_check(&mut self) -> Result<Value> {
        self.session_mut()?
            .execute("SELECT 1;")
            .context("duckdb health check failed")?;
        Ok(json!({
            "status": "ok",
            "duckdb_version": self.duckdb_version.as_str(),
            "quack_listen_uri": self.quack_info.listen_uri,
        }))
    }

    /// Collect best-effort built-in and registered custom metric queries as JSON.
    pub fn collect_metrics(&mut self) -> Value {
        let mut map = serde_json::Map::new();
        map.insert(
            "duckdb_version".to_owned(),
            Value::String(self.duckdb_version.as_str().to_owned()),
        );

        let builtin = self.builtin_metrics.clone();
        for query in builtin {
            let value = self.query_stats(&query.sql);
            map.insert(query.name, value);
        }

        if !self.custom_metrics.is_empty() {
            let queries = self.custom_metrics.clone();
            let mut custom = serde_json::Map::with_capacity(queries.len());
            for query in queries {
                let value = self.query_stats(&query.sql);
                custom.insert(query.name, value);
            }
            map.insert("custom".to_owned(), Value::Object(custom));
        }

        Value::Object(map)
    }

    /// Collect DuckDB memory usage and temporary file statistics as JSON.
    pub fn collect_memory(&mut self) -> Value {
        let memory = self.query_stats(MEMORY_SQL);
        let temporary_files = self.query_stats(TEMPORARY_FILES_SQL);
        json!({
            "memory": memory,
            "temporary_files": temporary_files,
        })
    }

    /// Collect loaded DuckDB extensions metadata as JSON.
    pub fn collect_extensions(&mut self) -> Value {
        json!({ "extensions": self.query_stats(LOADED_EXTENSIONS_SQL) })
    }

    /// Collect attached DuckDB databases metadata as JSON.
    pub fn collect_databases(&mut self) -> Value {
        json!({ "databases": self.query_stats(DATABASES_SQL) })
    }

    /// Collect active Quack client connections metadata as JSON.
    pub fn collect_connections(&mut self) -> Value {
        json!({ "connections": self.query_stats(QUACK_ACTIVE_CONNECTIONS_SQL) })
    }

    /// Run `CHECKPOINT` on the attached object-storage database.
    pub fn checkpoint(&mut self) -> Result<()> {
        let alias = self.db_alias.clone();
        self.session_mut()?
            .checkpoint(&alias)
            .with_context(|| format!("failed to checkpoint `{alias}`"))
    }

    fn query_stats(&mut self, sql: &str) -> Value {
        match self.session_mut().and_then(|s| Ok(s.query_json(sql)?)) {
            Ok(rows) => Value::Array(rows),
            Err(err) => json!({ "error": err.to_string() }),
        }
    }

    /// Gracefully stop `quack_serve`, checkpoint and detach the object-storage database,
    /// and exit the `duckdb` subprocess.
    ///
    /// Runs every cleanup step even if an earlier step fails so SlateDB flushes and releases
    /// its writer fence before the process exits. Also invoked automatically on [`Drop`].
    pub fn shutdown(mut self) -> Result<()> {
        self.shutdown_inner()
    }

    fn shutdown_inner(&mut self) -> Result<()> {
        let Some(mut session) = self.session.take() else {
            return Ok(());
        };

        let mut first_err: Option<anyhow::Error> = None;

        tracing::info!(listen_uri = %self.quack_info.listen_uri, "stopping quack server");
        if let Err(err) = session.stop_quack(&self.quack_info.listen_uri) {
            tracing::warn!(error = %err, "failed to stop quack server cleanly");
            first_err.get_or_insert_with(|| err.into());
        }

        tracing::info!(alias = %self.db_alias, "checkpointing object storage database");
        if let Err(err) = session.checkpoint(&self.db_alias) {
            tracing::warn!(error = %err, alias = %self.db_alias, "failed to checkpoint database");
            first_err.get_or_insert_with(|| err.into());
        }

        tracing::info!(alias = %self.db_alias, "detaching object storage database");
        if let Err(err) = session.detach_database(&self.db_alias) {
            tracing::warn!(error = %err, alias = %self.db_alias, "failed to detach database");
            first_err.get_or_insert_with(|| err.into());
        }

        tracing::info!("shutting down duckdb session");
        if let Err(err) = session.shutdown() {
            tracing::warn!(error = %err, "failed to shut down duckdb session cleanly");
            first_err.get_or_insert_with(|| err.into());
        }

        if let Some(err) = first_err {
            return Err(err);
        }

        tracing::info!("duckdb-objserver stopped cleanly");
        Ok(())
    }
}

impl Drop for ObjServer {
    fn drop(&mut self) {
        if let Err(err) = self.shutdown_inner() {
            tracing::warn!(error = %err, "failed to shut down duckdb-objserver cleanly on drop");
        }
    }
}

/// Async supervisor wrapping a running [`ObjServer`] with optional admin HTTP server,
/// periodic `CHECKPOINT`, child-process crash monitoring, and coordinated graceful shutdown.
pub struct ManagedObjServer {
    duckdb_version: DuckdbVersion,
    quack_info: QuackServeInfo,
    admin_addr: Option<SocketAddr>,
    shutdown_tx: Option<oneshot::Sender<()>>,
    supervisor: Option<JoinHandle<Result<()>>>,
}

impl ManagedObjServer {
    /// Start [`ObjServer`], bind the optional admin HTTP listener, and spawn the background
    /// supervisor task (child crash monitoring + optional periodic `CHECKPOINT`).
    pub async fn start(cfg: ServerConfig) -> Result<Self> {
        let admin_addr_cfg = cfg.admin_listen_addr;
        let checkpoint_interval = cfg.checkpoint_interval;

        let server = tokio::task::spawn_blocking(move || ObjServer::start(&cfg))
            .await
            .context("server startup task panicked")??;
        let duckdb_version = server.duckdb_version().clone();
        let quack_info = server.quack_info().clone();
        let shared = Arc::new(Mutex::new(Some(server)));
        let admin_state = Arc::new(admin::AdminState::new(
            duckdb_version.as_str(),
            &quack_info.listen_uri,
        ));

        let (admin_addr, admin_handle) = if let Some(addr) = admin_addr_cfg {
            let listener = TcpListener::bind(addr)
                .await
                .with_context(|| format!("failed to bind admin HTTP listener on {addr}"))?;
            let bound = listener
                .local_addr()
                .context("failed to read bound admin HTTP address")?;
            tracing::info!(
                addr = %bound,
                "admin HTTP server listening (/livez, /healthz, /metrics)"
            );
            let handle = tokio::spawn(admin::serve_with_state(
                listener,
                Arc::clone(&shared),
                Arc::clone(&admin_state),
            ));
            (Some(bound), Some(handle))
        } else {
            (None, None)
        };

        let (shutdown_tx, shutdown_rx) = oneshot::channel();
        let supervisor = tokio::spawn(supervise_server(
            shared,
            admin_state,
            admin_handle,
            checkpoint_interval,
            shutdown_rx,
        ));

        Ok(Self {
            duckdb_version,
            quack_info,
            admin_addr,
            shutdown_tx: Some(shutdown_tx),
            supervisor: Some(supervisor),
        })
    }

    /// Return the server's detected DuckDB version.
    pub fn duckdb_version(&self) -> &DuckdbVersion {
        &self.duckdb_version
    }

    /// Return the active Quack server listen info.
    pub fn quack_info(&self) -> &QuackServeInfo {
        &self.quack_info
    }

    /// Return the actual bound admin HTTP listen address, if admin HTTP was enabled.
    pub fn admin_addr(&self) -> Option<SocketAddr> {
        self.admin_addr
    }

    /// Await the background supervisor task without requesting shutdown.
    ///
    /// Resolves early with an error if the underlying `duckdb` process exits unexpectedly,
    /// allowing embedders to `tokio::select!` against other concurrent services.
    pub async fn wait_exit(&mut self) -> Result<()> {
        let Some(handle) = self.supervisor.as_mut() else {
            return Ok(());
        };
        let res = handle
            .await
            .context("duckdb-objserver supervisor task panicked")?;
        self.supervisor = None;
        self.shutdown_tx = None;
        res
    }

    /// Run until `shutdown` resolves or the supervised `duckdb` process exits unexpectedly,
    /// then perform a graceful shutdown.
    pub async fn run_until<F>(mut self, shutdown: F) -> Result<()>
    where
        F: Future<Output = ()>,
    {
        tokio::pin!(shutdown);
        tokio::select! {
            _ = &mut shutdown => self.shutdown().await,
            res = self.wait_exit() => res,
        }
    }

    /// Trigger graceful shutdown (`stop_quack` -> `CHECKPOINT` -> `DETACH` -> exit) and await
    /// supervisor completion.
    pub async fn shutdown(mut self) -> Result<()> {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
        if let Some(handle) = self.supervisor.take() {
            handle
                .await
                .context("duckdb-objserver supervisor task panicked")??;
        }
        Ok(())
    }
}

impl Drop for ManagedObjServer {
    fn drop(&mut self) {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
    }
}

struct CheckpointingGuard<'a>(&'a admin::AdminState);

impl Drop for CheckpointingGuard<'_> {
    fn drop(&mut self) {
        self.0.set_checkpointing(false);
    }
}

async fn supervise_server(
    shared: Arc<Mutex<Option<ObjServer>>>,
    admin_state: Arc<admin::AdminState>,
    admin_handle: Option<JoinHandle<()>>,
    checkpoint_interval: Option<Duration>,
    mut shutdown_rx: oneshot::Receiver<()>,
) -> Result<()> {
    let mut poll = tokio::time::interval(PROCESS_POLL_INTERVAL);
    poll.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    poll.tick().await;

    let mut checkpoint_timer = checkpoint_interval.map(|d| {
        let mut t = tokio::time::interval(d);
        t.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        t
    });
    if let Some(timer) = checkpoint_timer.as_mut() {
        timer.tick().await;
    }

    let run_result: Result<()> = loop {
        tokio::select! {
            _ = &mut shutdown_rx => {
                break Ok(());
            }
            _ = poll.tick() => {
                let (exited, alive) = {
                    let mut guard = shared.lock().expect("server mutex poisoned");
                    match guard.as_mut() {
                        Some(srv) => {
                            let exited = srv.try_wait()?;
                            let alive = exited.is_none() && srv.is_alive();
                            (exited, alive)
                        }
                        None => (None, false),
                    }
                };
                if let Some(status) = exited {
                    admin_state.set_alive(false);
                    break Err(anyhow::anyhow!(
                        "duckdb process exited unexpectedly with status {status}"
                    ));
                }
                if !alive {
                    admin_state.set_alive(false);
                    break Err(anyhow::anyhow!(
                        "duckdb process exited unexpectedly"
                    ));
                }
            }
            _ = next_checkpoint_tick(checkpoint_timer.as_mut()) => {
                let shared_for_cp = Arc::clone(&shared);
                let state_for_cp = Arc::clone(&admin_state);
                let cp_res = tokio::task::spawn_blocking(move || {
                    let mut guard = shared_for_cp.lock().expect("server mutex poisoned");
                    match guard.as_mut() {
                        Some(srv) => {
                            state_for_cp.set_checkpointing(true);
                            let _cp_guard = CheckpointingGuard(&state_for_cp);
                            let res = srv.checkpoint();
                            if res.is_err() && !srv.is_alive() {
                                state_for_cp.set_alive(false);
                            }
                            res
                        }
                        None => Ok(()),
                    }
                })
                .await
                .context("periodic checkpoint task panicked")?;
                if let Err(err) = cp_res {
                    tracing::warn!(error = %err, "periodic checkpoint failed");
                } else {
                    tracing::info!("periodic checkpoint completed");
                }
            }
        }
    };

    admin_state.set_alive(false);

    if let Some(handle) = admin_handle {
        handle.abort();
    }

    let shutdown_res = tokio::task::spawn_blocking(move || {
        let server = shared.lock().expect("server mutex poisoned").take();
        if let Some(srv) = server {
            srv.shutdown()
        } else {
            Ok(())
        }
    })
    .await
    .context("server shutdown task panicked")?;

    run_result?;
    shutdown_res
}

/// Start `duckdb-objserver`, optional admin HTTP server, and optional periodic `CHECKPOINT`,
/// run until `SIGINT`/`SIGTERM` or unexpected child exit, and perform a graceful shutdown.
pub async fn run(cfg: ServerConfig) -> Result<()> {
    let mut server = ManagedObjServer::start(cfg).await?;
    let shutdown = wait_for_shutdown_signal();
    tokio::pin!(shutdown);

    tokio::select! {
        sig = &mut shutdown => {
            let signal_name = sig?;
            tracing::info!(signal = signal_name, "received shutdown signal");
            server.shutdown().await
        }
        res = server.wait_exit() => res,
    }
}

async fn next_checkpoint_tick(timer: Option<&mut tokio::time::Interval>) {
    match timer {
        Some(t) => {
            t.tick().await;
        }
        None => std::future::pending::<()>().await,
    }
}

#[cfg(unix)]
async fn wait_for_shutdown_signal() -> Result<&'static str> {
    use tokio::signal::unix::{signal, SignalKind};

    let mut sigterm =
        signal(SignalKind::terminate()).context("failed to register SIGTERM handler")?;

    tokio::select! {
        res = tokio::signal::ctrl_c() => {
            res.context("failed to listen for SIGINT")?;
            Ok("SIGINT")
        }
        _ = sigterm.recv() => {
            Ok("SIGTERM")
        }
    }
}

#[cfg(not(unix))]
async fn wait_for_shutdown_signal() -> Result<&'static str> {
    tokio::signal::ctrl_c()
        .await
        .context("failed to listen for Ctrl-C")?;
    Ok("SIGINT")
}
