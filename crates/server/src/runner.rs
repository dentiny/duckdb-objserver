use std::process::ExitStatus;
use std::time::Duration;

use anyhow::{bail, Context, Result};
use comm_util::{query_duckdb_version, DuckdbVersion};
use duckdb_cli_wrapper::DuckdbSession;
use duckdb_util::QuackServeInfo;

use crate::config::ServerConfig;

const PROCESS_POLL_INTERVAL: Duration = Duration::from_secs(1);

/// A running `duckdb-objserver` instance backed by a managed `duckdb` CLI session.
pub struct ObjServer {
    session: DuckdbSession,
    duckdb_version: DuckdbVersion,
    db_alias: String,
    quack_info: QuackServeInfo,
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

        for spec in cfg.extension_specs() {
            tracing::info!(extension = %spec.name, "loading duckdb extension");
            session
                .load_extension(&spec)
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
            session,
            duckdb_version,
            db_alias: cfg.mount.attach_alias.clone(),
            quack_info,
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

    /// Non-blocking check for whether the underlying `duckdb` child process has exited.
    pub fn try_wait(&mut self) -> Result<Option<ExitStatus>> {
        self.session
            .try_wait()
            .context("failed to poll duckdb process status")
    }

    /// Gracefully stop `quack_serve`, checkpoint and detach the object-storage database,
    /// and exit the `duckdb` subprocess.
    ///
    /// Runs every cleanup step even if an earlier step fails so SlateDB flushes and releases
    /// its writer fence before the process exits.
    pub fn shutdown(mut self) -> Result<()> {
        let mut first_err: Option<anyhow::Error> = None;

        tracing::info!(listen_uri = %self.quack_info.listen_uri, "stopping quack server");
        if let Err(err) = self.session.stop_quack(&self.quack_info.listen_uri) {
            tracing::warn!(error = %err, "failed to stop quack server cleanly");
            first_err.get_or_insert_with(|| err.into());
        }

        tracing::info!(alias = %self.db_alias, "checkpointing object storage database");
        if let Err(err) = self.session.checkpoint(&self.db_alias) {
            tracing::warn!(error = %err, alias = %self.db_alias, "failed to checkpoint database");
            first_err.get_or_insert_with(|| err.into());
        }

        tracing::info!(alias = %self.db_alias, "detaching object storage database");
        if let Err(err) = self.session.detach_database(&self.db_alias) {
            tracing::warn!(error = %err, alias = %self.db_alias, "failed to detach database");
            first_err.get_or_insert_with(|| err.into());
        }

        tracing::info!("shutting down duckdb session");
        if let Err(err) = self.session.shutdown() {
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

/// Start `duckdb-objserver`, run until `SIGINT`/`SIGTERM` or unexpected child exit,
/// and perform a graceful shutdown.
pub async fn run(cfg: ServerConfig) -> Result<()> {
    let mut server = tokio::task::spawn_blocking(move || ObjServer::start(&cfg))
        .await
        .context("server startup task panicked")??;

    let mut poll = tokio::time::interval(PROCESS_POLL_INTERVAL);
    poll.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    // Skip the immediate first tick.
    poll.tick().await;

    let shutdown = wait_for_shutdown_signal();
    tokio::pin!(shutdown);

    let signal_name = loop {
        tokio::select! {
            sig = &mut shutdown => {
                break sig?;
            }
            _ = poll.tick() => {
                if let Some(status) = server.try_wait()? {
                    bail!("duckdb process exited unexpectedly with status {status}");
                }
            }
        }
    };

    tracing::info!(signal = signal_name, "received shutdown signal");
    tokio::task::spawn_blocking(move || server.shutdown())
        .await
        .context("server shutdown task panicked")??;

    Ok(())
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
