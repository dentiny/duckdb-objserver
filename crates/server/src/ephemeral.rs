use std::net::TcpListener;

use anyhow::{Context, Result};
use duckdb_cli_wrapper::DuckdbSessionConfig;
use duckdb_util::{
    ObjectFsBackend, ObjectStorageMount, QuackAttachConfig, QuackServeConfig, DEFAULT_ATTACH_ALIAS,
};
use tempfile::TempDir;

use crate::config::ServerConfig;
use crate::runner::ObjServer;

const EPHEMERAL_QUACK_TOKEN: &str = "ephemeral-quack-token";

impl ObjServer {
    /// Start an ephemeral local `ObjServer` backed by a temporary directory and an
    /// OS-assigned free loopback port — convenient for integration tests.
    pub fn start_ephemeral() -> Result<EphemeralObjServer> {
        EphemeralObjServer::start()
    }
}

/// Self-contained local [`ObjServer`] backed by a [`TempDir`] and an ephemeral loopback port.
///
/// Dropping `EphemeralObjServer` gracefully shuts down the running `ObjServer` before
/// deleting the temporary storage directory.
pub struct EphemeralObjServer {
    // Field order matters: `server` must drop (checkpoint + detach) before `_tempdir`.
    server: Option<ObjServer>,
    config: ServerConfig,
    port: u16,
    _tempdir: TempDir,
}

impl EphemeralObjServer {
    /// Start an ephemeral server with default local-filesystem test configuration.
    pub fn start() -> Result<Self> {
        Self::start_with(|_| {})
    }

    /// Start an ephemeral server after customizing its [`ServerConfig`].
    pub fn start_with<F>(configure: F) -> Result<Self>
    where
        F: FnOnce(&mut ServerConfig),
    {
        let tempdir = TempDir::new().context("failed to create ephemeral objfs tempdir")?;
        let listener = TcpListener::bind("127.0.0.1:0").context("failed to bind ephemeral port")?;
        let port = listener
            .local_addr()
            .context("failed to read ephemeral port")?
            .port();
        drop(listener);

        let mut config = ServerConfig {
            log_level: tracing::Level::WARN,
            session: DuckdbSessionConfig::default(),
            install_extensions: false,
            admin_listen_addr: None,
            checkpoint_interval: None,
            s3_secret: None,
            cache_httpfs: None,
            mount: ObjectStorageMount::new(
                "ephemeral.db",
                ObjectFsBackend::Local {
                    root: tempdir.path().join("objfs"),
                },
            )
            .with_attach_alias(DEFAULT_ATTACH_ALIAS),
            quack: QuackServeConfig::new(format!("quack:127.0.0.1:{port}"), EPHEMERAL_QUACK_TOKEN)
                .allow_other_hostname(false)
                .disable_ssl(true),
            extra_extensions: Vec::new(),
            init_sql: Vec::new(),
            metric_queries: Vec::new(),
        };
        configure(&mut config);

        let server = ObjServer::start(&config)?;
        Ok(Self {
            server: Some(server),
            config,
            port,
            _tempdir: tempdir,
        })
    }

    pub fn port(&self) -> u16 {
        self.port
    }

    pub fn endpoint_uri(&self) -> &str {
        &self.config.quack.listen_uri
    }

    pub fn token(&self) -> &str {
        &self.config.quack.token
    }

    pub fn db_alias(&self) -> &str {
        &self.config.mount.attach_alias
    }

    pub fn config(&self) -> &ServerConfig {
        &self.config
    }

    /// Build a matching [`QuackAttachConfig`] (`disable_ssl(true)`, `connect(true)`).
    pub fn quack_attach_config(&self) -> QuackAttachConfig {
        QuackAttachConfig::new(self.endpoint_uri(), self.token())
            .disable_ssl(true)
            .connect(true)
    }

    pub fn server(&self) -> Result<&ObjServer> {
        self.server
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("ephemeral ObjServer is not running"))
    }

    pub fn server_mut(&mut self) -> Result<&mut ObjServer> {
        self.server
            .as_mut()
            .ok_or_else(|| anyhow::anyhow!("ephemeral ObjServer is not running"))
    }

    /// Gracefully shut down and restart the server on the same port and backing directory.
    pub fn restart(&mut self) -> Result<()> {
        if let Some(server) = self.server.take() {
            server.shutdown()?;
        }
        self.server = Some(ObjServer::start(&self.config)?);
        Ok(())
    }

    /// Explicitly shut down the server and return any shutdown error.
    pub fn shutdown(mut self) -> Result<()> {
        if let Some(server) = self.server.take() {
            server.shutdown()?;
        }
        Ok(())
    }
}
