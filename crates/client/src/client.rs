use anyhow::{Context, Result};
use duckdb_cli_wrapper::{
    ensure_version_compatible, query_duckdb_version, DuckdbSession, DuckdbVersion,
};
use duckdb_util::QuackAttachConfig;
use serde::de::DeserializeOwned;

use crate::config::ClientConfig;
use crate::params::{render_sql_with_params, SqlParam};
use crate::schema::{SchemaEvolveRequest, SchemaRollbackRequest};

/// A managed client connection to a `duckdb-objserver` instance over the `quack` protocol.
pub struct QuackClient {
    session: DuckdbSession,
    quack: QuackAttachConfig,
    client_version: DuckdbVersion,
    server_version: Option<DuckdbVersion>,
}

impl QuackClient {
    /// Spawn a local DuckDB CLI session, load `quack`, attach to the remote server,
    /// and verify DuckDB version compatibility when routed via `CONNECT`.
    pub fn connect(cfg: &ClientConfig) -> Result<Self> {
        let mut session =
            DuckdbSession::spawn(&cfg.session).context("failed to spawn duckdb client session")?;

        let client_version =
            query_duckdb_version(&mut session).context("failed to detect client duckdb version")?;

        let quack_ext = cfg.quack_extension_spec();
        session
            .load_extension(&quack_ext)
            .context("failed to load `quack` extension")?;

        session
            .attach_quack(&cfg.quack)
            .with_context(|| format!("failed to connect to {}", cfg.quack.endpoint_uri))?;

        let server_version = if cfg.quack.connect {
            let remote = query_duckdb_version(&mut session)
                .context("failed to detect server duckdb version")?;
            ensure_version_compatible(&client_version, &remote)?;
            Some(remote)
        } else {
            None
        };

        tracing::info!(
            endpoint = %cfg.quack.endpoint_uri,
            alias = %cfg.quack.alias,
            client_version = %client_version,
            server_version = ?server_version.as_ref().map(DuckdbVersion::as_str),
            "connected to duckdb-objserver"
        );

        Ok(Self {
            session,
            quack: cfg.quack.clone(),
            client_version,
            server_version,
        })
    }

    /// Return the local client DuckDB version.
    pub fn client_version(&self) -> &DuckdbVersion {
        &self.client_version
    }

    /// Return the remote server DuckDB version (populated when `connect = true`).
    pub fn server_version(&self) -> Option<&DuckdbVersion> {
        self.server_version.as_ref()
    }

    /// Execute one or more SQL statements and discard any returned rows.
    pub fn execute(&mut self, sql: &str) -> Result<()> {
        self.session.execute(sql).context("failed to execute SQL")
    }

    /// Render `$1`, `$2`, ... placeholders with `params` and execute the SQL statement(s).
    pub fn execute_params(&mut self, sql: &str, params: &[SqlParam]) -> Result<()> {
        let rendered = render_sql_with_params(sql, params)?;
        self.execute(&rendered)
    }

    /// Execute a SQL query and parse the returned JSON rows.
    pub fn query_json(&mut self, sql: &str) -> Result<Vec<serde_json::Value>> {
        self.session
            .query_json(sql)
            .context("failed to execute JSON query")
    }

    /// Render `$1`, `$2`, ... placeholders with `params` and return the parsed JSON rows.
    pub fn query_json_params(
        &mut self,
        sql: &str,
        params: &[SqlParam],
    ) -> Result<Vec<serde_json::Value>> {
        let rendered = render_sql_with_params(sql, params)?;
        self.query_json(&rendered)
    }

    /// Execute a SQL query and deserialize each returned row into `T`.
    pub fn query_as<T: DeserializeOwned>(&mut self, sql: &str) -> Result<Vec<T>> {
        let rows = self.query_json(sql)?;
        rows.into_iter()
            .enumerate()
            .map(|(idx, row)| {
                serde_json::from_value(row).with_context(|| {
                    format!(
                        "failed to deserialize row {idx} into {}",
                        std::any::type_name::<T>()
                    )
                })
            })
            .collect()
    }

    /// Render `$1`, `$2`, ... placeholders with `params` and deserialize each returned row into `T`.
    pub fn query_as_params<T: DeserializeOwned>(
        &mut self,
        sql: &str,
        params: &[SqlParam],
    ) -> Result<Vec<T>> {
        let rendered = render_sql_with_params(sql, params)?;
        self.query_as(&rendered)
    }

    /// Execute a SQL query and return the raw JSON stdout payload.
    pub fn query_raw(&mut self, sql: &str) -> Result<String> {
        self.session
            .query_raw(sql)
            .context("failed to execute raw query")
    }

    /// Run a lightweight connectivity check (`SELECT 1 AS ok`).
    pub fn ping(&mut self) -> Result<()> {
        self.execute("SELECT 1 AS ok")
    }

    /// Apply a versioned schema evolution using the `duck_schema` extension.
    pub fn schema_evolve(&mut self, req: &SchemaEvolveRequest) -> Result<Vec<serde_json::Value>> {
        let sql = req.to_sql()?;
        self.query_json(&sql)
            .context("failed to execute duck_schema_evolve")
    }

    /// Roll back one or more schema versions using the `duck_schema` extension.
    pub fn schema_rollback(
        &mut self,
        req: &SchemaRollbackRequest,
    ) -> Result<Vec<serde_json::Value>> {
        let sql = req.to_sql()?;
        self.query_json(&sql)
            .context("failed to execute duck_schema_rollback")
    }

    /// Return the remote Quack attach configuration.
    pub fn quack_config(&self) -> &QuackAttachConfig {
        &self.quack
    }

    /// Return `true` if the underlying local `duckdb` CLI subprocess is still running.
    pub fn is_alive(&mut self) -> bool {
        self.session.is_alive()
    }

    /// Detach the remote catalog (best-effort) and shut down the underlying DuckDB session.
    pub fn close(mut self) -> Result<()> {
        if let Err(err) = self.session.detach_database(&self.quack.alias) {
            tracing::debug!(
                alias = %self.quack.alias,
                error = %err,
                "best-effort detach of remote quack catalog failed"
            );
        }
        self.session
            .shutdown()
            .context("failed to shut down duckdb client session")
    }
}
