use std::thread;
use std::time::Duration;

use anyhow::{Context, Result};
use duckdb_cli_wrapper::DuckdbSession;
use duckdb_util::QuackAttachConfig;

use crate::config::ClientConfig;

const MAX_BACKOFF: Duration = Duration::from_secs(5);

/// A managed client connection to a `duckdb-objserver` instance over the `quack` protocol.
pub struct QuackClient {
    session: DuckdbSession,
    quack: QuackAttachConfig,
}

impl QuackClient {
    /// Spawn a local DuckDB CLI session, load `quack`, and attach to the remote server
    /// with exponential backoff retries.
    pub fn connect(cfg: &ClientConfig) -> Result<Self> {
        let mut session =
            DuckdbSession::spawn(&cfg.session).context("failed to spawn duckdb client session")?;

        let quack_ext = cfg.quack_extension_spec();
        session
            .load_extension(&quack_ext)
            .context("failed to load `quack` extension")?;

        let total_attempts = cfg.connect_retries.saturating_add(1);
        let mut last_err = None;
        for attempt in 0..total_attempts {
            match session.attach_quack(&cfg.quack) {
                Ok(()) => {
                    tracing::info!(
                        endpoint = %cfg.quack.endpoint_uri,
                        alias = %cfg.quack.alias,
                        attempt = attempt + 1,
                        "connected to duckdb-objserver"
                    );
                    return Ok(Self {
                        session,
                        quack: cfg.quack.clone(),
                    });
                }
                Err(err) => {
                    let next_attempt = attempt + 1;
                    if next_attempt < total_attempts {
                        let multiplier = 1u32.checked_shl(attempt.min(10)).unwrap_or(u32::MAX);
                        let delay = cfg
                            .connect_backoff
                            .saturating_mul(multiplier)
                            .min(MAX_BACKOFF);
                        tracing::warn!(
                            endpoint = %cfg.quack.endpoint_uri,
                            attempt = next_attempt,
                            total_attempts,
                            delay_ms = delay.as_millis(),
                            error = %err,
                            "quack attach failed; retrying"
                        );
                        thread::sleep(delay);
                    }
                    last_err = Some(err);
                }
            }
        }

        Err(last_err.expect("total_attempts is always >= 1"))
            .with_context(|| format!("failed to connect to {}", cfg.quack.endpoint_uri))
    }

    /// Execute one or more SQL statements and discard any returned rows.
    pub fn execute(&mut self, sql: &str) -> Result<()> {
        self.session.execute(sql).context("failed to execute SQL")
    }

    /// Execute a SQL query and parse the returned JSON rows.
    pub fn query_json(&mut self, sql: &str) -> Result<Vec<serde_json::Value>> {
        self.session
            .query_json(sql)
            .context("failed to execute JSON query")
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

    /// Return the remote Quack attach configuration.
    pub fn quack_config(&self) -> &QuackAttachConfig {
        &self.quack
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
