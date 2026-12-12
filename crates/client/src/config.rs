use std::fs;
use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{bail, Context, Result};
use clap::{Args, Parser, ValueEnum};
use duckdb_cli_wrapper::DuckdbSessionConfig;
use duckdb_util::{ExtensionInstallMode, ExtensionSpec, QuackAttachConfig};
use tracing::Level;

/// CLI arguments for `duckdb-objclient`.
///
/// Connects to a `duckdb-objserver` instance over the DuckDB `quack` protocol
/// and executes SQL or a connectivity check.
#[derive(Parser, Debug, Clone)]
#[command(name = "duckdb-objclient", version, about)]
pub struct CliArgs {
    #[command(flatten)]
    pub duckdb: DuckdbArgs,

    #[command(flatten)]
    pub quack: QuackClientArgs,

    #[command(flatten)]
    pub retry: RetryArgs,

    #[command(flatten)]
    pub query: QueryArgs,

    #[command(flatten)]
    pub observability: ObservabilityArgs,
}

/// DuckDB CLI process settings.
#[derive(Args, Debug, Clone)]
#[command(next_help_heading = "DuckDB")]
pub struct DuckdbArgs {
    /// Path to the installed `duckdb` CLI binary.
    #[arg(long, default_value = "duckdb")]
    pub duckdb_bin: PathBuf,

    /// Optional DuckDB `extension_directory`.
    #[arg(long)]
    pub extension_dir: Option<PathBuf>,

    /// Run `INSTALL` before `LOAD` for the `quack` extension (default is `LOAD` only).
    #[arg(long, default_value_t = false)]
    pub install_extensions: bool,
}

impl DuckdbArgs {
    /// Convert into [`DuckdbSessionConfig`].
    pub fn into_session_config(self) -> DuckdbSessionConfig {
        let mut session = DuckdbSessionConfig::default().duckdb_bin(self.duckdb_bin);
        if let Some(dir) = self.extension_dir {
            session = session.extension_directory(dir);
        }
        session
    }
}

/// Quack remote connection settings.
#[derive(Args, Debug, Clone)]
#[command(next_help_heading = "Quack")]
pub struct QuackClientArgs {
    /// Remote Quack endpoint URI (e.g. "quack:duckdb-objserver:9494").
    #[arg(long)]
    pub quack_endpoint: String,

    /// Local catalog alias for the attached remote server.
    #[arg(long, default_value = "remote")]
    pub quack_alias: String,

    /// Quack authentication token.
    #[arg(long)]
    pub quack_token: Option<String>,

    /// File containing the Quack authentication token (e.g. mounted K8s Secret).
    #[arg(long)]
    pub quack_token_file: Option<PathBuf>,

    /// Disable TLS for cluster-internal `ClusterIP` connections.
    #[arg(long, default_value_t = true, action = clap::ArgAction::Set)]
    pub quack_disable_ssl: bool,

    /// Route the full session to the remote server via `CONNECT <alias>;`.
    #[arg(long, default_value_t = true, action = clap::ArgAction::Set)]
    pub quack_connect: bool,

    /// Optional `HEARTBEAT_TIMEOUT` in seconds.
    #[arg(long)]
    pub quack_heartbeat_timeout: Option<u64>,
}

impl QuackClientArgs {
    /// Resolve and validate [`QuackAttachConfig`].
    pub fn into_attach_config(self) -> Result<QuackAttachConfig> {
        let token = resolve_secret_value(
            "quack_token",
            self.quack_token,
            self.quack_token_file.as_deref(),
        )?
        .ok_or_else(|| {
            anyhow::anyhow!(
                "quack authentication token is required (--quack-token or --quack-token-file)"
            )
        })?;

        let mut cfg = QuackAttachConfig::new(self.quack_endpoint, token)
            .with_alias(self.quack_alias)
            .disable_ssl(self.quack_disable_ssl)
            .connect(self.quack_connect);
        if let Some(timeout) = self.quack_heartbeat_timeout {
            cfg = cfg.heartbeat_timeout(timeout);
        }
        cfg.validate()?;
        Ok(cfg)
    }
}

/// Connection retry and backoff settings.
#[derive(Args, Debug, Clone)]
#[command(next_help_heading = "Retry")]
pub struct RetryArgs {
    /// Number of retry attempts after an initial connection failure.
    #[arg(long, default_value_t = 3)]
    pub connect_retries: u32,

    /// Initial exponential backoff delay in milliseconds between retries.
    #[arg(long, default_value_t = 250)]
    pub connect_backoff_ms: u64,
}

/// Query execution options.
#[derive(Args, Debug, Clone)]
#[command(next_help_heading = "Query")]
pub struct QueryArgs {
    /// Inline SQL statement(s) to execute; omit both `--sql` and `--sql-file` to run a ping.
    #[arg(long, conflicts_with = "sql_file")]
    pub sql: Option<String>,

    /// Path to a `.sql` file to execute.
    #[arg(long, conflicts_with = "sql")]
    pub sql_file: Option<PathBuf>,
}

impl QueryArgs {
    /// Resolve SQL text from `--sql` or `--sql-file`, returning `None` for a connectivity ping.
    pub fn resolve_sql(&self) -> Result<Option<String>> {
        if let Some(sql) = &self.sql {
            return Ok(Some(sql.clone()));
        }
        if let Some(path) = &self.sql_file {
            let contents = fs::read_to_string(path)
                .with_context(|| format!("failed to read SQL file {}", path.display()))?;
            return Ok(Some(contents));
        }
        Ok(None)
    }
}

/// Logging settings.
#[derive(Args, Debug, Clone)]
#[command(next_help_heading = "Observability")]
pub struct ObservabilityArgs {
    /// Logging verbosity level (written to stderr so stdout remains clean JSON).
    #[arg(long, value_enum, default_value_t = LogLevel::Warn)]
    pub log_level: LogLevel,
}

#[derive(ValueEnum, Debug, Clone, Copy, PartialEq, Eq)]
pub enum LogLevel {
    Trace,
    Debug,
    Info,
    Warn,
    Error,
}

impl From<LogLevel> for Level {
    fn from(value: LogLevel) -> Self {
        match value {
            LogLevel::Trace => Self::TRACE,
            LogLevel::Debug => Self::DEBUG,
            LogLevel::Info => Self::INFO,
            LogLevel::Warn => Self::WARN,
            LogLevel::Error => Self::ERROR,
        }
    }
}

/// Resolved, validated client configuration.
#[derive(Debug, Clone)]
pub struct ClientConfig {
    pub log_level: Level,
    pub session: DuckdbSessionConfig,
    pub install_extensions: bool,
    pub quack: QuackAttachConfig,
    pub connect_retries: u32,
    pub connect_backoff: Duration,
}

impl ClientConfig {
    /// Resolve and validate [`ClientConfig`] from CLI arguments.
    pub fn from_cli(cli: CliArgs) -> Result<Self> {
        let install_extensions = cli.duckdb.install_extensions;
        let session = cli.duckdb.into_session_config();
        let quack = cli.quack.into_attach_config()?;

        Ok(Self {
            log_level: cli.observability.log_level.into(),
            session,
            install_extensions,
            quack,
            connect_retries: cli.retry.connect_retries,
            connect_backoff: Duration::from_millis(cli.retry.connect_backoff_ms),
        })
    }

    /// Extension spec for loading `quack` on the client side.
    pub fn quack_extension_spec(&self) -> ExtensionSpec {
        let mode = if self.install_extensions {
            ExtensionInstallMode::Install
        } else {
            ExtensionInstallMode::LoadOnly
        };
        ExtensionSpec::core("quack").install_mode(mode)
    }
}

fn resolve_secret_value(
    name: &str,
    inline: Option<String>,
    file_path: Option<&Path>,
) -> Result<Option<String>> {
    if let Some(val) = inline {
        return Ok(Some(val));
    }
    if let Some(path) = file_path {
        let contents = fs::read_to_string(path)
            .with_context(|| format!("failed to read {name} file {}", path.display()))?;
        let trimmed = contents.trim().to_owned();
        if trimmed.is_empty() {
            bail!("{name} file {} is empty", path.display());
        }
        return Ok(Some(trimmed));
    }
    Ok(None)
}
