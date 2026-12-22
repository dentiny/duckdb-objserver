use std::fs;
use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{bail, Context, Result};
use clap::{Args, Parser, Subcommand, ValueEnum};
use duckdb_cli_wrapper::DuckdbSessionConfig;
pub use duckdb_cli_wrapper::DuckdbSessionArgs as DuckdbArgs;
use duckdb_util::{ExtensionInstallMode, ExtensionSpec, QuackAttachConfig};
use tracing::Level;

use crate::async_client::{ConnectionMode, QuackPoolConfig};
use crate::schema::{SchemaEvolveRequest, SchemaRollbackRequest};

/// CLI arguments for `duckdb-objclient`.
///
/// Connects to a `duckdb-objserver` instance over the DuckDB `quack` protocol
/// and executes SQL, connectivity checks, or `duck_schema` migrations.
#[derive(Parser, Debug, Clone)]
#[command(name = "duckdb-objclient", version, about)]
pub struct CliArgs {
    #[command(subcommand)]
    pub command: Option<ClientCommand>,

    #[command(flatten)]
    pub duckdb: DuckdbArgs,

    #[command(flatten)]
    pub quack: QuackClientArgs,

    #[command(flatten)]
    pub query: QueryArgs,

    #[command(flatten)]
    pub observability: ObservabilityArgs,
}

/// Optional subcommands for `duckdb-objclient`.
#[derive(Subcommand, Debug, Clone)]
pub enum ClientCommand {
    /// Apply a versioned schema evolution via `duck_schema_evolve`.
    SchemaEvolve(SchemaEvolveArgs),
    /// Roll back one or more schema versions via `duck_schema_rollback`.
    SchemaRollback(SchemaRollbackArgs),
}

/// Arguments for `duckdb-objclient schema-evolve`.
#[derive(Args, Debug, Clone)]
pub struct SchemaEvolveArgs {
    /// Target table name to evolve.
    #[arg(long)]
    pub table: String,

    /// Optional target catalog/database name (e.g. `objdb`).
    #[arg(long)]
    pub catalog: Option<String>,

    /// Optional target schema name (defaults to DuckDB's `main`).
    #[arg(long)]
    pub schema: Option<String>,

    /// Inline roll-forward DDL SQL.
    #[arg(long, conflicts_with = "roll_forward_file")]
    pub roll_forward_sql: Option<String>,

    /// Local file containing roll-forward DDL SQL.
    #[arg(long, conflicts_with = "roll_forward_sql")]
    pub roll_forward_file: Option<PathBuf>,

    /// Inline rollback DDL SQL.
    #[arg(long, conflicts_with = "rollback_file")]
    pub rollback_sql: Option<String>,

    /// Local file containing rollback DDL SQL.
    #[arg(long, conflicts_with = "rollback_sql")]
    pub rollback_file: Option<PathBuf>,

    /// Optional human-readable migration description.
    #[arg(long)]
    pub description: Option<String>,
}

impl SchemaEvolveArgs {
    /// Resolve inline/file SQL into a [`SchemaEvolveRequest`].
    pub fn into_request(self) -> Result<SchemaEvolveRequest> {
        let roll_forward_sql = resolve_sql_input(
            "roll_forward",
            self.roll_forward_sql,
            self.roll_forward_file.as_deref(),
        )?;
        let rollback_sql =
            resolve_sql_input("rollback", self.rollback_sql, self.rollback_file.as_deref())?;
        Ok(SchemaEvolveRequest {
            target_table: self.table,
            catalog_name: self.catalog,
            schema_name: self.schema,
            roll_forward_sql,
            rollback_sql,
            description: self.description,
        })
    }
}

/// Arguments for `duckdb-objclient schema-rollback`.
#[derive(Args, Debug, Clone)]
pub struct SchemaRollbackArgs {
    /// Target table name to roll back.
    #[arg(long)]
    pub table: String,

    /// Optional target catalog/database name (e.g. `objdb`).
    #[arg(long)]
    pub catalog: Option<String>,

    /// Optional target schema name (defaults to DuckDB's `main`).
    #[arg(long)]
    pub schema: Option<String>,

    /// Number of migration steps to roll back (omit to roll back 1 step).
    #[arg(long)]
    pub steps: Option<u64>,
}

impl SchemaRollbackArgs {
    /// Convert into a [`SchemaRollbackRequest`].
    pub fn into_request(self) -> SchemaRollbackRequest {
        SchemaRollbackRequest {
            target_table: self.table,
            catalog_name: self.catalog,
            schema_name: self.schema,
            steps: self.steps,
        }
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

/// Connection pool settings for [`AsyncQuackClient`](crate::AsyncQuackClient).
#[derive(Args, Debug, Clone, PartialEq, Eq)]
#[command(next_help_heading = "Quack Pool")]
pub struct QuackPoolArgs {
    /// Maximum number of concurrent `QuackClient` sessions maintained by the pool.
    #[arg(long, default_value_t = 4)]
    pub quack_pool_max_size: usize,

    /// Optional timeout in seconds while waiting for a free session slot in the pool.
    #[arg(long)]
    pub quack_pool_acquire_timeout_secs: Option<u64>,

    /// Whether to establish an initial session eagerly on connect or lazily on first use.
    #[arg(long, value_enum, default_value_t = ConnectionModeArg::Eager)]
    pub quack_pool_connection_mode: ConnectionModeArg,
}

impl Default for QuackPoolArgs {
    fn default() -> Self {
        Self {
            quack_pool_max_size: 4,
            quack_pool_acquire_timeout_secs: None,
            quack_pool_connection_mode: ConnectionModeArg::Eager,
        }
    }
}

impl QuackPoolArgs {
    /// Resolve and validate [`QuackPoolConfig`].
    pub fn into_pool_config(self) -> Result<QuackPoolConfig> {
        let mut cfg = QuackPoolConfig::default()
            .with_max_size(self.quack_pool_max_size)
            .with_connection_mode(self.quack_pool_connection_mode.into());
        if let Some(secs) = self.quack_pool_acquire_timeout_secs {
            if secs == 0 {
                bail!("--quack-pool-acquire-timeout-secs must be >= 1");
            }
            cfg = cfg.with_acquire_timeout(Duration::from_secs(secs));
        }
        cfg.validate()?;
        Ok(cfg)
    }
}

#[derive(ValueEnum, Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConnectionModeArg {
    Eager,
    Lazy,
}

impl From<ConnectionModeArg> for ConnectionMode {
    fn from(value: ConnectionModeArg) -> Self {
        match value {
            ConnectionModeArg::Eager => Self::Eager,
            ConnectionModeArg::Lazy => Self::Lazy,
        }
    }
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
        })
    }

    /// Extension spec for loading `quack` on the client side.
    pub fn quack_extension_spec(&self) -> ExtensionSpec {
        let mode = if self.install_extensions {
            ExtensionInstallMode::ForceInstall
        } else {
            ExtensionInstallMode::LoadOnly
        };
        ExtensionSpec::core("quack").install_mode(mode)
    }
}

fn resolve_sql_input(
    label: &str,
    inline: Option<String>,
    file_path: Option<&Path>,
) -> Result<String> {
    if let Some(sql) = inline {
        return Ok(sql);
    }
    if let Some(path) = file_path {
        return fs::read_to_string(path)
            .with_context(|| format!("failed to read {label} SQL file {}", path.display()));
    }
    bail!(
        "either --{}-sql or --{}-file is required",
        label.replace('_', "-"),
        label.replace('_', "-")
    )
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
