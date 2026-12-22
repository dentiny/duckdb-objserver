use std::fs;
use std::path::{Path, PathBuf};

use clap::{Args, ValueEnum};
use tracing::Level;

use crate::error::{Error, Result};
use crate::session::DuckdbSessionConfig;

/// Shared DuckDB resource limits (`temp_directory`, `memory_limit`, `threads`).
#[derive(Args, Debug, Clone, Default, PartialEq, Eq)]
#[command(next_help_heading = "DuckDB")]
pub struct DuckdbResourceArgs {
    /// Optional DuckDB `temp_directory` for spilling.
    #[arg(long)]
    pub temp_dir: Option<PathBuf>,

    /// Optional DuckDB `memory_limit` (e.g. "2GB").
    #[arg(long)]
    pub memory_limit: Option<String>,

    /// Optional DuckDB worker thread count.
    #[arg(long)]
    pub threads: Option<usize>,
}

impl DuckdbResourceArgs {
    /// Apply configured resource limits onto a [`DuckdbSessionConfig`].
    pub fn apply_to(self, mut session: DuckdbSessionConfig) -> DuckdbSessionConfig {
        if let Some(dir) = self.temp_dir {
            session = session.temp_directory(dir);
        }
        if let Some(limit) = self.memory_limit {
            session = session.memory_limit(limit);
        }
        if let Some(threads) = self.threads {
            session = session.threads(threads);
        }
        session
    }
}

/// Shared CLI arguments for spawning a managed [`crate::DuckdbSession`].
#[derive(Args, Debug, Clone, PartialEq, Eq)]
#[command(next_help_heading = "DuckDB")]
pub struct DuckdbSessionArgs {
    /// Path to the installed `duckdb` CLI binary.
    #[arg(long, default_value = "duckdb")]
    pub duckdb_bin: PathBuf,

    /// Optional custom DuckDB extension directory (applied via `SET extension_directories`).
    #[arg(long)]
    pub extension_dir: Option<PathBuf>,

    #[command(flatten)]
    pub resources: DuckdbResourceArgs,

    /// Run `FORCE INSTALL` before `LOAD` for extensions (default is `LOAD` only for pre-baked images).
    #[arg(long, default_value_t = false)]
    pub install_extensions: bool,
}

impl Default for DuckdbSessionArgs {
    fn default() -> Self {
        Self {
            duckdb_bin: PathBuf::from("duckdb"),
            extension_dir: None,
            resources: DuckdbResourceArgs::default(),
            install_extensions: false,
        }
    }
}

impl DuckdbSessionArgs {
    /// Convert into [`DuckdbSessionConfig`].
    pub fn into_session_config(self) -> DuckdbSessionConfig {
        let mut session = DuckdbSessionConfig::default().duckdb_bin(self.duckdb_bin);
        if let Some(dir) = self.extension_dir {
            session = session.extension_directory(dir);
        }
        self.resources.apply_to(session)
    }
}

/// Shared Quack transport security and authentication arguments.
#[derive(Args, Debug, Clone, PartialEq, Eq)]
#[command(next_help_heading = "Quack")]
pub struct QuackAuthArgs {
    /// Disable TLS on Quack connections (default `true` for cluster-internal ClusterIP).
    #[arg(long, default_value_t = true, action = clap::ArgAction::Set)]
    pub quack_disable_ssl: bool,

    /// Quack authentication token.
    #[arg(long)]
    pub quack_token: Option<String>,

    /// File containing the Quack authentication token (e.g. mounted K8s Secret).
    #[arg(long)]
    pub quack_token_file: Option<PathBuf>,
}

impl Default for QuackAuthArgs {
    fn default() -> Self {
        Self {
            quack_disable_ssl: true,
            quack_token: None,
            quack_token_file: None,
        }
    }
}

impl QuackAuthArgs {
    /// Resolve the required Quack authentication token from inline value or file.
    pub fn resolve_token(&self) -> Result<String> {
        resolve_secret_value(
            "quack_token",
            self.quack_token.as_deref(),
            self.quack_token_file.as_deref(),
        )?
        .ok_or_else(|| {
            Error::invalid_config(
                "quack authentication token is required (--quack-token or --quack-token-file)",
            )
        })
    }
}

/// Shared logging verbosity CLI argument.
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

/// Resolve a secret value from an inline CLI argument or a mounted file path.
pub fn resolve_secret_value(
    name: &str,
    inline: Option<&str>,
    file_path: Option<&Path>,
) -> Result<Option<String>> {
    if let Some(val) = inline {
        return Ok(Some(val.to_owned()));
    }
    if let Some(path) = file_path {
        let contents = fs::read_to_string(path).map_err(|source| {
            Error::invalid_config(format!(
                "failed to read {name} file {}: {source}",
                path.display()
            ))
        })?;
        let trimmed = contents.trim().to_owned();
        if trimmed.is_empty() {
            return Err(Error::invalid_config(format!(
                "{name} file {} is empty",
                path.display()
            )));
        }
        return Ok(Some(trimmed));
    }
    Ok(None)
}
