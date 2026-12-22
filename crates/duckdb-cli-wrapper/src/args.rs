use std::path::PathBuf;

use clap::Args;

use crate::session::DuckdbSessionConfig;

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

    /// Optional DuckDB `temp_directory` for spilling.
    #[arg(long)]
    pub temp_dir: Option<PathBuf>,

    /// Optional DuckDB `memory_limit` (e.g. "2GB").
    #[arg(long)]
    pub memory_limit: Option<String>,

    /// Optional DuckDB worker thread count.
    #[arg(long)]
    pub threads: Option<usize>,

    /// Run `FORCE INSTALL` before `LOAD` for extensions (default is `LOAD` only for pre-baked images).
    #[arg(long, default_value_t = false)]
    pub install_extensions: bool,
}

impl Default for DuckdbSessionArgs {
    fn default() -> Self {
        Self {
            duckdb_bin: PathBuf::from("duckdb"),
            extension_dir: None,
            temp_dir: None,
            memory_limit: None,
            threads: None,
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
