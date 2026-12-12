use std::path::PathBuf;

/// Result type for `duckdb-cli-wrapper`.
pub type Result<T> = std::result::Result<T, Error>;

/// Errors returned by `duckdb-cli-wrapper`.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error(transparent)]
    Util(#[from] duckdb_util::Error),

    #[error("invalid configuration: {0}")]
    InvalidConfig(String),

    #[error("failed to spawn duckdb binary at {bin:?}: {source}")]
    Spawn {
        bin: PathBuf,
        #[source]
        source: std::io::Error,
    },

    #[error("I/O error communicating with duckdb process: {0}")]
    Io(#[from] std::io::Error),

    #[error("SQL execution failed: {message}")]
    Sql { sql: String, message: String },

    #[error("failed to parse JSON output from duckdb: {source}\nstdout: {stdout}")]
    Json {
        sql: String,
        stdout: String,
        #[source]
        source: serde_json::Error,
    },

    #[error("duckdb process exited unexpectedly (status={status:?}): {stderr}")]
    ProcessExited { status: Option<i32>, stderr: String },

    #[error("duckdb session is already closed")]
    Closed,
}
