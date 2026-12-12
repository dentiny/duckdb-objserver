use thiserror::Error;

/// Errors returned by client-server communication utilities.
#[derive(Debug, Error)]
pub enum CommError {
    /// Failed to execute the version query against a DuckDB session.
    #[error("failed to query duckdb version: {0}")]
    QueryVersion(#[from] duckdb_cli_wrapper::Error),

    /// `SELECT version()` returned an empty or unexpected JSON payload.
    #[error("unexpected empty or malformed duckdb version response")]
    MalformedVersion,

    /// Client and server DuckDB versions are not compatible.
    #[error("incompatible duckdb versions: client={client}, server={server}")]
    VersionMismatch { client: String, server: String },
}

pub type Result<T> = std::result::Result<T, CommError>;
