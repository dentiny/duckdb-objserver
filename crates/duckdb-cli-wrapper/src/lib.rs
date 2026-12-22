//! Managed Rust session wrapper around an installed DuckDB CLI binary (`v2.0.1+`).

pub mod args;
pub mod error;
pub mod error_struct;
pub mod session;
pub mod version;

pub use args::{
    resolve_secret_value, DuckdbResourceArgs, DuckdbSessionArgs, LogLevel, QuackAuthArgs,
};
pub use duckdb_util;
pub use error::{Error, Result};
pub use error_struct::{ErrorStatus, ErrorStruct};
pub use session::{DuckdbSession, DuckdbSessionConfig};
pub use version::{
    ensure_version_compatible, is_version_compatible, query_duckdb_version, DuckdbVersion,
};
