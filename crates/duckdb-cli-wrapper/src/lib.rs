//! Managed Rust session wrapper around an installed DuckDB CLI binary (`v2.0.1+`).

pub mod error;
pub mod error_struct;
pub mod session;

pub use duckdb_util;
pub use error::{Error, Result};
pub use error_struct::{ErrorStatus, ErrorStruct};
pub use session::{DuckdbSession, DuckdbSessionConfig};
