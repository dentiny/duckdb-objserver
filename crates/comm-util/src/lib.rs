pub mod error;
pub mod version;

pub use error::{CommError, Result};
pub use version::{
    ensure_version_compatible, is_version_compatible, query_duckdb_version, DuckdbVersion,
};
