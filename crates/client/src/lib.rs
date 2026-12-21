pub mod async_client;
pub mod client;
pub mod config;
pub mod de;
pub mod error;
pub mod params;
pub mod schema;

pub use async_client::{AsyncQuackClient, ConnectionMode, OnConnectHook, QuackPoolConfig};
pub use client::QuackClient;
pub use config::ClientConfig;
pub use de::parse_duckdb_timestamp;
pub use error::{
    classify_error, is_constraint_violation, is_duplicate_key, is_transaction_conflict,
    SqlErrorKind,
};
pub use params::SqlParam;
pub use schema::{SchemaEvolveRequest, SchemaMigration, SchemaRollbackRequest, SchemaTarget};
