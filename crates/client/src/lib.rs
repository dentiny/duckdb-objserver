pub mod async_client;
pub mod client;
pub mod config;
pub mod de;
pub mod params;
pub mod schema;

pub use async_client::{AsyncQuackClient, ConnectionMode, OnConnectHook, QuackPoolConfig};
pub use client::QuackClient;
pub use config::ClientConfig;
pub use de::parse_duckdb_timestamp;
pub use params::{Separated, SqlBuilder, SqlParam};
pub use schema::{
    AppliedMigration, SchemaEvolveRequest, SchemaMigration, SchemaRollbackRequest, SchemaTarget,
};
