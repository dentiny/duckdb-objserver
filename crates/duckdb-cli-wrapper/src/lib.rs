//! Managed Rust session wrapper around an installed DuckDB CLI binary (`v2.0.1+`).

pub mod error;
pub mod extension;
pub mod object_storage;
pub mod quack;
pub mod secret;
mod sql;

pub use error::{Error, Result};
pub use extension::{ExtensionSource, ExtensionSpec};
pub use object_storage::{ObjectStorageMount, ObjfsBackend, ObjfsCacheConfig};
pub use quack::{QuackAttachConfig, QuackServeConfig, QuackServeInfo};
pub use secret::{S3Credentials, S3SecretConfig, S3UrlStyle};
