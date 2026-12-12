use std::path::{Path, PathBuf};

use crate::error::{Error, Result};
use crate::sql::{quote_ident, quote_literal, validate_identifier, validate_no_control_chars};

/// Storage backend for `duckdb_object_storage` (`duckdb_objfs://`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ObjfsBackend {
    /// Local filesystem directory backed by SlateDB.
    Local { root: Option<PathBuf> },
    /// Ephemeral in-memory SlateDB backend (for tests).
    Memory,
    /// S3-compatible object storage backend.
    S3 {
        bucket: String,
        root: Option<String>,
    },
}

/// Optional Foyer memory & local persistent SST cache tuning for `duckdb_object_storage`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ObjfsCacheConfig {
    pub memory_cache_size: Option<u64>,
    pub metadata_cache_size: Option<u64>,
    pub cache_shards: Option<u64>,
    pub persistent_cache_path: Option<PathBuf>,
    pub persistent_cache_size: Option<u64>,
    pub persistent_cache_part_size: Option<u64>,
    pub persistent_cache_on_flush: Option<bool>,
    pub persistent_cache_on_compaction: Option<bool>,
}

/// Typed configuration for mounting a `duckdb_objfs://` database.
///
/// Guarantees that all `SET duckdb_objfs_*` statements are emitted before the
/// first `ATTACH 'duckdb_objfs://...'`, as required by `duckdb_object_storage`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObjectStorageMount {
    pub backend: ObjfsBackend,
    /// Database filename under `duckdb_objfs://` (e.g. `"main.db"`).
    pub database_name: String,
    /// Catalog alias for `ATTACH ... AS <alias>`.
    pub alias: String,
    pub read_only: bool,
    /// Whether to execute `USE <alias>;` after attaching.
    pub use_as_default: bool,
    pub cache: ObjfsCacheConfig,
}

impl ObjectStorageMount {
    pub fn new(
        backend: ObjfsBackend,
        database_name: impl Into<String>,
        alias: impl Into<String>,
    ) -> Self {
        Self {
            backend,
            database_name: database_name.into(),
            alias: alias.into(),
            read_only: false,
            use_as_default: true,
            cache: ObjfsCacheConfig::default(),
        }
    }

    pub fn read_only(mut self, read_only: bool) -> Self {
        self.read_only = read_only;
        self
    }

    pub fn use_as_default(mut self, use_as_default: bool) -> Self {
        self.use_as_default = use_as_default;
        self
    }

    pub fn cache(mut self, cache: ObjfsCacheConfig) -> Self {
        self.cache = cache;
        self
    }

    pub fn validate(&self) -> Result<()> {
        validate_identifier(&self.alias, "object storage alias")?;
        if self.database_name.trim().is_empty() {
            return Err(Error::InvalidConfig(
                "object storage database_name must not be empty".into(),
            ));
        }
        validate_no_control_chars(&self.database_name, "object storage database_name")?;
        if self.database_name.starts_with("duckdb_objfs://") {
            return Err(Error::InvalidConfig(
                "database_name should not include the 'duckdb_objfs://' scheme prefix".into(),
            ));
        }

        match &self.backend {
            ObjfsBackend::S3 { bucket, root } => {
                if bucket.trim().is_empty() {
                    return Err(Error::InvalidConfig(
                        "S3 backend requires a non-empty bucket".into(),
                    ));
                }
                validate_no_control_chars(bucket, "duckdb_objfs_bucket")?;
                if let Some(prefix) = root {
                    validate_no_control_chars(prefix, "duckdb_objfs_root")?;
                }
            }
            ObjfsBackend::Local { root } => {
                if let Some(path) = root {
                    let s = path_to_str(path, "duckdb_objfs_root")?;
                    validate_no_control_chars(s, "duckdb_objfs_root")?;
                }
            }
            ObjfsBackend::Memory => {}
        }

        if let Some(path) = &self.cache.persistent_cache_path {
            let s = path_to_str(path, "duckdb_objfs_persistent_cache_path")?;
            validate_no_control_chars(s, "duckdb_objfs_persistent_cache_path")?;
        }

        Ok(())
    }

    /// Generate the ordered setup SQL (`SET duckdb_objfs_*` -> `ATTACH` -> optional `USE`).
    pub fn to_setup_sql(&self) -> Result<Vec<String>> {
        self.validate()?;
        let mut stmts = Vec::new();

        match &self.backend {
            ObjfsBackend::Local { root } => {
                stmts.push("SET duckdb_objfs_backend = 'local';".to_string());
                if let Some(path) = root {
                    let s = path_to_str(path, "duckdb_objfs_root")?;
                    stmts.push(format!("SET duckdb_objfs_root = {};", quote_literal(s)));
                }
            }
            ObjfsBackend::Memory => {
                stmts.push("SET duckdb_objfs_backend = 'memory';".to_string());
            }
            ObjfsBackend::S3 { bucket, root } => {
                stmts.push("SET duckdb_objfs_backend = 's3';".to_string());
                stmts.push(format!(
                    "SET duckdb_objfs_bucket = {};",
                    quote_literal(bucket)
                ));
                if let Some(prefix) = root {
                    stmts.push(format!(
                        "SET duckdb_objfs_root = {};",
                        quote_literal(prefix)
                    ));
                }
            }
        }

        if let Some(v) = self.cache.memory_cache_size {
            stmts.push(format!("SET duckdb_objfs_memory_cache_size = {v};"));
        }
        if let Some(v) = self.cache.metadata_cache_size {
            stmts.push(format!("SET duckdb_objfs_metadata_cache_size = {v};"));
        }
        if let Some(v) = self.cache.cache_shards {
            stmts.push(format!("SET duckdb_objfs_cache_shards = {v};"));
        }
        if let Some(path) = &self.cache.persistent_cache_path {
            let s = path_to_str(path, "duckdb_objfs_persistent_cache_path")?;
            stmts.push(format!(
                "SET duckdb_objfs_persistent_cache_path = {};",
                quote_literal(s)
            ));
        }
        if let Some(v) = self.cache.persistent_cache_size {
            stmts.push(format!("SET duckdb_objfs_persistent_cache_size = {v};"));
        }
        if let Some(v) = self.cache.persistent_cache_part_size {
            stmts.push(format!(
                "SET duckdb_objfs_persistent_cache_part_size = {v};"
            ));
        }
        if let Some(v) = self.cache.persistent_cache_on_flush {
            stmts.push(format!("SET duckdb_objfs_persistent_cache_on_flush = {v};"));
        }
        if let Some(v) = self.cache.persistent_cache_on_compaction {
            stmts.push(format!(
                "SET duckdb_objfs_persistent_cache_on_compaction = {v};"
            ));
        }

        let uri = format!("duckdb_objfs://{}", self.database_name);
        let alias_ident = quote_ident(&self.alias)?;
        let attach_stmt = if self.read_only {
            format!(
                "ATTACH {} AS {alias_ident} (READ_ONLY);",
                quote_literal(&uri)
            )
        } else {
            format!("ATTACH {} AS {alias_ident};", quote_literal(&uri))
        };
        stmts.push(attach_stmt);

        if self.use_as_default {
            stmts.push(format!("USE {alias_ident};"));
        }

        Ok(stmts)
    }

    pub fn to_checkpoint_sql(&self) -> Result<String> {
        let alias_ident = quote_ident(&self.alias)?;
        Ok(format!("CHECKPOINT {alias_ident};"))
    }

    pub fn to_detach_sql(&self) -> Result<String> {
        let alias_ident = quote_ident(&self.alias)?;
        Ok(format!("DETACH {alias_ident};"))
    }
}

fn path_to_str<'a>(path: &'a Path, field: &str) -> Result<&'a str> {
    path.to_str()
        .ok_or_else(|| Error::InvalidConfig(format!("{field} must be valid UTF-8")))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn generates_ordered_s3_mount_sql() {
        let mount = ObjectStorageMount::new(
            ObjfsBackend::S3 {
                bucket: "prod-analytics".into(),
                root: Some("duckdb-data".into()),
            },
            "main.db",
            "objdb",
        )
        .cache(ObjfsCacheConfig {
            memory_cache_size: Some(268_435_456),
            metadata_cache_size: Some(67_108_864),
            persistent_cache_path: Some(PathBuf::from("/var/cache/duckdb-objfs")),
            ..Default::default()
        });

        let stmts = mount.to_setup_sql().unwrap();
        assert_eq!(
            stmts,
            vec![
                "SET duckdb_objfs_backend = 's3';",
                "SET duckdb_objfs_bucket = 'prod-analytics';",
                "SET duckdb_objfs_root = 'duckdb-data';",
                "SET duckdb_objfs_memory_cache_size = 268435456;",
                "SET duckdb_objfs_metadata_cache_size = 67108864;",
                "SET duckdb_objfs_persistent_cache_path = '/var/cache/duckdb-objfs';",
                "ATTACH 'duckdb_objfs://main.db' AS \"objdb\";",
                "USE \"objdb\";",
            ]
        );
    }

    #[test]
    fn generates_read_only_memory_mount_sql() {
        let mount = ObjectStorageMount::new(ObjfsBackend::Memory, "test.db", "memdb")
            .read_only(true)
            .use_as_default(false);

        assert_eq!(
            mount.to_setup_sql().unwrap(),
            vec![
                "SET duckdb_objfs_backend = 'memory';",
                "ATTACH 'duckdb_objfs://test.db' AS \"memdb\" (READ_ONLY);",
            ]
        );
    }

    #[test]
    fn rejects_prefixed_database_name_or_empty_bucket() {
        let bad_name =
            ObjectStorageMount::new(ObjfsBackend::Memory, "duckdb_objfs://main.db", "objdb");
        assert!(bad_name.to_setup_sql().is_err());

        let bad_bucket = ObjectStorageMount::new(
            ObjfsBackend::S3 {
                bucket: "  ".into(),
                root: None,
            },
            "main.db",
            "objdb",
        );
        assert!(bad_bucket.to_setup_sql().is_err());
    }
}
