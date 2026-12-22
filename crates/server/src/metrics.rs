use duckdb_util::ExtensionSpec;

/// A named read-only SQL query exposed in `/metrics`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MetricQuery {
    pub name: String,
    pub sql: String,
}

impl MetricQuery {
    pub fn new(name: impl Into<String>, sql: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            sql: sql.into(),
        }
    }
}

pub const MEMORY_SQL: &str =
    "SELECT tag, memory_usage_bytes, temporary_storage_bytes FROM duckdb_memory();";
pub const TEMPORARY_FILES_SQL: &str = "SELECT * FROM duckdb_temporary_files();";
pub const LOADED_EXTENSIONS_SQL: &str =
    "SELECT extension_name, loaded, installed, extension_version, install_mode, description \
     FROM duckdb_extensions() WHERE loaded ORDER BY extension_name;";
pub const DATABASES_SQL: &str = "SELECT database_name, path, type, readonly, internal \
     FROM duckdb_databases() ORDER BY database_name;";
pub const QUACK_ACTIVE_CONNECTIONS_SQL: &str = "SELECT * FROM quack_active_connections();";

struct ExtensionMetricQuery {
    extension: &'static str,
    name: &'static str,
    sql: &'static str,
}

/// Built-in extension-specific read-only metric queries.
const EXTENSION_METRIC_QUERIES: &[ExtensionMetricQuery] = &[
    ExtensionMetricQuery {
        extension: "duckdb_object_storage",
        name: "objfs_cache_stats",
        sql: "SELECT * FROM duckdb_objfs_cache_stats();",
    },
    ExtensionMetricQuery {
        extension: "duckdb_object_storage",
        name: "objfs_io_stats",
        sql: "SELECT * FROM duckdb_objfs_io_stats();",
    },
    ExtensionMetricQuery {
        extension: "cache_httpfs",
        name: "cache_httpfs_stats",
        sql: "SELECT * FROM cache_httpfs_cache_access_info_query();",
    },
    ExtensionMetricQuery {
        extension: "quack",
        name: "quack_active_connections",
        sql: QUACK_ACTIVE_CONNECTIONS_SQL,
    },
];

/// Build the default built-in metric queries for the extensions loaded on server startup.
pub fn default_metric_queries(loaded_extensions: &[ExtensionSpec]) -> Vec<MetricQuery> {
    let mut queries = Vec::with_capacity(EXTENSION_METRIC_QUERIES.len() + 1);
    for entry in EXTENSION_METRIC_QUERIES {
        if loaded_extensions
            .iter()
            .any(|spec| spec.name == entry.extension)
        {
            queries.push(MetricQuery::new(entry.name, entry.sql));
        }
    }
    queries.push(MetricQuery::new("memory", MEMORY_SQL));
    queries
}
