use std::fs;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{bail, Context, Result};
use clap::{Args, Parser, ValueEnum};
use duckdb_cli_wrapper::DuckdbSessionConfig;
use duckdb_util::{
    install_and_load_sql, CachePolicy, ExtensionInstallMode, ExtensionSpec, ObjectFsBackend,
    ObjectStorageMount, ObjfsCacheConfig, QuackServeConfig, S3Credentials, S3SecretConfig,
    S3UrlStyle,
};
use tracing::Level;

/// CLI arguments for `duckdb-objserver`.
///
/// All configuration is passed directly as CLI arguments, grouped by subsystem.
/// Secret values can be provided inline or read from mounted files via `--*-file` flags.
#[derive(Parser, Debug, Clone)]
#[command(name = "duckdb-objserver", version, about)]
pub struct CliArgs {
    #[command(flatten)]
    pub duckdb: DuckdbArgs,

    #[command(flatten)]
    pub quack: QuackArgs,

    #[command(flatten)]
    pub object_storage: ObjectStorageArgs,

    #[command(flatten)]
    pub s3: S3Args,

    #[command(flatten)]
    pub cache_httpfs: CacheHttpfsArgs,

    #[command(flatten)]
    pub observability: ObservabilityArgs,
}

/// DuckDB CLI process and runtime settings.
#[derive(Args, Debug, Clone)]
#[command(next_help_heading = "DuckDB")]
pub struct DuckdbArgs {
    /// Path to the installed `duckdb` CLI binary.
    #[arg(long, default_value = "duckdb")]
    pub duckdb_bin: PathBuf,

    /// Optional DuckDB `extension_directory`.
    #[arg(long)]
    pub extension_dir: Option<PathBuf>,

    /// Optional DuckDB `temp_directory` for spilling.
    #[arg(long)]
    pub temp_dir: Option<PathBuf>,

    /// Optional DuckDB `memory_limit` (e.g. "2GB").
    #[arg(long)]
    pub memory_limit: Option<String>,

    /// Optional DuckDB worker thread count.
    #[arg(long)]
    pub threads: Option<usize>,

    /// Run `FORCE INSTALL` before `LOAD` for extensions (default is `LOAD` only for pre-baked images).
    #[arg(long, default_value_t = false)]
    pub install_extensions: bool,

    /// Extra DuckDB extensions to install/load on startup (repeatable).
    ///
    /// Formats: `<name>` or `core:<name>` (core repo), `community:<name>` (community repo),
    /// or `<name>@<repository>` (custom repository URL or alias).
    #[arg(long = "extra-extension", value_name = "SPEC")]
    pub extra_extensions: Vec<String>,

    /// SQL statement(s) executed on startup after mounting the object-storage database
    /// and before starting `quack_serve` (repeatable; runs after `--init-sql-file`).
    #[arg(long = "init-sql", value_name = "SQL")]
    pub init_sql: Vec<String>,

    /// Path to a `.sql` file executed on startup after mounting the object-storage database
    /// and before starting `quack_serve` (repeatable; runs before inline `--init-sql`).
    #[arg(long = "init-sql-file", value_name = "PATH")]
    pub init_sql_files: Vec<PathBuf>,
}

impl DuckdbArgs {
    /// Convert into [`DuckdbSessionConfig`].
    pub fn into_session_config(self) -> DuckdbSessionConfig {
        let mut session = DuckdbSessionConfig::default().duckdb_bin(self.duckdb_bin);
        if let Some(dir) = self.extension_dir {
            session = session.extension_directory(dir);
        }
        if let Some(dir) = self.temp_dir {
            session = session.temp_directory(dir);
        }
        if let Some(limit) = self.memory_limit {
            session = session.memory_limit(limit);
        }
        if let Some(threads) = self.threads {
            session = session.threads(threads);
        }
        session
    }
}

/// Quack remote protocol server settings (`CALL quack_serve(...)`).
#[derive(Args, Debug, Clone)]
#[command(next_help_heading = "Quack")]
pub struct QuackArgs {
    /// Quack listen URI (e.g. "quack:0.0.0.0:9494").
    #[arg(long, default_value = "quack:0.0.0.0:9494")]
    pub quack_listen_uri: String,

    /// Allow `quack_serve` to bind to non-local hostnames (e.g. `0.0.0.0`).
    #[arg(long, default_value_t = true, action = clap::ArgAction::Set)]
    pub quack_allow_other_hostname: bool,

    /// Disable TLS on `quack_serve` (default `true` for cluster-internal ClusterIP).
    #[arg(long, default_value_t = true, action = clap::ArgAction::Set)]
    pub quack_disable_ssl: bool,

    /// Quack authentication token.
    #[arg(long)]
    pub quack_token: Option<String>,

    /// File containing the Quack authentication token (e.g. mounted K8s Secret).
    #[arg(long)]
    pub quack_token_file: Option<PathBuf>,
}

impl QuackArgs {
    /// Resolve and validate [`QuackServeConfig`].
    pub fn into_quack_config(self) -> Result<QuackServeConfig> {
        let token = resolve_secret_value(
            "quack_token",
            self.quack_token,
            self.quack_token_file.as_deref(),
        )?
        .ok_or_else(|| {
            anyhow::anyhow!(
                "quack authentication token is required (--quack-token or --quack-token-file)"
            )
        })?;

        let quack = QuackServeConfig::new(self.quack_listen_uri, token)
            .allow_other_hostname(self.quack_allow_other_hostname)
            .disable_ssl(self.quack_disable_ssl);
        quack.validate()?;
        Ok(quack)
    }
}

/// `duckdb_object_storage` mount and SlateDB cache settings.
#[derive(Args, Debug, Clone)]
#[command(next_help_heading = "Object Storage (duckdb_object_storage)")]
pub struct ObjectStorageArgs {
    /// `duckdb_object_storage` backend type.
    #[arg(long, value_enum, default_value_t = BackendKind::Local)]
    pub objfs_backend: BackendKind,

    /// Logical database name under `duckdb_objfs://` (e.g. "main.db").
    #[arg(long, default_value = "main.db")]
    pub objfs_db_name: String,

    /// Catalog alias for the attached object-storage database (e.g. "objdb").
    #[arg(long, default_value = "objdb")]
    pub objfs_db_alias: String,

    /// Root directory when `--objfs-backend local`.
    #[arg(long, default_value = ".duckdb_objfs")]
    pub objfs_local_root: PathBuf,

    /// SlateDB Foyer data-block cache size in bytes.
    #[arg(long)]
    pub objfs_memory_cache_bytes: Option<u64>,

    /// SlateDB Foyer SST metadata cache size in bytes.
    #[arg(long)]
    pub objfs_metadata_cache_bytes: Option<u64>,

    /// SlateDB Foyer cache shard count (`0` selects CPU count).
    #[arg(long)]
    pub objfs_cache_shards: Option<u64>,

    /// Local directory for SlateDB persistent SST cache.
    #[arg(long)]
    pub objfs_persistent_cache_path: Option<PathBuf>,

    /// SlateDB persistent SST cache size in bytes.
    #[arg(long)]
    pub objfs_persistent_cache_bytes: Option<u64>,

    /// Periodic `CHECKPOINT` interval in seconds (`0` disables periodic checkpoints).
    #[arg(long, default_value_t = 0)]
    pub objfs_checkpoint_interval_secs: u64,
}

/// S3 backend and `CREATE SECRET (TYPE S3, ...)` settings.
#[derive(Args, Debug, Clone)]
#[command(next_help_heading = "S3 Backend")]
pub struct S3Args {
    /// S3 bucket name when `--objfs-backend s3`.
    #[arg(long)]
    pub s3_bucket: Option<String>,

    /// S3 key prefix when `--objfs-backend s3`.
    #[arg(long, default_value = "duckdb_objfs")]
    pub s3_root: String,

    /// S3 region when `--objfs-backend s3` (e.g. "us-east-1").
    #[arg(long)]
    pub s3_region: Option<String>,

    /// Optional S3-compatible endpoint URL (e.g. "http://minio:9000").
    #[arg(long)]
    pub s3_endpoint: Option<String>,

    /// Optional S3 URL addressing style.
    #[arg(long, value_enum)]
    pub s3_url_style: Option<UrlStyleArg>,

    /// S3 authentication mode.
    #[arg(long, value_enum, default_value_t = S3AuthMode::CredentialChain)]
    pub s3_auth: S3AuthMode,

    /// Static S3 access key ID.
    #[arg(long)]
    pub s3_access_key_id: Option<String>,

    /// File containing static S3 access key ID.
    #[arg(long)]
    pub s3_access_key_id_file: Option<PathBuf>,

    /// Static S3 secret access key.
    #[arg(long)]
    pub s3_secret_access_key: Option<String>,

    /// File containing static S3 secret access key.
    #[arg(long)]
    pub s3_secret_access_key_file: Option<PathBuf>,

    /// Optional static S3 session token.
    #[arg(long)]
    pub s3_session_token: Option<String>,

    /// File containing optional static S3 session token.
    #[arg(long)]
    pub s3_session_token_file: Option<PathBuf>,
}

impl S3Args {
    /// Resolve and validate an S3 backend and its DuckDB `TYPE S3` secret.
    pub fn into_backend_and_secret(
        self,
        db_name: &str,
    ) -> Result<(ObjectFsBackend, S3SecretConfig)> {
        let bucket = self
            .s3_bucket
            .ok_or_else(|| anyhow::anyhow!("--s3-bucket is required when --objfs-backend s3"))?;
        let region = self
            .s3_region
            .ok_or_else(|| anyhow::anyhow!("--s3-region is required when --objfs-backend s3"))?;

        let credentials = match self.s3_auth {
            S3AuthMode::CredentialChain => S3Credentials::CredentialChain { chain: None },
            S3AuthMode::Anonymous => S3Credentials::Anonymous,
            S3AuthMode::Static => {
                let access_key_id = resolve_secret_value(
                    "s3_access_key_id",
                    self.s3_access_key_id,
                    self.s3_access_key_id_file.as_deref(),
                )?
                .ok_or_else(|| {
                    anyhow::anyhow!(
                        "--s3-access-key-id or --s3-access-key-id-file is required for --s3-auth static"
                    )
                })?;
                let secret_access_key = resolve_secret_value(
                    "s3_secret_access_key",
                    self.s3_secret_access_key,
                    self.s3_secret_access_key_file.as_deref(),
                )?
                .ok_or_else(|| {
                    anyhow::anyhow!(
                        "--s3-secret-access-key or --s3-secret-access-key-file is required for --s3-auth static"
                    )
                })?;
                let session_token = resolve_secret_value(
                    "s3_session_token",
                    self.s3_session_token,
                    self.s3_session_token_file.as_deref(),
                )?;
                S3Credentials::Static {
                    access_key_id,
                    secret_access_key,
                    session_token,
                }
            }
        };

        let backend = ObjectFsBackend::S3 {
            bucket,
            root: self.s3_root,
        };
        let temp_mount = ObjectStorageMount::new(db_name, backend.clone());

        let mut secret =
            S3SecretConfig::new("duckdb_objfs_s3", region).with_credentials(credentials);
        if let Some(ep) = self.s3_endpoint {
            secret = secret.with_endpoint(ep);
        }
        if let Some(style) = self.s3_url_style {
            secret = secret.with_url_style(style.into());
        }
        if let Some(scope) = temp_mount.s3_scope() {
            secret = secret.with_scope(scope);
        }
        secret.to_sql()?;
        Ok((backend, secret))
    }
}

/// `cache_httpfs` caching policy settings for remote HTTP/S3 reads.
#[derive(Args, Debug, Clone)]
#[command(next_help_heading = "Cache HTTPFS (cache_httpfs)")]
pub struct CacheHttpfsArgs {
    /// `cache_httpfs` cache type; omit to leave `cache_httpfs` defaults untouched.
    #[arg(long, value_enum)]
    pub cache_httpfs_type: Option<CacheHttpfsType>,

    /// Size of each cached block in bytes (default: 512 KiB).
    #[arg(long, default_value_t = 524_288)]
    pub cache_httpfs_block_size: u64,

    /// Maximum number of blocks held in memory (or memory read-through layer for `on-disk`).
    #[arg(long, default_value_t = 256)]
    pub cache_httpfs_max_in_mem_blocks: u64,

    /// Local directory for `on-disk` cache storage.
    #[arg(long)]
    pub cache_httpfs_directory: Option<PathBuf>,

    /// Minimum free disk space in bytes before `on-disk` eviction (`0` uses extension default).
    #[arg(long, default_value_t = 0)]
    pub cache_httpfs_min_free_disk_bytes: u64,
}

impl CacheHttpfsArgs {
    /// Convert into an optional validated [`CachePolicy`].
    pub fn into_cache_policy(self) -> Result<Option<CachePolicy>> {
        let Some(cache_type) = self.cache_httpfs_type else {
            return Ok(None);
        };
        let policy = match cache_type {
            CacheHttpfsType::InMemory => CachePolicy::InMemory {
                block_size: self.cache_httpfs_block_size,
                max_blocks: self.cache_httpfs_max_in_mem_blocks,
            },
            CacheHttpfsType::OnDisk => CachePolicy::OnDisk {
                directory: self.cache_httpfs_directory,
                block_size: self.cache_httpfs_block_size,
                max_in_memory_blocks: self.cache_httpfs_max_in_mem_blocks,
                min_free_disk_bytes: self.cache_httpfs_min_free_disk_bytes,
            },
        };
        policy.validate()?;
        Ok(Some(policy))
    }
}

/// Logging and admin observability settings.
#[derive(Args, Debug, Clone)]
#[command(next_help_heading = "Observability")]
pub struct ObservabilityArgs {
    /// Logging verbosity level.
    #[arg(long, value_enum, default_value_t = LogLevel::Info)]
    pub log_level: LogLevel,

    /// Optional admin HTTP listen address serving `/healthz` and `/metrics` (e.g. "0.0.0.0:9495").
    #[arg(long)]
    pub admin_listen_addr: Option<SocketAddr>,
}

#[derive(ValueEnum, Debug, Clone, Copy, PartialEq, Eq)]
pub enum LogLevel {
    Trace,
    Debug,
    Info,
    Warn,
    Error,
}

impl From<LogLevel> for Level {
    fn from(value: LogLevel) -> Self {
        match value {
            LogLevel::Trace => Self::TRACE,
            LogLevel::Debug => Self::DEBUG,
            LogLevel::Info => Self::INFO,
            LogLevel::Warn => Self::WARN,
            LogLevel::Error => Self::ERROR,
        }
    }
}

#[derive(ValueEnum, Debug, Clone, Copy, PartialEq, Eq)]
pub enum BackendKind {
    S3,
    Local,
    Memory,
}

#[derive(ValueEnum, Debug, Clone, Copy, PartialEq, Eq)]
pub enum S3AuthMode {
    Static,
    CredentialChain,
    Anonymous,
}

#[derive(ValueEnum, Debug, Clone, Copy, PartialEq, Eq)]
pub enum UrlStyleArg {
    Path,
    Vhost,
}

impl From<UrlStyleArg> for S3UrlStyle {
    fn from(value: UrlStyleArg) -> Self {
        match value {
            UrlStyleArg::Path => Self::Path,
            UrlStyleArg::Vhost => Self::Vhost,
        }
    }
}

#[derive(ValueEnum, Debug, Clone, Copy, PartialEq, Eq)]
pub enum CacheHttpfsType {
    InMemory,
    OnDisk,
}

use crate::metrics::MetricQuery;

/// Resolved, validated server configuration.
#[derive(Debug, Clone)]
pub struct ServerConfig {
    pub log_level: Level,
    pub session: DuckdbSessionConfig,
    pub install_extensions: bool,
    pub admin_listen_addr: Option<SocketAddr>,
    pub checkpoint_interval: Option<Duration>,
    pub s3_secret: Option<S3SecretConfig>,
    pub cache_httpfs: Option<CachePolicy>,
    pub mount: ObjectStorageMount,
    pub quack: QuackServeConfig,
    /// Additional DuckDB extensions to install/load on startup (after built-in server extensions).
    pub extra_extensions: Vec<ExtensionSpec>,
    /// SQL statements executed on startup after mounting the object-storage database and before
    /// starting `quack_serve`.
    pub init_sql: Vec<String>,
    /// Pluggable read-only SQL queries exposed under `custom.<name>` in `/metrics`.
    pub metric_queries: Vec<MetricQuery>,
}

impl ServerConfig {
    /// Resolve and validate [`ServerConfig`] from CLI arguments.
    pub fn from_cli(cli: CliArgs) -> Result<Self> {
        let install_extensions = cli.duckdb.install_extensions;
        let extra_extensions = cli
            .duckdb
            .extra_extensions
            .iter()
            .map(|raw| parse_extra_extension(raw))
            .collect::<Result<Vec<_>>>()?;
        let init_sql = resolve_init_sql(&cli.duckdb.init_sql_files, &cli.duckdb.init_sql)?;
        let session = cli.duckdb.into_session_config();
        let quack = cli.quack.into_quack_config()?;
        let cache_httpfs = cli.cache_httpfs.into_cache_policy()?;

        let objfs_cache = ObjfsCacheConfig {
            memory_cache_size: cli.object_storage.objfs_memory_cache_bytes,
            metadata_cache_size: cli.object_storage.objfs_metadata_cache_bytes,
            cache_shards: cli.object_storage.objfs_cache_shards,
            persistent_cache_path: cli.object_storage.objfs_persistent_cache_path,
            persistent_cache_size: cli.object_storage.objfs_persistent_cache_bytes,
            ..Default::default()
        };

        let (backend, s3_secret) = match cli.object_storage.objfs_backend {
            BackendKind::Local => (
                ObjectFsBackend::Local {
                    root: cli.object_storage.objfs_local_root,
                },
                None,
            ),
            BackendKind::Memory => (ObjectFsBackend::Memory, None),
            BackendKind::S3 => {
                let (backend, secret) = cli
                    .s3
                    .into_backend_and_secret(&cli.object_storage.objfs_db_name)?;
                (backend, Some(secret))
            }
        };

        let mount = ObjectStorageMount::new(cli.object_storage.objfs_db_name, backend)
            .with_attach_alias(cli.object_storage.objfs_db_alias)
            .with_cache(objfs_cache);
        mount.setup_sql(false)?;

        let checkpoint_interval = if cli.object_storage.objfs_checkpoint_interval_secs > 0 {
            Some(Duration::from_secs(
                cli.object_storage.objfs_checkpoint_interval_secs,
            ))
        } else {
            None
        };

        Ok(Self {
            log_level: cli.observability.log_level.into(),
            session,
            install_extensions,
            admin_listen_addr: cli.observability.admin_listen_addr,
            checkpoint_interval,
            s3_secret,
            cache_httpfs,
            mount,
            quack,
            extra_extensions,
            init_sql,
            metric_queries: Vec::new(),
        })
    }

    /// Register a named read-only SQL query exposed under `custom.<name>` in `/metrics`.
    pub fn with_metric_query(mut self, name: impl Into<String>, sql: impl Into<String>) -> Self {
        self.metric_queries.push(MetricQuery::new(name, sql));
        self
    }

    /// Append an extra DuckDB extension to install/load on server startup.
    pub fn with_extension(mut self, extension: ExtensionSpec) -> Self {
        self.extra_extensions.push(extension);
        self
    }

    /// Append multiple extra DuckDB extensions to install/load on server startup.
    pub fn with_extensions(mut self, extensions: impl IntoIterator<Item = ExtensionSpec>) -> Self {
        self.extra_extensions.extend(extensions);
        self
    }

    /// Append a SQL statement executed on startup after mounting the object-storage database
    /// and before starting `quack_serve`.
    pub fn with_init_sql(mut self, sql: impl Into<String>) -> Self {
        self.init_sql.push(sql.into());
        self
    }

    /// Append multiple startup SQL statements executed after mounting the object-storage database
    /// and before starting `quack_serve`.
    pub fn with_init_sql_statements(
        mut self,
        statements: impl IntoIterator<Item = impl Into<String>>,
    ) -> Self {
        self.init_sql.extend(statements.into_iter().map(Into::into));
        self
    }

    /// Resolve the single [`ExtensionInstallMode`] policy applied to all server extensions.
    pub fn extension_install_mode(&self) -> ExtensionInstallMode {
        if self.install_extensions {
            ExtensionInstallMode::ForceInstall
        } else {
            ExtensionInstallMode::LoadOnly
        }
    }

    /// Ordered list of extensions to load on server startup (built-ins followed by `extra_extensions`).
    ///
    /// All extensions share the single [`Self::extension_install_mode`] policy.
    pub fn extension_specs(&self) -> Vec<ExtensionSpec> {
        let mode = self.extension_install_mode();

        let mut specs = Vec::with_capacity(4 + self.extra_extensions.len());
        if self.s3_secret.is_some() || self.cache_httpfs.is_some() {
            specs.push(ExtensionSpec::community("cache_httpfs").install_mode(mode));
        }
        specs.push(ExtensionSpec::community("duck_schema").install_mode(mode));
        specs.push(ExtensionSpec::community("duckdb_object_storage").install_mode(mode));
        specs.push(ExtensionSpec::core("quack").install_mode(mode));
        specs.extend(
            self.extra_extensions
                .iter()
                .cloned()
                .map(|spec| spec.install_mode(mode)),
        );
        specs
    }
}

fn resolve_secret_value(
    name: &str,
    inline: Option<String>,
    file_path: Option<&Path>,
) -> Result<Option<String>> {
    if let Some(val) = inline {
        return Ok(Some(val));
    }
    if let Some(path) = file_path {
        let contents = fs::read_to_string(path)
            .with_context(|| format!("failed to read {name} file {}", path.display()))?;
        let trimmed = contents.trim().to_owned();
        if trimmed.is_empty() {
            bail!("{name} file {} is empty", path.display());
        }
        return Ok(Some(trimmed));
    }
    Ok(None)
}

/// Parse a `--extra-extension` CLI value into a validated [`ExtensionSpec`].
///
/// Supported formats:
/// - `<name>` or `core:<name>` -> core repository
/// - `community:<name>` -> community repository (`FROM community`)
/// - `<name>@<repository>` -> custom repository (`core` / `community` aliases also accepted)
///
/// The effective [`ExtensionInstallMode`] is applied uniformly by
/// [`ServerConfig::extension_specs`].
pub fn parse_extra_extension(raw: &str) -> Result<ExtensionSpec> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        bail!("--extra-extension value must not be empty");
    }

    let spec = if let Some((name, repo)) = trimmed.split_once('@') {
        match repo {
            "core" => ExtensionSpec::core(name),
            "community" => ExtensionSpec::community(name),
            _ => ExtensionSpec::from_repository(name, repo),
        }
    } else if let Some((source, name)) = trimmed.split_once(':') {
        match source {
            "core" => ExtensionSpec::core(name),
            "community" => ExtensionSpec::community(name),
            _ => bail!(
                "unknown extension source {source:?} in {raw:?}; expected \"core:<name>\", \"community:<name>\", \"<name>\", or \"<name>@<repository>\""
            ),
        }
    } else {
        ExtensionSpec::core(trimmed)
    };

    // Validate both the extension name and (if any) custom repository string.
    install_and_load_sql(&spec).with_context(|| format!("invalid --extra-extension {raw:?}"))?;

    Ok(spec)
}

fn resolve_init_sql(files: &[PathBuf], inline: &[String]) -> Result<Vec<String>> {
    let mut statements = Vec::with_capacity(files.len() + inline.len());
    for path in files {
        let contents = fs::read_to_string(path)
            .with_context(|| format!("failed to read --init-sql-file {}", path.display()))?;
        let trimmed = contents.trim();
        if !trimmed.is_empty() {
            statements.push(trimmed.to_owned());
        }
    }
    for sql in inline {
        let trimmed = sql.trim();
        if trimmed.is_empty() {
            bail!("--init-sql value must not be empty");
        }
        statements.push(trimmed.to_owned());
    }
    Ok(statements)
}

#[cfg(test)]
mod tests {
    use super::*;
    use duckdb_util::ExtensionSource;

    #[test]
    fn extra_extension_cli_and_single_install_mode() {
        let cli = CliArgs::try_parse_from([
            "duckdb-objserver",
            "--quack-token",
            "secret",
            "--install-extensions",
            "--extra-extension",
            "community:duckdb_query_flow",
            "--extra-extension",
            "httpfs",
            "--extra-extension",
            "my_ext@https://ext.example.com",
        ])
        .unwrap();

        let specs = ServerConfig::from_cli(cli).unwrap().extension_specs();
        assert!(specs
            .iter()
            .all(|s| s.install_mode == ExtensionInstallMode::ForceInstall));
        assert!(specs.iter().any(|s| {
            s.name == "duckdb_query_flow" && s.source == ExtensionSource::Community
        }));
        assert!(specs
            .iter()
            .any(|s| s.name == "httpfs" && s.source == ExtensionSource::Core));
        assert!(specs.iter().any(|s| {
            s.name == "my_ext"
                && s.source == ExtensionSource::Repository("https://ext.example.com".to_owned())
        }));

        assert!(parse_extra_extension("unknown:ext").is_err());
        assert!(parse_extra_extension("bad;sql").is_err());
    }

    #[test]
    fn init_sql_cli_inline_and_file() {
        let dir = tempfile::tempdir().unwrap();
        let sql_file = dir.path().join("init.sql");
        let empty_file = dir.path().join("empty.sql");
        fs::write(&sql_file, "  CALL enable_logging('Quack');\n").unwrap();
        fs::write(&empty_file, "   \n\t  ").unwrap();

        let cli = CliArgs::try_parse_from([
            "duckdb-objserver",
            "--quack-token",
            "secret",
            "--init-sql",
            "SET query_flow_mode = 'off';",
            "--init-sql-file",
            sql_file.to_str().unwrap(),
            "--init-sql-file",
            empty_file.to_str().unwrap(),
            "--init-sql",
            "  PRAGMA threads=4;  ",
        ])
        .unwrap();

        let cfg = ServerConfig::from_cli(cli).unwrap();
        assert_eq!(
            cfg.init_sql,
            vec![
                "CALL enable_logging('Quack');",
                "SET query_flow_mode = 'off';",
                "PRAGMA threads=4;",
            ]
        );

        let missing = CliArgs::try_parse_from([
            "duckdb-objserver",
            "--quack-token",
            "secret",
            "--init-sql-file",
            dir.path().join("missing.sql").to_str().unwrap(),
        ])
        .unwrap();
        assert!(ServerConfig::from_cli(missing).is_err());

        let blank = CliArgs::try_parse_from([
            "duckdb-objserver",
            "--quack-token",
            "secret",
            "--init-sql",
            "   ",
        ])
        .unwrap();
        assert!(ServerConfig::from_cli(blank).is_err());
    }
}
