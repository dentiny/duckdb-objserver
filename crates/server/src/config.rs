use std::fs;
use std::path::{Path, PathBuf};

use anyhow::{bail, Context, Result};
use clap::{Parser, ValueEnum};
use duckdb_cli_wrapper::DuckdbSessionConfig;
use duckdb_util::{
    ExtensionInstallMode, ExtensionSpec, ObjectFsBackend, ObjectStorageMount, ObjfsCacheConfig,
    QuackServeConfig, S3Credentials, S3SecretConfig, S3UrlStyle,
};
use serde::Deserialize;
use tracing::Level;

/// CLI arguments for `duckdb-objserver`.
///
/// All configuration is passed via CLI flags and/or a `--config` TOML file
/// (CLI flags take precedence over TOML values). Secret values can also be read
/// from mounted files via `--*-file` flags.
#[derive(Parser, Debug, Clone)]
#[command(name = "duckdb-objserver", version, about)]
pub struct CliArgs {
    /// Optional TOML configuration file path (CLI flags override file values).
    #[arg(long)]
    pub config: Option<PathBuf>,

    /// Logging verbosity level.
    #[arg(long, value_enum)]
    pub log_level: Option<LogLevel>,

    /// Path to the installed `duckdb` CLI binary.
    #[arg(long)]
    pub duckdb_bin: Option<PathBuf>,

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

    /// Run `INSTALL` before `LOAD` for extensions (default is `LOAD` only for pre-baked images).
    #[arg(long)]
    pub install_extensions: bool,

    /// Load `observefs` extension for filesystem I/O observability.
    #[arg(long)]
    pub enable_observefs: Option<bool>,

    /// Quack listen URI (e.g. "quack:0.0.0.0:9494").
    #[arg(long)]
    pub listen_uri: Option<String>,

    /// Allow `quack_serve` to bind to non-local hostnames (e.g. `0.0.0.0`).
    #[arg(long)]
    pub allow_other_hostname: Option<bool>,

    /// Disable TLS on `quack_serve` (default `true` for cluster-internal ClusterIP).
    #[arg(long)]
    pub disable_ssl: Option<bool>,

    /// Quack authentication token.
    #[arg(long)]
    pub quack_token: Option<String>,

    /// File containing the Quack authentication token (e.g. mounted K8s Secret).
    #[arg(long)]
    pub quack_token_file: Option<PathBuf>,

    /// `duckdb_object_storage` backend type.
    #[arg(long, value_enum)]
    pub backend: Option<BackendKind>,

    /// Logical database name under `duckdb_objfs://` (e.g. "main.db").
    #[arg(long)]
    pub db_name: Option<String>,

    /// Catalog alias for the attached object-storage database (e.g. "objdb").
    #[arg(long)]
    pub db_alias: Option<String>,

    /// Root directory when `--backend local`.
    #[arg(long)]
    pub local_root: Option<PathBuf>,

    /// S3 bucket name when `--backend s3`.
    #[arg(long)]
    pub s3_bucket: Option<String>,

    /// S3 key prefix when `--backend s3`.
    #[arg(long)]
    pub s3_root: Option<String>,

    /// S3 region when `--backend s3` (e.g. "us-east-1").
    #[arg(long)]
    pub s3_region: Option<String>,

    /// Optional S3-compatible endpoint URL (e.g. "http://minio:9000").
    #[arg(long)]
    pub s3_endpoint: Option<String>,

    /// Optional S3 URL addressing style.
    #[arg(long, value_enum)]
    pub s3_url_style: Option<UrlStyleArg>,

    /// S3 authentication mode.
    #[arg(long, value_enum)]
    pub s3_auth: Option<S3AuthMode>,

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
}

#[derive(ValueEnum, Deserialize, Debug, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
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

#[derive(ValueEnum, Deserialize, Debug, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum BackendKind {
    S3,
    Local,
    Memory,
}

#[derive(ValueEnum, Deserialize, Debug, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "kebab-case")]
pub enum S3AuthMode {
    Static,
    CredentialChain,
    Anonymous,
}

#[derive(ValueEnum, Deserialize, Debug, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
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

/// Optional TOML file schema mirroring [`CliArgs`].
#[derive(Deserialize, Debug, Default)]
#[serde(deny_unknown_fields)]
struct FileConfig {
    log_level: Option<LogLevel>,
    duckdb_bin: Option<PathBuf>,
    extension_dir: Option<PathBuf>,
    temp_dir: Option<PathBuf>,
    memory_limit: Option<String>,
    threads: Option<usize>,
    install_extensions: Option<bool>,
    enable_observefs: Option<bool>,
    listen_uri: Option<String>,
    allow_other_hostname: Option<bool>,
    disable_ssl: Option<bool>,
    quack_token: Option<String>,
    quack_token_file: Option<PathBuf>,
    backend: Option<BackendKind>,
    db_name: Option<String>,
    db_alias: Option<String>,
    local_root: Option<PathBuf>,
    s3_bucket: Option<String>,
    s3_root: Option<String>,
    s3_region: Option<String>,
    s3_endpoint: Option<String>,
    s3_url_style: Option<UrlStyleArg>,
    s3_auth: Option<S3AuthMode>,
    s3_access_key_id: Option<String>,
    s3_access_key_id_file: Option<PathBuf>,
    s3_secret_access_key: Option<String>,
    s3_secret_access_key_file: Option<PathBuf>,
    s3_session_token: Option<String>,
    s3_session_token_file: Option<PathBuf>,
    objfs_memory_cache_bytes: Option<u64>,
    objfs_metadata_cache_bytes: Option<u64>,
    objfs_cache_shards: Option<u64>,
    objfs_persistent_cache_path: Option<PathBuf>,
    objfs_persistent_cache_bytes: Option<u64>,
}

/// Resolved, validated server configuration.
#[derive(Debug, Clone)]
pub struct ServerConfig {
    pub log_level: Level,
    pub session: DuckdbSessionConfig,
    pub install_extensions: bool,
    pub enable_observefs: bool,
    pub s3_secret: Option<S3SecretConfig>,
    pub mount: ObjectStorageMount,
    pub quack: QuackServeConfig,
}

impl ServerConfig {
    /// Resolve and validate [`ServerConfig`] from CLI arguments and an optional `--config` TOML file.
    pub fn from_cli(cli: CliArgs) -> Result<Self> {
        let file = match &cli.config {
            Some(path) => {
                let raw = fs::read_to_string(path)
                    .with_context(|| format!("failed to read config file {}", path.display()))?;
                toml::from_str::<FileConfig>(&raw)
                    .with_context(|| format!("failed to parse TOML config {}", path.display()))?
            }
            None => FileConfig::default(),
        };

        let log_level = cli
            .log_level
            .or(file.log_level)
            .unwrap_or(LogLevel::Info)
            .into();

        let mut session = DuckdbSessionConfig::default();
        if let Some(bin) = cli.duckdb_bin.or(file.duckdb_bin) {
            session = session.duckdb_bin(bin);
        }
        if let Some(dir) = cli.extension_dir.or(file.extension_dir) {
            session = session.extension_directory(dir);
        }
        if let Some(dir) = cli.temp_dir.or(file.temp_dir) {
            session = session.temp_directory(dir);
        }
        if let Some(limit) = cli.memory_limit.or(file.memory_limit) {
            session = session.memory_limit(limit);
        }
        if let Some(threads) = cli.threads.or(file.threads) {
            session = session.threads(threads);
        }

        let install_extensions = cli.install_extensions || file.install_extensions.unwrap_or(false);
        let enable_observefs = cli
            .enable_observefs
            .or(file.enable_observefs)
            .unwrap_or(true);

        let quack_token = resolve_secret_value(
            "quack_token",
            cli.quack_token.or(file.quack_token),
            cli.quack_token_file.or(file.quack_token_file).as_deref(),
        )?
        .ok_or_else(|| {
            anyhow::anyhow!(
                "quack authentication token is required (--quack-token or --quack-token-file)"
            )
        })?;

        let listen_uri = cli
            .listen_uri
            .or(file.listen_uri)
            .unwrap_or_else(|| "quack:0.0.0.0:9494".to_owned());
        let allow_other_hostname = cli
            .allow_other_hostname
            .or(file.allow_other_hostname)
            .unwrap_or(true);
        let disable_ssl = cli.disable_ssl.or(file.disable_ssl).unwrap_or(true);

        let quack = QuackServeConfig::new(listen_uri, quack_token)
            .allow_other_hostname(allow_other_hostname)
            .disable_ssl(disable_ssl);
        quack.validate()?;

        let backend_kind = cli.backend.or(file.backend).unwrap_or(BackendKind::Local);
        let db_name = cli
            .db_name
            .or(file.db_name)
            .unwrap_or_else(|| "main.db".to_owned());
        let db_alias = cli
            .db_alias
            .or(file.db_alias)
            .unwrap_or_else(|| "objdb".to_owned());

        let cache = ObjfsCacheConfig {
            memory_cache_size: cli
                .objfs_memory_cache_bytes
                .or(file.objfs_memory_cache_bytes),
            metadata_cache_size: cli
                .objfs_metadata_cache_bytes
                .or(file.objfs_metadata_cache_bytes),
            cache_shards: cli.objfs_cache_shards.or(file.objfs_cache_shards),
            persistent_cache_path: cli
                .objfs_persistent_cache_path
                .or(file.objfs_persistent_cache_path),
            persistent_cache_size: cli
                .objfs_persistent_cache_bytes
                .or(file.objfs_persistent_cache_bytes),
            ..Default::default()
        };

        let (backend, s3_secret) = match backend_kind {
            BackendKind::Local => {
                let root = cli
                    .local_root
                    .or(file.local_root)
                    .unwrap_or_else(|| PathBuf::from(".duckdb_objfs"));
                (ObjectFsBackend::Local { root }, None)
            }
            BackendKind::Memory => (ObjectFsBackend::Memory, None),
            BackendKind::S3 => {
                let bucket = cli
                    .s3_bucket
                    .or(file.s3_bucket)
                    .ok_or_else(|| anyhow::anyhow!("--s3-bucket is required when --backend s3"))?;
                let root = cli
                    .s3_root
                    .or(file.s3_root)
                    .unwrap_or_else(|| "duckdb_objfs".to_owned());
                let region = cli
                    .s3_region
                    .or(file.s3_region)
                    .ok_or_else(|| anyhow::anyhow!("--s3-region is required when --backend s3"))?;

                let auth_mode = cli
                    .s3_auth
                    .or(file.s3_auth)
                    .unwrap_or(S3AuthMode::CredentialChain);
                let credentials = match auth_mode {
                    S3AuthMode::CredentialChain => S3Credentials::CredentialChain { chain: None },
                    S3AuthMode::Anonymous => S3Credentials::Anonymous,
                    S3AuthMode::Static => {
                        let access_key_id = resolve_secret_value(
                            "s3_access_key_id",
                            cli.s3_access_key_id.or(file.s3_access_key_id),
                            cli.s3_access_key_id_file
                                .or(file.s3_access_key_id_file)
                                .as_deref(),
                        )?
                        .ok_or_else(|| {
                            anyhow::anyhow!(
                                "--s3-access-key-id or --s3-access-key-id-file is required for --s3-auth static"
                            )
                        })?;
                        let secret_access_key = resolve_secret_value(
                            "s3_secret_access_key",
                            cli.s3_secret_access_key.or(file.s3_secret_access_key),
                            cli.s3_secret_access_key_file
                                .or(file.s3_secret_access_key_file)
                                .as_deref(),
                        )?
                        .ok_or_else(|| {
                            anyhow::anyhow!(
                                "--s3-secret-access-key or --s3-secret-access-key-file is required for --s3-auth static"
                            )
                        })?;
                        let session_token = resolve_secret_value(
                            "s3_session_token",
                            cli.s3_session_token.or(file.s3_session_token),
                            cli.s3_session_token_file
                                .or(file.s3_session_token_file)
                                .as_deref(),
                        )?;
                        S3Credentials::Static {
                            access_key_id,
                            secret_access_key,
                            session_token,
                        }
                    }
                };

                let backend = ObjectFsBackend::S3 { bucket, root };
                let temp_mount = ObjectStorageMount::new(&db_name, backend.clone());

                let mut secret = S3SecretConfig::new("duckdb_objfs_s3", region)
                    .temporary(false)
                    .with_credentials(credentials);
                if let Some(ep) = cli.s3_endpoint.or(file.s3_endpoint) {
                    secret = secret.with_endpoint(ep);
                }
                if let Some(style) = cli.s3_url_style.or(file.s3_url_style) {
                    secret = secret.with_url_style(style.into());
                }
                if let Some(scope) = temp_mount.s3_scope() {
                    secret = secret.with_scope(scope);
                }
                // Fail fast if S3 secret config is invalid.
                secret.to_sql()?;
                (backend, Some(secret))
            }
        };

        let mount = ObjectStorageMount::new(db_name, backend)
            .with_attach_alias(db_alias)
            .with_cache(cache);
        // Fail fast if mount config is invalid.
        mount.setup_sql(false)?;

        Ok(Self {
            log_level,
            session,
            install_extensions,
            enable_observefs,
            s3_secret,
            mount,
            quack,
        })
    }

    /// Ordered list of extensions to load on server startup.
    pub fn extension_specs(&self) -> Vec<ExtensionSpec> {
        let mode = if self.install_extensions {
            ExtensionInstallMode::Install
        } else {
            ExtensionInstallMode::LoadOnly
        };

        let mut specs = Vec::with_capacity(4);
        if self.s3_secret.is_some() {
            specs.push(ExtensionSpec::community("cache_httpfs").install_mode(mode));
        }
        specs.push(ExtensionSpec::community("duckdb_object_storage").install_mode(mode));
        if self.enable_observefs {
            specs.push(ExtensionSpec::community("observefs").install_mode(mode));
        }
        specs.push(ExtensionSpec::core("quack").install_mode(mode));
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
