use std::fmt;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;

use anyhow::{bail, Context, Result};
use duckdb_cli_wrapper::Error as CliError;
use duckdb_util::{install_and_load_sql, quote_ident, validate_non_empty, ExtensionSpec};
use serde::de::DeserializeOwned;
use tokio::sync::Semaphore;

use crate::client::QuackClient;
use crate::config::ClientConfig;
use crate::params::SqlParam;
use crate::schema::{
    AppliedMigration, SchemaEvolveRequest, SchemaMigration, SchemaRollbackRequest, SchemaTarget,
};

/// Callback invoked once per newly established (or reconnected) [`QuackClient`] session in an
/// [`AsyncQuackClient`] pool.
pub type OnConnectHook = Arc<dyn Fn(&mut QuackClient) -> Result<()> + Send + Sync>;

/// Controls when [`AsyncQuackClient`] establishes initial connections to `duckdb-objserver`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ConnectionMode {
    /// Establish one session during `connect_with_pool` so connectivity, auth, and
    /// DuckDB version compatibility fail fast (default).
    #[default]
    Eager,
    /// Defer establishing sessions until the first query or operation is executed.
    Lazy,
}

/// Pool configuration for [`AsyncQuackClient`].
#[derive(Clone)]
pub struct QuackPoolConfig {
    /// Maximum number of concurrent `QuackClient` sessions maintained by the pool (default: `4`).
    pub max_size: usize,
    /// Optional timeout while waiting for a free session slot in the pool (default: `None`).
    pub acquire_timeout: Option<Duration>,
    /// Controls whether initial session creation happens eagerly on connect or lazily on first use
    /// (default: [`ConnectionMode::Eager`]).
    pub connection_mode: ConnectionMode,
    /// Optional default catalog to select via `USE <catalog>;` on each newly established session
    /// (default: `None`).
    pub default_catalog: Option<String>,
    /// DuckDB extensions to install/load (in order) on each newly established session
    /// (default: empty).
    pub extensions: Vec<ExtensionSpec>,
    /// Optional custom hook invoked once per newly established (or reconnected) [`QuackClient`]
    /// session, after `default_catalog` and `extensions` have been applied (default: `None`).
    pub on_connect: Option<OnConnectHook>,
}

impl fmt::Debug for QuackPoolConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("QuackPoolConfig")
            .field("max_size", &self.max_size)
            .field("acquire_timeout", &self.acquire_timeout)
            .field("connection_mode", &self.connection_mode)
            .field("default_catalog", &self.default_catalog)
            .field("extensions", &self.extensions)
            .field(
                "on_connect",
                &self.on_connect.as_ref().map(|_| "<on_connect hook>"),
            )
            .finish()
    }
}

impl Default for QuackPoolConfig {
    fn default() -> Self {
        Self {
            max_size: 4,
            acquire_timeout: None,
            connection_mode: ConnectionMode::Eager,
            default_catalog: None,
            extensions: Vec::new(),
            on_connect: None,
        }
    }
}

impl QuackPoolConfig {
    pub fn with_max_size(mut self, max_size: usize) -> Self {
        self.max_size = max_size;
        self
    }

    pub fn with_acquire_timeout(mut self, timeout: Duration) -> Self {
        self.acquire_timeout = Some(timeout);
        self
    }

    pub fn with_connection_mode(mut self, mode: ConnectionMode) -> Self {
        self.connection_mode = mode;
        self
    }

    /// Select `catalog` via `USE <catalog>;` whenever the pool opens a new session.
    pub fn with_default_catalog(mut self, catalog: impl Into<String>) -> Self {
        self.default_catalog = Some(catalog.into());
        self
    }

    /// Append a DuckDB extension to install/load whenever the pool opens a new session.
    pub fn with_extension(mut self, extension: ExtensionSpec) -> Self {
        self.extensions.push(extension);
        self
    }

    /// Replace the list of DuckDB extensions installed/loaded whenever the pool opens a new session.
    pub fn with_extensions(mut self, extensions: impl IntoIterator<Item = ExtensionSpec>) -> Self {
        self.extensions = extensions.into_iter().collect();
        self
    }

    /// Register a custom hook invoked once per newly established (or reconnected) [`QuackClient`]
    /// session, after `default_catalog` and `extensions` have been applied.
    pub fn with_on_connect<F>(mut self, hook: F) -> Self
    where
        F: Fn(&mut QuackClient) -> Result<()> + Send + Sync + 'static,
    {
        self.on_connect = Some(Arc::new(hook));
        self
    }

    pub(crate) fn validate(&self) -> Result<()> {
        if self.max_size == 0 {
            bail!("QuackPoolConfig::max_size must be >= 1");
        }
        if let Some(catalog) = &self.default_catalog {
            validate_non_empty(catalog, "default_catalog")?;
        }
        for ext in &self.extensions {
            install_and_load_sql(ext)?;
        }
        Ok(())
    }
}

struct PoolInner {
    client_config: ClientConfig,
    pool_config: QuackPoolConfig,
    permits: Arc<Semaphore>,
    idle: StdMutex<Vec<QuackClient>>,
    closed: AtomicBool,
}

/// Tokio-friendly pooled client for `duckdb-objserver`.
///
/// Wraps a bounded pool of synchronous [`QuackClient`] subprocess sessions, dispatching
/// blocking CLI I/O onto Tokio's blocking thread pool so concurrent async tasks do not
/// serialize on a single mutex or starve the async runtime.
///
/// Dead local `duckdb` subprocess sessions and stale remote `quack` sessions (for example,
/// after a `duckdb-objserver` restart returning `Invalid connection id`) are automatically
/// evicted from the pool. Built-in query/execute methods transparently reconnect once when a
/// reused idle session fails with a fatal session/transport error, and [`Self::with_client`] /
/// [`Self::with_transaction`] validate reused idle sessions before invoking the caller's closure.
#[derive(Clone)]
pub struct AsyncQuackClient {
    inner: Arc<PoolInner>,
}

impl AsyncQuackClient {
    /// Create a pooled async client with default [`QuackPoolConfig`] (`max_size = 4`,
    /// eager initial connectivity check).
    pub async fn connect(config: ClientConfig) -> Result<Self> {
        Self::connect_with_pool(config, QuackPoolConfig::default()).await
    }

    /// Create a pooled async client with explicit [`QuackPoolConfig`].
    pub async fn connect_with_pool(
        config: ClientConfig,
        pool_config: QuackPoolConfig,
    ) -> Result<Self> {
        pool_config.validate()?;

        let mut initial_idle = Vec::with_capacity(pool_config.max_size);
        if pool_config.connection_mode == ConnectionMode::Eager {
            let connect_cfg = config.clone();
            let init_pool_cfg = pool_config.clone();
            let client = tokio::task::spawn_blocking(move || {
                connect_and_initialize(&connect_cfg, &init_pool_cfg)
            })
            .await
            .context("quack connect task panicked")??;
            initial_idle.push(client);
        }

        let permits = Arc::new(Semaphore::new(pool_config.max_size));
        Ok(Self {
            inner: Arc::new(PoolInner {
                client_config: config,
                pool_config,
                permits,
                idle: StdMutex::new(initial_idle),
                closed: AtomicBool::new(false),
            }),
        })
    }

    /// Return the pool configuration.
    pub fn pool_config(&self) -> &QuackPoolConfig {
        &self.inner.pool_config
    }

    /// Return the number of warm idle sessions currently sitting in the pool.
    pub fn idle_count(&self) -> usize {
        self.inner.idle.lock().map(|guard| guard.len()).unwrap_or(0)
    }

    async fn acquire_permit(&self) -> Result<tokio::sync::OwnedSemaphorePermit> {
        if self.inner.closed.load(Ordering::Acquire) {
            bail!("AsyncQuackClient pool is closed");
        }

        match self.inner.pool_config.acquire_timeout {
            Some(timeout) => tokio::time::timeout(
                timeout,
                Arc::clone(&self.inner.permits).acquire_owned(),
            )
            .await
            .with_context(|| {
                format!(
                    "timed out after {timeout:?} waiting for an available QuackClient session (max_size={})",
                    self.inner.pool_config.max_size
                )
            })?
            .context("AsyncQuackClient pool is closed"),
            None => Arc::clone(&self.inner.permits)
                .acquire_owned()
                .await
                .context("AsyncQuackClient pool is closed"),
        }
    }

    /// Check out a [`QuackClient`] from the pool and run a blocking operation on Tokio's
    /// blocking thread pool.
    ///
    /// When reusing an idle session, a lightweight `ping` verifies the remote `quack`
    /// session is still valid before invoking `op`, transparently reconnecting if the
    /// remote server restarted.
    pub async fn with_client<T, F>(&self, op: F) -> Result<T>
    where
        T: Send + 'static,
        F: FnOnce(&mut QuackClient) -> Result<T> + Send + 'static,
    {
        let permit = self.acquire_permit().await?;
        let inner = Arc::clone(&self.inner);
        tokio::task::spawn_blocking(move || {
            let _permit = permit;

            if inner.closed.load(Ordering::Acquire) {
                bail!("AsyncQuackClient pool is closed");
            }

            let (mut client, from_idle) = take_healthy_or_connect(&inner)?;
            if from_idle {
                if let Err(err) = client.ping() {
                    if is_session_fatal_error(&err) {
                        tracing::debug!(
                            "reconnecting stale pooled QuackClient session before with_client: {err:#}"
                        );
                        let _ = client.close();
                        drain_idle(&inner);
                        client =
                            connect_and_initialize(&inner.client_config, &inner.pool_config)?;
                    } else {
                        return_or_evict(&inner, client, false);
                        return Err(err);
                    }
                }
            }

            let result = op(&mut client);
            let keep_alive = match &result {
                Ok(_) => client.is_alive(),
                Err(err) => client.is_alive() && !is_session_fatal_error(err),
            };
            return_or_evict(&inner, client, keep_alive);
            result
        })
        .await
        .context("quack worker task panicked")?
    }

    /// Internal helper for repeatable single-shot client operations that can safely retry
    /// once on a fresh connection if a reused idle session fails with a fatal session/transport
    /// error (e.g. `Invalid connection id` after `duckdb-objserver` restarts).
    async fn with_client_retry<T, F>(&self, mut op: F) -> Result<T>
    where
        T: Send + 'static,
        F: FnMut(&mut QuackClient) -> Result<T> + Send + 'static,
    {
        let permit = self.acquire_permit().await?;
        let inner = Arc::clone(&self.inner);
        tokio::task::spawn_blocking(move || {
            let _permit = permit;

            if inner.closed.load(Ordering::Acquire) {
                bail!("AsyncQuackClient pool is closed");
            }

            let (mut client, from_idle) = take_healthy_or_connect(&inner)?;
            let mut result = op(&mut client);

            if from_idle {
                if let Err(ref err) = result {
                    if is_session_fatal_error(err) {
                        tracing::debug!(
                            "reconnecting stale pooled QuackClient session after fatal error: {err:#}"
                        );
                        let _ = client.close();
                        drain_idle(&inner);
                        client =
                            connect_and_initialize(&inner.client_config, &inner.pool_config)?;
                        result = op(&mut client);
                    }
                }
            }

            let keep_alive = match &result {
                Ok(_) => client.is_alive(),
                Err(err) => client.is_alive() && !is_session_fatal_error(err),
            };
            return_or_evict(&inner, client, keep_alive);
            result
        })
        .await
        .context("quack worker task panicked")?
    }

    /// Execute one or more SQL statements and discard any returned rows.
    pub async fn execute(&self, sql: impl Into<String>) -> Result<()> {
        let sql = sql.into();
        self.with_client_retry(move |client| client.execute(&sql))
            .await
    }

    /// Render `$1`, `$2`, ... placeholders with `params` and execute the SQL statement(s).
    pub async fn execute_params(
        &self,
        sql: impl Into<String>,
        params: Vec<SqlParam>,
    ) -> Result<()> {
        let sql = sql.into();
        self.with_client_retry(move |client| client.execute_params(&sql, &params))
            .await
    }

    /// Execute a SQL query and parse the returned JSON rows.
    pub async fn query_json(&self, sql: impl Into<String>) -> Result<Vec<serde_json::Value>> {
        let sql = sql.into();
        self.with_client_retry(move |client| client.query_json(&sql))
            .await
    }

    /// Render `$1`, `$2`, ... placeholders with `params` and return the parsed JSON rows.
    pub async fn query_json_params(
        &self,
        sql: impl Into<String>,
        params: Vec<SqlParam>,
    ) -> Result<Vec<serde_json::Value>> {
        let sql = sql.into();
        self.with_client_retry(move |client| client.query_json_params(&sql, &params))
            .await
    }

    /// Execute a SQL query and deserialize each returned row into `T`.
    pub async fn query_as<T>(&self, sql: impl Into<String>) -> Result<Vec<T>>
    where
        T: DeserializeOwned + Send + 'static,
    {
        let sql = sql.into();
        self.with_client_retry(move |client| client.query_as::<T>(&sql))
            .await
    }

    /// Render `$1`, `$2`, ... placeholders with `params` and deserialize each returned row into `T`.
    pub async fn query_as_params<T>(
        &self,
        sql: impl Into<String>,
        params: Vec<SqlParam>,
    ) -> Result<Vec<T>>
    where
        T: DeserializeOwned + Send + 'static,
    {
        let sql = sql.into();
        self.with_client_retry(move |client| client.query_as_params::<T>(&sql, &params))
            .await
    }

    /// Execute a SQL query expected to return at most one row, deserialized into `T`.
    pub async fn query_optional<T>(&self, sql: impl Into<String>) -> Result<Option<T>>
    where
        T: DeserializeOwned + Send + 'static,
    {
        let sql = sql.into();
        self.with_client_retry(move |client| client.query_optional::<T>(&sql))
            .await
    }

    /// Bind `$1`, `$2`, ... placeholders via DuckDB `PREPARE`/`EXECUTE` and return at most
    /// one row deserialized into `T`.
    pub async fn query_optional_params<T>(
        &self,
        sql: impl Into<String>,
        params: Vec<SqlParam>,
    ) -> Result<Option<T>>
    where
        T: DeserializeOwned + Send + 'static,
    {
        let sql = sql.into();
        self.with_client_retry(move |client| client.query_optional_params::<T>(&sql, &params))
            .await
    }

    /// Execute a SQL query and return the raw JSON stdout payload.
    pub async fn query_raw(&self, sql: impl Into<String>) -> Result<String> {
        let sql = sql.into();
        self.with_client_retry(move |client| client.query_raw(&sql))
            .await
    }

    /// Run a lightweight connectivity check (`SELECT 1 AS ok`).
    pub async fn ping(&self) -> Result<()> {
        self.with_client_retry(QuackClient::ping).await
    }

    /// Check out a single pinned session from the pool and run `op` inside a DuckDB
    /// transaction (`BEGIN TRANSACTION` ... `COMMIT`, rolling back automatically on error).
    pub async fn with_transaction<T, F>(&self, op: F) -> Result<T>
    where
        T: Send + 'static,
        F: FnOnce(&mut QuackClient) -> Result<T> + Send + 'static,
    {
        self.with_client(move |client| client.with_transaction(op))
            .await
    }

    /// Query the current `APPLIED` schema version for `target` via `duck_schema_version`,
    /// returning `0` if no migrations have been applied.
    pub async fn schema_version(&self, target: SchemaTarget) -> Result<i64> {
        self.with_client_retry(move |client| client.schema_version(&target))
            .await
    }

    /// List all `APPLIED` migrations recorded in `<catalog>._duck_schema.table_versions`
    /// for `target`, ordered by ascending version.
    pub async fn list_applied_migrations(
        &self,
        target: SchemaTarget,
    ) -> Result<Vec<AppliedMigration>> {
        self.with_client_retry(move |client| client.list_applied_migrations(&target))
            .await
    }

    /// Apply all pending migrations to `target` via `duck_schema_evolve`, verifying that
    /// already-applied migrations match the caller's definitions.
    pub async fn apply_migrations(
        &self,
        target: SchemaTarget,
        migrations: &'static [SchemaMigration],
    ) -> Result<usize> {
        self.with_client(move |client| client.apply_migrations(&target, migrations))
            .await
    }

    /// Apply a versioned schema evolution using the `duck_schema` extension.
    pub async fn schema_evolve(&self, req: SchemaEvolveRequest) -> Result<Vec<serde_json::Value>> {
        self.with_client_retry(move |client| client.schema_evolve(&req))
            .await
    }

    /// Roll back one or more schema versions using the `duck_schema` extension.
    pub async fn schema_rollback(
        &self,
        req: SchemaRollbackRequest,
    ) -> Result<Vec<serde_json::Value>> {
        self.with_client_retry(move |client| client.schema_rollback(&req))
            .await
    }

    /// Close the pool, reject new checkouts, and gracefully shut down all idle sessions.
    pub async fn close(&self) -> Result<()> {
        self.inner.closed.store(true, Ordering::Release);
        self.inner.permits.close();

        let drained = {
            let mut guard = self
                .inner
                .idle
                .lock()
                .map_err(|_| anyhow::anyhow!("AsyncQuackClient idle mutex poisoned"))?;
            std::mem::take(&mut *guard)
        };

        tokio::task::spawn_blocking(move || {
            let mut first_err = None;
            for client in drained {
                if let Err(err) = client.close() {
                    if first_err.is_none() {
                        first_err = Some(err);
                    }
                }
            }
            if let Some(err) = first_err {
                return Err(err);
            }
            Ok(())
        })
        .await
        .context("quack close task panicked")?
    }
}

fn connect_and_initialize(
    client_config: &ClientConfig,
    pool_config: &QuackPoolConfig,
) -> Result<QuackClient> {
    let mut client = QuackClient::connect(client_config)?;
    if let Err(err) = initialize_session(&mut client, pool_config) {
        let _ = client.close();
        return Err(err);
    }
    Ok(client)
}

fn initialize_session(client: &mut QuackClient, pool_config: &QuackPoolConfig) -> Result<()> {
    if let Some(catalog) = &pool_config.default_catalog {
        validate_non_empty(catalog, "default_catalog")?;
        client
            .execute(&format!("USE {};", quote_ident(catalog)))
            .with_context(|| format!("failed to select default catalog `{catalog}`"))?;
    }

    for ext in &pool_config.extensions {
        let sql = install_and_load_sql(ext)?;
        client
            .execute(&sql)
            .with_context(|| format!("failed to install/load DuckDB extension `{}`", ext.name))?;
    }

    if let Some(hook) = &pool_config.on_connect {
        hook(client).context("QuackPoolConfig::on_connect hook failed")?;
    }

    Ok(())
}

fn take_healthy_or_connect(inner: &PoolInner) -> Result<(QuackClient, bool)> {
    loop {
        let maybe_client = inner
            .idle
            .lock()
            .map_err(|_| anyhow::anyhow!("AsyncQuackClient idle mutex poisoned"))?
            .pop();

        match maybe_client {
            Some(mut client) => {
                if client.is_alive() {
                    return Ok((client, true));
                }
                tracing::debug!("dropping exited idle QuackClient session before reuse");
                drop(client);
            }
            None => {
                return Ok((
                    connect_and_initialize(&inner.client_config, &inner.pool_config)?,
                    false,
                ));
            }
        }
    }
}

fn return_or_evict(inner: &PoolInner, client: QuackClient, keep_alive: bool) {
    if keep_alive && !inner.closed.load(Ordering::Acquire) {
        if let Ok(mut guard) = inner.idle.lock() {
            guard.push(client);
        }
    } else {
        tracing::debug!("evicting unhealthy or closed QuackClient session from pool");
        let _ = client.close();
    }
}

fn drain_idle(inner: &PoolInner) {
    let drained = match inner.idle.lock() {
        Ok(mut guard) => std::mem::take(&mut *guard),
        Err(_) => return,
    };
    for client in drained {
        let _ = client.close();
    }
}

fn is_session_fatal_error(err: &anyhow::Error) -> bool {
    for cause in err.chain() {
        if let Some(cli_err) = cause.downcast_ref::<CliError>() {
            match cli_err {
                CliError::ProcessExited { .. } | CliError::Closed(_) | CliError::Io(_) => {
                    return true;
                }
                CliError::Sql(inner) => {
                    return is_remote_session_error_message(&inner.message);
                }
                _ => {}
            }
        }
    }
    false
}

fn is_remote_session_error_message(message: &str) -> bool {
    let lower = message.to_ascii_lowercase();
    [
        "invalid connection id",
        "connection refused",
        "connection reset",
        "connection closed",
        "broken pipe",
        "unexpected eof",
        "not connected",
        "server closed",
        "transport error",
        "failed to connect",
    ]
    .iter()
    .any(|needle| lower.contains(needle))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pool_config_rejects_zero_max_size() {
        let cfg = QuackPoolConfig::default().with_max_size(0);
        assert!(cfg.validate().is_err());
    }

    #[test]
    fn pool_config_builders() {
        let cfg = QuackPoolConfig::default()
            .with_max_size(8)
            .with_acquire_timeout(Duration::from_secs(5))
            .with_connection_mode(ConnectionMode::Lazy)
            .with_default_catalog("objdb")
            .with_extension(ExtensionSpec::community("duck_schema"))
            .with_on_connect(|_| Ok(()));
        assert_eq!(cfg.max_size, 8);
        assert_eq!(cfg.acquire_timeout, Some(Duration::from_secs(5)));
        assert_eq!(cfg.connection_mode, ConnectionMode::Lazy);
        assert_eq!(cfg.default_catalog.as_deref(), Some("objdb"));
        assert_eq!(cfg.extensions.len(), 1);
        assert!(cfg.on_connect.is_some());
        assert!(cfg.validate().is_ok());
        assert!(format!("{cfg:?}").contains("<on_connect hook>"));
    }

    #[test]
    fn pool_config_rejects_empty_default_catalog() {
        let cfg = QuackPoolConfig::default().with_default_catalog("   ");
        assert!(cfg.validate().is_err());
    }

    #[test]
    fn pool_config_rejects_invalid_extension_name() {
        let cfg = QuackPoolConfig::default().with_extension(ExtensionSpec::core(""));
        assert!(cfg.validate().is_err());
    }

    #[test]
    fn classifies_remote_quack_session_errors_as_fatal() {
        let stale = anyhow::Error::new(CliError::sql("Invalid Input Error: Invalid connection id"));
        assert!(is_session_fatal_error(&stale));

        let reset = anyhow::Error::new(CliError::sql("IO Error: Connection reset by peer"));
        assert!(is_session_fatal_error(&reset));

        let normal_sql = anyhow::Error::new(CliError::sql(
            "Constraint Error: Duplicate key \"k\" violates primary key constraint",
        ));
        assert!(!is_session_fatal_error(&normal_sql));
    }
}
