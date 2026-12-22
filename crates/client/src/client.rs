use std::collections::BTreeMap;

use anyhow::{Context, Result};
use duckdb_cli_wrapper::{
    ensure_version_compatible, query_duckdb_version, DuckdbSession, DuckdbVersion,
};
use duckdb_util::QuackAttachConfig;
use serde::de::DeserializeOwned;

use crate::config::ClientConfig;
use crate::params::{build_prepared_statements, SqlParam};
use crate::schema::{
    validate_migrations, verify_applied_match, AppliedMigration, SchemaEvolveRequest,
    SchemaMigration, SchemaRollbackRequest, SchemaTarget,
};

/// A managed client connection to a `duckdb-objserver` instance over the `quack` protocol.
pub struct QuackClient {
    session: DuckdbSession,
    quack: QuackAttachConfig,
    client_version: DuckdbVersion,
    server_version: Option<DuckdbVersion>,
}

impl QuackClient {
    /// Spawn a local DuckDB CLI session, load `quack`, attach to the remote server,
    /// and verify DuckDB version compatibility when routed via `CONNECT`.
    pub fn connect(cfg: &ClientConfig) -> Result<Self> {
        let mut session =
            DuckdbSession::spawn(&cfg.session).context("failed to spawn duckdb client session")?;

        let client_version =
            query_duckdb_version(&mut session).context("failed to detect client duckdb version")?;

        let quack_ext = cfg.quack_extension_spec();
        session
            .load_extension(&quack_ext)
            .context("failed to load `quack` extension")?;

        session
            .attach_quack(&cfg.quack)
            .with_context(|| format!("failed to connect to {}", cfg.quack.endpoint_uri))?;

        let server_version = if cfg.quack.connect {
            let remote = query_duckdb_version(&mut session)
                .context("failed to detect server duckdb version")?;
            ensure_version_compatible(&client_version, &remote)?;
            Some(remote)
        } else {
            None
        };

        tracing::info!(
            endpoint = %cfg.quack.endpoint_uri,
            alias = %cfg.quack.alias,
            client_version = %client_version,
            server_version = ?server_version.as_ref().map(DuckdbVersion::as_str),
            "connected to duckdb-objserver"
        );

        Ok(Self {
            session,
            quack: cfg.quack.clone(),
            client_version,
            server_version,
        })
    }

    /// Return the local client DuckDB version.
    pub fn client_version(&self) -> &DuckdbVersion {
        &self.client_version
    }

    /// Return the remote server DuckDB version (populated when `connect = true`).
    pub fn server_version(&self) -> Option<&DuckdbVersion> {
        self.server_version.as_ref()
    }

    /// Execute one or more SQL statements and discard any returned rows.
    pub fn execute(&mut self, sql: &str) -> Result<()> {
        self.session.execute(sql).context("failed to execute SQL")
    }

    /// Bind `$1`, `$2`, ... placeholders via DuckDB `PREPARE`/`EXECUTE` and execute the statement.
    pub fn execute_params(&mut self, sql: &str, params: &[SqlParam]) -> Result<()> {
        let (prepare_sql, execute_sql, dealloc_sql) = build_prepared_statements(sql, params)?;
        self.execute(&prepare_sql)?;
        let res = self.execute(&execute_sql);
        let _ = self.session.execute(&dealloc_sql);
        res
    }

    /// Execute a SQL query and parse the returned JSON rows.
    pub fn query_json(&mut self, sql: &str) -> Result<Vec<serde_json::Value>> {
        self.session
            .query_json(sql)
            .context("failed to execute JSON query")
    }

    /// Bind `$1`, `$2`, ... placeholders via DuckDB `PREPARE`/`EXECUTE` and return parsed JSON rows.
    pub fn query_json_params(
        &mut self,
        sql: &str,
        params: &[SqlParam],
    ) -> Result<Vec<serde_json::Value>> {
        let (prepare_sql, execute_sql, dealloc_sql) = build_prepared_statements(sql, params)?;
        self.execute(&prepare_sql)?;
        let res = self.query_json(&execute_sql);
        let _ = self.session.execute(&dealloc_sql);
        res
    }

    /// Execute a SQL query and deserialize each returned row into `T`.
    pub fn query_as<T: DeserializeOwned>(&mut self, sql: &str) -> Result<Vec<T>> {
        let rows = self.query_json(sql)?;
        rows.into_iter()
            .enumerate()
            .map(|(idx, row)| {
                serde_json::from_value(row).with_context(|| {
                    format!(
                        "failed to deserialize row {idx} into {}",
                        std::any::type_name::<T>()
                    )
                })
            })
            .collect()
    }

    /// Bind `$1`, `$2`, ... placeholders via DuckDB `PREPARE`/`EXECUTE` and deserialize rows into `T`.
    pub fn query_as_params<T: DeserializeOwned>(
        &mut self,
        sql: &str,
        params: &[SqlParam],
    ) -> Result<Vec<T>> {
        let (prepare_sql, execute_sql, dealloc_sql) = build_prepared_statements(sql, params)?;
        self.execute(&prepare_sql)?;
        let res = self.query_as(&execute_sql);
        let _ = self.session.execute(&dealloc_sql);
        res
    }

    /// Execute a SQL query expected to return at most one row, deserialized into `T`.
    ///
    /// Returns `Ok(None)` for 0 rows, `Ok(Some(row))` for 1 row, and an error if more than
    /// 1 row is returned.
    pub fn query_optional<T: DeserializeOwned>(&mut self, sql: &str) -> Result<Option<T>> {
        single_optional(self.query_as(sql)?)
    }

    /// Bind `$1`, `$2`, ... placeholders via DuckDB `PREPARE`/`EXECUTE` and return at most
    /// one row deserialized into `T`.
    pub fn query_optional_params<T: DeserializeOwned>(
        &mut self,
        sql: &str,
        params: &[SqlParam],
    ) -> Result<Option<T>> {
        single_optional(self.query_as_params(sql, params)?)
    }

    /// Execute a SQL query and return the raw JSON stdout payload.
    pub fn query_raw(&mut self, sql: &str) -> Result<String> {
        self.session
            .query_raw(sql)
            .context("failed to execute raw query")
    }

    /// Run a lightweight connectivity check (`SELECT 1 AS ok`).
    pub fn ping(&mut self) -> Result<()> {
        self.execute("SELECT 1 AS ok")
    }

    /// Run a closure inside a DuckDB transaction (`BEGIN TRANSACTION` ... `COMMIT`),
    /// automatically issuing `ROLLBACK` if the closure returns `Err` or panics.
    pub fn with_transaction<T, F>(&mut self, op: F) -> Result<T>
    where
        F: FnOnce(&mut Self) -> Result<T>,
    {
        self.execute("BEGIN TRANSACTION;")
            .context("failed to begin transaction")?;
        match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| op(self))) {
            Ok(Ok(val)) => {
                if let Err(err) = self.execute("COMMIT;") {
                    let _ = self.session.execute("ROLLBACK;");
                    return Err(err).context("failed to commit transaction");
                }
                Ok(val)
            }
            Ok(Err(err)) => {
                let _ = self.session.execute("ROLLBACK;");
                Err(err)
            }
            Err(payload) => {
                let _ = self.session.execute("ROLLBACK;");
                std::panic::resume_unwind(payload);
            }
        }
    }

    /// Query the current `APPLIED` schema version for `target` via `duck_schema_version`,
    /// returning `0` if no migrations have been applied.
    pub fn schema_version(&mut self, target: &SchemaTarget) -> Result<i64> {
        #[derive(serde::Deserialize)]
        struct VersionRow {
            current_version: i64,
        }

        let sql = target.version_sql()?;
        let row: Option<VersionRow> = self
            .query_optional(&sql)
            .context("failed to execute duck_schema_version")?;
        Ok(row.map_or(0, |r| r.current_version))
    }

    /// List all `APPLIED` migrations recorded in `<catalog>._duck_schema.table_versions`
    /// for `target`, ordered by ascending version.
    ///
    /// Returns an empty `Vec` when no migrations have been applied yet.
    pub fn list_applied_migrations(
        &mut self,
        target: &SchemaTarget,
    ) -> Result<Vec<AppliedMigration>> {
        if self.schema_version(target)? == 0 {
            return Ok(Vec::new());
        }
        let sql = target.applied_migrations_sql()?;
        self.query_as(&sql)
            .context("failed to query _duck_schema.table_versions")
    }

    /// Apply all pending migrations to `target` via `duck_schema_evolve`, verifying that
    /// every already-applied migration matches the caller's definitions (name,
    /// `roll_forward_sql`, and `rollback_sql`).
    ///
    /// Returns the number of newly applied migrations.
    ///
    /// Safe for concurrent startup across multiple replicas: if a peer advances
    /// the target to the same version first, this method re-reads the applied
    /// record, verifies it matches, and continues cleanly.
    pub fn apply_migrations(
        &mut self,
        target: &SchemaTarget,
        migrations: &[SchemaMigration],
    ) -> Result<usize> {
        validate_migrations(migrations)?;

        let applied_list = self.list_applied_migrations(target)?;
        let applied: BTreeMap<i64, AppliedMigration> = applied_list
            .into_iter()
            .map(|entry| (entry.version, entry))
            .collect();

        if let (Some(&max_applied), Some(max_known)) =
            (applied.keys().next_back(), migrations.last())
        {
            if max_applied > max_known.version {
                tracing::warn!(
                    table = %target.target_table,
                    max_applied,
                    max_known = max_known.version,
                    "database schema version is newer than this binary; continuing"
                );
            }
        }

        let mut newly_applied = 0;

        for migration in migrations {
            if let Some(existing) = applied.get(&migration.version) {
                verify_applied_match(existing, migration)?;
                continue;
            }

            let req = target.evolve_request(migration);
            if let Err(err) = self.schema_evolve(&req) {
                if let Ok(refreshed) = self.list_applied_migrations(target) {
                    if let Some(peer) = refreshed.iter().find(|m| m.version == migration.version) {
                        verify_applied_match(peer, migration)?;
                        tracing::info!(
                            table = %target.target_table,
                            version = migration.version,
                            name = migration.name,
                            "schema migration already applied by concurrent peer"
                        );
                        continue;
                    }
                }
                return Err(err).with_context(|| {
                    format!(
                        "failed to apply migration {} ({}) to {}",
                        migration.version, migration.name, target.target_table
                    )
                });
            }
            newly_applied += 1;
        }

        Ok(newly_applied)
    }

    /// Apply a versioned schema evolution using the `duck_schema` extension.
    pub fn schema_evolve(&mut self, req: &SchemaEvolveRequest) -> Result<Vec<serde_json::Value>> {
        let sql = req.to_sql()?;
        self.query_json(&sql)
            .context("failed to execute duck_schema_evolve")
    }

    /// Roll back one or more schema versions using the `duck_schema` extension.
    pub fn schema_rollback(
        &mut self,
        req: &SchemaRollbackRequest,
    ) -> Result<Vec<serde_json::Value>> {
        let sql = req.to_sql()?;
        self.query_json(&sql)
            .context("failed to execute duck_schema_rollback")
    }

    /// Return the remote Quack attach configuration.
    pub fn quack_config(&self) -> &QuackAttachConfig {
        &self.quack
    }

    /// Return `true` if the underlying local `duckdb` CLI subprocess is still running.
    pub fn is_alive(&mut self) -> bool {
        self.session.is_alive()
    }

    /// Detach the remote catalog (best-effort) and shut down the underlying DuckDB session.
    pub fn close(mut self) -> Result<()> {
        if let Err(err) = self.session.detach_database(&self.quack.alias) {
            tracing::debug!(
                alias = %self.quack.alias,
                error = %err,
                "best-effort detach of remote quack catalog failed"
            );
        }
        self.session
            .shutdown()
            .context("failed to shut down duckdb client session")
    }
}

fn single_optional<T>(mut rows: Vec<T>) -> Result<Option<T>> {
    match rows.len() {
        0 => Ok(None),
        1 => Ok(rows.pop()),
        n => anyhow::bail!("expected at most 1 row, got {n}"),
    }
}
