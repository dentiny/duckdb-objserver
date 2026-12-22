use anyhow::{bail, Result};
use duckdb_util::{quote_ident, sql_literal, validate_no_control_chars, validate_non_empty};

/// Record of an applied migration persisted in `<catalog>._duck_schema.table_versions`.
#[derive(Debug, Clone, PartialEq, Eq, serde::Deserialize)]
pub struct AppliedMigration {
    pub version: i64,
    pub description: Option<String>,
    pub roll_forward_sql: String,
    pub rollback_sql: String,
    pub status: String,
}

/// Target table managed by the `duck_schema` extension.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SchemaTarget {
    pub target_table: String,
    pub catalog_name: Option<String>,
    pub schema_name: Option<String>,
}

impl SchemaTarget {
    /// Create a target referencing `target_table` in the default catalog and schema.
    pub fn new(target_table: impl Into<String>) -> Self {
        Self {
            target_table: target_table.into(),
            catalog_name: None,
            schema_name: None,
        }
    }

    /// Scope the target to a specific attached catalog (e.g. `"objdb"`).
    pub fn with_catalog(mut self, catalog_name: impl Into<String>) -> Self {
        self.catalog_name = Some(catalog_name.into());
        self
    }

    /// Scope the target to a specific schema (e.g. `"dataset_management"`).
    pub fn with_schema(mut self, schema_name: impl Into<String>) -> Self {
        self.schema_name = Some(schema_name.into());
        self
    }

    /// Render the `SELECT current_version FROM duck_schema_version(...);` query.
    pub fn version_sql(&self) -> Result<String> {
        validate_non_empty(&self.target_table, "target_table")?;
        validate_no_control_chars(&self.target_table, "target_table")?;

        let mut args = vec![sql_literal(&self.target_table)];
        push_optional_ident_arg(&mut args, "catalog_name", self.catalog_name.as_deref())?;
        push_optional_ident_arg(&mut args, "schema_name", self.schema_name.as_deref())?;

        Ok(format!(
            "SELECT current_version FROM duck_schema_version({});",
            args.join(", ")
        ))
    }

    /// Render the query listing `APPLIED` migrations for this target from
    /// `<catalog>._duck_schema.table_versions`, ordered by ascending version.
    pub fn applied_migrations_sql(&self) -> Result<String> {
        validate_non_empty(&self.target_table, "target_table")?;
        validate_no_control_chars(&self.target_table, "target_table")?;

        let versions_table = match self.catalog_name.as_deref() {
            Some(catalog) => {
                validate_non_empty(catalog, "catalog_name")?;
                validate_no_control_chars(catalog, "catalog_name")?;
                format!(
                    "{}.{}.{}",
                    quote_ident(catalog),
                    quote_ident("_duck_schema"),
                    quote_ident("table_versions")
                )
            }
            None => format!(
                "{}.{}",
                quote_ident("_duck_schema"),
                quote_ident("table_versions")
            ),
        };

        let target_schema = match self.schema_name.as_deref() {
            Some(schema) => {
                validate_non_empty(schema, "schema_name")?;
                validate_no_control_chars(schema, "schema_name")?;
                schema
            }
            None => "main",
        };

        Ok(format!(
            "SELECT version, description, roll_forward_sql, rollback_sql, status \
             FROM {versions_table} \
             WHERE target_schema = {} AND target_table = {} AND status = 'APPLIED' \
             ORDER BY version ASC;",
            sql_literal(target_schema),
            sql_literal(&self.target_table),
        ))
    }

    /// Build a [`SchemaEvolveRequest`] for applying `migration` to this target.
    pub fn evolve_request(&self, migration: &SchemaMigration) -> SchemaEvolveRequest {
        SchemaEvolveRequest {
            target_table: self.target_table.clone(),
            catalog_name: self.catalog_name.clone(),
            schema_name: self.schema_name.clone(),
            roll_forward_sql: migration.roll_forward_sql.to_owned(),
            rollback_sql: migration.rollback_sql.to_owned(),
            description: Some(migration.name.to_owned()),
        }
    }
}

/// One ordered SQL migration applied to a [`SchemaTarget`] via `duck_schema_evolve`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SchemaMigration {
    /// Contiguous 1-based version number (`1`, `2`, ...), matching `duck_schema`.
    pub version: i64,
    /// Human-readable migration name recorded as the `duck_schema` description.
    pub name: &'static str,
    /// Catalog-agnostic roll-forward DDL SQL.
    pub roll_forward_sql: &'static str,
    /// Catalog-agnostic rollback DDL SQL reversing `roll_forward_sql`.
    pub rollback_sql: &'static str,
}

pub(crate) fn validate_migrations(migrations: &[SchemaMigration]) -> Result<()> {
    for (idx, migration) in migrations.iter().enumerate() {
        let expected = i64::try_from(idx + 1)?;
        if migration.version != expected {
            bail!(
                "schema migrations must have contiguous 1-based versions (expected {expected}, got {})",
                migration.version
            );
        }
        validate_non_empty(migration.name, "migration.name")?;
        validate_sql_non_empty(migration.roll_forward_sql, "migration.roll_forward_sql")?;
        validate_sql_non_empty(migration.rollback_sql, "migration.rollback_sql")?;
    }
    Ok(())
}

pub(crate) fn verify_applied_match(
    existing: &AppliedMigration,
    expected: &SchemaMigration,
) -> Result<()> {
    if existing.description.as_deref() != Some(expected.name)
        || existing.roll_forward_sql != expected.roll_forward_sql
        || existing.rollback_sql != expected.rollback_sql
    {
        bail!(
            "schema migration {} mismatch: database has description {:?}, binary expects {:?}",
            expected.version,
            existing.description,
            expected.name
        );
    }
    Ok(())
}

fn validate_sql_non_empty(sql: &str, field: &str) -> Result<()> {
    if sql.trim().is_empty() {
        bail!("{field} must be non-empty");
    }
    if sql.contains('\0') {
        bail!("{field} must not contain NUL bytes");
    }
    Ok(())
}

/// Request for `SELECT * FROM duck_schema_evolve(...);`.
///
/// SQL contents are always sent inline (`roll_forward_sql` / `rollback_sql`) so
/// local client files work transparently against a remote `duckdb-objserver` pod.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SchemaEvolveRequest {
    pub target_table: String,
    pub catalog_name: Option<String>,
    pub schema_name: Option<String>,
    pub roll_forward_sql: String,
    pub rollback_sql: String,
    pub description: Option<String>,
}

impl SchemaEvolveRequest {
    /// Render the `SELECT * FROM duck_schema_evolve(...);` statement.
    pub fn to_sql(&self) -> Result<String> {
        validate_non_empty(&self.target_table, "target_table")?;
        validate_no_control_chars(&self.target_table, "target_table")?;
        validate_sql_non_empty(&self.roll_forward_sql, "roll_forward_sql")?;
        validate_sql_non_empty(&self.rollback_sql, "rollback_sql")?;

        let mut args = vec![sql_literal(&self.target_table)];
        push_optional_ident_arg(&mut args, "catalog_name", self.catalog_name.as_deref())?;
        push_optional_ident_arg(&mut args, "schema_name", self.schema_name.as_deref())?;
        args.push(format!(
            "roll_forward_sql := {}",
            sql_literal(&self.roll_forward_sql)
        ));
        args.push(format!(
            "rollback_sql := {}",
            sql_literal(&self.rollback_sql)
        ));
        if let Some(desc) = &self.description {
            validate_no_control_chars(desc, "description")?;
            args.push(format!("description := {}", sql_literal(desc)));
        }

        Ok(format!(
            "SELECT * FROM duck_schema_evolve({});",
            args.join(", ")
        ))
    }
}

/// Request for `SELECT * FROM duck_schema_rollback(...);`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SchemaRollbackRequest {
    pub target_table: String,
    pub catalog_name: Option<String>,
    pub schema_name: Option<String>,
    pub steps: Option<u64>,
}

impl SchemaRollbackRequest {
    /// Render the `SELECT * FROM duck_schema_rollback(...);` statement.
    pub fn to_sql(&self) -> Result<String> {
        validate_non_empty(&self.target_table, "target_table")?;
        validate_no_control_chars(&self.target_table, "target_table")?;

        let mut args = vec![sql_literal(&self.target_table)];
        if let Some(steps) = self.steps {
            if steps == 0 {
                bail!("rollback steps must be >= 1");
            }
            args.push(steps.to_string());
        }
        push_optional_ident_arg(&mut args, "catalog_name", self.catalog_name.as_deref())?;
        push_optional_ident_arg(&mut args, "schema_name", self.schema_name.as_deref())?;

        Ok(format!(
            "SELECT * FROM duck_schema_rollback({});",
            args.join(", ")
        ))
    }
}

fn push_optional_ident_arg(args: &mut Vec<String>, name: &str, value: Option<&str>) -> Result<()> {
    if let Some(val) = value {
        validate_non_empty(val, name)?;
        validate_no_control_chars(val, name)?;
        args.push(format!("{name} := {}", sql_literal(val)));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn evolve_to_sql_includes_catalog_name_when_set() {
        let req = SchemaEvolveRequest {
            target_table: "jobs".to_owned(),
            catalog_name: Some("objdb".to_owned()),
            schema_name: Some("main".to_owned()),
            roll_forward_sql: "CREATE TABLE jobs (id INT);".to_owned(),
            rollback_sql: "DROP TABLE jobs;".to_owned(),
            description: Some("v1".to_owned()),
        };
        let sql = req.to_sql().expect("render evolve sql");
        assert_eq!(
            sql,
            "SELECT * FROM duck_schema_evolve('jobs', catalog_name := 'objdb', schema_name := 'main', roll_forward_sql := 'CREATE TABLE jobs (id INT);', rollback_sql := 'DROP TABLE jobs;', description := 'v1');"
        );
    }

    #[test]
    fn rollback_to_sql_includes_catalog_name_when_set() {
        let req = SchemaRollbackRequest {
            target_table: "jobs".to_owned(),
            catalog_name: Some("objdb".to_owned()),
            schema_name: None,
            steps: Some(2),
        };
        let sql = req.to_sql().expect("render rollback sql");
        assert_eq!(
            sql,
            "SELECT * FROM duck_schema_rollback('jobs', 2, catalog_name := 'objdb');"
        );
    }

    #[test]
    fn rejects_empty_catalog_name() {
        let req = SchemaRollbackRequest {
            target_table: "jobs".to_owned(),
            catalog_name: Some(String::new()),
            schema_name: None,
            steps: None,
        };
        assert!(req.to_sql().is_err());
    }

    #[test]
    fn target_version_sql_renders_optional_catalog_and_schema() {
        let minimal = SchemaTarget::new("datasets");
        assert_eq!(
            minimal.version_sql().expect("render minimal version sql"),
            "SELECT current_version FROM duck_schema_version('datasets');"
        );

        let scoped = SchemaTarget::new("datasets")
            .with_catalog("objdb")
            .with_schema("dataset_management");
        assert_eq!(
            scoped.version_sql().expect("render scoped version sql"),
            "SELECT current_version FROM duck_schema_version('datasets', catalog_name := 'objdb', schema_name := 'dataset_management');"
        );
    }

    #[test]
    fn validates_migration_version_sequence() {
        let ok = [SchemaMigration {
            version: 1,
            name: "0001_initial",
            roll_forward_sql: "CREATE TABLE t (\n    id INT\n);",
            rollback_sql: "DROP TABLE t;\n",
        }];
        assert!(validate_migrations(&ok).is_ok());

        let evolve = SchemaTarget::new("t").evolve_request(&ok[0]);
        assert!(evolve.to_sql().is_ok());

        let gap = [SchemaMigration {
            version: 2,
            name: "0002_gap",
            roll_forward_sql: "ALTER TABLE t ADD COLUMN x INT;",
            rollback_sql: "ALTER TABLE t DROP COLUMN x;",
        }];
        assert!(validate_migrations(&gap).is_err());
    }
}
