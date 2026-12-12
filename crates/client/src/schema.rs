use anyhow::{bail, Result};
use duckdb_util::{sql_literal, validate_no_control_chars, validate_non_empty};

/// Request for `SELECT * FROM duck_schema_evolve(...);`.
///
/// SQL contents are always sent inline (`roll_forward_sql` / `rollback_sql`) so
/// local client files work transparently against a remote `duckdb-objserver` pod.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SchemaEvolveRequest {
    pub target_table: String,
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
        validate_non_empty(&self.roll_forward_sql, "roll_forward_sql")?;
        validate_non_empty(&self.rollback_sql, "rollback_sql")?;

        let mut args = vec![sql_literal(&self.target_table)];
        if let Some(schema) = &self.schema_name {
            validate_non_empty(schema, "schema_name")?;
            validate_no_control_chars(schema, "schema_name")?;
            args.push(format!("schema_name := {}", sql_literal(schema)));
        }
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
        if let Some(schema) = &self.schema_name {
            validate_non_empty(schema, "schema_name")?;
            validate_no_control_chars(schema, "schema_name")?;
            args.push(format!("schema_name := {}", sql_literal(schema)));
        }

        Ok(format!(
            "SELECT * FROM duck_schema_rollback({});",
            args.join(", ")
        ))
    }
}
