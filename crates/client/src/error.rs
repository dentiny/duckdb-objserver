//! Structured classification for DuckDB SQL errors.

use duckdb_cli_wrapper::Error as CliError;

/// Coarse category for DuckDB SQL errors returned by [`crate::QuackClient`]
/// and [`crate::AsyncQuackClient`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SqlErrorKind {
    /// Primary key or unique constraint violation (`Duplicate key ... violates ...`).
    DuplicateKey,
    /// Other constraint failure (`CHECK`, `NOT NULL`, foreign key, etc.).
    ConstraintViolation,
    /// MVCC write-write conflict (`TransactionContext Error: Conflict on ...`).
    TransactionConflict,
    /// Missing catalog, schema, or table (`Catalog Error: ... does not exist`).
    NotFound,
}

/// Inspect `err`'s cause chain for a DuckDB SQL error and classify it.
pub fn classify_error(err: &anyhow::Error) -> Option<SqlErrorKind> {
    sql_error_message(err).and_then(classify_sql_message)
}

/// Returns `true` if `err` is a primary key or unique constraint violation.
pub fn is_duplicate_key(err: &anyhow::Error) -> bool {
    classify_error(err) == Some(SqlErrorKind::DuplicateKey)
}

/// Returns `true` if `err` is any DuckDB constraint violation
/// (primary key, unique, `CHECK`, `NOT NULL`, or foreign key).
pub fn is_constraint_violation(err: &anyhow::Error) -> bool {
    matches!(
        classify_error(err),
        Some(SqlErrorKind::DuplicateKey | SqlErrorKind::ConstraintViolation)
    )
}

/// Returns `true` if `err` is a DuckDB transaction conflict.
pub fn is_transaction_conflict(err: &anyhow::Error) -> bool {
    classify_error(err) == Some(SqlErrorKind::TransactionConflict)
}

fn sql_error_message(err: &anyhow::Error) -> Option<&str> {
    err.chain()
        .find_map(|cause| match cause.downcast_ref::<CliError>() {
            Some(CliError::Sql(inner)) => Some(inner.message.as_str()),
            _ => None,
        })
}

fn classify_sql_message(msg: &str) -> Option<SqlErrorKind> {
    let lower = msg.to_ascii_lowercase();

    if lower.contains("duplicate key")
        || lower.contains("violates primary key constraint")
        || lower.contains("violates unique constraint")
        || lower.contains("unique constraint failed")
    {
        return Some(SqlErrorKind::DuplicateKey);
    }
    if lower.contains("constraint error")
        || lower.contains("constraint failed")
        || lower.contains("violates foreign key constraint")
    {
        return Some(SqlErrorKind::ConstraintViolation);
    }
    if lower.contains("transactioncontext error") && lower.contains("conflict") {
        return Some(SqlErrorKind::TransactionConflict);
    }
    if lower.contains("catalog error") && lower.contains("does not exist") {
        return Some(SqlErrorKind::NotFound);
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sql_err(msg: &str) -> anyhow::Error {
        anyhow::Error::new(CliError::sql(msg)).context("failed to execute SQL")
    }

    #[test]
    fn classifies_duckdb_sql_errors() {
        let pk =
            sql_err(r#"Constraint Error: Duplicate key "id: 1" violates primary key constraint."#);
        assert_eq!(classify_error(&pk), Some(SqlErrorKind::DuplicateKey));
        assert!(is_duplicate_key(&pk));
        assert!(is_constraint_violation(&pk));

        let uniq = sql_err(r#"Constraint Error: Duplicate key "k: a" violates unique constraint."#);
        assert_eq!(classify_error(&uniq), Some(SqlErrorKind::DuplicateKey));
        assert!(is_duplicate_key(&uniq));
        assert!(is_constraint_violation(&uniq));

        let check = sql_err(r#"Constraint Error: CHECK constraint failed on table "t""#);
        assert_eq!(
            classify_error(&check),
            Some(SqlErrorKind::ConstraintViolation)
        );
        assert!(!is_duplicate_key(&check));
        assert!(is_constraint_violation(&check));

        let not_null = sql_err("Constraint Error: NOT NULL constraint failed: t.id");
        assert_eq!(
            classify_error(&not_null),
            Some(SqlErrorKind::ConstraintViolation)
        );
        assert!(is_constraint_violation(&not_null));

        let conflict = sql_err("TransactionContext Error: Conflict on tuple deletion!");
        assert_eq!(
            classify_error(&conflict),
            Some(SqlErrorKind::TransactionConflict)
        );
        assert!(is_transaction_conflict(&conflict));

        let missing = sql_err("Catalog Error: Table with name nope does not exist!");
        assert_eq!(classify_error(&missing), Some(SqlErrorKind::NotFound));

        let non_sql = anyhow::anyhow!("Duplicate key");
        assert_eq!(classify_error(&non_sql), None);
    }
}
