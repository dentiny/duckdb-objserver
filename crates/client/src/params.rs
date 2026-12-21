use std::sync::atomic::{AtomicU64, Ordering};

use anyhow::{bail, Result};
use duckdb_util::sql_literal;

static PREPARE_SEQ: AtomicU64 = AtomicU64::new(1);

/// A typed SQL parameter bound to DuckDB `$1`, `$2`, ... prepared-statement placeholders.
#[derive(Debug, Clone, PartialEq)]
pub enum SqlParam {
    Null,
    Bool(bool),
    Int(i64),
    UInt(u64),
    Float(f64),
    Text(String),
    /// Serialized as `CAST('<json>' AS JSON)`.
    Json(serde_json::Value),
    /// Serialized as `CAST('<rfc3339-micros-utc>' AS TIMESTAMPTZ)`.
    #[cfg(feature = "chrono")]
    Timestamp(chrono::DateTime<chrono::Utc>),
    /// Pre-validated raw SQL expression (e.g. DuckDB `STRUCT` or `LIST` literal).
    RawSql(String),
}

impl SqlParam {
    /// Render this parameter as a DuckDB SQL literal expression for `EXECUTE`.
    pub fn to_sql(&self) -> Result<String> {
        match self {
            Self::Null => Ok("NULL".to_owned()),
            Self::Bool(b) => Ok(if *b { "TRUE" } else { "FALSE" }.to_owned()),
            Self::Int(n) => Ok(n.to_string()),
            Self::UInt(n) => Ok(n.to_string()),
            Self::Float(f) => {
                if f.is_nan() {
                    Ok("CAST('NaN' AS DOUBLE)".to_owned())
                } else if f.is_infinite() {
                    Ok(if f.is_sign_positive() {
                        "CAST('Infinity' AS DOUBLE)"
                    } else {
                        "CAST('-Infinity' AS DOUBLE)"
                    }
                    .to_owned())
                } else {
                    Ok(f.to_string())
                }
            }
            Self::Text(s) => {
                reject_nul(s, "Text parameter")?;
                Ok(sql_literal(s))
            }
            Self::Json(val) => {
                let raw = serde_json::to_string(val)?;
                reject_nul(&raw, "Json parameter")?;
                Ok(format!("CAST({} AS JSON)", sql_literal(&raw)))
            }
            #[cfg(feature = "chrono")]
            Self::Timestamp(ts) => {
                let formatted = ts.to_rfc3339_opts(chrono::SecondsFormat::Micros, true);
                Ok(format!("CAST({} AS TIMESTAMPTZ)", sql_literal(&formatted)))
            }
            Self::RawSql(expr) => {
                reject_nul(expr, "RawSql parameter")?;
                Ok(expr.clone())
            }
        }
    }
}

fn reject_nul(s: &str, label: &str) -> Result<()> {
    if s.contains('\0') {
        bail!("{label} must not contain NUL bytes");
    }
    Ok(())
}

/// Build DuckDB-native `PREPARE`, `EXECUTE`, and `DEALLOCATE` statements so DuckDB's
/// own SQL parser binds `$1`, `$2`, ... without any client-side SQL parsing.
pub(crate) fn build_prepared_statements(
    sql: &str,
    params: &[SqlParam],
) -> Result<(String, String, String)> {
    let body = sql.trim().trim_end_matches(';');
    if body.is_empty() {
        bail!("SQL statement must not be empty");
    }
    let args = params
        .iter()
        .map(SqlParam::to_sql)
        .collect::<Result<Vec<_>>>()?
        .join(", ");
    let id = PREPARE_SEQ.fetch_add(1, Ordering::Relaxed);
    let stmt_name = format!("__objclient_p_{id}");
    let prepare_sql = format!("PREPARE {stmt_name} AS {body};");
    let execute_sql = format!("EXECUTE {stmt_name}({args});");
    let dealloc_sql = format!("DEALLOCATE {stmt_name};");
    Ok((prepare_sql, execute_sql, dealloc_sql))
}

impl From<bool> for SqlParam {
    fn from(v: bool) -> Self {
        Self::Bool(v)
    }
}

impl From<i32> for SqlParam {
    fn from(v: i32) -> Self {
        Self::Int(i64::from(v))
    }
}

impl From<i64> for SqlParam {
    fn from(v: i64) -> Self {
        Self::Int(v)
    }
}

impl From<u32> for SqlParam {
    fn from(v: u32) -> Self {
        Self::UInt(u64::from(v))
    }
}

impl From<u64> for SqlParam {
    fn from(v: u64) -> Self {
        Self::UInt(v)
    }
}

impl From<f64> for SqlParam {
    fn from(v: f64) -> Self {
        Self::Float(v)
    }
}

impl From<&str> for SqlParam {
    fn from(v: &str) -> Self {
        Self::Text(v.to_owned())
    }
}

impl From<&String> for SqlParam {
    fn from(v: &String) -> Self {
        Self::Text(v.clone())
    }
}

impl From<String> for SqlParam {
    fn from(v: String) -> Self {
        Self::Text(v)
    }
}

impl From<serde_json::Value> for SqlParam {
    fn from(v: serde_json::Value) -> Self {
        Self::Json(v)
    }
}

#[cfg(feature = "chrono")]
impl From<chrono::DateTime<chrono::Utc>> for SqlParam {
    fn from(v: chrono::DateTime<chrono::Utc>) -> Self {
        Self::Timestamp(v)
    }
}

impl<T: Into<SqlParam>> From<Option<T>> for SqlParam {
    fn from(v: Option<T>) -> Self {
        match v {
            Some(inner) => inner.into(),
            None => Self::Null,
        }
    }
}

/// Build a `Vec<SqlParam>` ergonomically from heterogeneous Rust values.
///
/// ```
/// use duckdb_objclient::{params, SqlParam};
///
/// let p: Vec<SqlParam> = params!["alice", 42_i64, None::<&str>];
/// assert_eq!(p.len(), 3);
/// ```
#[macro_export]
macro_rules! params {
    ($($x:expr),* $(,)?) => {
        vec![$($crate::SqlParam::from($x)),*]
    };
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn renders_typed_param_literals() {
        assert_eq!(SqlParam::from("o'hara").to_sql().unwrap(), "'o''hara'");
        assert_eq!(SqlParam::from(42_i64).to_sql().unwrap(), "42");
        assert_eq!(SqlParam::from(None::<&str>).to_sql().unwrap(), "NULL");
        assert_eq!(SqlParam::from(true).to_sql().unwrap(), "TRUE");
        assert_eq!(
            SqlParam::from(serde_json::json!({"k": "v'1"}))
                .to_sql()
                .unwrap(),
            "CAST('{\"k\":\"v''1\"}' AS JSON)"
        );
    }

    #[test]
    fn rejects_nul_bytes_in_text_param() {
        assert!(SqlParam::from("bad\0str").to_sql().is_err());
    }

    #[cfg(feature = "chrono")]
    #[test]
    fn renders_timestamp_param_as_utc_timestamptz() {
        let ts = chrono::DateTime::parse_from_rfc3339("2026-12-20T15:15:00.123456-08:00")
            .unwrap()
            .with_timezone(&chrono::Utc);

        assert_eq!(
            SqlParam::from(ts).to_sql().unwrap(),
            "CAST('2026-12-20T23:15:00.123456Z' AS TIMESTAMPTZ)"
        );
        assert_eq!(
            SqlParam::from(None::<chrono::DateTime<chrono::Utc>>)
                .to_sql()
                .unwrap(),
            "NULL"
        );
    }
}
