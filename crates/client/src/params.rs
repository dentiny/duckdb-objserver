use std::fmt::Write as _;
use std::sync::atomic::{AtomicU64, Ordering};

use anyhow::{bail, Result};
use chrono::{DateTime, SecondsFormat, Utc};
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
    Timestamp(DateTime<Utc>),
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
            Self::Timestamp(ts) => {
                let formatted = ts.to_rfc3339_opts(SecondsFormat::Micros, true);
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

impl From<DateTime<Utc>> for SqlParam {
    fn from(v: DateTime<Utc>) -> Self {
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

/// Lightweight SQL builder that tracks `$1`, `$2`, ... placeholder indices alongside [`SqlParam`]s.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct SqlBuilder {
    sql: String,
    params: Vec<SqlParam>,
}

impl SqlBuilder {
    pub fn new(sql: impl Into<String>) -> Self {
        Self {
            sql: sql.into(),
            params: Vec::new(),
        }
    }

    /// Append a SQL fragment verbatim.
    pub fn push(&mut self, fragment: impl AsRef<str>) -> &mut Self {
        self.sql.push_str(fragment.as_ref());
        self
    }

    /// Bind a parameter and append its `$N` placeholder to the SQL string.
    pub fn push_bind(&mut self, value: impl Into<SqlParam>) -> &mut Self {
        self.params.push(value.into());
        let _ = write!(self.sql, "${}", self.params.len());
        self
    }

    /// Return a helper that inserts `sep` between successive fragments or bindings
    /// (e.g. `", "` for `UPDATE ... SET` or `" AND "` for `WHERE`).
    pub fn separated<'a>(&'a mut self, sep: &'a str) -> Separated<'a> {
        Separated {
            builder: self,
            sep,
            first: true,
        }
    }

    pub fn sql(&self) -> &str {
        &self.sql
    }

    pub fn params(&self) -> &[SqlParam] {
        &self.params
    }

    pub fn into_parts(self) -> (String, Vec<SqlParam>) {
        (self.sql, self.params)
    }
}

/// Separator-aware view returned by [`SqlBuilder::separated`].
pub struct Separated<'a> {
    builder: &'a mut SqlBuilder,
    sep: &'a str,
    first: bool,
}

impl Separated<'_> {
    fn write_sep(&mut self) {
        if self.first {
            self.first = false;
        } else {
            self.builder.push(self.sep);
        }
    }

    /// Insert the separator (unless first) and append `fragment`.
    pub fn push(&mut self, fragment: impl AsRef<str>) -> &mut Self {
        self.write_sep();
        self.builder.push(fragment);
        self
    }

    /// Insert the separator (unless first) and bind `value` as `$N`.
    pub fn push_bind(&mut self, value: impl Into<SqlParam>) -> &mut Self {
        self.write_sep();
        self.builder.push_bind(value);
        self
    }

    /// Append `fragment` without inserting a separator.
    pub fn push_unseparated(&mut self, fragment: impl AsRef<str>) -> &mut Self {
        self.builder.push(fragment);
        self
    }

    /// Bind `value` as `$N` without inserting a separator (e.g. after `push("col = ")`).
    pub fn push_bind_unseparated(&mut self, value: impl Into<SqlParam>) -> &mut Self {
        self.builder.push_bind(value);
        self
    }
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

    #[test]
    fn renders_timestamp_param_as_utc_timestamptz() {
        let ts = DateTime::parse_from_rfc3339("2026-12-20T15:15:00.123456-08:00")
            .unwrap()
            .with_timezone(&Utc);

        assert_eq!(
            SqlParam::from(ts).to_sql().unwrap(),
            "CAST('2026-12-20T23:15:00.123456Z' AS TIMESTAMPTZ)"
        );
        assert_eq!(
            SqlParam::from(None::<DateTime<Utc>>).to_sql().unwrap(),
            "NULL"
        );
    }

    #[test]
    fn sql_builder_builds_dynamic_update_and_where() {
        let mut update = SqlBuilder::new("UPDATE datasets SET ");
        {
            let mut sets = update.separated(", ");
            sets.push("team = ").push_bind_unseparated("pretrain");
            sets.push("description = ")
                .push_bind_unseparated(None::<&str>);
        }
        update
            .push(" WHERE region = ")
            .push_bind("us-ashburn-1")
            .push(" AND filepath = ")
            .push_bind("/a/b");

        assert_eq!(
            update.sql(),
            "UPDATE datasets SET team = $1, description = $2 WHERE region = $3 AND filepath = $4"
        );
        assert_eq!(
            update.params(),
            &[
                SqlParam::from("pretrain"),
                SqlParam::Null,
                SqlParam::from("us-ashburn-1"),
                SqlParam::from("/a/b"),
            ]
        );

        let mut query = SqlBuilder::new("SELECT * FROM datasets WHERE team IN (");
        {
            let mut list = query.separated(", ");
            list.push_bind("a").push_bind("b");
        }
        query.push(") LIMIT ").push_bind(10_i64);
        let (sql, params) = query.into_parts();
        assert_eq!(
            sql,
            "SELECT * FROM datasets WHERE team IN ($1, $2) LIMIT $3"
        );
        assert_eq!(params.len(), 3);
    }
}
