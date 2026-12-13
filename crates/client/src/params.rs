use anyhow::{bail, Result};
use duckdb_util::sql_literal;

/// A typed SQL parameter bound into `$1`, `$2`, ... placeholders.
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
    /// Pre-validated raw SQL expression (e.g. DuckDB `STRUCT` or `LIST` literal).
    RawSql(String),
}

impl SqlParam {
    /// Render this parameter as a safe DuckDB SQL literal expression.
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
                    if f.is_sign_positive() {
                        Ok("CAST('Infinity' AS DOUBLE)".to_owned())
                    } else {
                        Ok("CAST('-Infinity' AS DOUBLE)".to_owned())
                    }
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

/// Render positional `$1`, `$2`, ... placeholders in `sql` using `params`.
///
/// Placeholders inside single-quoted string literals (`'...'`), double-quoted
/// identifiers (`"..."`), dollar-quoted strings (`$$...$$`), line comments
/// (`-- ...`), and block comments (`/* ... */`) are left untouched.
pub fn render_sql_with_params(sql: &str, params: &[SqlParam]) -> Result<String> {
    let rendered_params: Vec<String> = params
        .iter()
        .map(SqlParam::to_sql)
        .collect::<Result<Vec<_>>>()?;

    let bytes = sql.as_bytes();
    let len = bytes.len();
    let mut out = String::with_capacity(sql.len() + params.len() * 16);
    let mut i = 0;

    while i < len {
        match bytes[i] {
            // Single-quoted string literal ('...''...')
            b'\'' => {
                let start = i;
                i += 1;
                while i < len {
                    if bytes[i] == b'\'' {
                        i += 1;
                        if i < len && bytes[i] == b'\'' {
                            i += 1;
                        } else {
                            break;
                        }
                    } else {
                        i += 1;
                    }
                }
                out.push_str(&sql[start..i]);
            }
            // Double-quoted identifier ("...""...")
            b'"' => {
                let start = i;
                i += 1;
                while i < len {
                    if bytes[i] == b'"' {
                        i += 1;
                        if i < len && bytes[i] == b'"' {
                            i += 1;
                        } else {
                            break;
                        }
                    } else {
                        i += 1;
                    }
                }
                out.push_str(&sql[start..i]);
            }
            // Line comment (-- ...\n)
            b'-' if i + 1 < len && bytes[i + 1] == b'-' => {
                let start = i;
                i += 2;
                while i < len && bytes[i] != b'\n' {
                    i += 1;
                }
                out.push_str(&sql[start..i]);
            }
            // Block comment (/* ... */)
            b'/' if i + 1 < len && bytes[i + 1] == b'*' => {
                let start = i;
                i += 2;
                while i + 1 < len && !(bytes[i] == b'*' && bytes[i + 1] == b'/') {
                    i += 1;
                }
                if i + 1 < len {
                    i += 2;
                } else {
                    i = len;
                }
                out.push_str(&sql[start..i]);
            }
            // Dollar-quoted string ($$...$$)
            b'$' if i + 1 < len && bytes[i + 1] == b'$' => {
                let start = i;
                i += 2;
                while i + 1 < len && !(bytes[i] == b'$' && bytes[i + 1] == b'$') {
                    i += 1;
                }
                if i + 1 < len {
                    i += 2;
                } else {
                    i = len;
                }
                out.push_str(&sql[start..i]);
            }
            // Positional placeholder ($1, $2, ...)
            b'$' if i + 1 < len && bytes[i + 1].is_ascii_digit() => {
                let digit_start = i + 1;
                let mut digit_end = digit_start;
                while digit_end < len && bytes[digit_end].is_ascii_digit() {
                    digit_end += 1;
                }
                // Do not match identifiers like `$1foo`
                if digit_end < len
                    && (bytes[digit_end].is_ascii_alphanumeric() || bytes[digit_end] == b'_')
                {
                    out.push_str(&sql[i..digit_end]);
                    i = digit_end;
                    continue;
                }
                let idx: usize = sql[digit_start..digit_end].parse()?;
                if idx == 0 || idx > rendered_params.len() {
                    bail!(
                        "SQL parameter placeholder ${idx} is out of range (provided {} parameter(s))",
                        rendered_params.len()
                    );
                }
                out.push_str(&rendered_params[idx - 1]);
                i = digit_end;
            }
            _ => {
                // Advance one UTF-8 char safely.
                let ch = sql[i..].chars().next().expect("non-empty slice");
                out.push(ch);
                i += ch.len_utf8();
            }
        }
    }

    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn renders_typed_params_and_escapes_quotes() {
        let p = params![
            "o'hara; DROP TABLE t; --",
            42_i64,
            None::<&str>,
            true,
            serde_json::json!({"k": "v'1"}),
        ];
        let sql = render_sql_with_params("INSERT INTO t VALUES ($1, $2, $3, $4, $5);", &p)
            .expect("render");
        assert_eq!(
            sql,
            "INSERT INTO t VALUES ('o''hara; DROP TABLE t; --', 42, NULL, TRUE, CAST('{\"k\":\"v''1\"}' AS JSON));"
        );
    }

    #[test]
    fn ignores_placeholders_inside_strings_and_comments() {
        let p = params!["ok"];
        let sql = render_sql_with_params(
            "SELECT '$1', \"$1\", $$ $1 $$, $1 -- $2\n/* $2 */ FROM t WHERE id = $1;",
            &p,
        )
        .expect("render");
        assert_eq!(
            sql,
            "SELECT '$1', \"$1\", $$ $1 $$, 'ok' -- $2\n/* $2 */ FROM t WHERE id = 'ok';"
        );
    }

    #[test]
    fn rejects_out_of_range_and_zero_placeholder() {
        let p = params![1_i64];
        assert!(render_sql_with_params("SELECT $0;", &p).is_err());
        assert!(render_sql_with_params("SELECT $2;", &p).is_err());
    }

    #[test]
    fn rejects_nul_bytes_in_text_param() {
        let p = params!["bad\0str"];
        assert!(render_sql_with_params("SELECT $1;", &p).is_err());
    }
}
