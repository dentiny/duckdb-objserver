//! Serde deserializers for DuckDB `-json` output (`TIMESTAMPTZ` and `JSON` columns).

use serde::{de::DeserializeOwned, Deserialize, Deserializer};

fn decode_json_value<'de, D: Deserializer<'de>>(d: D) -> Result<serde_json::Value, D::Error> {
    match serde_json::Value::deserialize(d)? {
        serde_json::Value::String(s) => {
            Ok(serde_json::from_str(&s).unwrap_or(serde_json::Value::String(s)))
        }
        other => Ok(other),
    }
}

/// Deserialize a DuckDB `JSON` column (native JSON value or JSON-encoded string) into `T`.
pub fn deserialize_json<'de, D: Deserializer<'de>, T: DeserializeOwned>(
    d: D,
) -> Result<T, D::Error> {
    serde_json::from_value(decode_json_value(d)?).map_err(serde::de::Error::custom)
}

/// Deserialize a nullable DuckDB `JSON` column into `Option<T>`.
pub fn deserialize_optional_json<'de, D: Deserializer<'de>, T: DeserializeOwned>(
    d: D,
) -> Result<Option<T>, D::Error> {
    let v = decode_json_value(d)?;
    if v.is_null() {
        return Ok(None);
    }
    serde_json::from_value(v)
        .map(Some)
        .map_err(serde::de::Error::custom)
}

/// Parse a DuckDB `-json` `TIMESTAMPTZ` / `TIMESTAMP` string (or RFC 3339) into UTC.
#[cfg(feature = "chrono")]
pub fn parse_duckdb_timestamp(input: &str) -> anyhow::Result<chrono::DateTime<chrono::Utc>> {
    use anyhow::Context;
    use chrono::{DateTime, NaiveDateTime, Utc};

    let s = input.trim();
    if let Ok(dt) = DateTime::parse_from_rfc3339(s) {
        return Ok(dt.with_timezone(&Utc));
    }
    if let Ok(dt) = DateTime::parse_from_str(s, "%Y-%m-%d %H:%M:%S%.f%#z") {
        return Ok(dt.with_timezone(&Utc));
    }
    let naive = NaiveDateTime::parse_from_str(s, "%Y-%m-%d %H:%M:%S%.f")
        .with_context(|| format!("invalid DuckDB timestamp `{input}`"))?;
    Ok(naive.and_utc())
}

/// Deserialize a DuckDB `TIMESTAMPTZ` / `TIMESTAMP` column (or RFC 3339) into `DateTime<Utc>`.
#[cfg(feature = "chrono")]
pub fn deserialize_timestamp<'de, D: Deserializer<'de>>(
    d: D,
) -> Result<chrono::DateTime<chrono::Utc>, D::Error> {
    parse_duckdb_timestamp(&String::deserialize(d)?).map_err(serde::de::Error::custom)
}

/// Deserialize a nullable DuckDB `TIMESTAMPTZ` / `TIMESTAMP` column into `Option<DateTime<Utc>>`.
#[cfg(feature = "chrono")]
pub fn deserialize_optional_timestamp<'de, D: Deserializer<'de>>(
    d: D,
) -> Result<Option<chrono::DateTime<chrono::Utc>>, D::Error> {
    Option::<String>::deserialize(d)?
        .as_deref()
        .map(parse_duckdb_timestamp)
        .transpose()
        .map_err(serde::de::Error::custom)
}

#[cfg(test)]
mod tests {
    use serde::Serialize;

    use super::*;

    #[derive(Debug, PartialEq, Serialize, Deserialize)]
    struct JsonRow {
        #[serde(deserialize_with = "crate::de::deserialize_json")]
        meta: serde_json::Value,
        #[serde(deserialize_with = "crate::de::deserialize_optional_json")]
        extra: Option<serde_json::Value>,
    }

    #[test]
    fn deserializes_native_and_stringified_json() {
        let native: JsonRow =
            serde_json::from_value(serde_json::json!({"meta": {"a": 1}, "extra": [1, 2]})).unwrap();
        assert_eq!(native.meta, serde_json::json!({"a": 1}));
        assert_eq!(native.extra, Some(serde_json::json!([1, 2])));

        let stringified: JsonRow =
            serde_json::from_value(serde_json::json!({"meta": "{\"a\":1}", "extra": null}))
                .unwrap();
        assert_eq!(stringified.meta, serde_json::json!({"a": 1}));
        assert_eq!(stringified.extra, None);
    }

    #[cfg(feature = "chrono")]
    #[test]
    fn parses_and_deserializes_duckdb_timestamps() {
        use chrono::{DateTime, Utc};

        #[derive(Debug, PartialEq, Serialize, Deserialize)]
        struct TsRow {
            #[serde(deserialize_with = "crate::de::deserialize_timestamp")]
            created_at: DateTime<Utc>,
            #[serde(deserialize_with = "crate::de::deserialize_optional_timestamp")]
            deleted_at: Option<DateTime<Utc>>,
        }

        let expected = DateTime::parse_from_rfc3339("2026-12-20T23:15:00.123456Z")
            .unwrap()
            .with_timezone(&Utc);

        for input in [
            "2026-12-20T23:15:00.123456Z",
            "2026-12-20 23:15:00.123456+00",
            "2026-12-20 15:15:00.123456-08",
            "2026-12-21 04:45:00.123456+05:30",
            "2026-12-20 23:15:00.123456",
        ] {
            assert_eq!(parse_duckdb_timestamp(input).unwrap(), expected);
        }
        assert!(parse_duckdb_timestamp("not-a-timestamp").is_err());

        let row: TsRow = serde_json::from_value(serde_json::json!({
            "created_at": "2026-12-20 15:15:00.123456-08",
            "deleted_at": null,
        }))
        .unwrap();
        assert_eq!(row.created_at, expected);
        assert_eq!(row.deleted_at, None);

        let serialized = serde_json::to_value(&row).unwrap();
        assert_eq!(serialized["created_at"], "2026-12-20T23:15:00.123456Z");
    }
}
