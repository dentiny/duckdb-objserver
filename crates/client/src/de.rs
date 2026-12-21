//! Serde helpers for deserializing DuckDB `-json` output (`TIMESTAMPTZ` and `JSON` columns).

use serde::{de::DeserializeOwned, Deserialize, Deserializer, Serialize, Serializer};

/// Serde helpers for DuckDB `JSON` columns (accepts both native JSON values and
/// JSON-encoded strings such as `CAST(col AS VARCHAR)`).
pub mod json {
    use super::*;

    fn decode_value<'de, D: Deserializer<'de>>(d: D) -> Result<serde_json::Value, D::Error> {
        match serde_json::Value::deserialize(d)? {
            serde_json::Value::String(s) => {
                Ok(serde_json::from_str(&s).unwrap_or(serde_json::Value::String(s)))
            }
            other => Ok(other),
        }
    }

    pub fn serialize<S: Serializer, T: Serialize>(v: &T, s: S) -> Result<S::Ok, S::Error> {
        v.serialize(s)
    }

    pub fn deserialize<'de, D: Deserializer<'de>, T: DeserializeOwned>(
        d: D,
    ) -> Result<T, D::Error> {
        serde_json::from_value(decode_value(d)?).map_err(serde::de::Error::custom)
    }

    pub mod option {
        use super::*;

        pub fn serialize<S: Serializer, T: Serialize>(
            v: &Option<T>,
            s: S,
        ) -> Result<S::Ok, S::Error> {
            v.serialize(s)
        }

        pub fn deserialize<'de, D: Deserializer<'de>, T: DeserializeOwned>(
            d: D,
        ) -> Result<Option<T>, D::Error> {
            let v = decode_value(d)?;
            if v.is_null() {
                return Ok(None);
            }
            serde_json::from_value(v)
                .map(Some)
                .map_err(serde::de::Error::custom)
        }
    }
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

/// Serde helpers for `chrono::DateTime<chrono::Utc>` fields read from DuckDB
/// `TIMESTAMPTZ` / `TIMESTAMP` columns (or standard RFC 3339 JSON).
#[cfg(feature = "chrono")]
pub mod timestamp {
    use chrono::{DateTime, Utc};

    use super::*;

    pub fn serialize<S: Serializer>(dt: &DateTime<Utc>, s: S) -> Result<S::Ok, S::Error> {
        dt.serialize(s)
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<DateTime<Utc>, D::Error> {
        parse_duckdb_timestamp(&String::deserialize(d)?).map_err(serde::de::Error::custom)
    }

    pub mod option {
        use super::*;

        pub fn serialize<S: Serializer>(
            dt: &Option<DateTime<Utc>>,
            s: S,
        ) -> Result<S::Ok, S::Error> {
            dt.serialize(s)
        }

        pub fn deserialize<'de, D: Deserializer<'de>>(
            d: D,
        ) -> Result<Option<DateTime<Utc>>, D::Error> {
            Option::<String>::deserialize(d)?
                .as_deref()
                .map(parse_duckdb_timestamp)
                .transpose()
                .map_err(serde::de::Error::custom)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Debug, PartialEq, Serialize, Deserialize)]
    struct JsonRow {
        #[serde(with = "crate::de::json")]
        meta: serde_json::Value,
        #[serde(with = "crate::de::json::option")]
        extra: Option<serde_json::Value>,
    }

    #[test]
    fn json_helper_accepts_native_and_stringified_values() {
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
    fn parses_duckdb_and_rfc3339_timestamps() {
        use chrono::{DateTime, Utc};

        #[derive(Debug, PartialEq, Serialize, Deserialize)]
        struct TsRow {
            #[serde(with = "crate::de::timestamp")]
            created_at: DateTime<Utc>,
            #[serde(with = "crate::de::timestamp::option")]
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
