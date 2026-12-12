//! DuckDB version detection and compatibility checks.

use std::fmt;

use crate::error::{Error, Result};
use crate::session::DuckdbSession;

/// A DuckDB version identifier reported by `SELECT version()` (e.g. `"v2.0.1"`).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct DuckdbVersion(String);

impl DuckdbVersion {
    /// Construct a [`DuckdbVersion`] from a raw version string.
    pub fn new(raw: impl Into<String>) -> Result<Self> {
        let trimmed = raw.into().trim().to_owned();
        if trimmed.is_empty() {
            return Err(Error::invalid_config(
                "unexpected empty duckdb version string",
            ));
        }
        Ok(Self(trimmed))
    }

    /// Return the underlying version string slice.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl AsRef<str> for DuckdbVersion {
    fn as_ref(&self) -> &str {
        self.as_str()
    }
}

impl fmt::Display for DuckdbVersion {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// Query `SELECT version() AS version;` from a [`DuckdbSession`].
pub fn query_duckdb_version(session: &mut DuckdbSession) -> Result<DuckdbVersion> {
    let rows = session.query_json("SELECT version() AS version;")?;
    let raw = rows
        .first()
        .and_then(|row| row.get("version"))
        .and_then(|val| val.as_str())
        .ok_or_else(|| Error::sql("unexpected empty or malformed duckdb version response"))?;
    DuckdbVersion::new(raw)
}

/// Check whether a client and server DuckDB version are compatible.
///
/// Currently requires an exact version match (`client == server`).
#[must_use]
pub fn is_version_compatible(client: &DuckdbVersion, server: &DuckdbVersion) -> bool {
    client == server
}

/// Verify that client and server DuckDB versions are compatible.
pub fn ensure_version_compatible(client: &DuckdbVersion, server: &DuckdbVersion) -> Result<()> {
    if is_version_compatible(client, server) {
        Ok(())
    } else {
        Err(Error::invalid_config(format!(
            "incompatible duckdb versions: client={client}, server={server}"
        )))
    }
}
