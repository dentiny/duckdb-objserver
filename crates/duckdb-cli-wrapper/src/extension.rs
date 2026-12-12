use crate::error::{Error, Result};
use crate::sql::{quote_ident, quote_literal, validate_identifier, validate_no_control_chars};

/// Where a DuckDB extension should be installed from.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ExtensionSource {
    /// Official DuckDB core extension repository.
    Core,
    /// Official DuckDB community extension repository (`FROM community`).
    Community,
    /// Custom extension repository URL or alias (`FROM '<repo>'`).
    Repository(String),
}

/// Declarative specification for installing and/or loading a DuckDB extension.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExtensionSpec {
    pub name: String,
    pub source: ExtensionSource,
    /// Whether to run `INSTALL` before `LOAD`. Set to `false` when extensions are
    /// pre-installed (for example inside a container image).
    pub install: bool,
    /// Use `FORCE INSTALL` instead of `INSTALL`.
    pub force_install: bool,
}

impl ExtensionSpec {
    pub fn core(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            source: ExtensionSource::Core,
            install: true,
            force_install: false,
        }
    }

    pub fn community(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            source: ExtensionSource::Community,
            install: true,
            force_install: false,
        }
    }

    pub fn from_repo(name: impl Into<String>, repo: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            source: ExtensionSource::Repository(repo.into()),
            install: true,
            force_install: false,
        }
    }

    /// Skip `INSTALL` and only execute `LOAD` (ideal for air-gapped / pre-baked images).
    pub fn load_only(mut self) -> Self {
        self.install = false;
        self
    }

    /// Use `FORCE INSTALL` when installing the extension.
    pub fn force_install(mut self) -> Self {
        self.force_install = true;
        self
    }

    pub fn validate(&self) -> Result<()> {
        validate_identifier(&self.name, "extension name")?;
        if let ExtensionSource::Repository(repo) = &self.source {
            if repo.trim().is_empty() {
                return Err(Error::InvalidConfig(
                    "extension repository must not be empty".to_string(),
                ));
            }
            validate_no_control_chars(repo, "extension repository")?;
        }
        Ok(())
    }

    /// Render the `INSTALL` (optional) and `LOAD` SQL statements for this extension.
    pub fn to_sql_statements(&self) -> Result<Vec<String>> {
        self.validate()?;
        let ident = quote_ident(&self.name)?;
        let mut stmts = Vec::with_capacity(2);

        if self.install {
            let verb = if self.force_install {
                "FORCE INSTALL"
            } else {
                "INSTALL"
            };
            let install_stmt = match &self.source {
                ExtensionSource::Core => format!("{verb} {ident};"),
                ExtensionSource::Community => format!("{verb} {ident} FROM community;"),
                ExtensionSource::Repository(repo) => {
                    format!("{verb} {ident} FROM {};", quote_literal(repo))
                }
            };
            stmts.push(install_stmt);
        }

        stmts.push(format!("LOAD {ident};"));
        Ok(stmts)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn core_extension_sql() {
        let spec = ExtensionSpec::core("quack");
        assert_eq!(
            spec.to_sql_statements().unwrap(),
            vec!["INSTALL \"quack\";", "LOAD \"quack\";"]
        );
    }

    #[test]
    fn community_extension_load_only() {
        let spec = ExtensionSpec::community("duckdb_object_storage").load_only();
        assert_eq!(
            spec.to_sql_statements().unwrap(),
            vec!["LOAD \"duckdb_object_storage\";"]
        );
    }

    #[test]
    fn community_extension_force_install() {
        let spec = ExtensionSpec::community("observefs").force_install();
        assert_eq!(
            spec.to_sql_statements().unwrap(),
            vec![
                "FORCE INSTALL \"observefs\" FROM community;",
                "LOAD \"observefs\";"
            ]
        );
    }

    #[test]
    fn custom_repo_extension_sql() {
        let spec = ExtensionSpec::from_repo("my_ext", "https://ext.example.com");
        assert_eq!(
            spec.to_sql_statements().unwrap(),
            vec![
                "INSTALL \"my_ext\" FROM 'https://ext.example.com';",
                "LOAD \"my_ext\";"
            ]
        );
    }

    #[test]
    fn rejects_empty_name_or_repo() {
        assert!(ExtensionSpec::core("").to_sql_statements().is_err());
        assert!(ExtensionSpec::from_repo("x", "  ")
            .to_sql_statements()
            .is_err());
    }
}
