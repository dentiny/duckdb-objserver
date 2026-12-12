use std::fmt;

use crate::error::{Error, Result};
use crate::sql::{quote_ident, quote_literal, validate_identifier, validate_no_control_chars};

/// Authentication mode for an S3-compatible DuckDB secret.
#[derive(Clone, PartialEq, Eq)]
pub enum S3Credentials {
    /// Static access key / secret key (with optional session token).
    Static {
        access_key_id: String,
        secret_access_key: String,
        session_token: Option<String>,
    },
    /// Resolve credentials via DuckDB's AWS credential chain (IRSA, instance profile, etc.).
    CredentialChain,
    /// Anonymous (unsigned) access, still carrying a region and optional endpoint.
    Anonymous,
}

impl fmt::Debug for S3Credentials {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Static {
                access_key_id,
                session_token,
                ..
            } => f
                .debug_struct("Static")
                .field("access_key_id", access_key_id)
                .field("secret_access_key", &"<redacted>")
                .field(
                    "session_token",
                    &session_token.as_ref().map(|_| "<redacted>"),
                )
                .finish(),
            Self::CredentialChain => write!(f, "CredentialChain"),
            Self::Anonymous => write!(f, "Anonymous"),
        }
    }
}

/// S3 URL style.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum S3UrlStyle {
    Path,
    Vhost,
}

impl S3UrlStyle {
    fn as_sql_str(self) -> &'static str {
        match self {
            Self::Path => "path",
            Self::Vhost => "vhost",
        }
    }
}

/// Typed builder for DuckDB `CREATE OR REPLACE [TEMP] SECRET ... (TYPE S3, ...)`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct S3SecretConfig {
    pub name: String,
    pub temporary: bool,
    pub credentials: S3Credentials,
    pub region: String,
    pub endpoint: Option<String>,
    pub use_ssl: Option<bool>,
    pub url_style: Option<S3UrlStyle>,
    pub scope: Option<String>,
}

impl S3SecretConfig {
    pub fn new(
        name: impl Into<String>,
        region: impl Into<String>,
        credentials: S3Credentials,
    ) -> Self {
        Self {
            name: name.into(),
            temporary: false,
            credentials,
            region: region.into(),
            endpoint: None,
            use_ssl: None,
            url_style: None,
            scope: None,
        }
    }

    pub fn temporary(mut self, temporary: bool) -> Self {
        self.temporary = temporary;
        self
    }

    pub fn endpoint(mut self, endpoint: impl Into<String>) -> Self {
        self.endpoint = Some(endpoint.into());
        self
    }

    pub fn use_ssl(mut self, use_ssl: bool) -> Self {
        self.use_ssl = Some(use_ssl);
        self
    }

    pub fn url_style(mut self, url_style: S3UrlStyle) -> Self {
        self.url_style = Some(url_style);
        self
    }

    pub fn scope(mut self, scope: impl Into<String>) -> Self {
        self.scope = Some(scope.into());
        self
    }

    pub fn validate(&self) -> Result<()> {
        validate_identifier(&self.name, "secret name")?;
        if self.region.trim().is_empty() {
            return Err(Error::InvalidConfig("S3 region must not be empty".into()));
        }
        validate_no_control_chars(&self.region, "S3 region")?;

        if let S3Credentials::Static {
            access_key_id,
            secret_access_key,
            session_token,
        } = &self.credentials
        {
            if access_key_id.trim().is_empty() {
                return Err(Error::InvalidConfig(
                    "S3 access_key_id must not be empty".into(),
                ));
            }
            if secret_access_key.trim().is_empty() {
                return Err(Error::InvalidConfig(
                    "S3 secret_access_key must not be empty".into(),
                ));
            }
            validate_no_control_chars(access_key_id, "S3 access_key_id")?;
            validate_no_control_chars(secret_access_key, "S3 secret_access_key")?;
            if let Some(token) = session_token {
                validate_no_control_chars(token, "S3 session_token")?;
            }
        }

        if let Some(endpoint) = &self.endpoint {
            if endpoint.trim().is_empty() {
                return Err(Error::InvalidConfig(
                    "S3 endpoint must not be empty when specified".into(),
                ));
            }
            validate_no_control_chars(endpoint, "S3 endpoint")?;
        }
        if let Some(scope) = &self.scope {
            if scope.trim().is_empty() {
                return Err(Error::InvalidConfig(
                    "S3 scope must not be empty when specified".into(),
                ));
            }
            validate_no_control_chars(scope, "S3 scope")?;
        }
        Ok(())
    }

    /// Render the `CREATE OR REPLACE [TEMP] SECRET` statement.
    pub fn to_sql(&self) -> Result<String> {
        self.validate()?;
        let ident = quote_ident(&self.name)?;
        let temp_kw = if self.temporary { "TEMP " } else { "" };

        let mut opts = vec!["TYPE S3".to_string()];
        match &self.credentials {
            S3Credentials::Static {
                access_key_id,
                secret_access_key,
                session_token,
            } => {
                opts.push("PROVIDER CONFIG".to_string());
                opts.push(format!("KEY_ID {}", quote_literal(access_key_id)));
                opts.push(format!("SECRET {}", quote_literal(secret_access_key)));
                if let Some(token) = session_token {
                    opts.push(format!("SESSION_TOKEN {}", quote_literal(token)));
                }
            }
            S3Credentials::CredentialChain => {
                opts.push("PROVIDER credential_chain".to_string());
            }
            S3Credentials::Anonymous => {}
        }

        opts.push(format!("REGION {}", quote_literal(&self.region)));

        if let Some(endpoint) = &self.endpoint {
            opts.push(format!("ENDPOINT {}", quote_literal(endpoint)));
        }
        if let Some(use_ssl) = self.use_ssl {
            opts.push(format!("USE_SSL {use_ssl}"));
        }
        if let Some(url_style) = self.url_style {
            opts.push(format!(
                "URL_STYLE {}",
                quote_literal(url_style.as_sql_str())
            ));
        }
        if let Some(scope) = &self.scope {
            opts.push(format!("SCOPE {}", quote_literal(scope)));
        }

        Ok(format!(
            "CREATE OR REPLACE {temp_kw}SECRET {ident} ({});",
            opts.join(", ")
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn redacts_static_credentials_in_debug() {
        let creds = S3Credentials::Static {
            access_key_id: "AKIA_TEST".into(),
            secret_access_key: "super-secret-value".into(),
            session_token: Some("tok-123".into()),
        };
        let dbg = format!("{creds:?}");
        assert!(dbg.contains("AKIA_TEST"));
        assert!(!dbg.contains("super-secret-value"));
        assert!(!dbg.contains("tok-123"));
        assert!(dbg.contains("<redacted>"));
    }

    #[test]
    fn renders_minio_static_secret_sql() {
        let cfg = S3SecretConfig::new(
            "duckdb_objfs_s3",
            "us-east-1",
            S3Credentials::Static {
                access_key_id: "minioadmin".into(),
                secret_access_key: "miniosecret".into(),
                session_token: None,
            },
        )
        .endpoint("127.0.0.1:9000")
        .use_ssl(false)
        .url_style(S3UrlStyle::Path)
        .scope("s3://my-bucket/duckdb-data");

        assert_eq!(
            cfg.to_sql().unwrap(),
            "CREATE OR REPLACE SECRET \"duckdb_objfs_s3\" (TYPE S3, PROVIDER CONFIG, KEY_ID 'minioadmin', SECRET 'miniosecret', REGION 'us-east-1', ENDPOINT '127.0.0.1:9000', USE_SSL false, URL_STYLE 'path', SCOPE 's3://my-bucket/duckdb-data');"
        );
    }

    #[test]
    fn renders_credential_chain_temp_secret_sql() {
        let cfg = S3SecretConfig::new("s3_irsa", "us-west-2", S3Credentials::CredentialChain)
            .temporary(true)
            .scope("s3://prod-bucket");
        assert_eq!(
            cfg.to_sql().unwrap(),
            "CREATE OR REPLACE TEMP SECRET \"s3_irsa\" (TYPE S3, PROVIDER credential_chain, REGION 'us-west-2', SCOPE 's3://prod-bucket');"
        );
    }

    #[test]
    fn rejects_empty_region_or_static_keys() {
        let empty_region = S3SecretConfig::new("s", " ", S3Credentials::Anonymous);
        assert!(empty_region.to_sql().is_err());

        let empty_secret = S3SecretConfig::new(
            "s",
            "us-east-1",
            S3Credentials::Static {
                access_key_id: "key".into(),
                secret_access_key: "".into(),
                session_token: None,
            },
        );
        assert!(empty_secret.to_sql().is_err());
    }
}
