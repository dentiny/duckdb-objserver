use std::fmt;
use std::path::PathBuf;

use crate::error::{Error, Result};
use crate::sql::{quote_ident, quote_literal, validate_identifier, validate_no_control_chars};

/// Server-side configuration for `CALL quack_serve(...)`.
#[derive(Clone, PartialEq, Eq)]
pub struct QuackServeConfig {
    /// Listen URI using the `quack:` scheme, e.g. `"quack:0.0.0.0:9494"`.
    pub listen_uri: String,
    pub allow_other_hostname: bool,
    /// Authentication token (minimum 4 characters, redacted in `Debug`).
    pub token: String,
    pub disable_ssl: bool,
    pub ssl_cert_file: Option<PathBuf>,
    pub ssl_key_file: Option<PathBuf>,
}

impl fmt::Debug for QuackServeConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("QuackServeConfig")
            .field("listen_uri", &self.listen_uri)
            .field("allow_other_hostname", &self.allow_other_hostname)
            .field("token", &"<redacted>")
            .field("disable_ssl", &self.disable_ssl)
            .field("ssl_cert_file", &self.ssl_cert_file)
            .field("ssl_key_file", &self.ssl_key_file)
            .finish()
    }
}

impl QuackServeConfig {
    pub fn new(listen_uri: impl Into<String>, token: impl Into<String>) -> Self {
        Self {
            listen_uri: listen_uri.into(),
            allow_other_hostname: false,
            token: token.into(),
            disable_ssl: true,
            ssl_cert_file: None,
            ssl_key_file: None,
        }
    }

    pub fn allow_other_hostname(mut self, allow: bool) -> Self {
        self.allow_other_hostname = allow;
        self
    }

    pub fn disable_ssl(mut self, disable_ssl: bool) -> Self {
        self.disable_ssl = disable_ssl;
        self
    }

    pub fn ssl_files(mut self, cert: PathBuf, key: PathBuf) -> Self {
        self.ssl_cert_file = Some(cert);
        self.ssl_key_file = Some(key);
        self.disable_ssl = false;
        self
    }

    pub fn validate(&self) -> Result<()> {
        validate_quack_uri(&self.listen_uri, "listen_uri")?;
        validate_token(&self.token)?;
        if self.ssl_cert_file.is_some() != self.ssl_key_file.is_some() {
            return Err(Error::InvalidConfig(
                "ssl_cert_file and ssl_key_file must both be set or both omitted".into(),
            ));
        }
        Ok(())
    }

    pub fn to_serve_sql(&self) -> Result<String> {
        self.validate()?;
        let mut args = vec![
            quote_literal(&self.listen_uri),
            format!("allow_other_hostname = {}", self.allow_other_hostname),
            format!("token = {}", quote_literal(&self.token)),
            format!("disable_ssl = {}", self.disable_ssl),
        ];

        if let (Some(cert), Some(key)) = (&self.ssl_cert_file, &self.ssl_key_file) {
            let cert_str = cert
                .to_str()
                .ok_or_else(|| Error::InvalidConfig("ssl_cert_file must be valid UTF-8".into()))?;
            let key_str = key
                .to_str()
                .ok_or_else(|| Error::InvalidConfig("ssl_key_file must be valid UTF-8".into()))?;
            validate_no_control_chars(cert_str, "ssl_cert_file")?;
            validate_no_control_chars(key_str, "ssl_key_file")?;
            args.push(format!("ssl_cert_file = {}", quote_literal(cert_str)));
            args.push(format!("ssl_key_file = {}", quote_literal(key_str)));
        }

        Ok(format!("CALL quack_serve({});", args.join(", ")))
    }

    pub fn to_stop_sql(&self) -> Result<String> {
        validate_quack_uri(&self.listen_uri, "listen_uri")?;
        Ok(format!(
            "CALL quack_stop({});",
            quote_literal(&self.listen_uri)
        ))
    }
}

/// Metadata returned by `CALL quack_serve(...)`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QuackServeInfo {
    pub listen_uri: String,
    pub http_url: Option<String>,
}

/// Client-side configuration for attaching to a remote `quack` server.
#[derive(Clone, PartialEq, Eq)]
pub struct QuackAttachConfig {
    /// Remote server URI, e.g. `"quack:duckdb-objserver:9494"`.
    pub endpoint_uri: String,
    /// Local catalog alias (default `"remote"`).
    pub alias: String,
    /// Authentication token (redacted in `Debug`).
    pub token: String,
    /// Disable SSL for cluster-internal ClusterIP connections (default `true`).
    pub disable_ssl: bool,
    /// Whether to execute `CONNECT <alias>;` after `ATTACH` to route the full session.
    pub connect: bool,
    /// Optional heartbeat timeout in seconds.
    pub heartbeat_timeout: Option<u64>,
}

impl fmt::Debug for QuackAttachConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("QuackAttachConfig")
            .field("endpoint_uri", &self.endpoint_uri)
            .field("alias", &self.alias)
            .field("token", &"<redacted>")
            .field("disable_ssl", &self.disable_ssl)
            .field("connect", &self.connect)
            .field("heartbeat_timeout", &self.heartbeat_timeout)
            .finish()
    }
}

impl QuackAttachConfig {
    pub fn new(endpoint_uri: impl Into<String>, token: impl Into<String>) -> Self {
        Self {
            endpoint_uri: endpoint_uri.into(),
            alias: "remote".to_string(),
            token: token.into(),
            disable_ssl: true,
            connect: true,
            heartbeat_timeout: None,
        }
    }

    pub fn alias(mut self, alias: impl Into<String>) -> Self {
        self.alias = alias.into();
        self
    }

    pub fn disable_ssl(mut self, disable_ssl: bool) -> Self {
        self.disable_ssl = disable_ssl;
        self
    }

    pub fn connect(mut self, connect: bool) -> Self {
        self.connect = connect;
        self
    }

    pub fn heartbeat_timeout(mut self, seconds: u64) -> Self {
        self.heartbeat_timeout = Some(seconds);
        self
    }

    pub fn validate(&self) -> Result<()> {
        validate_quack_uri(&self.endpoint_uri, "endpoint_uri")?;
        validate_identifier(&self.alias, "quack attach alias")?;
        validate_token(&self.token)?;
        Ok(())
    }

    pub fn to_attach_sql(&self) -> Result<Vec<String>> {
        self.validate()?;
        let alias_ident = quote_ident(&self.alias)?;
        let mut opts = vec![
            format!("TOKEN {}", quote_literal(&self.token)),
            format!("DISABLE_SSL {}", self.disable_ssl),
        ];
        if let Some(timeout) = self.heartbeat_timeout {
            opts.push(format!("HEARTBEAT_TIMEOUT {timeout}"));
        }

        let mut stmts = vec![format!(
            "ATTACH {} AS {alias_ident} ({});",
            quote_literal(&self.endpoint_uri),
            opts.join(", ")
        )];
        if self.connect {
            stmts.push(format!("CONNECT {alias_ident};"));
        }
        Ok(stmts)
    }

    pub fn to_detach_sql(&self) -> Result<String> {
        let alias_ident = quote_ident(&self.alias)?;
        Ok(format!("DETACH {alias_ident};"))
    }
}

fn validate_quack_uri(uri: &str, field: &str) -> Result<()> {
    if !uri.starts_with("quack:") || uri.len() <= "quack:".len() {
        return Err(Error::InvalidConfig(format!(
            "{field} must start with 'quack:' and include a host (got {uri:?})"
        )));
    }
    validate_no_control_chars(uri, field)
}

fn validate_token(token: &str) -> Result<()> {
    if token.len() < 4 {
        return Err(Error::InvalidConfig(
            "quack authentication token must be at least 4 characters".into(),
        ));
    }
    validate_no_control_chars(token, "quack token")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn redacts_tokens_in_debug() {
        let serve = QuackServeConfig::new("quack:0.0.0.0:9494", "very-secret-token");
        assert!(!format!("{serve:?}").contains("very-secret-token"));

        let attach = QuackAttachConfig::new("quack:duckdb-objserver:9494", "very-secret-token");
        assert!(!format!("{attach:?}").contains("very-secret-token"));
    }

    #[test]
    fn renders_serve_and_stop_sql() {
        let serve = QuackServeConfig::new("quack:0.0.0.0:9494", "s3cr3t")
            .allow_other_hostname(true)
            .disable_ssl(true);

        assert_eq!(
            serve.to_serve_sql().unwrap(),
            "CALL quack_serve('quack:0.0.0.0:9494', allow_other_hostname = true, token = 's3cr3t', disable_ssl = true);"
        );
        assert_eq!(
            serve.to_stop_sql().unwrap(),
            "CALL quack_stop('quack:0.0.0.0:9494');"
        );
    }

    #[test]
    fn renders_attach_and_connect_sql() {
        let attach = QuackAttachConfig::new("quack:duckdb-objserver:9494", "s3cr3t")
            .alias("srv")
            .disable_ssl(true)
            .heartbeat_timeout(30);

        assert_eq!(
            attach.to_attach_sql().unwrap(),
            vec![
                "ATTACH 'quack:duckdb-objserver:9494' AS \"srv\" (TOKEN 's3cr3t', DISABLE_SSL true, HEARTBEAT_TIMEOUT 30);",
                "CONNECT \"srv\";",
            ]
        );
    }

    #[test]
    fn rejects_short_token_or_bad_uri() {
        assert!(QuackServeConfig::new("http://localhost:9494", "abcd")
            .to_serve_sql()
            .is_err());
        assert!(QuackServeConfig::new("quack:localhost", "abc")
            .to_serve_sql()
            .is_err());
    }
}
