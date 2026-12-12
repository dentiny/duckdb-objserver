use crate::error::{Error, Result};

/// Escape and single-quote a SQL string literal.
pub(crate) fn quote_literal(value: &str) -> String {
    format!("'{}'", value.replace('\'', "''"))
}

/// Escape and double-quote a SQL identifier.
pub(crate) fn quote_ident(ident: &str) -> Result<String> {
    validate_identifier(ident, "identifier")?;
    Ok(format!("\"{}\"", ident.replace('"', "\"\"")))
}

/// Validate that a SQL identifier is non-empty and free of control characters.
pub(crate) fn validate_identifier(ident: &str, field: &str) -> Result<()> {
    let trimmed = ident.trim();
    if trimmed.is_empty() {
        return Err(Error::InvalidConfig(format!("{field} must not be empty")));
    }
    if trimmed.chars().any(|c| c.is_control()) {
        return Err(Error::InvalidConfig(format!(
            "{field} must not contain control characters"
        )));
    }
    Ok(())
}

/// Validate that a string does not contain newlines or control characters.
pub(crate) fn validate_no_control_chars(value: &str, field: &str) -> Result<()> {
    if value.chars().any(|c| c.is_control()) {
        return Err(Error::InvalidConfig(format!(
            "{field} must not contain control characters"
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn quote_literal_escapes_single_quotes() {
        assert_eq!(quote_literal("abc"), "'abc'");
        assert_eq!(quote_literal("o'reilly"), "'o''reilly'");
    }

    #[test]
    fn quote_ident_escapes_double_quotes() {
        assert_eq!(quote_ident("objdb").unwrap(), "\"objdb\"");
        assert_eq!(quote_ident("a\"b").unwrap(), "\"a\"\"b\"");
        assert!(quote_ident("   ").is_err());
    }
}
