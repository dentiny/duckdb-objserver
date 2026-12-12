//! Payload shared by every [`crate::Error`] variant.

use std::{fmt, panic::Location, sync::Arc};

/// Whether a failed operation is worth retrying.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ErrorStatus {
    /// May resolve on retry (e.g. transient I/O timeout, interruption, or server restart).
    Temporary,
    /// Cannot be resolved by retrying (e.g. invalid configuration or SQL syntax error).
    Permanent,
}

impl fmt::Display for ErrorStatus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Temporary => write!(f, "temporary"),
            Self::Permanent => write!(f, "permanent"),
        }
    }
}

/// Message, retryability, source error, and call site that produced an error.
#[derive(Clone, Debug)]
pub struct ErrorStruct {
    /// Human-readable error message.
    pub message: String,
    /// Retryability classification.
    pub status: ErrorStatus,
    /// Underlying cause wrapped in `Arc` so [`crate::Error`] remains `Clone`.
    pub source: Option<Arc<dyn std::error::Error + Send + Sync + 'static>>,
    /// Source file, line, and column where the error was constructed.
    pub location: Option<String>,
}

impl fmt::Display for ErrorStruct {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} ({})", self.message, self.status)?;
        if let Some(location) = &self.location {
            write!(f, " at {location}")?;
        }
        if let Some(source) = &self.source {
            write!(f, ", caused by: {source}")?;
        }
        Ok(())
    }
}

impl ErrorStruct {
    /// Construct a new error payload, capturing the caller's source location.
    #[must_use]
    #[track_caller]
    pub fn new(message: impl Into<String>, status: ErrorStatus) -> Self {
        let location = Location::caller();
        Self {
            message: message.into(),
            status,
            source: None,
            location: Some(format!(
                "{}:{}:{}",
                location.file(),
                location.line(),
                location.column()
            )),
        }
    }

    /// Attach an underlying cause.
    ///
    /// # Panics
    ///
    /// Panics if a source error has already been set.
    #[must_use]
    pub fn with_source(mut self, source: impl std::error::Error + Send + Sync + 'static) -> Self {
        assert!(self.source.is_none(), "the source error has been set");
        self.source = Some(Arc::new(source));
        self
    }

    /// Return the underlying cause, for downcasting to a concrete error type.
    #[must_use]
    pub fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.source
            .as_deref()
            .map(|source| source as &(dyn std::error::Error + 'static))
    }
}
