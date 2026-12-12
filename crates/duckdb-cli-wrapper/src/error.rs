//! Error types for `duckdb-cli-wrapper`.

use std::{fmt, io, path::Path};

use crate::error_struct::{ErrorStatus, ErrorStruct};

/// Result type for `duckdb-cli-wrapper`.
pub type Result<T> = std::result::Result<T, Error>;

/// Errors returned by `duckdb-cli-wrapper`.
#[derive(Clone, Debug)]
pub enum Error {
    /// Caller supplied an invalid configuration value.
    InvalidConfig(ErrorStruct),

    /// Failed to spawn the `duckdb` CLI binary.
    Spawn(ErrorStruct),

    /// I/O error communicating with the `duckdb` subprocess.
    Io(ErrorStruct),

    /// Executing SQL failed inside the `duckdb` CLI subprocess.
    Sql(ErrorStruct),

    /// Failed to parse JSON output from `duckdb`.
    Json(ErrorStruct),

    /// Subprocess exited unexpectedly before completing the command.
    ProcessExited {
        status: Option<i32>,
        inner: ErrorStruct,
    },

    /// Attempted to use a session that is already closed.
    Closed(ErrorStruct),
}

impl Error {
    #[must_use]
    #[track_caller]
    pub fn invalid_config(message: impl Into<String>) -> Self {
        Self::InvalidConfig(ErrorStruct::new(message, ErrorStatus::Permanent))
    }

    #[must_use]
    #[track_caller]
    pub fn spawn(bin: &Path, source: io::Error) -> Self {
        Self::Spawn(
            ErrorStruct::new(
                format!("failed to spawn duckdb binary at {}", bin.display()),
                ErrorStatus::Permanent,
            )
            .with_source(source),
        )
    }

    #[must_use]
    #[track_caller]
    pub fn sql(message: impl Into<String>) -> Self {
        Self::Sql(ErrorStruct::new(message, ErrorStatus::Permanent))
    }

    #[must_use]
    #[track_caller]
    pub fn json(source: serde_json::Error) -> Self {
        Self::Json(
            ErrorStruct::new(
                "failed to parse JSON output from duckdb",
                ErrorStatus::Permanent,
            )
            .with_source(source),
        )
    }

    #[must_use]
    #[track_caller]
    pub fn process_exited(status: Option<i32>, stderr: impl Into<String>) -> Self {
        let stderr = stderr.into();
        let msg = if stderr.is_empty() {
            format!("duckdb process exited unexpectedly (status={status:?})")
        } else {
            format!("duckdb process exited unexpectedly (status={status:?}): {stderr}")
        };
        Self::ProcessExited {
            status,
            inner: ErrorStruct::new(msg, ErrorStatus::Temporary),
        }
    }

    #[must_use]
    #[track_caller]
    pub fn closed() -> Self {
        Self::Closed(ErrorStruct::new(
            "duckdb session is already closed",
            ErrorStatus::Permanent,
        ))
    }

    #[must_use]
    pub const fn inner(&self) -> &ErrorStruct {
        match self {
            Self::InvalidConfig(inner)
            | Self::Spawn(inner)
            | Self::Io(inner)
            | Self::Sql(inner)
            | Self::Json(inner)
            | Self::ProcessExited { inner, .. }
            | Self::Closed(inner) => inner,
        }
    }

    #[must_use]
    pub const fn status(&self) -> ErrorStatus {
        self.inner().status
    }

    #[must_use]
    pub fn location(&self) -> Option<&str> {
        self.inner().location.as_deref()
    }

    #[must_use]
    pub fn as_io_error(&self) -> Option<&io::Error> {
        self.inner().source()?.downcast_ref::<io::Error>()
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.inner())
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.inner().source()
    }
}

impl From<duckdb_util::Error> for Error {
    #[track_caller]
    fn from(source: duckdb_util::Error) -> Self {
        match source {
            duckdb_util::Error::InvalidConfig(message) => Self::invalid_config(message),
        }
    }
}

impl From<io::Error> for Error {
    #[track_caller]
    fn from(source: io::Error) -> Self {
        let status = match source.kind() {
            io::ErrorKind::Interrupted
            | io::ErrorKind::WouldBlock
            | io::ErrorKind::TimedOut
            | io::ErrorKind::BrokenPipe => ErrorStatus::Temporary,
            _ => ErrorStatus::Permanent,
        };
        Self::Io(ErrorStruct::new("io error", status).with_source(source))
    }
}
