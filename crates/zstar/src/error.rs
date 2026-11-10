use std::{error::Error as StdError, fmt, io};

/// The scope and cause of a failed operation.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
#[non_exhaustive]
pub enum ErrorKind {
    /// The input does not have a recognized Zstar footer.
    NotZstar,
    /// Footer bounds or length fields are inconsistent.
    MalformedFooter,
    /// Archive metadata violates the core schema or CBOR profile.
    MalformedMetadata,
    /// A data source is not a valid independent Zstandard frame.
    MalformedFrame,
    /// The footer or manifest declares an unsupported format version.
    UnsupportedVersion,
    /// A required archive feature is unsupported.
    UnsupportedFeature,
    /// A frame checksum does not match the covered bytes.
    IntegrityFailure,
    /// The requested archive entry or source object does not exist.
    NotFound,
    /// A path, range, member kind, or writer setting is invalid.
    InvalidRequest,
    /// An operation exceeds a configured limit or cannot allocate memory.
    ResourceLimit,
    /// Source or output I/O failed, or an immutable snapshot changed.
    Transport,
}

/// An error with a stable category and diagnostic context.
#[derive(Debug)]
pub struct Error {
    kind: ErrorKind,
    message: String,
    source: Option<Box<dyn StdError + Send + Sync + 'static>>,
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl StdError for Error {
    fn source(&self) -> Option<&(dyn StdError + 'static)> {
        self.source.as_deref().map(|source| source as &dyn StdError)
    }
}

impl Error {
    /// Construct a categorized error, including errors from custom sources.
    #[cold]
    #[must_use]
    pub fn new(kind: ErrorKind, message: impl Into<String>) -> Self {
        Self {
            kind,
            message: message.into(),
            source: None,
        }
    }

    /// Construct a categorized error while retaining its underlying cause.
    /// Accepts standard errors and already boxed errors without discarding
    /// their concrete types or source chains.
    #[cold]
    #[must_use]
    pub fn with_source(
        kind: ErrorKind,
        message: impl Into<String>,
        source: impl Into<Box<dyn StdError + Send + Sync + 'static>>,
    ) -> Self {
        Self {
            kind,
            message: message.into(),
            source: Some(source.into()),
        }
    }

    /// Returns the error category, independent of its diagnostic text.
    #[must_use]
    pub const fn kind(&self) -> ErrorKind {
        self.kind
    }

    pub(crate) const fn with_kind(mut self, kind: ErrorKind) -> Self {
        self.kind = kind;
        self
    }

    fn io_kind(&self) -> io::ErrorKind {
        let mut source = StdError::source(self);
        while let Some(error) = source {
            if let Some(error) = error.downcast_ref::<io::Error>() {
                return error.kind();
            }
            source = error.source();
        }
        io::ErrorKind::Other
    }
}

impl From<io::Error> for Error {
    fn from(source: io::Error) -> Self {
        match source.downcast::<Self>() {
            Ok(error) => error,
            Err(source) => Self::with_source(ErrorKind::Transport, source.to_string(), source),
        }
    }
}

impl From<Error> for io::Error {
    fn from(error: Error) -> Self {
        let kind = match error.kind {
            ErrorKind::NotFound => io::ErrorKind::NotFound,
            ErrorKind::InvalidRequest => io::ErrorKind::InvalidInput,
            ErrorKind::ResourceLimit => io::ErrorKind::OutOfMemory,
            ErrorKind::Transport => error.io_kind(),
            _ => io::ErrorKind::InvalidData,
        };
        Self::new(kind, error)
    }
}

/// The result of an archive operation.
pub type Result<T> = std::result::Result<T, Error>;

pub(crate) fn malformed(message: impl Into<String>) -> Error {
    Error::new(ErrorKind::MalformedMetadata, message)
}

pub(crate) fn invalid(message: impl Into<String>) -> Error {
    Error::new(ErrorKind::InvalidRequest, message)
}

pub(crate) fn not_directory(path: &str, message: impl Into<String>) -> Error {
    Error::with_source(
        ErrorKind::InvalidRequest,
        message,
        io::Error::new(io::ErrorKind::NotADirectory, path.to_owned()),
    )
}

pub(crate) fn transport(message: &str) -> Error {
    Error::new(ErrorKind::Transport, message)
}

pub(crate) fn limit(message: &str) -> Error {
    Error::new(ErrorKind::ResourceLimit, message)
}

pub(crate) fn add(a: u64, b: u64) -> Result<u64> {
    a.checked_add(b)
        .ok_or_else(|| malformed("integer overflow"))
}

#[cfg(test)]
mod tests {
    use super::{Error, ErrorKind, StdError, io};

    #[test]
    fn display_keeps_context_and_source_preserves_the_cause() {
        let cause = io::Error::from(io::ErrorKind::TimedOut);
        let error = Error::with_source(ErrorKind::Transport, "range read failed", cause);
        assert_eq!(error.to_string(), "range read failed");
        let source = error.source().unwrap().downcast_ref::<io::Error>().unwrap();
        assert_eq!(source.kind(), io::ErrorKind::TimedOut);
        assert_eq!(io::Error::from(error).kind(), io::ErrorKind::TimedOut);
    }
}
