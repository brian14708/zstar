//! Synchronous range sources and archive operations. No runtime is required.

use std::ops::Range;

use bytes::Bytes;

use crate::Result;

mod archive;
mod seek_source;
mod writer;

pub use archive::{Archive, EntryReader, Member};
pub use seek_source::SeekSource;
pub use writer::Writer;

/// Opens immutable decoded sources by opaque locator.
///
/// Every successful open of a locator must expose the same length and
/// decoded bytes, even across archive reopens. Fail if the original object
/// is unavailable. Changed content requires a different locator.
///
/// Pass a function or closure taking `&str` and returning `Result<S>` for
/// any [`Source`] to [`Archive::with_resolver`], or implement this trait.
pub trait ExternalResolver: Send + Sync {
    /// The complete decoded object containing the extent.
    type Source: Source;

    /// Open the immutable object identified by the locator for range reads.
    ///
    /// # Errors
    /// Returns locator validation, availability, transport, or snapshot errors.
    fn open(&self, locator: &str) -> Result<Self::Source>;
}

impl<F, S> ExternalResolver for F
where
    F: Fn(&str) -> Result<S> + Send + Sync,
    S: Source,
{
    type Source = S;

    fn open(&self, locator: &str) -> Result<S> {
        self(locator)
    }
}

/// The default resolver rejects reads that need external data.
#[derive(Clone, Copy, Debug, Default)]
#[expect(
    clippy::exhaustive_structs,
    reason = "stateless resolver with a public unit constructor"
)]
pub struct NoExternalResolver;

impl ExternalResolver for NoExternalResolver {
    type Source = Bytes;

    fn open(&self, _locator: &str) -> Result<Self::Source> {
        Err(crate::Error::new(
            crate::ErrorKind::UnsupportedFeature,
            "external content requires a resolver",
        ))
    }
}

/// Positional reads from one immutable object of known size.
///
/// All reads must use the same version of the object for the lifetime of
/// this source. Pin a version or fail on replacement, even if the size stays
/// the same. Each adapter owns its transport and bounds its internal buffering.
/// Errors can be constructed from `std::io::Error`.
///
/// Implemented for `Bytes`, returning shared views of its backing storage.
/// Use [`SeekSource`] to adapt a reader that implements `Read + Seek`.
/// Backing storage belongs to the caller's source budget.
/// References, `Box`, and `Arc` forward to the wrapped source.
pub trait Source: Send + Sync {
    /// Fixed size in bytes, established when the source is opened.
    #[must_use]
    fn size(&self) -> u64;

    /// Read exactly the bytes in the half-open `range` without moving a
    /// shared cursor. An empty range is valid at any offset through EOF.
    ///
    /// # Errors
    /// Reject reversed or out-of-bounds ranges with `ErrorKind::InvalidRequest`.
    /// Report short reads, transport failures, object changes and resource limits.
    fn read_range(&self, range: Range<u64>) -> Result<Bytes>;

    /// Maximum bytes per source request, unlimited by default. The reader
    /// caps footer prefetching and checks required reads against this limit.
    #[must_use]
    fn max_range_bytes(&self) -> u64 {
        u64::MAX
    }

    /// Report an already detected change so cached reads fail across handles.
    /// This must be nonblocking and perform no I/O. Immutable sources can
    /// use the default.
    ///
    /// # Errors
    /// Return a transport error once the source is no longer usable.
    fn check_valid(&self) -> Result<()> {
        Ok(())
    }
}
