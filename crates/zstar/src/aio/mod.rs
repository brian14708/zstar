//! Runtime-neutral asynchronous archive operations.
//!
//! Enable the `async` feature to use these types with the `futures` I/O traits.
//!
//! ```rust
//! use zstar::aio::{Archive, Writer};
//!
//! # futures_executor::block_on(async {
//! let mut writer = Writer::new(Vec::new())?;
//! writer.add_bytes("hello.txt", b"hello").await?;
//! writer.finish().await?;
//!
//! let archive = Archive::from_bytes(writer.into_inner()).await?;
//! let file = archive.by_name("hello.txt").await?;
//! let mut buf = [0; 2];
//! file.read_exact_at(&mut buf, 3).await?;
//! assert_eq!(&buf, b"lo");
//! assert_eq!(file.position(), 0);
//! # Ok::<(), zstar::Error>(())
//! # }).unwrap();
//! ```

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
/// Pass an async function taking `&str` and returning `Result<S>` for any
/// [`Source`] to [`Archive::with_resolver`], or implement this trait.
pub trait ExternalResolver: Send + Sync {
    /// The complete decoded object containing the extent.
    type Source: Source;

    /// Open the immutable object identified by the locator for range reads.
    ///
    /// # Errors
    /// Returns locator validation, availability, transport, or snapshot errors.
    fn open(&self, locator: &str) -> impl Future<Output = Result<Self::Source>> + Send;
}

// Give each locator lifetime its own Send future so an async fn can
// borrow the locator across an await without boxing the future.
trait ResolverFn<'a>: Fn(&'a str) -> Self::Fut {
    type Source: Source;
    type Fut: Future<Output = Result<Self::Source>> + Send;
}

impl<'a, F, S, Fut> ResolverFn<'a> for F
where
    F: Fn(&'a str) -> Fut,
    S: Source,
    Fut: Future<Output = Result<S>> + Send,
{
    type Source = S;
    type Fut = Fut;
}

impl<F, S> ExternalResolver for F
where
    F: for<'a> ResolverFn<'a, Source = S> + Send + Sync,
    S: Source,
{
    type Source = S;

    fn open(&self, locator: &str) -> impl Future<Output = Result<S>> + Send {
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

    fn open(&self, _locator: &str) -> impl Future<Output = Result<Self::Source>> + Send {
        std::future::ready(Err(crate::Error::new(
            crate::ErrorKind::UnsupportedFeature,
            "external content requires a resolver",
        )))
    }
}

/// The asynchronous counterpart of [`crate::Source`]. All reads must
/// use the same version of the object for the lifetime of this source.
///
/// Adapters must release in-flight resources when a read future is dropped.
///
/// Implemented for `Bytes`, returning shared views of its backing storage.
/// Use [`SeekSource`] to adapt an `AsyncRead + AsyncSeek` reader.
/// Backing storage belongs to the caller's source budget.
/// References, `Box`, and `Arc` forward to the wrapped source.
/// Implement [`Self::read_range`] with `async fn` and a `Send` future.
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
    fn read_range(&self, range: Range<u64>) -> impl Future<Output = Result<Bytes>> + Send;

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
