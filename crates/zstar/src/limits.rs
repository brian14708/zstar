use crate::{Error, ErrorKind, Result, error::limit};

/// Local resource policy. These limits are not wire-format maxima.
///
/// Frame and read limits apply to individual frames and range requests.
/// Metadata counts bound directory descriptors, entries, extents, and CBOR values.
///
/// Override individual fields with struct update syntax.
/// `Limits { max_frame_bytes: 32 << 20, ..Limits::default() }`.
#[derive(Clone, Debug, Eq, PartialEq)]
#[expect(
    clippy::exhaustive_structs,
    reason = "support struct updates from Default"
)]
pub struct Limits {
    /// Maximum encoded bytes, decoded bytes, and Zstandard window bytes for each frame.
    /// For metadata, the encoded cap includes the wrapper header. Defaults to 64 MiB.
    pub max_frame_bytes: u64,
    /// Maximum bytes returned by one positional or streaming read. Defaults to 64 MiB.
    pub max_read_bytes: u64,
    /// Maximum entry-page descriptors in an archive.
    pub max_pages: u64,
    /// Maximum entries per page and across a complete metadata scan.
    pub max_entries: u64,
    /// Maximum extents in one entry.
    pub max_extents: u64,
    /// Maximum CBOR items in one decoded metadata payload.
    pub max_items: u64,
    /// Maximum CBOR nesting depth. The implementation also caps this at 128.
    pub max_depth: u32,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            max_frame_bytes: 64 << 20,
            max_read_bytes: 64 << 20,
            max_pages: 1_000_000,
            max_entries: 1_000_000,
            max_extents: 1_000_000,
            max_items: 4_000_000,
            max_depth: 64,
        }
    }
}

pub(crate) fn check(value: u64, maximum: u64, name: &str) -> Result<()> {
    if value > maximum {
        Err(limit(name))
    } else {
        Ok(())
    }
}

pub(crate) fn address(value: u64) -> Result<usize> {
    usize::try_from(value).map_err(|_| limit("value exceeds host address space"))
}

/// Allocate an empty vector without aborting on a capacity or allocation failure.
pub(crate) fn allocate<T>(capacity: usize, message: &'static str) -> Result<Vec<T>> {
    let mut values = Vec::new();
    values
        .try_reserve_exact(capacity)
        .map_err(|source| Error::with_source(ErrorKind::ResourceLimit, message, source))?;
    Ok(values)
}
