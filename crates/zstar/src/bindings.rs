//! Internal access for language bindings built with the same version of the crate.

use std::sync::Arc;

#[cfg(feature = "async")]
use crate::aio;
use crate::{Archive, Entry, ExternalResolver, Result, Source, WriteEntry, core, driver};

#[must_use]
pub fn is_valid_path(path: &str) -> bool {
    crate::metadata::is_valid_path(path)
}

/// A batch of metadata from a single page, possibly ending in a scan error.
pub type Batch = Vec<Result<Arc<Entry>>>;

fn batch(
    first: Result<core::PageEntry>,
    cursor: &mut core::Entries,
    source: &impl core::ReadSource,
) -> Batch {
    // Only the first item may fetch a page. A scoped scan can skip the
    // physical last entry, so comparing paths to page separators is insufficient.
    std::iter::once(first)
        .chain(std::iter::from_fn(|| cursor.pop(source)))
        .take(64)
        .map(|item| item.map(Arc::from))
        .collect()
}

/// Iterate over metadata without reading ahead to another page.
pub fn entry_batches<S: Source, U: ExternalResolver>(
    archive: &Archive<S, U>,
    path: &str,
    max_depth: Option<usize>,
) -> impl Iterator<Item = Batch> + use<S, U> {
    let archive = archive.clone();
    let mut cursor = archive.inner.core.entries(path, max_depth);
    std::iter::from_fn(move || {
        let source = archive.io(None);
        let first = driver::poll_ready(cursor.next(&source)).transpose()?;
        Some(batch(first, &mut cursor, &source))
    })
}

/// Stream metadata without reading ahead to another page.
#[cfg(feature = "async")]
pub fn async_entry_batches<S: aio::Source, U: aio::ExternalResolver>(
    archive: &aio::Archive<S, U>,
    path: &str,
    max_depth: Option<usize>,
) -> impl futures_util::Stream<Item = Batch> + Send + use<S, U> {
    let cursor = archive.inner.core.entries(path, max_depth);
    futures_util::stream::unfold(
        (archive.clone(), cursor),
        |(archive, mut cursor)| async move {
            let source = archive.io(None);
            let first = cursor.next(&source).await.transpose()?;
            Some((batch(first, &mut cursor, &source), (archive, cursor)))
        },
    )
}

/// Validate a positional read before a binding allocates its result buffer.
pub trait ReaderState {
    /// Return a buffer length that fits the member, read policy and host.
    fn checked_read_len(&self, offset: u64, length: u64) -> Result<usize>;
}

/// Allocate a validated read buffer without aborting on allocation failure.
pub fn read_buffer(length: usize) -> Result<Vec<u8>> {
    let mut bytes = crate::limits::allocate(length, "read output allocation failed")?;
    bytes.resize(length, 0);
    Ok(bytes)
}

/// Track native progress across an operation that may add several members.
pub trait WriterState {
    /// Number of staged members, or `None` after an interrupted operation.
    fn checkpoint(&self) -> Option<usize>;
}

/// Preflight a local import, then write its missing parent directories.
pub fn add_parents<W: std::io::Write>(
    writer: &mut crate::Writer<W>,
    entry: &WriteEntry,
) -> Result<()> {
    writer.add_parents(entry)
}

/// Async counterpart to [`add_parents`].
#[cfg(feature = "async")]
pub async fn async_add_parents<W: futures_util::io::AsyncWrite + Unpin>(
    writer: &mut aio::Writer<W>,
    entry: &WriteEntry,
) -> Result<()> {
    writer.add_parents(entry).await
}
