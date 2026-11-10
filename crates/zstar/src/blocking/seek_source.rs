use std::{
    io::{Read, Seek, SeekFrom},
    ops::Range,
    sync::{Mutex, PoisonError},
};

use bytes::Bytes;

use crate::{
    Result, Source,
    error::transport,
    source::{DEFAULT_MAX_RANGE_BYTES, SourceBounds},
};

/// Adapt a seekable reader to a [`Source`] for an archive or external object.
///
/// Keep the contents immutable and give the adapter exclusive access to the cursor.
/// Reads are serialized and restore the original position.
#[derive(Debug)]
pub struct SeekSource<R> {
    reader: Mutex<R>,
    position: u64,
    bounds: SourceBounds,
}

impl<R: Read + Seek> SeekSource<R> {
    /// Measure the reader from byte zero, with a 64 MiB per-range limit.
    ///
    /// # Errors
    /// Returns an error if the reader cannot seek or report its position.
    pub fn new(mut reader: R) -> Result<Self> {
        let position = reader.stream_position()?;
        let size = reader.seek(SeekFrom::End(0));
        let restored = reader.seek(SeekFrom::Start(position));
        let size = size?;
        restored?;
        Ok(Self {
            reader: Mutex::new(reader),
            position,
            bounds: SourceBounds::new(size, DEFAULT_MAX_RANGE_BYTES),
        })
    }

    /// Set the allocation limit for a single range.
    #[must_use]
    pub const fn with_max_range_bytes(mut self, bytes: u64) -> Self {
        self.bounds.max_range_bytes = bytes;
        self
    }

    /// Return the wrapped reader.
    pub fn into_inner(self) -> R {
        self.reader
            .into_inner()
            .unwrap_or_else(PoisonError::into_inner)
    }
}

impl<R: Read + Seek + Send> Source for SeekSource<R> {
    fn size(&self) -> u64 {
        self.bounds.size
    }

    fn max_range_bytes(&self) -> u64 {
        self.bounds.max_range_bytes
    }

    fn read_range(&self, range: Range<u64>) -> Result<Bytes> {
        let mut bytes = self.bounds.buffer(&range)?;
        if !bytes.is_empty() {
            let mut reader = self
                .reader
                .lock()
                .map_err(|_| transport("reader lock poisoned"))?;
            let read = reader
                .seek(SeekFrom::Start(range.start))
                .and_then(|_| reader.read_exact(&mut bytes));
            let restored = reader.seek(SeekFrom::Start(self.position));
            drop(reader);
            read?;
            restored?;
        }
        Ok(bytes.into())
    }
}
