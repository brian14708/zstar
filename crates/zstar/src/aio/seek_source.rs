use std::{io::SeekFrom, ops::Range};

use bytes::Bytes;
use futures_util::{
    io::{AsyncRead, AsyncReadExt, AsyncSeek, AsyncSeekExt},
    lock::Mutex,
};

use super::Source;
use crate::{
    Result,
    source::{DEFAULT_MAX_RANGE_BYTES, SourceBounds},
};

/// Adapt a seekable async reader to a [`Source`] for an archive or external object.
///
/// Keep the contents immutable and give the adapter exclusive access to the cursor.
/// Reads are serialized and restore the original position. Cancelling an operation
/// can leave the cursor moved. Each subsequent read seeks to its own start.
#[derive(Debug)]
pub struct SeekSource<R> {
    reader: Mutex<R>,
    position: u64,
    bounds: SourceBounds,
}

impl<R: AsyncRead + AsyncSeek + Unpin> SeekSource<R> {
    /// Measure the reader from byte zero, with a 64 MiB per-range limit.
    ///
    /// # Errors
    /// Returns an error if the reader cannot seek or report its position.
    pub async fn new(mut reader: R) -> Result<Self> {
        let position = reader.seek(SeekFrom::Current(0)).await?;
        let size = reader.seek(SeekFrom::End(0)).await;
        let restored = reader.seek(SeekFrom::Start(position)).await;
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
        self.reader.into_inner()
    }
}

impl<R: AsyncRead + AsyncSeek + Unpin + Send> Source for SeekSource<R> {
    fn size(&self) -> u64 {
        self.bounds.size
    }

    fn max_range_bytes(&self) -> u64 {
        self.bounds.max_range_bytes
    }

    async fn read_range(&self, range: Range<u64>) -> Result<Bytes> {
        let mut bytes = self.bounds.buffer(&range)?;
        if !bytes.is_empty() {
            let mut reader = self.reader.lock().await;
            let read = async {
                reader.seek(SeekFrom::Start(range.start)).await?;
                reader.read_exact(&mut bytes).await
            }
            .await;
            let restored = reader.seek(SeekFrom::Start(self.position)).await;
            drop(reader);
            read?;
            restored?;
        }
        Ok(bytes.into())
    }
}
