use std::{
    fmt,
    io::{self, SeekFrom},
    ops::Range,
};

use futures_util::io::{AsyncRead, AsyncReadExt, AsyncSeekExt, AsyncWrite, AsyncWriteExt, empty};

use super::{Archive, EntryReader, ExternalResolver, Member, Source};
use crate::{
    Extent, Result, WriteEntry, WriterOptions,
    core::writer::{Append, AppendInput, Encoder, WriteSink},
};

/// An append-only archive writer. Members retain insertion order and
/// the manifest is sorted when finishing. No seek is required.
///
/// A failed or cancelled write poisons the writer once processing starts.
/// Preflight rejections leave it usable. Call `finish` to write the
/// metadata and footer; dropping the writer does not finalize it.
#[must_use = "call finish() to finalize the archive"]
pub struct Writer<W> {
    output: W,
    encoder: Encoder,
}

impl<W> fmt::Debug for Writer<W> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("Writer")
            .field("frame_size", &self.encoder.frame_size())
            .finish_non_exhaustive()
    }
}

#[cfg(feature = "bindings")]
impl<W> crate::bindings::WriterState for Writer<W> {
    fn checkpoint(&self) -> Option<usize> {
        self.encoder.checkpoint()
    }
}

impl<W> Writer<W> {
    /// Recover the output without writing or flushing anything.
    /// The archive is incomplete unless `finish` succeeded.
    #[must_use]
    pub fn into_inner(self) -> W {
        self.output
    }
}

impl<W: AsyncWrite + Unpin> Writer<W> {
    /// Create a writer with default options.
    ///
    /// # Errors
    /// Rejects invalid frame settings or insufficient working memory.
    pub fn new(output: W) -> Result<Self> {
        Self::with_options(output, WriterOptions::default())
    }

    /// Create a writer with explicit framing and resource options.
    ///
    /// # Errors
    /// Rejects invalid frame settings or insufficient working memory.
    pub fn with_options(output: W, options: WriterOptions) -> Result<Self> {
        Ok(Self {
            output,
            encoder: Encoder::new(options)?,
        })
    }

    async fn stream(
        output: &mut W,
        append: Append<'_>,
        input: impl AsyncRead + Unpin,
    ) -> Result<()> {
        append.write(&mut Sink(output), Sequential(input)).await
    }

    /// Add a regular file with default metadata and the slice's length.
    ///
    /// # Errors
    /// Returns the same errors as [`Writer::add`].
    pub async fn add_bytes(&mut self, path: impl Into<String>, bytes: &[u8]) -> Result<()> {
        self.add(WriteEntry::file(path, bytes.len() as u64), bytes)
            .await
    }

    /// Like [`Self::add_bytes`], also creating missing parents with mode 0755.
    /// Preflights all generated directories and the file before writing.
    ///
    /// # Errors
    /// Returns namespace, resource, or output errors.
    pub async fn add_bytes_with_parents(
        &mut self,
        path: impl Into<String>,
        bytes: &[u8],
    ) -> Result<()> {
        let entry = WriteEntry::file(path, bytes.len() as u64);
        self.add_parents(&entry).await?;
        self.add(entry, bytes).await
    }

    pub(crate) async fn add_parents(&mut self, entry: &WriteEntry) -> Result<()> {
        for end in self.encoder.missing_parents(entry)? {
            self.add_metadata(WriteEntry::directory(&entry.path[..end]))
                .await?;
        }
        Ok(())
    }

    /// Emit the named member's pending frame and return its final extents.
    /// Local selections can be reused in [`Self::add_extents`]. This may
    /// end a shared frame early. It does not finalize or flush the output sink.
    ///
    /// # Errors
    /// Returns an error on an invalid or unknown path, output failure or inactive writer.
    pub async fn flush_entry(&mut self, path: &str) -> Result<&[Extent]> {
        self.encoder
            .flush_entry(&mut Sink(&mut self.output), path)
            .await
    }

    /// Add a regular file, preserving all supplied metadata. Reads exactly
    /// its declared size and leaves remaining input untouched. Ancestors may arrive later.
    /// If the entry's minimum encoded size exceeds the decoded metadata
    /// frame limit, the writer rejects it before reading input or writing output.
    ///
    /// # Errors
    /// Returns invalid-entry, resource, input, output, or poisoned-writer errors.
    pub async fn add<R: AsyncRead + Unpin>(&mut self, entry: WriteEntry, input: R) -> Result<()> {
        Self::stream(&mut self.output, self.encoder.file(entry)?, input).await
    }

    /// Add a file with explicit data ranges. The entry size is its logical length.
    /// Ranges are nonempty, half-open, ordered, and disjoint. Gaps read as zeros.
    /// After merging adjacent ranges, every run except the last must have a
    /// length divisible by 512 bytes.
    /// Input supplies exactly the stored bytes in range order. Remaining input is left untouched.
    /// An empty range list with a positive size represents an all-hole file.
    ///
    /// # Errors
    /// Returns errors for invalid ranges, layouts that GNU PAX sparse 1.0 cannot
    /// represent, resource limits, or input and output failures.
    pub async fn add_sparse<R: AsyncRead + Unpin>(
        &mut self,
        entry: WriteEntry,
        data_ranges: &[Range<u64>],
        input: R,
    ) -> Result<()> {
        Self::stream(
            &mut self.output,
            self.encoder.sparse(entry, data_ranges)?,
            input,
        )
        .await
    }

    /// Add a directory or symlink. Ancestors may arrive later.
    ///
    /// # Errors
    /// Returns invalid-entry, resource, output, or poisoned-writer errors.
    pub async fn add_metadata(&mut self, entry: WriteEntry) -> Result<()> {
        Self::stream(&mut self.output, self.encoder.metadata(entry)?, empty()).await
    }

    /// Add an entry by reference using its manifest metadata.
    /// For each archive-backed extent, `locate` supplies an immutable locator
    /// for the complete decoded frame. The offset and length are preserved.
    /// Existing external and sparse extents carry over directly. Files with
    /// external extents use a text pointer.
    ///
    /// # Errors
    /// Returns metadata, reference, source, or output errors.
    pub async fn reference_entry<S: Source, U: ExternalResolver>(
        &mut self,
        source: &Member<S, U>,
        locate: impl FnMut(&Extent) -> Result<String>,
    ) -> Result<()> {
        let mut locate = locate;
        self.reference_entry_async(source, |extent| std::future::ready(locate(extent)))
            .await
    }

    /// Like [`Self::reference_entry`] with a fallible asynchronous locator.
    /// Checks namespace and destination limits before asking for locators,
    /// then awaits them one at a time in logical order. A failed locator
    /// leaves the writer usable.
    ///
    /// # Errors
    /// Returns metadata, reference, resource, or output errors.
    pub async fn reference_entry_async<'a, S: Source, U: ExternalResolver, F>(
        &mut self,
        source: &'a Member<S, U>,
        locate: impl FnMut(&'a Extent) -> F,
    ) -> Result<()>
    where
        F: Future<Output = Result<String>>,
    {
        let op = self
            .encoder
            .reference(source.metadata(), source.copy_extensions()?, locate, || {
                source.archive.check_snapshot()
            })
            .await?;
        Self::stream(&mut self.output, op, empty()).await
    }

    /// Store an entry's logical content in the destination archive.
    /// Preserves holes when the layout fits GNU PAX sparse 1.0 and writes zeros otherwise.
    /// This replaces external references with stored content.
    /// The future is `Send` when the output is `Send`.
    ///
    /// # Errors
    /// Returns source, metadata, resource, output, or poisoned-writer errors.
    pub async fn materialize_entry<S: Source, U: ExternalResolver>(
        &mut self,
        source: &Member<S, U>,
    ) -> Result<()> {
        let metadata = source.metadata();
        if !metadata.kind.is_file() {
            return Self::stream(
                &mut self.output,
                self.encoder.copy(metadata, source.copy_extensions()?)?,
                empty(),
            )
            .await;
        }
        let input = source.open()?;
        let op = self.encoder.copy(metadata, source.copy_extensions()?)?;
        op.write(&mut Sink(&mut self.output), input).await
    }

    /// Copy the manifest directory’s extension fields without copying members.
    /// Use this when rewriting an archive with no entries. Copies and references
    /// to individual entries already carry these fields from their archive.
    ///
    /// # Errors
    /// Returns errors for conflicting fields, resource limits, or a writer
    /// that is no longer accepting input.
    pub fn copy_archive_extensions<S: Source, U: ExternalResolver>(
        &mut self,
        source: &Archive<S, U>,
    ) -> Result<()> {
        source.check_snapshot()?;
        self.encoder
            .copy_directory_fields(source.inner.core.directory.fields.clone())
    }

    /// Add a regular file from ordered extents without reading the sources.
    /// Set `entry.size` to zero or the sum of the extent lengths. The pointer
    /// must include at least one external extent. It may also include holes
    /// and ranges of payload frames already written to this archive.
    ///
    /// # Errors
    /// Returns invalid-entry, resource, output, or poisoned-writer errors.
    pub async fn add_extents(&mut self, entry: WriteEntry, extents: Vec<Extent>) -> Result<()> {
        Self::stream(
            &mut self.output,
            self.encoder.extents(entry, extents)?,
            empty(),
        )
        .await
    }

    /// Validate the namespace, write pending tar data, finalize metadata, and flush.
    /// The output is not closed; recover it with `into_inner`.
    /// Repeated calls after success perform no I/O. If a parent directory
    /// is missing, add it and call `finish` again. A failure or cancellation
    /// after output starts poisons the writer. Use `into_inner` to recover the output.
    ///
    /// # Errors
    /// Rejects missing parents, resource limits, or transport failures.
    pub async fn finish(&mut self) -> Result<()> {
        self.encoder.finish(&mut Sink(&mut self.output)).await
    }
}

struct Sequential<R>(R);

impl<R: AsyncRead + Unpin> AppendInput for Sequential<R> {
    async fn fill_chunk(&mut self, _: u64, chunk: &mut [u8]) -> io::Result<()> {
        self.0.read_exact(chunk).await
    }
}

impl<'a, S: Source + 'a, U: ExternalResolver + 'a> AppendInput for EntryReader<'a, S, U> {
    async fn fill_chunk(&mut self, offset: u64, chunk: &mut [u8]) -> io::Result<()> {
        if self.position() != offset {
            self.seek(SeekFrom::Start(offset)).await?;
        }
        self.read_exact(chunk).await
    }
}

struct Sink<'a, W>(&'a mut W);

impl<W: AsyncWrite + Unpin> WriteSink for Sink<'_, W> {
    async fn write_all(&mut self, bytes: &[u8]) -> io::Result<()> {
        self.0.write_all(bytes).await
    }

    async fn flush(&mut self) -> io::Result<()> {
        self.0.flush().await
    }
}
