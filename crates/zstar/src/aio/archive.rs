use std::{
    future::Future,
    io,
    pin::Pin,
    sync::{Arc, Mutex, PoisonError},
    task::{Context, Poll, ready},
};

use bytes::Bytes;
use futures_util::{
    StreamExt,
    future::BoxFuture,
    io::{AsyncRead, AsyncSeek},
    stream::{self, FusedStream},
};

use super::{ExternalResolver, NoExternalResolver, Source};
use crate::{
    ReaderOptions, Result,
    core::{self, DecodedSource, FileCursor, ReadPlan},
    driver::{ArchiveState, AsyncIo, ExternalSources},
    source::SourceBounds,
};

/// An asynchronous selective reader bound to one immutable source snapshot.
///
/// Reads use asynchronous source I/O. CBOR parsing and bounded decompression
/// run on the calling thread; no executor, threads, or background tasks are
/// created. Parsed metadata caching defaults to 64 MiB; configure it
/// through `ReaderOptions`. Dropping a pending operation drops its in-flight
/// source future.
/// Cloning shares the immutable snapshot without requiring a cloneable source.
/// Entry readers and entry streams own this shared state and may outlive the
/// original archive variable.
pub struct Archive<S, U = NoExternalResolver> {
    pub(crate) inner: Arc<ArchiveState<S, U>>,
}

impl<S, U> std::fmt::Debug for Archive<S, U> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("Archive")
            .field("source_len", &self.inner.core.bounds.size)
            .finish_non_exhaustive()
    }
}

// Deriving would require S: Clone even though only the Arc is cloned.
impl<S, U> Clone for Archive<S, U> {
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
        }
    }
}

impl<S: Source, U: ExternalResolver> Archive<S, U> {
    pub(crate) fn io<'a>(
        &'a self,
        external: Option<&'a ExternalSources<U::Source>>,
    ) -> AsyncIo<'a, S, U> {
        AsyncIo {
            source: &self.inner.source,
            resolver: &self.inner.resolver,
            external,
        }
    }

    /// Open with default options and a resolver for external content.
    /// The resolver runs only when a read needs external bytes.
    ///
    /// # Errors
    /// Returns archive validation, transport, or resource-policy errors.
    pub async fn with_resolver(source: S, resolver: U) -> Result<Self> {
        Self::open(source, ReaderOptions::default(), resolver).await
    }

    /// Open with explicit options and a resolver for external content.
    ///
    /// # Errors
    /// Returns archive validation, transport, or resource-policy errors.
    pub async fn open(source: S, options: ReaderOptions, resolver: U) -> Result<Self> {
        let max_external_sources = options.max_external_sources;
        let core = core::open(
            &AsyncIo {
                source: &source,
                resolver: &resolver,
                external: None,
            },
            SourceBounds::new(source.size(), source.max_range_bytes()),
            options,
        )
        .await?;
        Ok(Self {
            inner: Arc::new(ArchiveState {
                source,
                resolver,
                core,
                max_external_sources,
            }),
        })
    }

    /// Validate every manifest page, data frame and tar record, including
    /// PAX fields, sparse maps, pointer text and local extent positions.
    /// Retains the manifest during the scan. No external objects are opened.
    ///
    /// # Errors
    /// Returns a format, checksum, transport, or resource error on failure.
    pub async fn verify(&self) -> Result<()> {
        self.inner.core.verify(&self.io(None)).await
    }

    /// Check whether the source has already reported a snapshot change.
    /// This is an in-memory check and performs no source I/O.
    ///
    /// # Errors
    /// Returns an error if the pinned snapshot has been invalidated.
    pub fn check_snapshot(&self) -> Result<()> {
        self.inner.source.check_valid()
    }

    /// Return an exact-path handle after validating its full page and every
    /// explicit directory ancestor. Symlinks are never followed. The handle
    /// opens readers without another metadata lookup.
    ///
    /// # Errors
    /// Returns validation, transport, resource, or invalid-path errors.
    pub async fn get(&self, path: &str) -> Result<Option<Member<S, U>>> {
        self.lookup(path)
            .await
            .map(|entry| entry.map(|metadata| Member::new(self.clone(), metadata)))
    }

    async fn lookup(&self, path: &str) -> Result<Option<core::PageEntry>> {
        self.inner.core.lookup(&self.io(None), path).await
    }

    /// Open a readable member by its exact archive path, with its cursor at zero.
    /// The reader owns the snapshot and validated metadata. It implements
    /// `AsyncRead` and `AsyncSeek`; clones have independent positions.
    /// This operation opens regular files. Use [`get`](Self::get) for directory and symlink metadata.
    ///
    /// # Errors
    /// Returns metadata, transport, resource, invalid-path, wrong-kind, or absent-entry errors.
    pub async fn by_name<'src>(&self, path: &str) -> Result<EntryReader<'src, S, U>>
    where
        S: 'src,
        U: 'src,
    {
        let metadata = Arc::from(core::found(self.lookup(path).await?)?);
        let file = core::File::new(Arc::clone(&self.inner.core), metadata)?;
        Ok(EntryReader::new(self.clone(), file))
    }

    /// Stream handles lazily in UTF-8 path order. Construction performs no I/O.
    /// Each complete page and each yielded entry's explicit directory ancestors
    /// are validated before the entry is returned. The stream retains one active
    /// page and namespace bookkeeping; the shared cache may retain other pages.
    /// Errors are reported once before ending.
    /// Exhausting it validates all entry pages and the complete namespace.
    pub fn entries(
        &self,
    ) -> impl FusedStream<Item = Result<Member<S, U>>> + Send + Unpin + use<S, U> {
        self.entries_under("", None)
    }

    /// Iterate over descendants of a directory, excluding the directory itself.
    /// An empty path selects the root. Use `Some(1)` for direct children or
    /// `None` for a recursive listing. The scan validates the directory,
    /// its ancestors, and visited pages, skipping unrelated subtrees.
    /// Invalid paths, missing directories, a zero depth or a read failure
    /// produce a single error when iterating.
    pub fn entries_under(
        &self,
        path: &str,
        max_depth: Option<usize>,
    ) -> impl FusedStream<Item = Result<Member<S, U>>> + Send + Unpin + use<S, U> {
        let cursor = self.inner.core.entries(path, max_depth);
        Box::pin(
            stream::unfold((self.clone(), cursor), |(archive, mut cursor)| async move {
                let entry = match cursor.pop(&archive.io(None)) {
                    Some(entry) => entry,
                    None => cursor.next_page(&archive.io(None)).await.transpose()?,
                };
                let member = entry.map(|metadata| Member::new(archive.clone(), metadata));
                Some((member, (archive, cursor)))
            })
            .fuse(),
        )
    }
}

crate::entry::implement_member!(NoExternalResolver);

impl Archive<Bytes> {
    /// Open an in-memory archive with default reader options.
    ///
    /// # Errors
    /// Returns framing, metadata, or resource-policy errors.
    pub async fn from_bytes(bytes: impl Into<Bytes>) -> Result<Self> {
        Self::new(bytes.into()).await
    }
}

impl<S: Source> Archive<S, NoExternalResolver> {
    /// Open a [`Source`] with default options and no external resolver.
    ///
    /// # Errors
    /// Returns archive validation, transport, or resource-policy errors.
    pub async fn new(source: S) -> Result<Self> {
        Self::with_options(source, ReaderOptions::default()).await
    }

    /// Open with explicit limits and a shared metadata cache.
    ///
    /// # Errors
    /// Returns framing, metadata, transport, or resource-policy errors.
    pub async fn with_options(source: S, options: ReaderOptions) -> Result<Self> {
        Self::open(source, options, NoExternalResolver).await
    }
}

impl<S: Source, U: ExternalResolver> Member<S, U> {
    /// Open an independent asynchronous reader at position zero without I/O.
    /// This method is synchronous because the handle already holds its metadata.
    ///
    /// # Errors
    /// Rejects directories and symlinks, or an extent index that cannot be allocated.
    pub fn open<'src>(&self) -> Result<EntryReader<'src, S, U>>
    where
        S: 'src,
        U: 'src,
    {
        self.archive.check_snapshot()?;
        let file = core::File::new(
            Arc::clone(&self.archive.inner.core),
            Arc::clone(&self.metadata),
        )?;
        Ok(EntryReader::new(self.archive.clone(), file))
    }
}

/// A readable archive member with its own position and decoded source.
///
/// Implements the runtime-neutral `futures` I/O traits; Tokio's
/// `FuturesAsyncReadCompatExt::compat` adapts it to
/// Tokio. Reads check each Zstandard frame's checksum before copying bytes.
/// Reading may return fewer bytes than requested at an extent boundary.
///
/// Seeks stay within `[0, file.metadata().size]` and perform no I/O. Each cursor retains
/// at most one decoded source. A pending source future survives cancellation of
/// a single read and is reused when the next read requests the same range.
/// Changing the requested range, seeking, or dropping the cursor drops that future. Position
/// advances only when bytes are copied into a caller's buffer. Streaming calls
/// are individually limited by `Limits::max_read_bytes`, not cumulatively.
/// Streaming reads reuse external sources across reader clones.
/// Positional reads release their own sources on completion.
/// Cloning shares metadata and cached frame storage and copies the position.
/// Each clone replaces its cached frame independently and has no pending I/O.
pub struct EntryReader<'src, S, U: ExternalResolver = NoExternalResolver> {
    archive: Archive<S, U>,
    external: Option<Arc<ExternalSources<U::Source>>>,
    cursor: FileCursor,
    // BoxFuture is Send but not Sync. Mutex keeps the reader Sync; poll_read
    // has exclusive access and uses get_mut(), so it never acquires the lock.
    pending: Option<(ReadPlan, Mutex<BoxFuture<'src, Result<DecodedSource>>>)>,
}

impl<S, U: ExternalResolver> Clone for EntryReader<'_, S, U> {
    fn clone(&self) -> Self {
        Self {
            archive: self.archive.clone(),
            external: self.external.clone(),
            cursor: self.cursor.clone(),
            pending: None,
        }
    }
}

crate::entry::implement_entry_reader!('src);

impl<S, U: ExternalResolver> EntryReader<'_, S, U> {
    fn new(archive: Archive<S, U>, file: Arc<core::File>) -> Self {
        let external = ExternalSources::shared(file.metadata(), archive.inner.max_external_sources);
        Self {
            archive,
            external,
            cursor: FileCursor::new(file),
            pending: None,
        }
    }
}

impl<S: Source, U: ExternalResolver> EntryReader<'_, S, U> {
    /// Fill `buf` at byte `offset` without moving the cursor.
    /// Empty reads are valid through EOF and fetch no content.
    /// The future borrows `buf` and may outlive this reader.
    ///
    /// # Errors
    /// Checks file bounds and [`max_read_bytes`](crate::Limits::max_read_bytes)
    /// before copying. A later error or cancellation may leave a prefix of `buf` filled.
    pub fn read_exact_at<'buf>(
        &self,
        buf: &'buf mut [u8],
        offset: u64,
    ) -> impl Future<Output = Result<()>> + Send + use<'buf, S, U> {
        let archive = self.archive.clone();
        let cursor = self.cursor.clone();
        let external = self.external.as_deref().map(ExternalSources::fresh);
        async move {
            cursor
                .read_exact_at(&archive.io(external.as_ref()), buf, offset)
                .await
        }
    }
}

impl<'src, S: Source + 'src, U: ExternalResolver + 'src> AsyncRead for EntryReader<'src, S, U> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        output: &mut [u8],
    ) -> Poll<io::Result<usize>> {
        let this = self.get_mut();
        this.archive.check_snapshot()?;
        let Some(plan) = this.cursor.plan(output.len())? else {
            return Poll::Ready(Ok(0));
        };
        if let Some(count) = this.cursor.read_cached(plan, output)? {
            return Poll::Ready(Ok(count));
        }
        if this
            .pending
            .as_ref()
            .is_some_and(|(pending, _)| *pending != plan)
        {
            this.pending = None;
        }
        let (_, pending) = this.pending.get_or_insert_with(|| {
            this.cursor.clear_source();
            let archive = this.archive.clone();
            let external = this.external.clone();
            let file = Arc::clone(this.cursor.file());
            let future: BoxFuture<'src, Result<DecodedSource>> =
                Box::pin(async move { file.load(&archive.io(external.as_deref()), plan).await });
            (plan, Mutex::new(future))
        });
        let pending = pending.get_mut().unwrap_or_else(PoisonError::into_inner);
        let source = ready!(pending.as_mut().poll(cx));
        this.pending = None;
        Poll::Ready(Ok(this.cursor.read_loaded(plan, source?, output)?))
    }
}

impl<S: Source, U: ExternalResolver> AsyncSeek for EntryReader<'_, S, U> {
    fn poll_seek(
        self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        from: io::SeekFrom,
    ) -> Poll<io::Result<u64>> {
        let this = self.get_mut();
        let position = this.cursor.seek(from)?;
        this.pending = None;
        Poll::Ready(Ok(position))
    }
}
