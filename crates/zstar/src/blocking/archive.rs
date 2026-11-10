use std::{
    io::{self, Read, Seek},
    iter::{FusedIterator, from_fn},
    sync::Arc,
};

use bytes::Bytes;

use super::{ExternalResolver, NoExternalResolver, Source};
use crate::{
    ReaderOptions, Result, core,
    driver::{self, ArchiveState, BlockingIo, ExternalSources},
    source::SourceBounds,
};

/// A selective archive reader bound to one immutable source snapshot.
///
/// Clones share the snapshot and optional metadata cache. Entry readers and
/// iterators own this shared state and may outlive the original archive.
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
    ) -> BlockingIo<'a, S, U> {
        BlockingIo {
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
    pub fn with_resolver(source: S, resolver: U) -> Result<Self> {
        Self::open(source, ReaderOptions::default(), resolver)
    }

    /// Open with explicit options and a resolver for external content.
    ///
    /// # Errors
    /// Returns archive validation, transport, or resource-policy errors.
    pub fn open(source: S, options: ReaderOptions, resolver: U) -> Result<Self> {
        let max_external_sources = options.max_external_sources;
        let core = driver::poll_ready(core::open(
            &BlockingIo {
                source: &source,
                resolver: &resolver,
                external: None,
            },
            SourceBounds::new(source.size(), source.max_range_bytes()),
            options,
        ))?;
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
    pub fn verify(&self) -> Result<()> {
        driver::poll_ready(self.inner.core.verify(&self.io(None)))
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
    pub fn get(&self, path: &str) -> Result<Option<Member<S, U>>> {
        self.lookup(path)
            .map(|entry| entry.map(|metadata| Member::new(self.clone(), metadata)))
    }

    fn lookup(&self, path: &str) -> Result<Option<core::PageEntry>> {
        driver::poll_ready(self.inner.core.lookup(&self.io(None), path))
    }

    /// Open a readable member by exact path, initially positioned at zero.
    /// The reader owns the snapshot and validated metadata and implements
    /// [`Read`] and [`Seek`]. Clones have independent positions.
    /// This operation opens regular files. Use [`get`](Self::get) for directory and symlink metadata.
    ///
    /// # Errors
    /// Returns metadata, transport, resource, invalid-path, wrong-kind, or absent-entry errors.
    pub fn by_name(&self, path: &str) -> Result<EntryReader<S, U>> {
        let metadata = Arc::from(core::found(self.lookup(path)?)?);
        let file = core::File::new(Arc::clone(&self.inner.core), metadata)?;
        Ok(EntryReader::new(self.clone(), file))
    }

    /// Iterate lazily over validated handles in path order, retaining one active
    /// page and namespace bookkeeping; the shared cache may retain other pages.
    /// Construction performs no I/O. A later failure ends iteration after being
    /// returned once. The iterator owns shared archive state and may outlive
    /// this archive variable.
    /// Exhausting it validates all entry pages and the complete namespace.
    pub fn entries(&self) -> impl FusedIterator<Item = Result<Member<S, U>>> + use<S, U> {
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
    ) -> impl FusedIterator<Item = Result<Member<S, U>>> + use<S, U> {
        let mut cursor = self.inner.core.entries(path, max_depth);
        let archive = self.clone();
        from_fn(move || {
            let entry = cursor
                .pop(&archive.io(None))
                .or_else(|| driver::poll_ready(cursor.next_page(&archive.io(None))).transpose());
            entry.map(|entry| entry.map(|metadata| Member::new(archive.clone(), metadata)))
        })
        .fuse()
    }
}

crate::entry::implement_member!(NoExternalResolver);

impl Archive<Bytes> {
    /// Open an in-memory archive with default reader options.
    ///
    /// # Errors
    /// Returns framing, metadata, or resource-policy errors.
    pub fn from_bytes(bytes: impl Into<Bytes>) -> Result<Self> {
        Self::new(bytes.into())
    }
}

#[cfg(any(unix, windows))]
impl Archive<crate::FileSource> {
    /// Open a local archive with default reader options.
    ///
    /// # Errors
    /// Returns file, validation, or resource errors.
    pub fn from_path(path: impl AsRef<std::path::Path>) -> Result<Self> {
        Self::new(crate::FileSource::open(path)?)
    }
}

impl<S: Source> Archive<S, NoExternalResolver> {
    /// Open a [`Source`] with default options and no external resolver.
    ///
    /// # Errors
    /// Returns archive validation, transport, or resource-policy errors.
    pub fn new(source: S) -> Result<Self> {
        Self::with_options(source, ReaderOptions::default())
    }

    /// Open with explicit limits and a cache shared by archive clones.
    ///
    /// # Errors
    /// Returns framing, metadata, transport, or resource-policy errors.
    pub fn with_options(source: S, options: ReaderOptions) -> Result<Self> {
        Self::open(source, options, NoExternalResolver)
    }
}

impl<S: Source, U: ExternalResolver> Member<S, U> {
    /// Open an independent reader at position zero without performing I/O.
    ///
    /// # Errors
    /// Rejects directories and symlinks, or an extent index that cannot be allocated.
    pub fn open(&self) -> Result<EntryReader<S, U>> {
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
/// Reads check each Zstandard frame's checksum before copying bytes. Small reads and nearby
/// seeks reuse that source. Each read is capped by `Limits::max_read_bytes`;
/// streaming is not cumulatively limited. Seeks stay within `[0, self.metadata().size]`.
/// Streaming reads reuse external sources across reader clones.
/// Positional reads release their own sources on completion.
/// Cloning shares metadata and cached frame storage and copies the position.
/// Each clone replaces its cached frame independently.
pub struct EntryReader<S, U: ExternalResolver = NoExternalResolver> {
    archive: Archive<S, U>,
    external: Option<Arc<ExternalSources<U::Source>>>,
    cursor: core::FileCursor,
}

impl<S, U: ExternalResolver> EntryReader<S, U> {
    fn new(archive: Archive<S, U>, file: Arc<core::File>) -> Self {
        let external = ExternalSources::shared(file.metadata(), archive.inner.max_external_sources);
        Self {
            archive,
            external,
            cursor: core::FileCursor::new(file),
        }
    }
}

impl<S, U: ExternalResolver> Clone for EntryReader<S, U> {
    fn clone(&self) -> Self {
        Self {
            archive: self.archive.clone(),
            external: self.external.clone(),
            cursor: self.cursor.clone(),
        }
    }
}

crate::entry::implement_entry_reader!();

impl<S: Source, U: ExternalResolver> EntryReader<S, U> {
    /// Fill `buf` at byte `offset` without moving the cursor.
    /// Empty reads are valid through EOF and fetch no content.
    ///
    /// # Errors
    /// Checks file bounds and [`max_read_bytes`](crate::Limits::max_read_bytes)
    /// before copying. A later error may leave a prefix of `buf` filled.
    pub fn read_exact_at(&self, buf: &mut [u8], offset: u64) -> Result<()> {
        let external = self.external.as_deref().map(ExternalSources::fresh);
        driver::poll_ready(self.cursor.read_exact_at(
            &self.archive.io(external.as_ref()),
            buf,
            offset,
        ))
    }
}

impl<S: Source, U: ExternalResolver> Read for EntryReader<S, U> {
    fn read(&mut self, output: &mut [u8]) -> io::Result<usize> {
        self.archive.check_snapshot()?;
        let Some(plan) = self.cursor.plan(output.len())? else {
            return Ok(0);
        };
        if let Some(count) = self.cursor.read_cached(plan, output)? {
            return Ok(count);
        }
        self.cursor.clear_source();
        let source = driver::poll_ready(
            self.cursor
                .file()
                .load(&self.archive.io(self.external.as_deref()), plan),
        )?;
        Ok(self.cursor.read_loaded(plan, source, output)?)
    }
}

impl<S: Source, U: ExternalResolver> Seek for EntryReader<S, U> {
    fn seek(&mut self, from: io::SeekFrom) -> io::Result<u64> {
        self.cursor.seek(from).map_err(Into::into)
    }

    fn stream_position(&mut self) -> io::Result<u64> {
        Ok(self.cursor.position)
    }
}
