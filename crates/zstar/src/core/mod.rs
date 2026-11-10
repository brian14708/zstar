//! Source-free reader state and operations. Drivers supply one exact range at a time.

mod entries;
mod file;
mod page;
mod verify;
pub(crate) mod writer;

use std::{future::Future, ops::Range, sync::Arc};

use bytes::Bytes;
#[cfg(feature = "bindings")]
pub(crate) use entries::Entries;
#[cfg(feature = "async")]
pub(crate) use file::{DecodedSource, ReadPlan};
pub(crate) use file::{File, FileCursor, entry_memory};
use page::Page;
pub(crate) use page::PageEntry;

use crate::{
    Error, ErrorKind, Limits, ReaderOptions, Result,
    cache::PageCache,
    error::{invalid, malformed, transport},
    footer::{FOOTER_SIZE, Footer},
    limits::{address, check},
    metadata::{Directory, is_valid_path, selected_path},
    source::SourceBounds,
};

// The adapter owns source selection, pinning, and transport.
pub(crate) trait ReadSource: Sync {
    fn check_snapshot(&self) -> Result<()> {
        Ok(())
    }
    fn read(&self, request: ReadRequest<'_>) -> impl Future<Output = Result<Bytes>> + Send;
}

pub(crate) enum ReadRequest<'a> {
    Archive(Range<u64>),
    External {
        locator: &'a str,
        range: Range<u64>,
        extent_end: u64,
    },
}

impl ReadRequest<'_> {
    fn archive(bounds: SourceBounds, range: Range<u64>) -> Result<Self> {
        if !bounds.contains(&range) {
            return Err(malformed("archive range exceeds snapshot bounds"));
        }
        check(
            range.end - range.start,
            bounds.max_range_bytes,
            "source range budget exceeded",
        )?;
        Ok(Self::Archive(range))
    }

    async fn fetch(self, source: &impl ReadSource) -> Result<Bytes> {
        let (Self::Archive(range) | Self::External { range, .. }) = &self;
        let expected = range.end - range.start;
        let bytes = source.read(self).await?;
        if bytes.len() as u64 != expected {
            return Err(transport("incorrect range response length"));
        }
        Ok(bytes)
    }
}

pub(crate) struct Archive {
    pub(crate) directory: Directory,
    pub(crate) limits: Limits,
    pub(crate) bounds: SourceBounds,
    cache: PageCache,
    frames: file::FrameCache,
    max_cached_frame_bytes: u64,
    // Encoded entry-page bytes immediately preceding the directory.
    prefetched_pages: Bytes,
}

pub(crate) async fn open(
    source: &impl ReadSource,
    bounds: SourceBounds,
    options: ReaderOptions,
) -> Result<Arc<Archive>> {
    source.check_snapshot()?;
    let limits = &options.limits;
    let source_len = bounds.size;
    source_len
        .checked_sub(FOOTER_SIZE)
        .ok_or_else(|| Error::new(ErrorKind::NotZstar, "archive is shorter than its footer"))?;

    let length = options
        .footer_prefetch_bytes
        .min(bounds.max_range_bytes)
        .max(FOOTER_SIZE)
        .min(source_len)
        .min(limits.max_frame_bytes.max(FOOTER_SIZE));
    let suffix = ReadRequest::archive(bounds, source_len - length..source_len)?;
    let bytes = suffix.fetch(source).await?;
    let footer_size = address(FOOTER_SIZE)?;
    let footer = Footer::parse(&bytes[bytes.len() - footer_size..], source_len)?;
    let encoded = footer.directory.end - footer.directory.start;
    check(
        encoded,
        limits.max_frame_bytes,
        "encoded directory budget exceeded",
    )?;
    check(
        footer.decoded_directory,
        limits.max_frame_bytes,
        "decoded directory budget exceeded",
    )?;

    let suffix_start = source_len - bytes.len() as u64;
    let (directory_bytes, prefetched_pages) = if footer.directory.start >= suffix_start {
        let start = address(footer.directory.start - suffix_start)?;
        let end = address(footer.directory.end - suffix_start)?;
        let metadata_start = address(footer.metadata.start.saturating_sub(suffix_start))?;
        (bytes.slice(start..end), bytes.slice(metadata_start..start))
    } else {
        drop(bytes);
        let directory = ReadRequest::archive(bounds, footer.directory.clone())?;
        let directory_bytes = directory.fetch(source).await?;
        (directory_bytes, Bytes::new())
    };
    let directory = Directory::decode(directory_bytes, footer, limits)?;
    let prefetched_pages = if directory
        .pages
        .last()
        .is_some_and(|page| page.page.encoded <= prefetched_pages.len() as u64)
    {
        prefetched_pages
    } else {
        Bytes::new()
    };
    Ok(Arc::new(Archive {
        directory,
        limits: limits.clone(),
        bounds,
        cache: PageCache::new(options.metadata_cache_bytes),
        frames: file::FrameCache::default(),
        max_cached_frame_bytes: options.max_cached_frame_bytes,
        prefetched_pages,
    }))
}

impl Archive {
    fn page_range(&self, index: usize) -> Result<Range<u64>> {
        self.directory
            .page_range(&self.directory.pages[index].page, &self.limits)
    }

    fn prefetched_page(&self, range: &Range<u64>) -> Result<Option<Bytes>> {
        let start = self.directory.footer.directory.start - self.prefetched_pages.len() as u64;
        if range.start < start {
            return Ok(None);
        }
        // Directory validation bounds every page's end by the directory start.
        Ok(Some(self.prefetched_pages.slice(
            address(range.start - start)?..address(range.end - start)?,
        )))
    }

    fn decode_page(&self, index: usize, bytes: Bytes, name: Option<&str>) -> Result<Page> {
        if self.cache.enabled() {
            let page = self
                .directory
                .decode_page(index, bytes, &self.limits, None)?;
            return match self
                .cache
                .insert(index, page.entries, page.extensions.clone())
            {
                Ok(page) => Ok(Page::shared(page)),
                Err(mut entries) => {
                    entries.retain(|entry| selected_path(&entry.path, name));
                    Ok(Page::owned(entries, page.extensions))
                }
            };
        }
        self.directory
            .decode_page(index, bytes, &self.limits, name)
            .map(|page| Page::owned(page.entries, page.extensions))
    }

    async fn read_page(
        &self,
        source: &impl ReadSource,
        index: usize,
        name: Option<&str>,
    ) -> Result<Page> {
        if let Some(page) = self.cache.get(index) {
            return Ok(Page::shared(page));
        }
        let range = self.page_range(index)?;
        let bytes = if let Some(bytes) = self.prefetched_page(&range)? {
            bytes
        } else {
            ReadRequest::archive(self.bounds, range)?
                .fetch(source)
                .await?
        };
        self.decode_page(index, bytes, name)
    }

    pub(crate) async fn lookup(
        &self,
        source: &impl ReadSource,
        name: &str,
    ) -> Result<Option<PageEntry>> {
        source.check_snapshot()?;
        if !is_valid_path(name) {
            return Err(invalid("invalid archive lookup path"));
        }
        let Some(mut index) = self.directory.route(name) else {
            return Ok(None);
        };
        let mut page = self.read_page(source, index, Some(name)).await?;
        let Some(entry) = page.take(name) else {
            return Ok(None);
        };

        let mut path = name;
        while let Some((ancestor, _)) = path.rsplit_once('/') {
            let ancestor_index = self
                .directory
                .route(ancestor)
                .ok_or_else(|| malformed("missing directory ancestor"))?;
            if index != ancestor_index {
                // Release the active page before fetching its predecessor.
                drop(page);
                page = self.read_page(source, ancestor_index, Some(name)).await?;
                index = ancestor_index;
            }
            if !page.contains_directory(ancestor) {
                return Err(malformed("missing explicit directory ancestor"));
            }
            path = ancestor;
        }
        Ok(Some(entry))
    }
}

pub(crate) fn found<T>(entry: Option<T>) -> Result<T> {
    entry.ok_or_else(|| Error::new(ErrorKind::NotFound, "entry not found"))
}

#[cfg(test)]
mod tests {
    use super::*;

    struct SuffixProbe {
        expected: Range<u64>,
    }

    impl ReadSource for SuffixProbe {
        fn read(&self, request: ReadRequest<'_>) -> impl Future<Output = Result<Bytes>> + Send {
            let ReadRequest::Archive(range) = request else {
                panic!("expected archive range")
            };
            assert_eq!(range, self.expected);
            std::future::ready(Err(transport("suffix probe")))
        }
    }

    #[test]
    fn speculative_suffix_reads_respect_encoded_limits() {
        let bounds = SourceBounds::new(4096, u64::MAX);
        for encoded in [0, 44, 50, u64::MAX] {
            let options = ReaderOptions {
                limits: Limits {
                    max_frame_bytes: encoded,
                    ..Limits::default()
                },
                footer_prefetch_bytes: u64::MAX,
                ..ReaderOptions::default()
            };
            let source = SuffixProbe {
                expected: bounds.size - encoded.max(44).min(bounds.size)..bounds.size,
            };
            let error = crate::driver::poll_ready(open(&source, bounds, options))
                .err()
                .expect("the probe returns a transport error");
            assert_eq!(error.kind(), ErrorKind::Transport);
        }
    }

    #[test]
    fn archive_reads_check_bounds_and_response_length() {
        struct FixedResponse(usize);

        impl ReadSource for FixedResponse {
            fn read(&self, _: ReadRequest<'_>) -> impl Future<Output = Result<Bytes>> + Send {
                std::future::ready(Ok(vec![0; self.0].into()))
            }
        }

        let bounds = SourceBounds::new(20, u64::MAX);
        for length in [2, 4] {
            let request = ReadRequest::archive(bounds, 10..13).unwrap();
            let error =
                crate::driver::poll_ready(request.fetch(&FixedResponse(length))).unwrap_err();
            assert_eq!(error.kind(), ErrorKind::Transport);
        }
        let error = ReadRequest::archive(bounds, 10..21)
            .err()
            .expect("out of bounds");
        assert_eq!(error.kind(), ErrorKind::MalformedMetadata);
    }
}
