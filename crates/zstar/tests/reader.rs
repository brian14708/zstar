//! Reader validation, cursor behavior, and cancellation.

mod common;
#[path = "common/contents.rs"]
mod contents;
#[path = "common/wire.rs"]
mod wire;

use std::{
    collections::BTreeMap,
    io::{self, Read, Seek, SeekFrom},
    ops::Range,
    sync::{Arc, LazyLock, Mutex},
};
#[cfg(feature = "async")]
use std::{
    future::{Future, poll_fn},
    pin::pin,
    sync::atomic::{AtomicUsize, Ordering},
    task::{Context, Poll, Waker},
};

use bytes::Bytes;
use common::pattern;
use contents::{assert_contents, assert_read_at};
#[cfg(feature = "async")]
use futures_executor::block_on;
#[cfg(feature = "async")]
use futures_util::{
    StreamExt,
    io::{AsyncReadExt, AsyncSeekExt, Cursor},
    stream::FusedStream,
};
use wire::{FOOTER_SIZE, directory_start, external_locator, local_frame, metadata_start};
#[cfg(feature = "async")]
use zstar::aio;
use zstar::{
    Archive, EntryKind, Error, ErrorKind, Extent, ExternalResolver, Limits, ReaderOptions, Result,
    SeekSource, Source, WriteEntry, Writer, WriterOptions,
};

static INLINE: LazyLock<Bytes> = LazyLock::new(|| common::archive(4096));
static PAGED: LazyLock<Bytes> = LazyLock::new(|| common::archive(1));

#[test]
fn byte_sources_return_shared_slices_and_check_bounds() -> Result<()> {
    let bytes = Bytes::from_static(b"abcdef");
    let check = |read: &dyn Fn(Range<u64>) -> Result<Bytes>| -> Result<()> {
        let part = read(1..4)?;
        assert_eq!(part, b"bcd".as_slice());
        assert_eq!(part.as_ptr(), bytes[1..].as_ptr());
        assert!(read(6..6)?.is_empty());
        for range in [Range { start: 3, end: 2 }, 6..7, u64::MAX..u64::MAX] {
            assert_eq!(read(range).unwrap_err().kind(), ErrorKind::InvalidRequest);
        }
        Ok(())
    };

    let source: Box<dyn Source> = Box::new(bytes.clone());
    assert_eq!(source.size(), 6);
    assert_eq!(source.max_range_bytes(), u64::MAX);
    source.check_valid()?;
    check(&|range| source.read_range(range))?;

    #[cfg(feature = "async")]
    {
        let source = Arc::new(bytes.clone());
        assert_eq!(aio::Source::size(&source), 6);
        assert_eq!(aio::Source::max_range_bytes(&source), u64::MAX);
        aio::Source::check_valid(&source)?;
        check(&|range| block_on(aio::Source::read_range(&source, range)))?;
    }
    Ok(())
}

#[test]
fn seek_sources_read_archives_and_external_objects() -> Result<()> {
    let bytes = archive_with_external_files([("label", vec![Extent::external("key", 5, 4)])]);
    let mut cursor = io::Cursor::new(&bytes);
    cursor.set_position(7);
    let object = SeekSource::new(io::Cursor::new(b"item-1234"))?.with_max_range_bytes(4);
    {
        let source = SeekSource::new(&mut cursor)?;
        assert_eq!(source.size(), bytes.len() as u64);
        let archive = Archive::with_resolver(source, |key: &str| {
            assert_eq!(key, "key");
            Ok(&object)
        })?;
        archive.verify()?;
        assert_contents(&archive.by_name("label")?, b"1234");
    }
    assert_eq!(cursor.position(), 7);

    #[cfg(feature = "async")]
    block_on(async {
        let mut cursor = Cursor::new(&bytes);
        cursor.set_position(7);
        let object = aio::SeekSource::new(Cursor::new(b"item-1234"))
            .await?
            .with_max_range_bytes(4);
        let source = aio::SeekSource::new(&mut cursor).await?;
        assert_eq!(aio::Source::size(&source), bytes.len() as u64);
        let archive = aio::Archive::with_resolver(source, |key: &str| {
            assert_eq!(key, "key");
            std::future::ready(Ok(&object))
        })
        .await?;
        archive.verify().await?;
        let mut label = [0; 4];
        archive
            .by_name("label")
            .await?
            .read_exact(&mut label)
            .await?;
        assert_eq!(&label, b"1234");
        drop(archive);
        assert_eq!(cursor.position(), 7);
        Ok::<_, Error>(())
    })?;
    Ok(())
}

#[test]
fn seek_sources_check_limits_and_restore_the_cursor_on_short_reads() -> Result<()> {
    let mut file = tempfile::NamedTempFile::new()?;
    io::Write::write_all(&mut file, b"abcdef")?;
    let source = SeekSource::new(file.reopen()?)?.with_max_range_bytes(4);
    #[cfg(feature = "async")]
    let async_source = block_on(aio::SeekSource::new(futures_util::io::AllowStdIo::new(
        file.reopen()?,
    )))?
    .with_max_range_bytes(4);
    file.as_file().set_len(4)?;
    let check = |read: &dyn Fn(Range<u64>) -> Result<Bytes>| -> Result<()> {
        assert_eq!(read(0..4)?, b"abcd".as_slice());
        assert!(read(6..6)?.is_empty());
        assert_eq!(read(2..7).unwrap_err().kind(), ErrorKind::InvalidRequest);
        assert_eq!(read(0..5).unwrap_err().kind(), ErrorKind::ResourceLimit);
        assert_eq!(
            io::Error::from(read(2..6).unwrap_err()).kind(),
            io::ErrorKind::UnexpectedEof
        );
        Ok(())
    };
    check(&|range| source.read_range(range))?;
    assert_eq!(source.into_inner().stream_position()?, 0);
    #[cfg(feature = "async")]
    {
        check(&|range| block_on(aio::Source::read_range(&async_source, range)))?;
        assert_eq!(async_source.into_inner().into_inner().stream_position()?, 0);
    }
    Ok(())
}

#[cfg(feature = "async")]
#[test]
fn async_seek_source_repositions_after_cancellation_and_serializes_reads() -> Result<()> {
    use aio::Source as _;

    block_on(async {
        let archive = aio::Archive::new(recording(INLINE.clone())).await?;
        let mut reader = archive.by_name("a/file").await?;
        reader.seek(SeekFrom::Start(7)).await?;
        let source = aio::SeekSource::new(reader).await?;
        assert_pending(source.read_range(100..104));
        let (first, last) =
            futures_util::future::try_join(source.read_range(1..4), source.read_range(5117..5120))
                .await?;
        assert_eq!(first, pattern(1, 3));
        assert_eq!(last, pattern(5117, 3));
        assert_eq!(source.into_inner().position(), 7);
        Ok(())
    })
}

#[test]
fn terminal_signatures_distinguish_unsupported_versions_from_invalid_input() {
    for (signature, kind) in [
        (b"Z*02", ErrorKind::UnsupportedVersion),
        (b"Z*xx", ErrorKind::NotZstar),
        (b"junk", ErrorKind::NotZstar),
    ] {
        let mut bytes = INLINE.to_vec();
        let signature_at = bytes.len() - signature.len();
        bytes[signature_at..].copy_from_slice(signature);
        let bytes = Bytes::from(bytes);
        assert_eq!(Archive::new(bytes.clone()).unwrap_err().kind(), kind);
        #[cfg(feature = "async")]
        assert_eq!(block_on(aio::Archive::new(bytes)).unwrap_err().kind(), kind);
    }
}

struct RecordingSource {
    bytes: Bytes,
    reads: Mutex<Vec<Range<u64>>>,
    max_range_bytes: u64,
    invalid: bool,
    #[cfg(feature = "async")]
    active: AtomicUsize,
}

impl RecordingSource {
    const fn with_max_range_bytes(mut self, maximum: u64) -> Self {
        self.max_range_bytes = maximum;
        self
    }

    fn take_reads(&self) -> Vec<Range<u64>> {
        std::mem::take(&mut *self.reads.lock().unwrap())
    }

    #[cfg(feature = "async")]
    fn active_reads(&self) -> usize {
        self.active.load(Ordering::SeqCst)
    }
}

#[cfg(feature = "async")]
impl aio::Source for RecordingSource {
    fn check_valid(&self) -> Result<()> {
        Source::check_valid(self)
    }

    fn size(&self) -> u64 {
        Source::size(self)
    }

    fn max_range_bytes(&self) -> u64 {
        self.max_range_bytes
    }

    async fn read_range(&self, range: Range<u64>) -> Result<Bytes> {
        self.reads.lock().unwrap().push(range.clone());
        self.active.fetch_add(1, Ordering::SeqCst);
        let _guard = Active(&self.active);
        let mut yielded = false;
        poll_fn(|context| {
            if yielded {
                Poll::Ready(())
            } else {
                yielded = true;
                context.waker().wake_by_ref();
                Poll::Pending
            }
        })
        .await;
        aio::Source::read_range(&self.bytes, range).await
    }
}

impl Source for RecordingSource {
    fn check_valid(&self) -> Result<()> {
        if self.invalid {
            return Err(Error::new(ErrorKind::Transport, "object changed"));
        }
        Ok(())
    }

    fn size(&self) -> u64 {
        self.bytes.size()
    }

    fn max_range_bytes(&self) -> u64 {
        self.max_range_bytes
    }

    fn read_range(&self, range: Range<u64>) -> Result<Bytes> {
        self.reads.lock().unwrap().push(range.clone());
        Source::read_range(&self.bytes, range)
    }
}

#[cfg(feature = "async")]
struct Active<'a>(&'a AtomicUsize);

#[cfg(feature = "async")]
impl Drop for Active<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

fn recording(bytes: impl Into<Bytes>) -> RecordingSource {
    RecordingSource {
        bytes: bytes.into(),
        reads: Mutex::default(),
        max_range_bytes: u64::MAX,
        invalid: false,
        #[cfg(feature = "async")]
        active: AtomicUsize::default(),
    }
}

struct TestResolver<S> {
    objects: BTreeMap<&'static str, S>,
    opened: Mutex<Vec<String>>,
}

impl<S: Clone> TestResolver<S> {
    fn new(locator: &'static str, source: S) -> Self {
        Self {
            objects: BTreeMap::from([(locator, source)]),
            opened: Mutex::default(),
        }
    }

    fn open_source(&self, locator: &str) -> Result<S> {
        self.opened.lock().unwrap().push(locator.to_owned());
        self.objects
            .get(locator)
            .cloned()
            .ok_or_else(|| Error::new(ErrorKind::NotFound, "external object not found"))
    }

    fn take_opens(&self) -> Vec<String> {
        std::mem::take(&mut *self.opened.lock().unwrap())
    }
}

impl<S: Clone + Source> ExternalResolver for &TestResolver<S> {
    type Source = S;

    fn open(&self, locator: &str) -> Result<S> {
        self.open_source(locator)
    }
}

#[cfg(feature = "async")]
impl<S: Clone + aio::Source> aio::ExternalResolver for &TestResolver<S> {
    type Source = S;

    fn open(&self, locator: &str) -> impl Future<Output = Result<S>> + Send {
        std::future::ready(self.open_source(locator))
    }
}

fn single_file_archive(payload: &[u8], options: WriterOptions) -> Bytes {
    let mut writer = Writer::with_options(Vec::new(), options).unwrap();
    writer.add_bytes("file", payload).unwrap();
    writer.finish().unwrap();
    writer.into_inner().into()
}

fn replace_entry_page(archive: &[u8], page: &[u8], last_path: &str) -> Bytes {
    #[derive(serde::Serialize)]
    struct Directory<'a> {
        version: u8,
        pages: [(&'a str, u64, u64, u64); 1],
    }

    wire::replace_metadata(archive, Some(page), |encoded| {
        let directory = Directory {
            version: 1,
            pages: [(last_path, 0, encoded, page.len() as u64)],
        };
        wire::encode(&directory)
    })
}

#[test]
fn packed_frame_is_shared_across_readers_and_still_checks_extent_bounds() -> Result<()> {
    let mut writer = Writer::new(Vec::new())?;
    for (path, content) in [("a", b"a"), ("b", b"b"), ("bad", b"!")] {
        writer.add_bytes(path, content)?;
    }
    writer.finish()?;
    let bytes = writer.into_inner();
    let encoded_size = metadata_start(&bytes);
    let decoded_size = zstd_safe::get_frame_content_size(&bytes[..encoded_size])
        .unwrap()
        .unwrap();
    let locator = format!("urn:zstar:self:{encoded_size}@0");
    let entries = [("a", 512), ("b", 1536), ("bad", decoded_size)]
        .map(|(path, offset)| (path, 0, 0o644, 0, 0, 0, [(locator.as_str(), 1, offset)]));
    let page = wire::encode(&BTreeMap::from([("entries", entries)]));
    let bytes = replace_entry_page(&bytes, &page, "bad");

    for (limit, requests) in [(0, 3), (decoded_size - 1, 3), (decoded_size, 1)] {
        let source = recording(bytes.clone());
        let archive = Archive::with_options(
            &source,
            ReaderOptions {
                max_cached_frame_bytes: limit,
                ..ReaderOptions::default()
            },
        )?;
        let first = archive.by_name("a")?;
        let second = archive.by_name("b")?;
        let bad = archive.by_name("bad")?;
        source.take_reads();
        let mut byte = [0];
        first.read_exact_at(&mut byte, 0)?;
        assert_eq!(&byte, b"a");
        second.read_exact_at(&mut byte, 0)?;
        assert_eq!(&byte, b"b");
        assert_eq!(
            bad.read_exact_at(&mut byte, 0).unwrap_err().kind(),
            ErrorKind::MalformedMetadata
        );
        assert_eq!(&byte, b"b");
        assert_eq!(source.take_reads(), vec![0..encoded_size as u64; requests]);
    }

    #[cfg(feature = "async")]
    block_on(async {
        let source = recording(bytes);
        let archive = aio::Archive::new(&source).await?;
        let mut first = archive.by_name("a").await?;
        let mut second = archive.by_name("b").await?;
        source.take_reads();
        let mut byte = [0];
        first.read_exact(&mut byte).await?;
        assert_eq!(byte, *b"a");
        second.read_exact(&mut byte).await?;
        assert_eq!(byte, *b"b");
        assert_eq!(
            source.take_reads(),
            std::slice::from_ref(&(0..encoded_size as u64))
        );
        Ok::<_, Error>(())
    })?;
    Ok(())
}

#[test]
fn shared_frame_cache_evicts_the_least_recently_used_frame() -> Result<()> {
    let mut writer = Writer::with_options(
        Vec::new(),
        WriterOptions {
            frame_size: 1024,
            ..WriterOptions::default()
        },
    )?;
    let names = ["a", "b", "c", "d", "e"];
    for name in names {
        writer.add_bytes(name, name.as_bytes())?;
    }
    writer.finish()?;

    let source = recording(writer.into_inner());
    let archive = Archive::new(&source)?;
    let entries = names.map(|name| archive.by_name(name).unwrap());
    let ranges = entries.each_ref().map(|entry| {
        let (offset, size) = local_frame(&entry.metadata().extents[0]);
        offset..offset + size
    });
    source.take_reads();

    for index in [0, 1, 2, 3, 0, 4, 0, 1] {
        assert_contents(&entries[index], names[index].as_bytes());
    }
    let expected = [0, 1, 2, 3, 4, 1].map(|index| ranges[index].clone());
    assert_eq!(source.take_reads(), expected);
    Ok(())
}

#[test]
fn malformed_sparse_extents_are_rejected_during_page_validation() {
    let bytes = single_file_archive(b"x", WriterOptions::default());
    let local = "urn:zstar:self:1@0";
    for extents in [
        vec![("zero:", 0)],
        vec![("zero:", u64::MAX), ("zero:", 1)],
        vec![("zero:", i64::MAX as u64 + 1)],
        vec![(local, 511), ("zero:", 512), (local, 1)],
        vec![("urn:zstar:self:1@0+0", 1)],
        vec![("urn:zstar:self:01@0", 1)],
        vec![("URN:zstar:self:1@0", 1)],
        vec![("urn:zstar:self:1@18446744073709551615", 1)],
    ] {
        let entries = [("file", 0, 0o644, 0, 0, 0, &extents)];
        let page = wire::encode(&BTreeMap::from([("entries", entries)]));
        let malformed = replace_entry_page(&bytes, &page, "file");
        let archive = Archive::new(malformed).unwrap();
        assert_eq!(
            archive.get("file").unwrap_err().kind(),
            ErrorKind::MalformedMetadata,
            "{extents:?}"
        );
    }
}

#[test]
fn sparse_ranges_read_zeros_without_fetching_data() -> Result<()> {
    const HOLE: u64 = 1 << 40;
    let bytes = archive_with_external_files([(
        "file",
        vec![
            Extent::zero(HOLE),
            Extent::zero(4),
            Extent::external(EXTERNAL_LOCATOR, 0, 2),
            Extent::zero(5),
        ],
    )]);
    let source = recording(bytes);
    let external = Arc::new(recording(b"ab".as_slice()));
    let store = TestResolver::new(EXTERNAL_LOCATOR, Arc::clone(&external));
    let check_hole = || {
        assert_eq!(source.take_reads(), []);
        assert_eq!(store.take_opens(), Vec::<String>::new());
        assert_eq!(external.take_reads(), []);
    };

    let check_mixed = || {
        assert_eq!(source.take_reads(), []);
        assert_eq!(store.take_opens(), [EXTERNAL_LOCATOR]);
        assert_eq!(external.take_reads(), std::slice::from_ref(&(0..2)));
    };

    let archive = Archive::with_resolver(&source, &store)?;
    let mut reader = archive.by_name("file")?;
    source.take_reads();
    assert_read_at(&reader, HOLE - 2, &[0; 4]);
    reader.seek(SeekFrom::Start(HOLE - 2))?;
    let mut buf = [1; 4];
    reader.read_exact(&mut buf)?;
    assert_eq!(buf, [0; 4]);
    check_hole();

    assert_read_at(&reader, HOLE + 3, b"\0ab\0");
    assert_eq!(reader.position(), HOLE + 2);
    check_mixed();

    #[cfg(feature = "async")]
    block_on(async {
        let archive = aio::Archive::with_resolver(&source, &store).await?;
        let mut reader = archive.by_name("file").await?;
        source.take_reads();
        reader.seek(SeekFrom::Start(HOLE - 2)).await?;
        let mut buf = [1; 4];
        reader.read_exact(&mut buf).await?;
        assert_eq!(buf, [0; 4]);
        buf.fill(1);
        reader.read_exact_at(&mut buf, HOLE - 2).await?;
        assert_eq!(buf, [0; 4]);
        check_hole();

        buf.fill(1);
        reader.read_exact_at(&mut buf, HOLE + 3).await?;
        assert_eq!(&buf, b"\0ab\0");
        assert_eq!(reader.position(), HOLE + 2);
        check_mixed();
        Ok::<_, Error>(())
    })?;
    Ok(())
}

#[test]
fn copying_unaligned_external_data_runs_materializes_the_holes() -> Result<()> {
    let data = Extent::external(EXTERNAL_LOCATOR, 0, 1);
    let bytes = archive_with_external_files([("file", vec![data.clone(), Extent::zero(2), data])]);
    let store = TestResolver::new(EXTERNAL_LOCATOR, Bytes::from_static(b"a"));
    let archive = Archive::with_resolver(bytes, &store)?;
    let mut writer = Writer::new(Vec::new())?;
    writer.materialize_entry(&archive.get("file")?.unwrap())?;
    writer.finish()?;
    let archive = Archive::from_bytes(writer.into_inner())?;
    let reader = archive.by_name("file")?;
    assert!(
        reader
            .metadata()
            .extents
            .iter()
            .all(|extent| !extent.is_sparse())
    );
    assert_contents(&reader, b"a\0\0a");
    Ok(())
}

#[test]
fn reads_and_copy_reject_bad_frame_checksum() {
    let original = single_file_archive(b"A", WriterOptions::default());
    let archive = Archive::new(&original).unwrap();
    let entry = archive.by_name("file").unwrap();
    let extent = &entry.metadata().extents[0];
    assert!(!extent.is_external());
    let range = usize::try_from(local_frame(extent).0).unwrap()
        ..usize::try_from(local_frame(extent).0 + local_frame(extent).1).unwrap();
    let mut changed = original.to_vec();
    changed[range.end - 1] ^= 1;
    let changed = Bytes::from(changed);
    let archive = Archive::new(&changed).unwrap();
    assert_eq!(
        archive.verify().unwrap_err().kind(),
        ErrorKind::IntegrityFailure
    );
    let mut reader = archive.by_name("file").unwrap();
    assert_eq!(
        reader.read_exact_at(&mut [0], 0).unwrap_err().kind(),
        ErrorKind::IntegrityFailure
    );
    reader.seek(SeekFrom::End(0)).unwrap();
    assert_eq!(reader.position(), 1);
    let mut writer = Writer::new(Vec::new()).unwrap();
    let entry = archive.get("file").unwrap().unwrap();
    assert_eq!(
        writer.materialize_entry(&entry).unwrap_err().kind(),
        ErrorKind::IntegrityFailure
    );
    assert!(writer.finish().is_err());
    #[cfg(feature = "async")]
    block_on(async {
        let archive = aio::Archive::new(changed).await.unwrap();
        let mut reader = archive.by_name("file").await.unwrap();
        reader.seek(SeekFrom::End(0)).await.unwrap();

        assert_eq!(reader.position(), 1);
    });
}

const OPAQUE_LOCATOR: &str = "urn:example:object#Keep";
const EXTERNAL_LOCATOR: &str = "https://example.com/object.zst";

#[test]
fn external_ranges_are_checked_against_resolved_snapshots_before_io() -> Result<()> {
    for (offset, length, cap, invalid, kind) in [
        (2, 2, 3, false, ErrorKind::MalformedMetadata),
        (1, 1, 0, false, ErrorKind::ResourceLimit),
        (1, 1, 3, true, ErrorKind::Transport),
    ] {
        let extent = Extent::external(EXTERNAL_LOCATOR, offset, length);
        let bytes = archive_with_external_files([("file", vec![extent])]);
        let mut source = recording(b"ABC".as_slice()).with_max_range_bytes(cap);
        source.invalid = invalid;
        let store = TestResolver::new(EXTERNAL_LOCATOR, &source);
        let archive = Archive::with_resolver(&bytes, &store)?;
        let reader = archive.by_name("file")?;
        assert_eq!(reader.read_exact_at(&mut [0], 0).unwrap_err().kind(), kind);
        assert_eq!(source.take_reads(), []);

        #[cfg(feature = "async")]
        block_on(async {
            let archive = aio::Archive::with_resolver(&bytes, &store).await?;
            let reader = archive.by_name("file").await?;
            let error = reader.read_exact_at(&mut [0], 0).await.unwrap_err();
            assert_eq!(error.kind(), kind);
            assert_eq!(source.take_reads(), []);
            Ok::<_, Error>(())
        })?;
    }
    Ok(())
}

#[test]
fn external_source_limit_counts_distinct_locators_per_operation_or_cursor() -> Result<()> {
    let first = "https://example.com/frame/first";
    let second = "https://example.com/frame/second";
    let mut store = TestResolver::new(first, Bytes::from_static(b"x"));
    store.objects.insert(second, Bytes::from_static(b"y"));
    let disabled = ReaderOptions {
        max_external_sources: 0,
        ..ReaderOptions::default()
    };
    let single = archive_with_external_files([("file", vec![Extent::external(first, 0, 1)])]);
    let mut file = Archive::open(single, disabled, &store)?.by_name("file")?;
    file.read_exact_at(&mut [], 1)?;
    let error = file.read_exact_at(&mut [0], 0).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::ResourceLimit);
    let error = file.read_exact(&mut [0]).unwrap_err();
    assert_eq!(Error::from(error).kind(), ErrorKind::ResourceLimit);
    assert_eq!(store.take_opens(), Vec::<String>::new());

    let extents = [first, second].map(|locator| Extent::external(locator, 0, 1));
    let repeated = vec![extents[0].clone(); 2];
    let bytes = archive_with_external_files([("distinct", extents.into()), ("repeated", repeated)]);
    let limited = || ReaderOptions {
        max_external_sources: 1,
        ..ReaderOptions::default()
    };
    let check_partial = |err: Error, buf: [u8; 2], position| {
        assert_eq!(err.kind(), ErrorKind::ResourceLimit);
        assert_eq!(buf, [b'x', 99]);
        assert_eq!(position, 0);
    };
    let check_stream = |err: io::Error, output: &[u8]| {
        assert_eq!(Error::from(err).kind(), ErrorKind::ResourceLimit);
        assert_eq!(output, b"x");
        assert_eq!(store.take_opens(), [first; 2]);
    };

    let archive = Archive::open(&bytes, limited(), &store)?;
    let mut distinct = archive.by_name("distinct")?;
    let mut buf = [99; 2];
    let err = distinct.read_exact_at(&mut buf, 0).unwrap_err();
    check_partial(err, buf, distinct.position());
    let mut output = Vec::new();
    check_stream(distinct.read_to_end(&mut output).unwrap_err(), &output);
    distinct.read_exact_at(&mut buf[1..], 1)?;
    assert_eq!(&buf, b"xy");
    assert_eq!(distinct.position(), 1);
    assert_contents(&archive.by_name("repeated")?, b"xx");
    assert_eq!(store.take_opens(), [second, first]);

    #[cfg(feature = "async")]
    block_on(async {
        let archive = aio::Archive::open(&bytes, limited(), &store).await?;
        let mut distinct = archive.by_name("distinct").await?;
        let mut buf = [99; 2];
        let err = distinct.read_exact_at(&mut buf, 0).await.unwrap_err();
        check_partial(err, buf, distinct.position());
        let mut output = Vec::new();
        check_stream(
            distinct.read_to_end(&mut output).await.unwrap_err(),
            &output,
        );
        distinct.read_exact_at(&mut buf[1..], 1).await?;
        assert_eq!(&buf, b"xy");
        assert_eq!(distinct.position(), 1);
        let repeated = archive.by_name("repeated").await?;
        buf.fill(99);
        repeated.read_exact_at(&mut buf, 0).await?;
        assert_eq!(&buf, b"xx");
        assert_eq!(store.take_opens(), [second, first]);
        Ok::<_, Error>(())
    })?;
    Ok(())
}

fn archive_with_external_files<'a>(
    entries: impl IntoIterator<Item = (&'a str, Vec<Extent>)>,
) -> Bytes {
    let mut writer = Writer::new(Vec::new()).unwrap();
    for (name, extents) in entries {
        writer
            .add_extents(WriteEntry::file(name, 0), extents)
            .unwrap();
    }
    writer.finish().unwrap();
    writer.into_inner().into()
}

#[test]
fn positional_reads_reuse_the_external_source_within_a_request() -> Result<()> {
    fn missing(locator: &str) -> Result<Bytes> {
        assert_eq!(locator, OPAQUE_LOCATOR);
        Err(Error::new(ErrorKind::NotFound, "unknown object"))
    }

    let bytes = archive_with_external_files([(
        "file",
        vec![
            Extent::external(OPAQUE_LOCATOR, 2, 2),
            Extent::external(OPAQUE_LOCATOR, 0, 1),
        ],
    )]);
    let source = Arc::new(recording(b"A!B?".as_slice()).with_max_range_bytes(1));
    let store = TestResolver::new(OPAQUE_LOCATOR, Arc::clone(&source));
    let archive = Archive::with_resolver(&bytes, &store)?;
    let mut reader = archive.by_name("file")?;
    assert_eq!(source.take_reads(), []);
    reader.seek(SeekFrom::Start(1))?;
    assert_read_at(&reader, 1, b"?A");
    assert_eq!(store.take_opens(), [OPAQUE_LOCATOR]);
    assert_eq!(source.take_reads(), [3..4, 0..1]);

    let archive = Archive::with_resolver(&bytes, missing)?;
    archive.verify()?;
    let error = archive
        .by_name("file")?
        .read_exact_at(&mut [0; 2], 1)
        .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::NotFound);

    #[cfg(feature = "async")]
    block_on(async {
        async fn missing_async(locator: &str) -> Result<Bytes> {
            std::future::ready(()).await;
            missing(locator)
        }

        let archive = aio::Archive::with_resolver(&bytes, missing_async).await?;
        let reader = archive.by_name("file").await?;
        let error = reader.read_exact_at(&mut [0], 0).await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::NotFound);

        let archive = aio::Archive::with_resolver(&bytes, &store).await?;
        let mut reader = archive.by_name("file").await?;
        assert_eq!(store.take_opens(), Vec::<String>::new());
        reader.seek(SeekFrom::Start(1)).await?;
        let mut output = [0; 2];
        reader.read_exact_at(&mut output, 1).await?;
        assert_eq!(&output, b"?A");
        assert_eq!(store.take_opens(), [OPAQUE_LOCATOR]);
        assert_eq!(source.take_reads(), [3..4, 0..1]);
        assert_eq!(reader.position(), 1);
        let mut byte = [0];
        reader.read_exact(&mut byte).await?;
        assert_eq!(&byte, b"?");
        Ok::<_, Error>(())
    })?;
    Ok(())
}

fn external_archive(length: u64) -> Bytes {
    archive_with_external_files([(
        "external",
        vec![Extent::external(EXTERNAL_LOCATOR, 0, length)],
    )])
}

#[test]
fn external_contents_can_be_read_and_materialized() -> Result<()> {
    let payload = b"external payload";
    let store = TestResolver::new(EXTERNAL_LOCATOR, Bytes::from_static(payload));
    let archive = Archive::with_resolver(external_archive(payload.len() as u64), &store)?;
    let entry = archive.get("external")?.unwrap();
    let reader = entry.open()?;
    assert_eq!(store.take_opens(), Vec::<String>::new());
    assert_contents(&reader, payload);
    assert_eq!(store.take_opens(), [EXTERNAL_LOCATOR]);

    let mut writer = Writer::new(Vec::new())?;
    writer.materialize_entry(&entry)?;
    writer.finish()?;
    let output = Archive::from_bytes(writer.into_inner())?;
    let file = output.by_name("external")?;
    assert_contents(&file, payload);
    assert!(
        file.metadata()
            .extents
            .iter()
            .all(|extent| external_locator(extent).is_none())
    );
    Ok(())
}

#[test]
fn streaming_clones_reuse_a_handle_after_concurrent_opens() -> Result<()> {
    let barrier = std::sync::Barrier::new(2);
    let handles = [recording(b"ab".as_slice()), recording(b"ab".as_slice())];
    let archive = Archive::with_resolver(external_archive(2), |_: &str| {
        let leader = barrier.wait().is_leader();
        Ok(&handles[usize::from(leader)])
    })?;
    let reader = archive.by_name("external")?;
    let read = || {
        let mut bytes = [0; 2];
        reader.clone().read_exact(&mut bytes).unwrap();
        bytes
    };
    std::thread::scope(|scope| {
        let other = scope.spawn(read);
        assert_eq!(read(), *b"ab");
        assert_eq!(other.join().unwrap(), *b"ab");
    });
    let mut counts = handles.each_ref().map(|handle| handle.take_reads().len());
    counts.sort_unstable();
    assert_eq!(counts, [0, 2]);
    Ok(())
}

#[test]
fn immutable_locators_survive_independent_reads_and_reopens() -> Result<()> {
    let bytes = archive_with_external_files([(
        "external",
        vec![Extent::external(EXTERNAL_LOCATOR, 0, 1); 2],
    )]);
    let store = TestResolver::new(EXTERNAL_LOCATOR, Bytes::from_static(b"A"));
    let archive = Archive::with_resolver(&bytes, &store)?;
    let mut reader = archive.by_name("external")?;
    let mut byte = [0];
    reader.read_exact(&mut byte)?;
    assert_eq!(&byte, b"A");
    assert_contents(&reader, b"AA");
    let reopened = Archive::with_resolver(&bytes, &store)?;
    assert_contents(&reopened.by_name("external")?, b"AA");
    assert_eq!(reader.position(), 1);
    reader.clone().read_exact(&mut byte)?;
    assert_eq!(&byte, b"A");
    reader.read_exact(&mut byte)?;
    assert_eq!(&byte, b"A");
    assert_eq!(store.take_opens(), [EXTERNAL_LOCATOR; 3]);

    #[cfg(feature = "async")]
    block_on(async {
        let archive = aio::Archive::with_resolver(&bytes, &store).await?;
        let mut reader = archive.by_name("external").await?;
        reader.read_exact(&mut byte).await?;
        assert_eq!(&byte, b"A");
        let reopened = aio::Archive::with_resolver(&bytes, &store).await?;
        for file in [&reader, &reopened.by_name("external").await?] {
            let mut buf = [0; 2];
            file.read_exact_at(&mut buf, 0).await?;
            assert_eq!(&buf, b"AA");
        }
        assert_eq!(reader.position(), 1);
        reader.clone().read_exact(&mut byte).await?;
        assert_eq!(&byte, b"A");
        reader.read_exact(&mut byte).await?;
        assert_eq!(&byte, b"A");
        assert_eq!(store.take_opens(), [EXTERNAL_LOCATOR; 3]);
        Ok::<_, Error>(())
    })?;
    Ok(())
}

fn archive_with_local_and_external_files() -> Bytes {
    let mut writer = Writer::new(Vec::new()).unwrap();
    writer.add_bytes("archive", b"hello").unwrap();
    let external = Extent::external(EXTERNAL_LOCATOR, 0, 1);
    writer
        .add_extents(WriteEntry::file("external", 0), vec![external])
        .unwrap();
    writer.finish().unwrap();
    writer.into_inner().into()
}

#[test]
fn reference_entry_uses_only_metadata() {
    const LOCATOR: &str = "https://example.com/source.tar.zst";
    let bytes = archive_with_local_and_external_files();
    let start = metadata_start(&bytes) as u64;
    let options = || ReaderOptions {
        footer_prefetch_bytes: 0,
        ..ReaderOptions::default()
    };
    let input = recording(bytes.clone());
    let source = Archive::with_options(&input, options()).unwrap();

    let mut writer = Writer::new(Vec::new()).unwrap();
    for entry in source.entries() {
        writer
            .reference_entry(&entry.unwrap(), |_| Ok(LOCATOR.into()))
            .unwrap();
    }
    writer.finish().unwrap();
    assert!(input.take_reads().iter().all(|range| range.start >= start));

    let output = Bytes::from(writer.into_inner());
    let member = source.get("archive").unwrap().unwrap();
    let extent = &member.metadata().extents[0];
    let offset = usize::try_from(local_frame(extent).0).unwrap();
    let end = usize::try_from(local_frame(extent).0 + local_frame(extent).1).unwrap();
    let frame = &bytes[offset..end];
    let length = zstd_safe::get_frame_content_size(frame).unwrap().unwrap();
    let mut decoded = Vec::with_capacity(usize::try_from(length).unwrap());
    zstd_safe::decompress(&mut decoded, frame).unwrap();
    let store = TestResolver::new(LOCATOR, Bytes::from(decoded));
    let archive = Archive::with_resolver(&output, &store).unwrap();
    let file = archive.by_name("archive").unwrap();
    assert_eq!(external_locator(&file.metadata().extents[0]), Some(LOCATOR));
    assert_contents(&file, b"hello");
    let existing = archive.get("external").unwrap().unwrap();
    let external = source.get("external").unwrap().unwrap();
    assert_eq!(existing.metadata().extents, external.metadata().extents);

    #[cfg(feature = "async")]
    block_on(async {
        let source = aio::Archive::with_options(&input, options()).await.unwrap();
        let mut writer = aio::Writer::new(Cursor::new(Vec::new())).unwrap();
        let mut entries = source.entries();
        while let Some(entry) = entries.next().await {
            writer
                .reference_entry(&entry.unwrap(), |_| Ok(LOCATOR.into()))
                .await
                .unwrap();
        }
        writer.finish().await.unwrap();
        assert_eq!(writer.into_inner().into_inner(), output);
        assert!(input.take_reads().iter().all(|range| range.start >= start));
    });
}

#[test]
fn external_metadata_opens_without_a_resolver() -> Result<()> {
    let archive = Archive::from_bytes(external_archive(1))?;
    let mut entries = archive.entries();
    let entry = entries.next().unwrap()?;
    assert_eq!(entry.path(), "external");
    assert!(entries.next().is_none());
    let file = archive.by_name("external")?;
    let error = file.read_exact_at(&mut [0], 0).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::UnsupportedFeature);
    Ok(())
}

#[cfg(feature = "async")]
#[test]
fn borrowed_async_source_supports_reading_seeking_and_copying() {
    block_on(async {
        let source = INLINE.clone();
        let archive = aio::Archive::new(&source).await.unwrap();
        let file = archive.get("a/file").await.unwrap().unwrap();
        assert_eq!(
            archive.by_name("a").await.unwrap_err().kind(),
            ErrorKind::InvalidRequest
        );
        let mut reader = file.open().unwrap();
        drop(archive);
        assert_eq!(reader.seek(SeekFrom::End(-1)).await.unwrap(), 5119);
        let mut byte = [0];
        reader.read_exact(&mut byte).await.unwrap();
        assert_eq!(byte.as_slice(), pattern(5119, 1));

        let mut writer = aio::Writer::new(Cursor::new(Vec::new())).unwrap();
        writer.materialize_entry(&file).await.unwrap();
    });
}

#[test]
fn prefetched_pages_are_reused_even_without_the_parsed_cache() {
    let metadata = metadata_start(&PAGED);
    let directory = directory_start(&PAGED);
    for (suffix_start, expected_reads) in [(metadata, 1), (metadata + 1, 2), (directory - 1, 3)] {
        let source = recording(PAGED.clone());
        let archive = Archive::with_options(
            &source,
            ReaderOptions {
                footer_prefetch_bytes: (PAGED.len() - suffix_start) as u64,
                metadata_cache_bytes: 0,
                ..ReaderOptions::default()
            },
        )
        .unwrap();
        assert!(archive.get("a").unwrap().is_some());
        assert!(archive.get("z").unwrap().is_some());
        assert_eq!(source.take_reads().len(), expected_reads);
    }
}

#[cfg(feature = "async")]
#[test]
fn asynchronous_sources_suspend_and_fetch_only_selected_dependencies() {
    block_on(async {
        let start = metadata_start(&PAGED) as u64;
        for (footer_prefetch_bytes, open_reads, lookup_reads) in [(128 << 10, 1, 0), (0, 2, 2)] {
            let source = recording(PAGED.clone());
            let archive = aio::Archive::with_options(
                &source,
                ReaderOptions {
                    footer_prefetch_bytes,
                    ..ReaderOptions::default()
                },
            )
            .await
            .unwrap();
            assert_eq!(source.take_reads().len(), open_reads);
            let reader = archive.by_name("a/file").await.unwrap();
            reader.read_exact_at(&mut [], 5120).await.unwrap();
            let ranges = source.take_reads();
            assert_eq!(ranges.len(), lookup_reads);
            assert!(ranges.iter().all(|range| range.start >= start));
            let mut buf = [0; 3];
            reader.read_exact_at(&mut buf, 2047).await.unwrap();
            assert_eq!(buf.as_slice(), pattern(2047, 3));
            let ranges = source.take_reads();
            assert_eq!(ranges.len(), 2);
            assert!(ranges.iter().all(|range| range.end <= start));
            assert_eq!(source.active_reads(), 0);
        }
    });
}

#[cfg(feature = "async")]
fn assert_pending(future: impl Future) {
    assert!(
        pin!(future)
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending()
    );
}

#[test]
fn exact_lookup_and_links_preserve_metadata() {
    let archive = Archive::new(INLINE.clone()).unwrap();
    assert!(archive.get("missing").unwrap().is_none());
    let file = archive.get("a/file").unwrap().unwrap();
    assert_eq!(file.metadata().kind, EntryKind::File);
    assert_eq!(
        (
            file.metadata().mode,
            file.metadata().uid,
            file.metadata().gid,
            file.metadata().mtime_ns,
            file.metadata().size
        ),
        (0o644, 0, 0, 0, 5120)
    );
    let link = archive.get("link").unwrap().unwrap();
    assert!(link.metadata().kind.is_symlink());
    assert_eq!(link.open().unwrap_err().kind(), ErrorKind::InvalidRequest);
    assert_eq!(
        archive.by_name("a").unwrap_err().kind(),
        ErrorKind::InvalidRequest
    );
    let directory = archive.get("a").unwrap().unwrap();
    assert_eq!(directory.metadata().kind, EntryKind::Directory);
    assert_eq!(file.metadata().kind.symlink_target(), None);
    assert_eq!(
        archive.by_name("missing").unwrap_err().kind(),
        ErrorKind::NotFound
    );
    assert_eq!(
        archive.get("../a").unwrap_err().kind(),
        ErrorKind::InvalidRequest
    );
    drop(archive);
    assert_eq!(
        file.metadata().path,
        "a/file",
        "returned entries own their storage"
    );
    assert_eq!(link.metadata().kind.symlink_target(), Some("../a//file"));
}

#[test]
fn blocking_required_reads_respect_source_limit_before_io() -> Result<()> {
    let footer_size = FOOTER_SIZE as u64;
    for (maximum, expected_reads) in [(footer_size - 1, 0), (footer_size, 1)] {
        let source = recording(INLINE.clone()).with_max_range_bytes(maximum);
        let error = Archive::new(&source).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::ResourceLimit);
        let reads = source.take_reads();
        assert_eq!(reads.len(), expected_reads);
        assert!(reads.iter().all(|range| range.end - range.start <= maximum));
    }

    let maximum = (INLINE.len() - FOOTER_SIZE - directory_start(&INLINE)) as u64;
    let source = recording(INLINE.clone()).with_max_range_bytes(maximum);
    let archive = Archive::new(&source)?;
    let reads = source.take_reads();
    assert_eq!(reads.len(), 2);
    assert!(reads.iter().all(|range| range.end - range.start <= maximum));
    assert_eq!(
        archive.get("a/file").unwrap_err().kind(),
        ErrorKind::ResourceLimit
    );
    assert_eq!(source.take_reads(), []);

    let source = recording(PAGED.clone()).with_max_range_bytes(256);
    let archive = Archive::new(&source)?;
    let mut reader = archive.by_name("a/file")?;
    source.take_reads();
    let mut output = [99];
    let error = reader.read_exact_at(&mut output, 0).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::ResourceLimit);
    assert_eq!(output, [99]);
    let error = reader.read(&mut output).unwrap_err();
    assert_eq!(Error::from(error).kind(), ErrorKind::ResourceLimit);
    assert_eq!(output, [99]);
    assert_eq!(reader.position(), 0);
    assert_eq!(source.take_reads(), []);
    Ok(())
}

#[test]
fn positional_reads_validate_the_whole_request_before_io() -> Result<()> {
    let source = recording(INLINE.clone());
    let options = || ReaderOptions {
        limits: Limits {
            max_read_bytes: 3,
            ..Limits::default()
        },
        ..ReaderOptions::default()
    };
    let check = |eof: u64, read: &dyn Fn(&mut [u8], u64) -> Result<()>| -> Result<()> {
        source.take_reads();
        read(&mut [], eof)?;
        let mut buf = [99; 4];
        for (offset, length, kind) in [
            (eof + 1, 0, ErrorKind::InvalidRequest),
            (eof - 1, 2, ErrorKind::InvalidRequest),
            (u64::MAX, 1, ErrorKind::InvalidRequest),
            (2047, 4, ErrorKind::ResourceLimit),
        ] {
            let err = read(&mut buf[..length], offset).unwrap_err();
            assert_eq!(err.kind(), kind, "offset {offset}, length {length}");
            assert_eq!(buf, [99; 4]);
        }
        assert_eq!(source.take_reads(), []);
        read(&mut buf[1..], 2047)?;
        assert_eq!(buf[0], 99);
        assert_eq!(&buf[1..], pattern(2047, 3));
        Ok(())
    };

    let archive = Archive::with_options(&source, options())?;
    let mut reader = archive.by_name("a/file")?;
    reader.seek(SeekFrom::Start(17))?;
    check(reader.metadata().size, &|buf, offset| {
        reader.read_exact_at(buf, offset)
    })?;
    assert_eq!(reader.position(), 17);

    #[cfg(feature = "async")]
    {
        let archive = block_on(aio::Archive::with_options(&source, options()))?;
        let mut reader = block_on(archive.by_name("a/file"))?;
        block_on(reader.seek(SeekFrom::Start(17)))?;
        check(reader.metadata().size, &|buf, offset| {
            block_on(reader.read_exact_at(buf, offset))
        })?;
        assert_eq!(reader.position(), 17);
    }
    Ok(())
}

#[test]
fn exact_reads_can_cross_frames_with_a_decoded_frame_already_cached() {
    const FRAME_SIZE: usize = 64 << 10;
    let payload = vec![b'a'; FRAME_SIZE * 2];
    let bytes = single_file_archive(
        &payload,
        WriterOptions {
            frame_size: FRAME_SIZE,
            ..WriterOptions::default()
        },
    );
    let source = recording(bytes);
    let archive = Archive::with_options(
        &source,
        ReaderOptions {
            max_cached_frame_bytes: 0,
            limits: Limits {
                max_frame_bytes: FRAME_SIZE as u64,
                ..Limits::default()
            },
            ..ReaderOptions::default()
        },
    )
    .unwrap();
    let mut reader = archive.by_name("file").unwrap();
    let mut first_byte = [0];
    reader.read_exact(&mut first_byte).unwrap();
    source.take_reads();
    assert_read_at(&reader, FRAME_SIZE as u64 - 1, b"aa");
    assert_read_at(&reader, 0, b"a");
    assert_eq!(reader.position(), 1);
    assert_eq!(source.take_reads().len(), 1);
}

#[test]
fn cursor_seek_bounds_and_eof_are_explicit() {
    let source = recording(INLINE.clone());
    let archive = Archive::new(&source).unwrap();
    let file = archive.by_name("a/file").unwrap();
    let mut reader = file.clone();
    source.take_reads();
    let mut byte = [0];
    assert_eq!(reader.read(&mut []).unwrap(), 0);
    assert_eq!(reader.seek(SeekFrom::End(0)).unwrap(), 5120);
    assert_eq!(reader.read(&mut byte).unwrap(), 0);
    assert_eq!(source.take_reads(), []);
    for from in [
        SeekFrom::Start(u64::MAX),
        SeekFrom::End(1),
        SeekFrom::End(i64::MIN),
        SeekFrom::Current(i64::MIN),
    ] {
        assert_eq!(
            reader.seek(from).unwrap_err().kind(),
            io::ErrorKind::InvalidInput
        );
        assert_eq!(reader.position(), 5120);
    }
    assert_eq!(reader.seek(SeekFrom::Current(-1)).unwrap(), 5119);
    reader.read_exact(&mut byte).unwrap();
    assert_eq!(byte.as_slice(), pattern(5119, 1));
    assert_eq!(
        reader.read_exact(&mut byte).unwrap_err().kind(),
        io::ErrorKind::UnexpectedEof
    );
    file.read_exact_at(&mut [], 5120).unwrap();
    let mut empty = archive.by_name("empty").unwrap();
    assert_eq!(empty.metadata().size, 0);
    assert_eq!(
        empty.read_exact_at(&mut [], 1).unwrap_err().kind(),
        ErrorKind::InvalidRequest
    );
    assert_eq!(empty.read(&mut byte).unwrap(), 0);
}

#[test]
fn scoped_listings_skip_subtrees_without_skipping_punctuation_siblings() -> Result<()> {
    for page_size in [1, 256, 4096] {
        let mut writer = Writer::with_options(
            Vec::new(),
            WriterOptions {
                page_size,
                ..WriterOptions::default()
            },
        )?;
        for name in ["d!", "d/a!", "d/a0", "d/z", "d0"] {
            writer.add_bytes_with_parents(name, b"")?;
        }
        for i in 0..64 {
            writer.add_bytes_with_parents(format!("d/a/{i:02}"), b"")?;
        }
        writer.finish()?;
        let bytes = Bytes::from(writer.into_inner());
        for cache in [0, 1 << 20] {
            let source = recording(bytes.clone());
            let options = || ReaderOptions {
                footer_prefetch_bytes: 0,
                metadata_cache_bytes: cache,
                ..ReaderOptions::default()
            };
            let archive = Archive::with_options(&source, options())?;
            source.take_reads();
            let names = archive
                .entries_under("d", Some(1))
                .map(|entry| entry.map(|m| m.path().to_owned()))
                .collect::<Result<Vec<_>>>()?;
            assert_eq!(names, ["d/a", "d/a!", "d/a0", "d/z"]);
            assert!(source.take_reads().len() <= 7);
            #[cfg(feature = "async")]
            block_on(async {
                let archive = aio::Archive::with_options(&source, options()).await?;
                let mut entries = archive.entries_under("d", Some(1));
                for name in &names {
                    assert_eq!(entries.next().await.unwrap()?.path(), name);
                }
                assert!(entries.next().await.is_none());
                Ok::<_, Error>(())
            })?;
            assert_eq!(
                archive
                    .entries_under("d", None)
                    .collect::<Result<Vec<_>>>()?
                    .len(),
                68
            );
            for (path, depth, kind) in [
                ("", 0, ErrorKind::InvalidRequest),
                ("d/z", 1, ErrorKind::InvalidRequest),
                ("missing", 1, ErrorKind::NotFound),
            ] {
                let mut entries = archive.entries_under(path, Some(depth));
                assert_eq!(entries.next().unwrap().unwrap_err().kind(), kind);
                assert!(entries.next().is_none());
            }
        }
    }
    Ok(())
}

#[test]
fn listing_surfaces_later_page_corruption_once_in_both_apis() {
    let mut corrupt = PAGED.to_vec();
    corrupt[directory_start(&PAGED) - 1] ^= 1;
    let corrupt = Bytes::from(corrupt);
    let archive = Archive::new(&corrupt).unwrap();
    let mut entries = archive.entries();
    for name in ["a", "a-b", "a/file", "empty", "link"] {
        assert_eq!(entries.next().unwrap().unwrap().metadata().path, name);
    }
    assert_eq!(
        entries.next().unwrap().unwrap_err().kind(),
        ErrorKind::IntegrityFailure
    );
    assert!(entries.next().is_none());
    assert!(entries.next().is_none());
    #[cfg(feature = "async")]
    block_on(async {
        let archive = aio::Archive::new(&corrupt).await.unwrap();
        let mut entries = archive.entries();
        for name in ["a", "a-b", "a/file", "empty", "link"] {
            assert_eq!(entries.next().await.unwrap().unwrap().metadata().path, name);
        }
        assert_eq!(
            entries.next().await.unwrap().unwrap_err().kind(),
            ErrorKind::IntegrityFailure
        );
        assert!(entries.next().await.is_none());
        assert!(entries.is_terminated());
    });
}

#[test]
fn listing_enforces_total_entry_limits() {
    let limits = Limits {
        max_entries: 3,
        ..Limits::default()
    };
    let archive = Archive::with_options(
        PAGED.clone(),
        ReaderOptions {
            limits,
            ..ReaderOptions::default()
        },
    )
    .unwrap();
    let mut entries = archive.entries();
    for _ in 0..3 {
        entries.next().unwrap().unwrap();
    }
    assert_eq!(
        entries.next().unwrap().unwrap_err().kind(),
        ErrorKind::ResourceLimit
    );
    assert!(entries.next().is_none());
}

#[test]
fn cursors_verify_complete_frames_before_modifying_output() {
    let archive = Archive::new(INLINE.clone()).unwrap();
    let entry = archive.get("a/file").unwrap().unwrap();
    let extent = &entry.metadata().extents[0];
    let checksum = usize::try_from(local_frame(extent).0 + local_frame(extent).1 - 1).unwrap();
    let mut corrupt = INLINE.to_vec();
    corrupt[checksum] ^= 1;
    let corrupt = Bytes::from(corrupt);
    let archive = Archive::new(&corrupt).unwrap();
    let mut reader = archive.by_name("a/file").unwrap();

    let mut output = [0xaa];
    let error = reader.read_exact_at(&mut output, 0).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::IntegrityFailure);
    assert_eq!(output, [0xaa]);
    let error = reader.read(&mut output).unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::InvalidData);
    assert_eq!(Error::from(error).kind(), ErrorKind::IntegrityFailure);
    assert_eq!(output, [0xaa]);
    assert_eq!(reader.position(), 0);
    #[cfg(feature = "async")]
    block_on(async {
        let archive = aio::Archive::new(corrupt).await.unwrap();
        let mut reader = archive.by_name("a/file").await.unwrap();

        let error = reader.read_exact_at(&mut output, 0).await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::IntegrityFailure);
        assert_eq!(output, [0xaa]);
        let error = reader.read(&mut output).await.unwrap_err();
        assert_eq!(Error::from(error).kind(), ErrorKind::IntegrityFailure);
        assert_eq!(output, [0xaa]);
        assert_eq!(reader.position(), 0);
    });
}

#[cfg(feature = "async")]
#[test]
fn async_entry_reader_is_send_and_sync() {
    fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<aio::EntryReader<'static, Bytes>>();
}

#[cfg(feature = "async")]
#[test]
fn async_positional_reads_own_their_io_and_can_outlive_the_reader() -> Result<()> {
    block_on(async {
        let source = recording(INLINE.clone());
        let archive = aio::Archive::new(&source).await?;
        let mut reader = archive.by_name("a/file").await?;
        let mut head = [99; 2];
        let mut tail = [99; 3];
        assert_pending(reader.read_exact_at(&mut head, 0));
        assert_eq!(source.active_reads(), 0);
        assert_eq!(head, [99; 2]);

        // The first frame is ready, so cancellation happens in the second.
        let boundary = reader.metadata().extents[0].length;
        let mut prefix = [0];
        reader.read_exact_at(&mut prefix, boundary - 1).await?;
        assert_pending(reader.read_exact_at(&mut head, boundary - 1));
        assert_eq!(head, [prefix[0], 99]);
        assert_eq!(reader.position(), 0);
        assert_eq!(source.active_reads(), 0);

        let first = reader.read_exact_at(&mut head, 0);
        let last = reader.read_exact_at(&mut tail, 5117);
        reader.seek(SeekFrom::Start(10)).await?;
        drop(reader);
        drop(archive);
        futures_util::future::try_join(first, last).await?;
        assert_eq!(head.as_slice(), pattern(0, 2));
        assert_eq!(tail.as_slice(), pattern(5117, 3));
        assert_eq!(source.active_reads(), 0);
        Ok(())
    })
}

#[cfg(feature = "async")]
#[test]
fn cancelling_async_reads_preserves_position_and_seek_or_drop_releases_pending_io() {
    block_on(async {
        let source = recording(INLINE.clone());
        let archive = aio::Archive::new(&source).await.unwrap();
        let file = archive.by_name("a/file").await.unwrap();
        let mut reader = file.clone();
        let mut output = [0xaa];
        assert_pending(reader.read(&mut output));
        assert_eq!(reader.position(), 0);
        assert_eq!(output, [0xaa]);
        assert_eq!(
            source.active_reads(),
            1,
            "pending I/O remains owned by the cursor"
        );
        let mut cloned = reader.clone();
        cloned.read_exact(&mut output).await.unwrap();
        assert_eq!(output.as_slice(), pattern(0, 1));
        assert_eq!(cloned.position(), 1);
        assert_eq!(reader.position(), 0);
        assert_eq!(source.active_reads(), 1, "the clone owns separate I/O");
        drop(cloned);
        reader.seek(SeekFrom::Start(2047)).await.unwrap();
        assert_eq!(source.active_reads(), 0);
        let mut result = [0; 3];
        reader.read_exact(&mut result).await.unwrap();
        assert_eq!(result.as_slice(), pattern(2047, 3));
        reader.seek(SeekFrom::End(-1)).await.unwrap();
        assert_pending(reader.read(&mut output));
        assert_eq!(source.active_reads(), 1);
        drop(reader);
        assert_eq!(source.active_reads(), 0);
        // Use a fresh archive so the last assertion exercises a cache miss.
        let source = recording(INLINE.clone());
        let archive = aio::Archive::new(&source).await.unwrap();
        let mut reader = archive.by_name("a/file").await.unwrap();
        source.take_reads();
        assert_pending(reader.read(&mut output));
        reader.read_exact(&mut output).await.unwrap();
        assert_eq!(reader.position(), 1);
        assert_eq!(
            source.take_reads().len(),
            1,
            "a cancelled read can resume its existing source request"
        );
    });
}

#[cfg(feature = "async")]
#[test]
fn pending_opens_count_toward_the_shared_locator_limit() -> Result<()> {
    let bytes = archive_with_external_files([(
        "file",
        vec![Extent::external("a", 0, 1), Extent::external("b", 0, 1)],
    )]);
    let options = ReaderOptions {
        max_external_sources: 1,
        ..ReaderOptions::default()
    };
    let opens = AtomicUsize::new(0);
    let resolve = |locator: &str| {
        let first = opens.fetch_add(1, Ordering::Relaxed) == 0;
        let data = Bytes::copy_from_slice(locator.as_bytes());
        async move {
            if first {
                std::future::pending::<()>().await;
            }
            Ok(data)
        }
    };
    block_on(async {
        let archive = aio::Archive::open(bytes, options, resolve).await?;
        let mut reader = archive.by_name("file").await?;
        let mut other = reader.clone();
        assert_pending(reader.read(&mut [0]));
        other.seek(SeekFrom::Start(1)).await?;
        let error = other.read(&mut [0]).await.unwrap_err();
        assert_eq!(Error::from(error).kind(), ErrorKind::ResourceLimit);
        assert_eq!(opens.load(Ordering::Relaxed), 1);

        // Dropping the pending future still allows a retry of the same locator.
        drop(reader);
        other.seek(SeekFrom::Start(0)).await?;
        let mut output = [0];
        other.read_exact(&mut output).await?;
        assert_eq!(&output, b"a");
        Ok(())
    })
}

#[cfg(feature = "async")]
#[test]
fn external_async_reads_can_resume_with_a_smaller_buffer() {
    block_on(async {
        let bytes =
            archive_with_external_files([("file", vec![Extent::external(OPAQUE_LOCATOR, 0, 3)])]);
        let source = Arc::new(recording(Bytes::from_static(b"abc")));
        let store = TestResolver::new(OPAQUE_LOCATOR, Arc::clone(&source));
        let archive = aio::Archive::with_resolver(bytes, &store).await.unwrap();
        let mut reader = archive.by_name("file").await.unwrap();
        assert_pending(reader.read(&mut [0; 3]));
        assert_eq!(reader.position(), 0);

        let mut first = [0];
        reader.read_exact(&mut first).await.unwrap();
        assert_eq!(&first, b"a");
        assert_eq!(reader.position(), 1);
        assert_eq!(source.take_reads(), [0..3, 0..1]);
    });
}
