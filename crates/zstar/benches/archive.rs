//! Archive reader, writer, and range-source benchmarks.

use std::{
    hint::black_box,
    io::{Read, Seek, SeekFrom},
    time::Duration,
};

use bytes::Bytes;
use criterion::{Criterion, Throughput};
#[cfg(any(unix, windows))]
use zstar::FileSource;
use zstar::{Archive, Extent, ReaderOptions, Source, WriteEntry, Writer, WriterOptions};

const DIRECTORIES: u64 = 16;
const FILES_PER_DIRECTORY: u64 = 64;
const FRAME_BYTES: usize = 64 << 10;
const PAYLOAD_BYTES: usize = 1 << 20;
const READ_BYTES: usize = 4096;
const RANGE_SIZES: [usize; 3] = [4_usize << 10, 64_usize << 10, 1_usize << 20];
const MEMBER: &str = "tree/group-08/member-032";
const PAYLOAD_PATH: &str = "payload";

fn metadata_archive() -> Bytes {
    let mut writer = Writer::with_options(
        Vec::new(),
        WriterOptions {
            page_size: 4096,
            ..WriterOptions::default()
        },
    )
    .unwrap();
    writer.add_metadata(WriteEntry::directory("tree")).unwrap();
    for group in 0..DIRECTORIES {
        let directory = format!("tree/group-{group:02}");
        writer
            .add_metadata(WriteEntry::directory(&directory))
            .unwrap();
        for file in 0..FILES_PER_DIRECTORY {
            let path = format!("{directory}/member-{file:03}");
            writer
                .add(WriteEntry::file(path, 1), b"x".as_slice())
                .unwrap();
        }
    }
    writer.finish().unwrap();
    writer.into_inner().into()
}

fn payload() -> Vec<u8> {
    let mut state = 1_u32;
    (0..PAYLOAD_BYTES)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 17;
            state ^= state << 5;
            state.to_le_bytes()[0]
        })
        .collect()
}

fn payload_archive(payload: &[u8]) -> Vec<u8> {
    let options = WriterOptions {
        frame_size: FRAME_BYTES,
        ..WriterOptions::default()
    };
    let mut writer = Writer::with_options(Vec::new(), options).unwrap();
    writer
        .add(
            WriteEntry::file(PAYLOAD_PATH, payload.len() as u64),
            payload,
        )
        .unwrap();
    writer.finish().unwrap();
    writer.into_inner()
}

fn metadata_benchmarks(criterion: &mut Criterion) {
    let bytes = metadata_archive();
    let no_cache = || ReaderOptions {
        metadata_cache_bytes: 0,
        ..ReaderOptions::default()
    };
    let cached = Archive::from_bytes(bytes.clone()).unwrap();
    let uncached = Archive::with_options(bytes.clone(), no_cache()).unwrap();
    let count = DIRECTORIES * (FILES_PER_DIRECTORY + 1) + 1;
    assert_eq!(
        cached
            .entries()
            .inspect(|entry| assert!(entry.is_ok()))
            .count() as u64,
        count
    );
    assert_eq!(cached.get(MEMBER).unwrap().unwrap().metadata().size, 1);

    let mut group = criterion.benchmark_group("metadata");
    group.bench_function("open", |b| {
        b.iter(|| Archive::from_bytes(black_box(bytes.clone())).unwrap());
    });
    for (name, archive) in [("lookup_cached", &cached), ("lookup_uncached", &uncached)] {
        group.bench_function(name, |b| {
            b.iter(|| archive.get(black_box(MEMBER)).unwrap().unwrap());
        });
    }
    group.bench_function("open_by_name", |b| {
        b.iter(|| cached.by_name(black_box(MEMBER)).unwrap());
    });
    group.bench_function("get_then_open", |b| {
        b.iter(|| {
            cached
                .get(black_box(MEMBER))
                .unwrap()
                .unwrap()
                .open()
                .unwrap()
        });
    });

    group.throughput(Throughput::Elements(count));
    for (name, archive) in [("list_cached", &cached), ("list_uncached", &uncached)] {
        group.bench_function(name, |b| {
            b.iter(|| {
                for entry in archive.entries() {
                    black_box(entry.unwrap());
                }
            });
        });
    }
    #[cfg(feature = "async")]
    for (name, options) in [
        ("list_async_cached", ReaderOptions::default()),
        ("list_async_uncached", no_cache()),
    ] {
        use futures_executor::block_on;
        use futures_util::StreamExt;

        let archive = block_on(zstar::aio::Archive::with_options(bytes.clone(), options)).unwrap();
        group.bench_function(name, |b| {
            b.iter(|| {
                block_on(async {
                    let mut entries = archive.entries();
                    while let Some(entry) = entries.next().await {
                        black_box(entry.unwrap());
                    }
                });
            });
        });
    }
    group.bench_function("write_small_files", |b| b.iter(metadata_archive));
}

fn payload_benchmarks(criterion: &mut Criterion) {
    let payload = payload();
    let archive = Archive::from_bytes(payload_archive(&payload)).unwrap();
    let file = archive.by_name(PAYLOAD_PATH).unwrap();
    let mut output = [0; READ_BYTES];
    let mut group = criterion.benchmark_group("payload");
    group.throughput(Throughput::Bytes(READ_BYTES as u64));
    for (region, offset) in [
        ("within_frame", 0),
        ("across_frames", FRAME_BYTES - READ_BYTES / 2),
    ] {
        let expected = &payload[offset..offset + READ_BYTES];
        let start = offset as u64;
        file.read_exact_at(&mut output, start).unwrap();
        assert_eq!(output, expected);
        group.bench_function(format!("read_exact_at_{region}"), |b| {
            b.iter(|| {
                file.read_exact_at(black_box(&mut output), black_box(start))
                    .unwrap();
            });
        });
    }
    let mut cursor = file.clone();
    cursor.read_exact(&mut output).unwrap();
    group.bench_function("read_cached_frame", |b| {
        b.iter(|| {
            cursor.seek(SeekFrom::Start(0)).unwrap();
            cursor.read_exact(black_box(&mut output)).unwrap();
        });
    });

    group.throughput(Throughput::Bytes(payload.len() as u64));
    group.bench_function("stream_1m", |b| {
        let mut output = Vec::with_capacity(payload.len());
        b.iter(|| {
            output.clear();
            black_box(file.clone().read_to_end(&mut output).unwrap());
            black_box(output.as_slice());
        });
    });
    group.bench_function("write_1m", |b| {
        b.iter(|| payload_archive(black_box(&payload)));
    });
}

fn external_benchmarks(criterion: &mut Criterion) {
    let object = Bytes::from_static(&[42; READ_BYTES]);
    let mut writer = Writer::new(Vec::new()).unwrap();
    writer
        .add_extents(
            WriteEntry::file("file", 0),
            vec![Extent::external("object", 0, object.size())],
        )
        .unwrap();
    writer.finish().unwrap();
    let archive =
        Archive::with_resolver(Bytes::from(writer.into_inner()), |_: &str| Ok(&object)).unwrap();
    let mut file = archive.by_name("file").unwrap();
    let mut buf = [0; READ_BYTES];
    let mut group = criterion.benchmark_group("external");
    group.throughput(Throughput::Bytes(READ_BYTES as u64));
    group.bench_function("read_exact_at", |b| {
        b.iter(|| file.read_exact_at(black_box(&mut buf), 0).unwrap());
    });
    group.bench_function("read_pinned", |b| {
        b.iter(|| {
            file.rewind().unwrap();
            file.read_exact(black_box(&mut buf)).unwrap();
        });
    });
}

fn range_source_benchmarks(criterion: &mut Criterion) {
    let data = payload();
    let bytes = Bytes::copy_from_slice(&data);
    {
        let mut group = criterion.benchmark_group("range_source/bytes");
        for length in RANGE_SIZES {
            group.throughput(Throughput::Bytes(length as u64));
            group.bench_function(format!("{length}"), |b| {
                b.iter(|| {
                    black_box(
                        black_box(&bytes)
                            .read_range(0..black_box(length as u64))
                            .unwrap(),
                    )
                });
            });
        }
        group.finish();
    }

    #[cfg(any(unix, windows))]
    {
        use std::io::Write as _;

        let mut file = tempfile::NamedTempFile::new().unwrap();
        file.write_all(&data).unwrap();
        file.flush().unwrap();
        let source = FileSource::open(file.path()).unwrap();
        {
            let mut group = criterion.benchmark_group("range_source/file");
            for length in RANGE_SIZES {
                group.throughput(Throughput::Bytes(length as u64));
                group.bench_function(format!("{length}"), |b| {
                    b.iter(|| {
                        black_box(
                            black_box(&source)
                                .read_range(0..black_box(length as u64))
                                .unwrap(),
                        )
                    });
                });
            }
            group.finish();
        }
    }

    #[cfg(feature = "async")]
    {
        let mut group = criterion.benchmark_group("range_source/bytes_async_block_on");
        for length in RANGE_SIZES {
            group.throughput(Throughput::Bytes(length as u64));
            group.bench_function(format!("{length}"), |b| {
                b.iter(|| {
                    black_box(futures_executor::block_on(zstar::aio::Source::read_range(
                        black_box(&bytes),
                        0..black_box(length as u64),
                    )))
                    .unwrap()
                });
            });
        }
        group.finish();
    }
}

fn main() {
    // Cargo also executes harness-free benches during `test --all-targets`.
    if !std::env::args().any(|argument| argument == "--bench") {
        return;
    }
    let mut criterion = Criterion::default()
        .sample_size(30)
        .warm_up_time(Duration::from_secs(1))
        .measurement_time(Duration::from_secs(2))
        .configure_from_args();
    metadata_benchmarks(&mut criterion);
    payload_benchmarks(&mut criterion);
    external_benchmarks(&mut criterion);
    range_source_benchmarks(&mut criterion);
    criterion.final_summary();
}
