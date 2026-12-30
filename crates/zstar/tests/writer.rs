//! Writer roundtrips, physical extents, cancellation, and resource policy.

#[path = "common/contents.rs"]
mod contents;
#[path = "common/wire.rs"]
mod wire;

use std::{
    cell::RefCell,
    collections::BTreeMap,
    io::{self, Read, Write},
};

use bytes::Bytes;
use ciborium::Value;
use contents::{assert_contents, assert_read_at};
use wire::{directory_start, external_locator, local_frame, metadata_start, replace_metadata};
#[cfg(feature = "async")]
use zstar::aio;
use zstar::{
    Archive, ErrorKind, ExtensionFields, ExtensionValue, Extent, ExtentSource, Limits,
    ReaderOptions, WriteEntry, Writer, WriterOptions,
};

#[cfg(any(unix, windows))]
#[test]
fn local_members_match_entry_handles() -> zstar::Result<()> {
    let file = tempfile::NamedTempFile::new().unwrap();
    let mut writer = Writer::new(file.as_file())?;
    writer.add_bytes("file", b"hello")?;
    writer.finish()?;

    let archive = Archive::from_path(file.path())?;
    let member: zstar::Member<_> = archive.entries().next().unwrap()?;
    assert_eq!(member.path(), "file");
    assert_contents(&archive.by_name(member.path())?, b"hello");
    Ok(())
}

fn options() -> WriterOptions {
    WriterOptions {
        frame_size: 257,
        page_size: 100,
        ..WriterOptions::default()
    }
}

fn external_extents() -> Vec<Extent> {
    vec![Extent::external("https://example.com/object.zst", 0, 3)]
}

#[test]
fn write_entry_builders_preserve_member_details() {
    for (entry, mode) in [
        (WriteEntry::file("file", 3), 0o644),
        (WriteEntry::directory("dir"), 0o755),
        (WriteEntry::symlink("link", "file"), 0o777),
    ] {
        assert_eq!(
            (entry.mode, entry.uid, entry.gid, entry.mtime_ns),
            (mode, 0, 0, 0)
        );
        let custom = entry
            .clone()
            .with_mode(0)
            .with_uid(12)
            .with_gid(34)
            .with_mtime_ns(-56);
        assert_eq!(
            (custom.mode, custom.uid, custom.gid, custom.mtime_ns),
            (0, 12, 34, -56)
        );
        assert_eq!(custom.path, entry.path);
        assert_eq!(custom.kind, entry.kind);
        assert_eq!(custom.size, entry.size);
    }
}

fn finish_archive(mut writer: Writer<Vec<u8>>) -> Archive<Bytes> {
    writer.finish().unwrap();
    Archive::from_bytes(writer.into_inner()).unwrap()
}

fn decode_data(bytes: &[u8]) -> (Vec<u8>, Vec<(u64, u64)>) {
    let end = metadata_start(bytes);
    let mut raw = Vec::new();
    let mut frames = Vec::new();
    let mut offset = 0;
    while offset < end {
        assert_ne!(bytes[offset + 4] & 4, 0, "every frame has a checksum");
        let length = zstd_safe::find_frame_compressed_size(&bytes[offset..end]).unwrap();
        let size = zstd_safe::get_frame_content_size(&bytes[offset..offset + length])
            .unwrap()
            .unwrap();
        let mut frame = Vec::with_capacity(usize::try_from(size).unwrap());
        zstd_safe::decompress(&mut frame, &bytes[offset..offset + length]).unwrap();
        frames.push((offset as u64, raw.len() as u64));
        raw.extend_from_slice(&frame);
        offset += length;
    }
    assert_eq!(offset, end);
    (raw, frames)
}

fn decode_metadata_wrapper(bytes: &[u8], start: usize) -> Vec<u8> {
    let encoded = usize::try_from(u32::from_le_bytes(
        bytes[start + 4..start + 8].try_into().unwrap(),
    ))
    .unwrap();
    let frame = &bytes[start + 8..start + 8 + encoded];
    let decoded =
        usize::try_from(zstd_safe::get_frame_content_size(frame).unwrap().unwrap()).unwrap();
    let mut raw = Vec::with_capacity(decoded);
    zstd_safe::decompress(&mut raw, frame).unwrap();
    raw
}

#[derive(Debug, PartialEq, Eq, serde::Deserialize)]
struct WireExtent(String, u64, #[serde(default)] Option<u64>);

#[derive(Debug, PartialEq, Eq, serde::Deserialize)]
struct WireFile(String, u8, u16, u64, u64, i64, Vec<WireExtent>);

fn single_file_page(raw: &[u8]) -> WireFile {
    #[derive(serde::Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Page {
        entries: [WireFile; 1],
    }

    let Page { entries: [file] } = ciborium::from_reader(raw).unwrap();
    file
}

fn archive_with_optional_metadata(has_entry: bool, directory_field: Option<bool>) -> Bytes {
    const ENTRY_PAGE: &[u8] =
        b"\xa2\x67entries\x81\x87\x64file\x00\x19\x01\xa4\x00\x00\x00\x80\x66x-page\xf5";
    let names = if has_entry { &["file"][..] } else { &[] };
    archive_with_metadata(names, has_entry.then_some(ENTRY_PAGE), directory_field)
}

type EntryPageReference<Path, Key> = (Path, u64, u64, BTreeMap<Key, bool>);

fn archive_with_metadata(
    names: &[&str],
    page: Option<&[u8]>,
    directory_field: Option<bool>,
) -> Bytes {
    #[derive(serde::Serialize)]
    struct Directory<'a> {
        pages: Vec<EntryPageReference<&'a str, &'static str>>,
        #[serde(rename = "x-archive", skip_serializing_if = "Option::is_none")]
        field: Option<bool>,
    }

    let mut writer = Writer::new(Vec::new()).unwrap();
    for &name in names {
        writer.add_bytes(name, b"").unwrap();
    }
    writer.finish().unwrap();
    let archive = writer.into_inner();
    replace_metadata(&archive, page, |encoded| {
        let directory = Directory {
            pages: page
                .map(|page| {
                    (
                        *names.last().unwrap(),
                        encoded,
                        page.len() as u64,
                        BTreeMap::from([("x-attributes", true)]),
                    )
                })
                .into_iter()
                .collect(),
            field: directory_field,
        };
        wire::encode(&directory)
    })
}

#[test]
fn copying_splits_pages_and_preserves_fields_and_attributes() {
    #[derive(serde::Serialize)]
    struct Page<T> {
        entries: T,
        #[serde(rename = "x-page")]
        optional_field: bool,
    }

    #[derive(serde::Deserialize)]
    struct Directory {
        pages: Vec<EntryPageReference<String, String>>,
        #[serde(rename = "x-archive")]
        field: bool,
    }

    let names = ["a", "b", "c"];
    let entries = names.map(|name| {
        (
            name,
            0,
            0o644,
            0,
            0,
            0,
            [(); 0],
            BTreeMap::from([("x-note", "a".repeat(400))]),
        )
    });
    let page = Page {
        entries,
        optional_field: true,
    };
    let page = wire::encode(&page);
    let bytes = archive_with_metadata(&names, Some(&page), Some(true));
    let source = Archive::with_options(
        bytes,
        ReaderOptions {
            metadata_cache_bytes: 0,
            ..ReaderOptions::default()
        },
    )
    .unwrap();
    // Independent lookups must still share one output page when the fields match.
    let mut writer = Writer::new(Vec::new()).unwrap();
    for name in names {
        writer
            .materialize_entry(&source.get(name).unwrap().unwrap())
            .unwrap();
    }
    writer.finish().unwrap();
    let joined = writer.into_inner();
    let raw = decode_metadata_wrapper(&joined, directory_start(&joined));
    let directory: Directory = ciborium::from_reader(raw.as_slice()).unwrap();
    assert_eq!(directory.pages.len(), 1);
    let opts = WriterOptions {
        frame_size: 256,
        page_size: 512,
        limits: Limits {
            max_frame_bytes: 1024,
            ..Limits::default()
        },
        ..WriterOptions::default()
    };
    let mut writer = Writer::with_options(Vec::new(), opts.clone()).unwrap();
    for entry in source.entries() {
        writer.materialize_entry(&entry.unwrap()).unwrap();
    }
    writer.finish().unwrap();
    let bytes = Bytes::from(writer.into_inner());
    let copied = Archive::new(&bytes).unwrap();
    copied.verify().unwrap();
    let directory = decode_metadata_wrapper(&bytes, directory_start(&bytes));
    let directory: Directory = ciborium::from_reader(directory.as_slice()).unwrap();
    assert!(directory.field);
    assert_eq!(directory.pages.len(), names.len());
    let mut position = metadata_start(&bytes);
    for ((path, encoded, decoded, attributes), name) in directory.pages.into_iter().zip(names) {
        assert_eq!(path, name);
        assert!(decoded <= opts.page_size as u64);
        assert_eq!(attributes, BTreeMap::from([("x-attributes".into(), true)]));
        let raw = decode_metadata_wrapper(&bytes, position);
        position += usize::try_from(encoded).unwrap();
        let page: BTreeMap<String, Value> = ciborium::from_reader(raw.as_slice()).unwrap();
        assert_eq!(page.get("x-page"), Some(&Value::Bool(true)));
    }

    assert_eq!(position, directory_start(&bytes));
    let mut opts = opts;
    opts.limits.max_pages = 1;
    let mut writer = Writer::with_options(Vec::new(), opts).unwrap();
    for entry in source.entries() {
        writer.materialize_entry(&entry.unwrap()).unwrap();
    }
    for _ in 0..2 {
        assert_eq!(
            writer.finish().unwrap_err().kind(),
            ErrorKind::ResourceLimit
        );
    }
}

fn assert_page_extension(bytes: &[u8]) {
    let raw = decode_metadata_wrapper(bytes, metadata_start(bytes));
    let page: BTreeMap<String, Value> = ciborium::from_reader(raw.as_slice()).unwrap();
    assert_eq!(page.get("x-page"), Some(&Value::Bool(true)));
}

#[test]
fn copying_preserves_optional_entry_page_fields() {
    let bytes = archive_with_optional_metadata(true, None);
    for cache_size in [0, ReaderOptions::default().metadata_cache_bytes] {
        let archive = Archive::with_options(
            &bytes,
            ReaderOptions {
                metadata_cache_bytes: cache_size,
                ..ReaderOptions::default()
            },
        )
        .unwrap();
        for entry in [
            archive.get("file").unwrap().unwrap(),
            archive.entries().next().unwrap().unwrap(),
        ] {
            assert!(entry.metadata().optional_attributes.is_empty());
            let mut writer = Writer::new(Vec::new()).unwrap();
            writer.materialize_entry(&entry).unwrap();
            writer.finish().unwrap();
            let copied_bytes = writer.into_inner();
            assert_page_extension(&copied_bytes);
            let copied = Archive::new(Bytes::from(copied_bytes)).unwrap();
            let copied_entry = copied.get("file").unwrap().unwrap();
            assert!(copied_entry.metadata().optional_attributes.is_empty());
        }
    }
}

#[test]
fn rewrites_optional_metadata_in_an_empty_archive() {
    let bytes = archive_with_optional_metadata(false, Some(true));
    let source = Archive::new(&bytes).unwrap();
    let mut writer = Writer::new(Vec::new()).unwrap();
    writer.copy_archive_extensions(&source).unwrap();
    writer.copy_archive_extensions(&source.clone()).unwrap();
    writer.finish().unwrap();
    let copied = writer.into_inner();
    let archive = Archive::from_bytes(copied.clone()).unwrap();
    assert!(archive.entries().next().is_none());
    assert_eq!(metadata_start(&copied), directory_start(&copied));

    let directory = |bytes: &[u8]| {
        let raw = decode_metadata_wrapper(bytes, directory_start(bytes));
        ciborium::from_reader::<BTreeMap<String, Value>, _>(raw.as_slice()).unwrap()
    };
    assert_eq!(directory(&copied), directory(&bytes));

    #[cfg(feature = "async")]
    futures_executor::block_on(async {
        let source = aio::Archive::new(bytes).await.unwrap();
        let mut writer = aio::Writer::new(Vec::new()).unwrap();
        writer.copy_archive_extensions(&source).unwrap();
        writer.finish().await.unwrap();
        assert_eq!(writer.into_inner(), copied);
    });
}

#[test]
fn referencing_preserves_optional_entry_page_fields() {
    let locator = "https://example.com/source.tar.zst";
    let bytes = archive_with_optional_metadata(true, None);
    let source = Archive::new(&bytes).unwrap();
    let mut writer = Writer::new(Vec::new()).unwrap();
    let entry = source.get("file").unwrap().unwrap();
    writer
        .reference_entry(&entry, |_| Ok(locator.into()))
        .unwrap();
    writer.finish().unwrap();
    assert_page_extension(&writer.into_inner());

    #[cfg(feature = "async")]
    futures_executor::block_on(async {
        let source = aio::Archive::new(bytes).await.unwrap();
        let mut writer = aio::Writer::new(Vec::new()).unwrap();
        let entry = source.get("file").await.unwrap().unwrap();
        writer
            .reference_entry(&entry, |_| Ok(locator.into()))
            .await
            .unwrap();
        writer.finish().await.unwrap();
        assert_page_extension(&writer.into_inner());
    });
}

#[test]
fn rejects_directories_with_removed_extension_pages() {
    let archive = archive_with_optional_metadata(false, None);
    let extension = [0xf5];
    let bytes = replace_metadata(&archive, Some(&extension), |encoded| {
        let directory = BTreeMap::from([
            ("pages", Value::Array(vec![])),
            (
                "extension-pages",
                Value::Map(vec![(
                    Value::Text("x-group".into()),
                    Value::Array(vec![Value::Array(vec![
                        Value::Integer(0.into()),
                        Value::Integer(encoded.into()),
                        Value::Integer(1.into()),
                    ])]),
                )]),
            ),
        ]);
        wire::encode(&directory)
    });

    assert_eq!(
        Archive::new(bytes).unwrap_err().kind(),
        ErrorKind::MalformedMetadata
    );
}

#[test]
fn emitted_metadata_uses_the_current_wire_schema() {
    #[derive(serde::Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Directory {
        pages: [(String, u64, u64); 1],
    }

    let mut writer = Writer::new(Vec::new()).unwrap();
    writer.add_bytes("file", b"x").unwrap();
    writer.finish().unwrap();
    let bytes = writer.into_inner();
    let metadata_start = metadata_start(&bytes);
    let directory_start = directory_start(&bytes);
    let directory_raw = decode_metadata_wrapper(&bytes, directory_start);
    let page_raw = decode_metadata_wrapper(&bytes, metadata_start);
    let directory: Directory = ciborium::from_reader(directory_raw.as_slice()).unwrap();
    assert!(bytes.ends_with(b"Z*01"));
    assert_eq!(
        directory.pages,
        [(
            "file".into(),
            (directory_start - metadata_start) as u64,
            page_raw.len() as u64,
        )]
    );

    let payload_size = zstd_safe::find_frame_compressed_size(&bytes[..metadata_start]).unwrap();
    assert_eq!(payload_size, metadata_start);
    assert_eq!(
        single_file_page(&page_raw),
        WireFile(
            "file".into(),
            0,
            0o644,
            0,
            0,
            0,
            vec![WireExtent(
                format!("urn:zstar:self:{payload_size}@0"),
                1,
                Some(512)
            )]
        )
    );
}

#[test]
fn plain_ustar_preserves_representable_metadata() {
    let mut writer = Writer::new(Vec::new()).unwrap();
    let member = WriteEntry::file("plain", 1)
        .with_uid((1 << 21) - 1)
        .with_gid(123)
        .with_mtime_ns(42_000_000_000);
    writer.add(member.clone(), b"x".as_slice()).unwrap();
    // Fill both ustar path fields, preserving the backslash as a literal byte.
    let prefix = "p".repeat(155);
    let link_path = format!("{prefix}/a\\{}", "é".repeat(49));
    writer
        .add_metadata(WriteEntry::symlink(&link_path, "../plain//target"))
        .unwrap();
    writer.add_metadata(WriteEntry::directory(prefix)).unwrap();
    writer.finish().unwrap();
    let (raw, _) = decode_data(&writer.into_inner());
    let mut tar = tar::Archive::new(raw.as_slice());
    let mut entries = tar.entries().unwrap();

    let mut file = entries.next().unwrap().unwrap();
    assert!(file.pax_extensions().unwrap().is_none());
    let header = file.header();
    assert_eq!(
        (header.uid().unwrap(), header.gid().unwrap()),
        (member.uid, member.gid)
    );
    assert_eq!(header.mtime().unwrap(), 42);
    assert_eq!(file.size(), 1);

    let mut link = entries.next().unwrap().unwrap();
    assert!(link.pax_extensions().unwrap().is_none());
    assert_eq!(link.path_bytes().as_ref(), link_path.as_bytes());
    assert_eq!(
        link.link_name_bytes().unwrap().as_ref(),
        b"../plain//target"
    );
}

#[test]
fn small_dense_members_share_one_frame_with_the_terminator() {
    let mut writer = Writer::new(Vec::new()).unwrap();
    let long_path = "z".repeat(140);
    writer.add_bytes(&long_path, b"one").unwrap();
    writer.add_metadata(WriteEntry::directory("dir")).unwrap();
    writer.add_bytes("dir/two", b"two!").unwrap();
    writer.add_bytes("empty", b"").unwrap();
    writer
        .add_metadata(WriteEntry::symlink("link", &long_path))
        .unwrap();
    writer.finish().unwrap();

    let bytes = writer.into_inner();
    let (raw, frames) = decode_data(&bytes);
    assert_eq!(frames, [(0, 0)]);
    assert_eq!(raw[raw.len() - 1024..], [0; 1024]);
    let frame_size = metadata_start(&bytes) as u64;
    let archive = Archive::from_bytes(bytes).unwrap();
    let mut tar = tar::Archive::new(raw.as_slice());
    let mut members = tar.entries().unwrap();
    for (path, content) in [
        (long_path.as_str(), b"one".as_slice()),
        ("dir", b"".as_slice()),
        ("dir/two", b"two!".as_slice()),
        ("empty", b"".as_slice()),
        ("link", b"".as_slice()),
    ] {
        let mut member = members.next().unwrap().unwrap();
        assert_eq!(
            member
                .path()
                .unwrap()
                .to_str()
                .unwrap()
                .trim_end_matches('/'),
            path
        );
        let entry = archive.get(path).unwrap().unwrap();
        if content.is_empty() {
            assert_eq!(entry.metadata().extents.len(), 0);
        } else {
            let [extent] = entry.metadata().extents.as_slice() else {
                panic!("packed file should have one extent")
            };
            assert_eq!(
                (local_frame(extent).0, local_frame(extent).1, extent.offset),
                (0, frame_size, member.raw_file_position())
            );
            assert_contents(&entry.open().unwrap(), content);
            let mut decoded = Vec::new();
            member.read_to_end(&mut decoded).unwrap();
            assert_eq!(decoded, content);
        }
    }
    assert!(members.next().is_none());
}

#[test]
fn packing_respects_both_batch_limits_and_streams_oversized_members() {
    for (frame_size, limit) in [(4096, 4096), (1 << 20, 128 << 10)] {
        let mut writer = Writer::with_options(
            Vec::new(),
            WriterOptions {
                frame_size,
                ..WriterOptions::default()
            },
        )
        .unwrap();
        writer
            .add_bytes("almost-full", &vec![b'a'; limit - 1024])
            .unwrap();
        writer.add_bytes("small", b"b").unwrap();
        writer
            .add_bytes("large", &vec![b'c'; frame_size + 512])
            .unwrap();
        writer.finish().unwrap();

        let bytes = writer.into_inner();
        let (raw, frames) = decode_data(&bytes);
        let frame_starts: Vec<_> = frames.iter().map(|&(_, decoded)| decoded).collect();
        let limit = limit as u64;
        let split = limit + 1024 + frame_size as u64;
        let expected = [
            0,
            limit - 512,
            limit + 512,
            limit + 1024,
            split,
            split + 512,
        ];
        assert_eq!(frame_starts, expected);
        assert_eq!(raw.len() as u64, expected[5] + 1024);
        let archive = Archive::from_bytes(bytes).unwrap();
        for (path, frame_index, offset) in [("almost-full", 0, 512), ("small", 1, 512)] {
            let entry = archive.get(path).unwrap().unwrap();
            let [extent] = entry.metadata().extents.as_slice() else {
                panic!("expected one payload extent")
            };
            assert_eq!(
                (local_frame(extent).0, extent.offset),
                (frames[frame_index].0, offset)
            );
        }
        let large = archive.get("large").unwrap().unwrap();
        let [first, second] = large.metadata().extents.as_slice() else {
            panic!("oversized payload should stream in two frames");
        };
        assert_eq!(
            (local_frame(first).0, first.offset, first.length),
            (frames[3].0, 0, frame_size as u64)
        );
        assert_eq!(
            (local_frame(second).0, second.offset, second.length),
            (frames[4].0, 0, 512)
        );
    }
}

#[test]
fn sparse_members_and_external_pointers_flush_pending_frames() {
    let mut writer = Writer::new(Vec::new()).unwrap();
    writer.add_bytes("before-sparse", b"a").unwrap();
    writer
        .add_sparse(
            WriteEntry::file("sparse", 1024),
            std::slice::from_ref(&(0..512)),
            &[b's'; 512][..],
        )
        .unwrap();
    writer.add_bytes("before-external", b"b").unwrap();
    writer
        .add_extents(WriteEntry::file("external", 0), external_extents())
        .unwrap();
    writer.add_bytes("last", b"c").unwrap();
    writer.finish().unwrap();

    let bytes = Bytes::from(writer.into_inner());
    let archive = Archive::new(&bytes).unwrap();
    let mut previous = None;
    for (path, decoded_size) in [
        ("before-sparse", 1024),
        ("before-external", 1024),
        ("last", 2048),
    ] {
        let file = archive.get(path).unwrap().unwrap();
        let extent = &file.metadata().extents[0];
        let offset = usize::try_from(local_frame(extent).0).unwrap();
        assert!(previous.is_none_or(|previous| previous < offset));
        assert_eq!(extent.offset, 512);
        assert_eq!(
            zstd_safe::get_frame_content_size(&bytes[offset..]).unwrap(),
            Some(decoded_size)
        );
        previous = Some(offset);
    }
}

#[test]
fn the_terminator_streams_separately_when_either_limit_prevents_packing() {
    for options in [
        WriterOptions {
            frame_size: 1024,
            ..WriterOptions::default()
        },
        WriterOptions {
            max_staging_bytes: 1800,
            ..WriterOptions::default()
        },
    ] {
        let mut writer = Writer::with_options(Vec::new(), options).unwrap();
        writer.add_bytes("file", b"x").unwrap();
        writer.finish().unwrap();
        let (raw, frames) = decode_data(&writer.into_inner());
        assert_eq!(
            frames
                .iter()
                .map(|&(_, decoded)| decoded)
                .collect::<Vec<_>>(),
            [0, 1024]
        );
        assert_eq!(&raw[1024..], &[0; 1024]);
    }
}

#[test]
fn finish_can_reuse_the_terminator_staging_budget_for_page_planning() {
    let options = WriterOptions {
        max_staging_bytes: 2496,
        ..WriterOptions::default()
    };
    let mut writer = Writer::with_options(Vec::new(), options).unwrap();
    writer.add_bytes("file", b"x").unwrap();
    writer.finish().unwrap();
    let (raw, frames) = decode_data(&writer.into_inner());
    assert_eq!(frames, [(0, 0)]);
    assert_eq!(&raw[1024..], &[0; 1024]);
}

#[test]
fn copies_rechunk_and_references_preserve_opaque_locators() {
    let mut writer = Writer::new(Vec::new()).unwrap();
    writer.add_bytes("file", b"abcdefgh").unwrap();
    let source = finish_archive(writer);
    let entry = source.get("file").unwrap().unwrap();
    assert_eq!(entry.metadata().extents.len(), 1);
    let mut writer = Writer::with_options(
        Vec::new(),
        WriterOptions {
            frame_size: 4,
            ..WriterOptions::default()
        },
    )
    .unwrap();
    writer.materialize_entry(&entry).unwrap();
    writer.finish().unwrap();
    let bytes = Bytes::from(writer.into_inner());
    let WireFile(_, _, _, _, _, _, extents) =
        single_file_page(&decode_metadata_wrapper(&bytes, metadata_start(&bytes)));
    let archive = Archive::new(bytes).unwrap();
    let output = archive.get("file").unwrap().unwrap();
    assert_eq!(output.metadata().extents.len(), 2);
    assert!(
        output
            .metadata()
            .extents
            .iter()
            .all(|extent| matches!(extent.source, ExtentSource::Local { .. }))
    );
    let [WireExtent(first, ..), WireExtent(second, ..)]: [WireExtent; 2] = extents
        .try_into()
        .expect("the copied file must have two extents");
    assert!(first.starts_with("urn:zstar:self:"));
    assert!(second.starts_with("urn:zstar:self:"));
    let reader = output.open().unwrap();
    assert_contents(&reader, b"abcdefgh");

    // The first resolved locator alone exceeds the page or escaped pointer budget.
    for opts in [
        WriterOptions {
            frame_size: 128,
            page_size: 128,
            limits: Limits {
                max_frame_bytes: 128,
                ..Limits::default()
            },
            ..WriterOptions::default()
        },
        WriterOptions {
            max_staging_bytes: 2048,
            ..WriterOptions::default()
        },
    ] {
        let mut writer = Writer::with_options(Vec::new(), opts).unwrap();
        let mut calls = 0;
        let result = writer.reference_entry(&output, |_| {
            calls += 1;
            Ok("%".repeat(512))
        });
        assert_eq!(result.unwrap_err().kind(), ErrorKind::ResourceLimit);
        assert_eq!(calls, 1);
        writer.finish().unwrap();
    }

    let mut writer = Writer::new(Vec::new()).unwrap();
    let locator = "urn:example:archive#Keep";
    writer
        .reference_entry(&entry, |_| Ok(locator.into()))
        .unwrap();
    writer.finish().unwrap();
    let bytes = writer.into_inner();
    let WireFile(_, _, _, _, _, _, extents) =
        single_file_page(&decode_metadata_wrapper(&bytes, metadata_start(&bytes)));
    let [WireExtent(source, ..)] = extents.as_slice() else {
        panic!("the referenced file must have one extent");
    };
    assert_eq!(source, locator);
    let (tar, _) = decode_data(&bytes);
    let mut tar = tar::Archive::new(tar.as_slice());
    let mut member = tar.entries().unwrap().next().unwrap().unwrap();
    let mut pointer = String::new();
    member.read_to_string(&mut pointer).unwrap();
    assert_eq!(
        pointer,
        format!("version zstar-external-v1\nsize 8\nextent {locator} 8@512\n")
    );
    let archive = Archive::from_bytes(bytes).unwrap();
    let output = archive.get("file").unwrap().unwrap();
    let extent = &output.metadata().extents[0];
    assert_eq!(external_locator(extent), Some(locator));
}

#[test]
fn add_extents_validates_file_and_size_before_writing() -> zstar::Result<()> {
    let mut writer = Writer::new(Vec::new())?;
    for entry in [
        WriteEntry::directory("file"),
        WriteEntry::symlink("file", "target"),
        WriteEntry::file("file", 2),
    ] {
        assert_eq!(
            writer
                .add_extents(entry, external_extents())
                .unwrap_err()
                .kind(),
            ErrorKind::InvalidRequest
        );
    }
    let entry = WriteEntry::file("file", 0);
    for extents in [
        vec![],
        vec![Extent::zero(3)],
        vec![Extent::external("a", 0, u64::MAX), Extent::zero(1)],
    ] {
        assert_eq!(
            writer
                .add_extents(entry.clone(), extents)
                .unwrap_err()
                .kind(),
            ErrorKind::InvalidRequest
        );
    }
    writer.add_extents(entry, external_extents())?;
    let archive = finish_archive(writer);
    archive.verify()?;
    assert_eq!(archive.by_name("file")?.metadata().size, 3);
    Ok(())
}

#[test]
fn external_entries_emit_pointer_payload_and_external_extents() {
    let mut writer = Writer::with_options(Vec::new(), options()).unwrap();
    let mut extents = external_extents();
    extents.push(Extent::external("urn:example:second %\n雪#item", 0, 2));
    writer
        .add_extents(WriteEntry::file("external", 5), extents)
        .unwrap();
    writer.add_bytes("local", b"hello").unwrap();
    writer.finish().unwrap();
    let bytes = Bytes::from(writer.into_inner());
    let (tar, _) = decode_data(&bytes);
    let mut tar = tar::Archive::new(tar.as_slice());
    let mut members = tar.entries().unwrap();
    let mut external = members.next().unwrap().unwrap();
    let mut pointer = Vec::new();
    external.read_to_end(&mut pointer).unwrap();
    assert_eq!(external.size(), pointer.len() as u64);
    assert_eq!(
        std::str::from_utf8(&pointer).unwrap(),
        "version zstar-external-v1\nsize 5\nextent https://example.com/object.zst 3\nextent urn:example:second%20%25%0A雪#item 2\n"
    );
    assert_eq!(
        members.next().unwrap().unwrap().path().unwrap().as_ref(),
        std::path::Path::new("local")
    );
    let archive = Archive::new(bytes).unwrap();
    assert_contents(&archive.by_name("local").unwrap(), b"hello");
    let entry = archive.get("external").unwrap().unwrap();
    assert_eq!(
        external_locator(&entry.metadata().extents[0]),
        Some("https://example.com/object.zst")
    );
    assert_eq!(entry.metadata().size, 5);
    assert_eq!(
        external_locator(&entry.metadata().extents[1]),
        Some("urn:example:second %\n雪#item")
    );
}

#[test]
fn copying_mixed_extents_stores_logical_content() {
    let mut physical = Writer::new(Vec::new()).unwrap();
    for (path, kind) in [
        ("../base", ErrorKind::InvalidRequest),
        ("base", ErrorKind::NotFound),
    ] {
        assert_eq!(physical.flush_entry(path).unwrap_err().kind(), kind);
    }
    physical.add_bytes("base", b"!c?").unwrap();
    let local = physical.flush_entry("base").unwrap()[0].clone();
    let external = Bytes::from_static(b"ab");
    let locator = "https://example.com/object.zst";
    let local_offset = local.offset + 1;
    let (frame_offset, frame_size) = local_frame(&local);
    assert_eq!(physical.flush_entry("base").unwrap(), [local]);
    let local = format!("urn:zstar:self:{frame_size}@{frame_offset}");
    physical
        .add_extents(
            WriteEntry::file("file", 0),
            vec![
                Extent::external(locator, 0, 2),
                Extent::local(frame_offset, frame_size, local_offset, 1),
            ],
        )
        .unwrap();
    physical.finish().unwrap();
    let bytes = physical.into_inner();
    let (raw, _) = decode_data(&bytes);
    let mut tar = tar::Archive::new(raw.as_slice());
    let mut pointer = String::new();
    tar.entries()
        .unwrap()
        .nth(1)
        .unwrap()
        .unwrap()
        .read_to_string(&mut pointer)
        .unwrap();
    assert_eq!(
        pointer,
        format!(
            "version zstar-external-v1\nsize 3\nextent {locator} 2\nextent {local} 1@{local_offset}\n"
        )
    );

    let archive = Archive::with_resolver(Bytes::from(bytes), |key: &str| {
        assert_eq!(key, locator);
        Ok(&external)
    })
    .unwrap();
    archive.verify().unwrap();
    let mut reference = Writer::new(Vec::new()).unwrap();
    reference
        .reference_entry(&archive.get("file").unwrap().unwrap(), |_| {
            Ok("urn:example:base".into())
        })
        .unwrap();
    let referenced = finish_archive(reference).get("file").unwrap().unwrap();
    let extent = &referenced.metadata().extents[1];
    assert_eq!(external_locator(extent), Some("urn:example:base"));
    assert_eq!((extent.length, extent.offset), (1, local_offset));

    let mut destination = Writer::new(Vec::new()).unwrap();
    destination
        .materialize_entry(&archive.get("file").unwrap().unwrap())
        .unwrap();
    let destination = finish_archive(destination);
    let file = destination.by_name("file").unwrap();
    assert!(!file.metadata().extents.iter().any(Extent::is_external));
    assert_contents(&file, b"abc");
}

#[test]
fn copying_non_files_uses_only_metadata() {
    let mut writer = Writer::new(Vec::new()).unwrap();
    writer.add_metadata(WriteEntry::directory("dir")).unwrap();
    writer
        .add_metadata(WriteEntry::symlink("dir/link", "../target"))
        .unwrap();
    let archive = finish_archive(writer);
    let mut copied = Writer::new(Vec::new()).unwrap();
    copied
        .materialize_entry(&archive.get("dir").unwrap().unwrap())
        .unwrap();
    copied
        .materialize_entry(&archive.get("dir/link").unwrap().unwrap())
        .unwrap();
    let copied = finish_archive(copied);
    let link = copied.get("dir/link").unwrap().unwrap();
    assert_eq!(link.metadata().kind.symlink_target(), Some("../target"));
}

#[test]
fn arbitrary_order_roundtrips_metadata_payloads_and_physical_tar_extents() {
    let parent = "é".repeat(100);
    let name = format!("{parent}/{}", "λ".repeat(100));
    let payload = (0..3000)
        .map(|i| u8::try_from(i % 251).unwrap())
        .collect::<Vec<_>>();
    let mut writer = Writer::with_options(Vec::new(), options()).unwrap();
    writer.add_bytes("z", b"Z").unwrap();
    let file = WriteEntry::file(&name, payload.len() as u64)
        .with_mode(0o6751)
        .with_uid(u64::MAX)
        .with_gid(u64::MAX - 1)
        .with_mtime_ns(i64::MIN);
    writer.add(file.clone(), payload.as_slice()).unwrap();
    writer.add_metadata(WriteEntry::directory(&parent)).unwrap();
    let target = ".././a//b/λ/".repeat(30);
    writer
        .add_metadata(WriteEntry::symlink("link", &target))
        .unwrap();
    writer.add_bytes("empty", b"").unwrap();
    writer.finish().unwrap();
    let bytes = writer.into_inner();
    let archive = Archive::from_bytes(bytes.clone()).unwrap();
    assert_read_at(&archive.by_name(&name).unwrap(), 255, &payload[255..775]);
    let link = archive.get("link").unwrap().unwrap();
    assert_eq!(link.metadata().kind.symlink_target(), Some(target.as_str()));
    let entry = archive.get(&name).unwrap().unwrap();
    assert_eq!(
        (
            entry.metadata().mode,
            entry.metadata().uid,
            entry.metadata().gid,
            entry.metadata().mtime_ns
        ),
        (file.mode, file.uid, file.gid, file.mtime_ns)
    );
    assert_eq!(entry.metadata().extents.len(), 12);
    let paths = archive
        .entries()
        .map(|e| e.unwrap().into_metadata().path)
        .collect::<Vec<_>>();
    let mut sorted = paths.clone();
    sorted.sort();
    assert_eq!(paths, sorted);

    let names = verify_tar(&bytes, &archive, &file, &target);

    assert_eq!(
        names,
        [
            "z".to_owned(),
            name,
            format!("{parent}/"),
            "link".into(),
            "empty".into()
        ]
    );
}

fn verify_tar(
    bytes: &[u8],
    archive: &Archive<Bytes>,
    file: &WriteEntry,
    target: &str,
) -> Vec<String> {
    let (raw, frames) = decode_data(bytes);
    assert_eq!(&raw[raw.len() - 1024..], &[0; 1024]);
    let mut tar = tar::Archive::new(raw.as_slice());
    let mut names = Vec::new();
    let mut physical_end = 0;
    for member in tar.entries().unwrap() {
        let mut member = member.unwrap();
        let path = String::from_utf8(member.path_bytes().into_owned()).unwrap();
        let entry = archive.get(path.trim_end_matches('/')).unwrap().unwrap();
        let mut expected = member.raw_file_position();
        for extent in &entry.metadata().extents {
            let decoded_start = frames
                .iter()
                .find(|(source, _)| *source == local_frame(extent).0)
                .unwrap()
                .1;
            assert_eq!(
                decoded_start + extent.offset,
                expected,
                "extent selects the physical payload"
            );
            expected += extent.length;
        }
        physical_end = member.raw_file_position() + member.size().div_ceil(512) * 512;
        if entry.metadata().kind.is_file() {
            let mut data = Vec::new();
            member.read_to_end(&mut data).unwrap();
            assert_contents(&entry.open().unwrap(), &data);
        }
        if entry.metadata().path == file.path {
            assert_eq!(member.header().mode().unwrap(), u32::from(file.mode));
            let pax = member
                .pax_extensions()
                .unwrap()
                .unwrap()
                .map(|p| {
                    let p = p.unwrap();
                    (p.key().unwrap().to_owned(), p.value().unwrap().to_owned())
                })
                .collect::<Vec<_>>();
            assert!(pax.contains(&("mtime".into(), "-9223372036.854775808".into())));
            assert!(pax.contains(&("uid".into(), u64::MAX.to_string())));
            assert!(pax.contains(&("gid".into(), (u64::MAX - 1).to_string())));
        }
        if entry.metadata().kind.is_symlink() {
            assert_eq!(member.link_name_bytes().unwrap(), target.as_bytes());
        }
        names.push(path);
    }
    assert_eq!(
        physical_end + 1024,
        raw.len() as u64,
        "exactly two end records"
    );
    names
}

#[test]
fn empty_archives_have_a_tar_terminator_and_empty_manifest() {
    let mut writer = Writer::with_options(Vec::new(), options()).unwrap();
    writer.finish().unwrap();
    let bytes = writer.into_inner();
    let (raw, _) = decode_data(&bytes);
    assert_eq!(raw, [0; 1024]);
    let archive = Archive::from_bytes(bytes).unwrap();
    assert_eq!(archive.entries().count(), 0);
}

#[test]
fn namespace_conflicts_are_rejected_before_reading_and_leave_the_writer_usable() {
    for (first, rejected) in [("a", "a"), ("a", "a/file"), ("a", "a/b/c"), ("a/b/c", "a")] {
        let mut writer = Writer::new(Vec::new()).unwrap();
        writer.add_bytes(first, b"original").unwrap();
        let err = writer
            .add(WriteEntry::file(rejected, 1), NoRead)
            .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::InvalidRequest);
        if first == "a/b/c" {
            writer.add_metadata(WriteEntry::directory("a")).unwrap();
            writer.add_metadata(WriteEntry::directory("a/b")).unwrap();
        }
        writer.add_bytes("a-sibling", b"ok").unwrap();
        writer.finish().unwrap();
    }
}

struct BorrowedBuffer<'a>(&'a RefCell<Vec<u8>>);

impl Write for BorrowedBuffer<'_> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0.borrow_mut().write(bytes)
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[test]
fn directory_limit_uses_final_page_lengths_before_output() -> zstar::Result<()> {
    let output = RefCell::new(Vec::new());
    let mut writer = Writer::with_options(
        BorrowedBuffer(&output),
        WriterOptions {
            frame_size: 128,
            page_size: 1,
            limits: Limits {
                max_frame_bytes: 128,
                ..Limits::default()
            },
            ..WriterOptions::default()
        },
    )?;
    // Sixteen descriptors grow from 7 to 8 bytes each once the encoded
    // lengths are known. The 8-byte directory header puts us over 128.
    for i in 0..16 {
        writer.add_bytes(format!("e{i:02}"), b"")?;
    }
    let before = output.borrow().len();
    assert_eq!(
        writer.finish().unwrap_err().kind(),
        ErrorKind::ResourceLimit
    );
    assert_eq!(output.borrow().len(), before);
    writer.add_bytes("more", b"")
}

#[test]
fn writer_can_add_a_missing_directory_and_retry_finish() {
    let output = RefCell::new(Vec::new());
    let mut writer = Writer::new(BorrowedBuffer(&output)).unwrap();
    writer.add_bytes("docs/file", b"data").unwrap();
    let length = output.borrow().len();
    assert_eq!(
        writer.finish().unwrap_err().kind(),
        ErrorKind::InvalidRequest
    );
    assert_eq!(output.borrow().len(), length);
    writer.add_metadata(WriteEntry::directory("docs")).unwrap();
    writer.finish().unwrap();

    drop(writer);
    let archive = Archive::from_bytes(output.into_inner()).unwrap();
    let reader = archive.by_name("docs/file").unwrap();
    assert_contents(&reader, b"data");
}

struct NoRead;
impl Read for NoRead {
    fn read(&mut self, _: &mut [u8]) -> io::Result<usize> {
        panic!("input must not be consumed")
    }
}

#[test]
fn entry_budgets_and_invalid_metadata_are_rejected_before_input() {
    let options = WriterOptions {
        limits: Limits {
            max_extents: 1,
            ..Limits::default()
        },
        ..options()
    };
    let mut writer = Writer::with_options(Vec::new(), options).unwrap();
    // A duplicate path is known before the two sparse runs exceed the budget.
    writer.add_bytes("existing", b"").unwrap();
    assert_eq!(
        writer
            .add_sparse(
                WriteEntry::file("existing", 514),
                &[0..512, 513..514],
                NoRead
            )
            .unwrap_err()
            .kind(),
        ErrorKind::InvalidRequest
    );
    let overflow = Extent::external("key", u64::MAX, 1);
    assert_eq!(
        writer
            .add_extents(WriteEntry::file("file", 0), vec![overflow])
            .unwrap_err()
            .kind(),
        ErrorKind::InvalidRequest
    );
    assert_eq!(
        writer
            .add(WriteEntry::file("file", 258), NoRead)
            .unwrap_err()
            .kind(),
        ErrorKind::ResourceLimit
    );
    assert_eq!(
        writer
            .add(WriteEntry::file("../escape", 1), NoRead)
            .unwrap_err()
            .kind(),
        ErrorKind::InvalidRequest
    );
    for entry in [
        WriteEntry::symlink("link", ""),
        WriteEntry::symlink("link", "bad\0target"),
    ] {
        assert_eq!(
            writer.add_metadata(entry).unwrap_err().kind(),
            ErrorKind::InvalidRequest
        );
    }
    assert_eq!(
        writer
            .add(WriteEntry::file("huge", u64::MAX), NoRead)
            .unwrap_err()
            .kind(),
        ErrorKind::ResourceLimit
    );
    writer.finish().unwrap();
}

#[test]
fn typed_attributes_are_normalized_and_budgeted_before_input() -> zstar::Result<()> {
    use ExtensionValue::{Array, Bool, Bytes, Map, Negative};
    for pairs in [
        vec![("reserved".into(), Bool(false))],
        vec![("x-a".into(), Negative(0))],
        vec![("x-a".into(), Bool(true)), ("x-a".into(), Bool(false))],
        vec![(
            "x-a".into(),
            Map(vec![("k".into(), Bool(true)), ("k".into(), Bool(false))]),
        )],
    ] {
        assert_eq!(
            ExtensionFields::try_new(pairs).unwrap_err().kind(),
            ErrorKind::InvalidRequest
        );
    }
    let attrs = ExtensionFields::try_new([(
        "x-attrs".into(),
        Map(vec![
            ("long".into(), Array(vec![Negative(i64::MIN)])),
            ("k".into(), Bytes(vec![0, 255])),
        ]),
    )])?;
    let mut writer = Writer::with_options(
        Vec::new(),
        WriterOptions {
            limits: Limits {
                max_depth: 5,
                ..Limits::default()
            },
            ..WriterOptions::default()
        },
    )?;
    let entry = WriteEntry::file("file", 1).with_attributes(attrs.clone());
    assert_eq!(
        writer.add(entry, NoRead).unwrap_err().kind(),
        ErrorKind::ResourceLimit
    );
    let mut writer = Writer::new(Vec::new())?;
    writer.add_extents(
        WriteEntry::file("external", 0).with_attributes(attrs.clone()),
        external_extents(),
    )?;
    let archive = finish_archive(writer);
    archive.verify()?;
    let member = archive.get("external")?.unwrap();
    let decoded = &member.metadata().optional_attributes;
    assert_eq!(decoded, &attrs);
    assert_eq!(
        decoded.get("x-attrs"),
        Some(&Map(vec![
            ("k".into(), Bytes(vec![0, 255])),
            ("long".into(), Array(vec![Negative(i64::MIN)])),
        ]))
    );
    Ok(())
}

#[test]
fn staging_limit_rejects_entries_before_consuming_input_or_writing() {
    // No room for a record, or one byte short of a packed tar member.
    for (limit, mut opts) in [(0, options()), (1023, WriterOptions::default())] {
        opts.max_staging_bytes = limit;
        let mut writer = Writer::with_options(Vec::new(), opts).unwrap();
        assert_eq!(
            writer
                .add(WriteEntry::file("file", 1), NoRead)
                .unwrap_err()
                .kind(),
            ErrorKind::ResourceLimit
        );
        if limit == 0 {
            assert_eq!(
                writer
                    .add_extents(WriteEntry::file("external", 0), external_extents())
                    .unwrap_err()
                    .kind(),
                ErrorKind::ResourceLimit
            );
        }
        assert_eq!(writer.into_inner(), [] as [u8; 0]);
    }
}

#[test]
fn staging_limit_checks_page_bookkeeping_before_final_output() {
    let limited = WriterOptions {
        // Enough for one entry and its name index, short of a page descriptor.
        max_staging_bytes: 400,
        ..options()
    };
    let output = RefCell::new(Vec::new());
    let mut writer = Writer::with_options(BorrowedBuffer(&output), limited).unwrap();
    writer.add_bytes("file", b"").unwrap();
    let before = output.borrow().len();
    assert_eq!(
        writer.finish().unwrap_err().kind(),
        ErrorKind::ResourceLimit
    );
    assert_eq!(output.borrow().len(), before);
}

#[test]
fn failed_input_poisons_the_writer() {
    let mut output = Vec::new();
    let mut writer = Writer::with_options(&mut output, options()).unwrap();
    assert_eq!(
        writer
            .add(WriteEntry::file("file", 2), b"x".as_slice())
            .unwrap_err()
            .kind(),
        ErrorKind::Transport
    );
    assert_eq!(
        writer
            .add(WriteEntry::file("next", 0), io::empty())
            .unwrap_err()
            .kind(),
        ErrorKind::InvalidRequest
    );
    assert_eq!(
        writer.finish().unwrap_err().kind(),
        ErrorKind::InvalidRequest
    );
    assert!(!output.ends_with(b"Z*01"));
}

#[test]
fn failed_final_flush_poisons_the_writer() {
    #[derive(Default)]
    struct FailingFlush {
        bytes: Vec<u8>,
        flushes: usize,
    }

    impl Write for FailingFlush {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            assert_eq!(self.flushes, 0, "a poisoned writer must not touch the sink");
            self.bytes.write(bytes)
        }

        fn flush(&mut self) -> io::Result<()> {
            assert!(self.bytes.ends_with(b"Z*01"));
            self.flushes += 1;
            Err(io::Error::other("final flush failed"))
        }
    }

    let mut writer = Writer::new(FailingFlush::default()).unwrap();
    writer.add_bytes("file", b"x").unwrap();
    assert_eq!(writer.finish().unwrap_err().kind(), ErrorKind::Transport);

    assert_eq!(
        writer.finish().unwrap_err().kind(),
        ErrorKind::InvalidRequest
    );
    assert_eq!(
        writer
            .add(WriteEntry::file("next", 0), io::empty())
            .unwrap_err()
            .kind(),
        ErrorKind::InvalidRequest
    );
    assert_eq!(writer.into_inner().flushes, 1);
}

struct PartialSink(Vec<u8>);
impl Write for PartialSink {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let n = bytes.len().min(7);
        self.0.extend_from_slice(&bytes[..n]);
        Ok(n)
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[test]
fn outputs_support_partial_writes() {
    let mut writer = Writer::with_options(PartialSink(Vec::new()), options()).unwrap();
    writer.add_bytes("file", b"abc").unwrap();
    writer.finish().unwrap();
    let bytes = writer.into_inner().0;
    let archive = Archive::from_bytes(bytes).unwrap();
    assert_contents(&archive.by_name("file").unwrap(), b"abc");
}

#[test]
fn sparse_members_roundtrip_and_extract_with_gnu_tar() {
    use std::{fs, process::Command};

    let mut writer = Writer::with_options(Vec::new(), options()).unwrap();
    let mut stored = vec![b'A'; 512];
    stored.extend_from_slice(b"tail");
    let mut input = stored.as_slice();
    writer
        .add_sparse(
            WriteEntry::file("sparse file", 4096),
            &[512..768, 768..1024, 2048..2051],
            &mut input,
        )
        .unwrap();
    assert_eq!(input, b"l");
    writer
        .add_sparse(WriteEntry::file("all-hole", 4096), &[], io::empty())
        .unwrap();
    writer
        .add_sparse(
            WriteEntry::file("tail-data", 515),
            std::slice::from_ref(&(512..515)),
            b"end".as_slice(),
        )
        .unwrap();
    writer.add_bytes("next", b"X").unwrap();
    writer.finish().unwrap();
    let bytes = Bytes::from(writer.into_inner());
    let archive = Archive::new(bytes.clone()).unwrap();
    let mut expected = vec![0; 4096];
    expected[512..1024].fill(b'A');
    expected[2048..2051].copy_from_slice(b"tai");
    let reader = archive.by_name("sparse file").unwrap();
    assert_contents(&reader, &expected);
    assert_eq!(
        reader
            .metadata()
            .extents
            .iter()
            .filter(|extent| extent.is_sparse())
            .map(|extent| extent.length)
            .collect::<Vec<_>>(),
        [512, 1024, 2045]
    );
    let tail_data = archive.by_name("tail-data").unwrap();
    assert_read_at(&tail_data, 512, b"end");

    let gnu_tar = Command::new("tar")
        .arg("--version")
        .output()
        .is_ok_and(|version| {
            version.status.success() && version.stdout.starts_with(b"tar (GNU tar)")
        });
    if gnu_tar {
        let scratch = tempfile::tempdir().unwrap();
        let tar_path = scratch.path().join("archive.tar");
        fs::write(&tar_path, decode_data(&bytes).0).unwrap();
        let extracted = Command::new("tar")
            .arg("-xf")
            .arg(tar_path)
            .arg("-C")
            .arg(scratch.path())
            .output()
            .unwrap();
        assert!(
            extracted.status.success(),
            "{}",
            String::from_utf8_lossy(&extracted.stderr)
        );
        assert_eq!(
            fs::read(scratch.path().join("sparse file")).unwrap(),
            expected
        );
        assert_eq!(
            fs::read(scratch.path().join("all-hole")).unwrap(),
            [0; 4096]
        );
        let mut expected_tail = vec![0; 512];
        expected_tail.extend_from_slice(b"end");
        assert_eq!(
            fs::read(scratch.path().join("tail-data")).unwrap(),
            expected_tail
        );
        assert_eq!(fs::read(scratch.path().join("next")).unwrap(), b"X");
    }
}

#[test]
fn sparse_layout_rejections_and_short_input_follow_writer_state_rules() {
    let mut bytes = Vec::new();
    let mut writer = Writer::new(&mut bytes).unwrap();
    for ranges in [
        vec![10..20, 15..30],
        vec![20..30, 10..15],
        vec![0..511, 1024..1040],
        vec![0..512, 4095..4097],
    ] {
        let error = writer
            .add_sparse(WriteEntry::file("bad", 4096), &ranges, io::empty())
            .unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidRequest);
    }
    assert_eq!(writer.into_inner().as_slice(), b"");

    let mut writer = Writer::new(Vec::new()).unwrap();
    let ranges = std::slice::from_ref(&(512..516));
    assert_eq!(
        writer
            .add_sparse(WriteEntry::file("short", 4096), ranges, b"abc".as_slice())
            .unwrap_err()
            .kind(),
        ErrorKind::Transport
    );
    assert_eq!(
        writer.finish().unwrap_err().kind(),
        ErrorKind::InvalidRequest
    );
}

#[test]
fn copies_and_references_keep_sparse_extents() {
    const LOCATOR: &str = "https://example.com/sparse.zstar";

    let mut source = Writer::with_options(Vec::new(), options()).unwrap();
    source
        .add_sparse(
            WriteEntry::file("file", 2048),
            &[0..512, 1024..1027],
            vec![b'A'; 515].as_slice(),
        )
        .unwrap();
    source
        .add_sparse(WriteEntry::file("hole", 1024), &[], io::empty())
        .unwrap();
    source.finish().unwrap();
    let source = Bytes::from(source.into_inner());
    let archive = Archive::new(source).unwrap();
    let file = archive.get("file").unwrap().unwrap();
    let hole = archive.get("hole").unwrap().unwrap();

    let decoded: BTreeMap<_, _> = file
        .metadata()
        .extents
        .iter()
        .filter(|extent| !extent.is_sparse())
        .map(|extent| {
            (
                format!("{LOCATOR}/{}", local_frame(extent).0),
                Bytes::from(vec![b'A'; usize::try_from(extent.length).unwrap()]),
            )
        })
        .collect();

    let mut reference = Writer::new(Vec::new()).unwrap();
    reference
        .reference_entry(&file, |extent| {
            Ok(format!("{LOCATOR}/{}", local_frame(extent).0))
        })
        .unwrap();
    reference
        .reference_entry(&hole, |_| unreachable!())
        .unwrap();
    reference.finish().unwrap();
    let reference = Bytes::from(reference.into_inner());
    let (raw, _) = decode_data(&reference);
    let mut tar = tar::Archive::new(raw.as_slice());
    let mut pointer = String::new();
    tar.entries()
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .read_to_string(&mut pointer)
        .unwrap();
    assert!(pointer.contains("extent zero: 512\n"));
    let archive = Archive::with_resolver(reference, |key: &str| Ok(&decoded[key])).unwrap();
    let file = archive.get("file").unwrap().unwrap();
    let mut expected = [0; 2048];
    expected[..512].fill(b'A');
    expected[1024..1027].fill(b'A');
    assert_contents(&file.open().unwrap(), &expected);
    let hole = archive.by_name("hole").unwrap();
    assert!(hole.metadata().extents.iter().all(Extent::is_sparse));

    let mut copy = Writer::new(Vec::new()).unwrap();
    copy.materialize_entry(&file).unwrap();
    let archive = finish_archive(copy);
    let copied = archive.by_name("file").unwrap();
    assert_contents(&copied, &expected);
    assert_eq!(
        copied
            .metadata()
            .extents
            .iter()
            .filter(|extent| extent.is_sparse())
            .count(),
        2
    );
    assert!(!copied.metadata().extents.iter().any(Extent::is_external));
}

#[cfg(feature = "async")]
fn run_send(future: impl Future<Output = ()> + Send) {
    futures_executor::block_on(future);
}

#[cfg(feature = "async")]
#[test]
fn async_and_blocking_writers_emit_the_same_archive() {
    run_send(async {
        use futures_util::{TryStreamExt, io::Cursor};
        let mut writer = aio::Writer::new(Cursor::new(Vec::new())).unwrap();
        writer.add_bytes("empty", b"").await.unwrap();
        writer
            .add(WriteEntry::file("file", 3), Cursor::new(b"abc"))
            .await
            .unwrap();
        let sparse_range = std::slice::from_ref(&(10..13));
        writer
            .add_sparse(
                WriteEntry::file("sparse", 20),
                sparse_range,
                Cursor::new(b"rst"),
            )
            .await
            .unwrap();
        writer
            .add_metadata(WriteEntry::symlink("link", "file"))
            .await
            .unwrap();
        writer
            .add_extents(WriteEntry::file("external", 0), external_extents())
            .await
            .unwrap();
        writer.finish().await.unwrap();
        let bytes = writer.into_inner().into_inner();
        let mut blocking = Writer::new(Vec::new()).unwrap();
        blocking
            .add(WriteEntry::file("empty", 0), io::empty())
            .unwrap();
        blocking
            .add(WriteEntry::file("file", 3), b"abc".as_slice())
            .unwrap();
        blocking
            .add_sparse(
                WriteEntry::file("sparse", 20),
                sparse_range,
                b"rst".as_slice(),
            )
            .unwrap();
        blocking
            .add_metadata(WriteEntry::symlink("link", "file"))
            .unwrap();
        blocking
            .add_extents(WriteEntry::file("external", 0), external_extents())
            .unwrap();
        blocking.finish().unwrap();
        assert_eq!(bytes, blocking.into_inner());
        let archive = aio::Archive::new(Bytes::from(bytes)).await.unwrap();
        archive.verify().await.unwrap();
        let first = archive.entries().try_next().await.unwrap().unwrap();
        assert_eq!(first.path(), "empty");
        assert_eq!(first.metadata().size, 0);
        let file = archive.by_name("file").await.unwrap();
        let mut buf = [0; 3];
        file.read_exact_at(&mut buf, 0).await.unwrap();
        assert_eq!(&buf, b"abc");
    });
}

#[cfg(feature = "async")]
#[test]
fn async_sparse_copy_and_reference_match_blocking() {
    use futures_util::io::Cursor;

    let mut source = Writer::with_options(Vec::new(), options()).unwrap();
    source
        .add_sparse(
            WriteEntry::file("copy", 1500),
            &[0..512, 1024..1025],
            vec![b'A'; 513].as_slice(),
        )
        .unwrap();
    source
        .add_sparse(WriteEntry::file("reference", 1500), &[], io::empty())
        .unwrap();
    source.finish().unwrap();
    let source = Bytes::from(source.into_inner());

    let archive = Archive::new(source.clone()).unwrap();
    let mut writer = Writer::with_options(Vec::new(), options()).unwrap();
    writer
        .materialize_entry(&archive.get("copy").unwrap().unwrap())
        .unwrap();
    writer
        .reference_entry(
            &archive.get("reference").unwrap().unwrap(),
            |_| unreachable!(),
        )
        .unwrap();
    writer.finish().unwrap();
    let expected = writer.into_inner();

    run_send(async {
        let archive = aio::Archive::new(source).await.unwrap();
        let mut writer = aio::Writer::with_options(Cursor::new(Vec::new()), options()).unwrap();
        writer
            .materialize_entry(&archive.get("copy").await.unwrap().unwrap())
            .await
            .unwrap();
        writer
            .reference_entry(
                &archive.get("reference").await.unwrap().unwrap(),
                |_| unreachable!(),
            )
            .await
            .unwrap();
        writer.finish().await.unwrap();
        assert_eq!(writer.into_inner().into_inner(), expected);
    });
}

#[cfg(feature = "async")]
#[test]
fn async_locator_cancellation_and_errors_allow_retry() {
    use futures_util::{FutureExt, io::Cursor};

    run_send(async {
        let mut source = aio::Writer::new(Cursor::new(Vec::new())).unwrap();
        source
            .add_bytes_with_parents("d/file", b"data")
            .await
            .unwrap();
        let receipt = source.flush_entry("d/file").await.unwrap().to_vec();
        source.finish().await.unwrap();
        let archive = aio::Archive::new(Bytes::from(source.into_inner().into_inner()))
            .await
            .unwrap();
        let member = archive.get("d/file").await.unwrap().unwrap();
        assert_eq!(member.metadata().extents, receipt);
        let mut writer = aio::Writer::new(Cursor::new(Vec::new())).unwrap();
        assert!(
            writer
                .reference_entry_async(&member, |_| std::future::pending())
                .now_or_never()
                .is_none()
        );
        let error = writer
            .reference_entry_async(&member, |_| async {
                Err(io::Error::other("locator unavailable").into())
            })
            .await
            .unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Transport);
        writer
            .reference_entry_async(&member, |extent| async move {
                assert_eq!(extent.length, 4);
                Ok("object".into())
            })
            .await
            .unwrap();
        let duplicate = writer
            .reference_entry_async(&member, |_| async { unreachable!() })
            .await;
        assert_eq!(duplicate.unwrap_err().kind(), ErrorKind::InvalidRequest);
        writer
            .add_metadata(WriteEntry::directory("d"))
            .await
            .unwrap();
        writer.finish().await.unwrap();
        Archive::from_bytes(writer.into_inner().into_inner())
            .unwrap()
            .verify()
            .unwrap();
    });
}

#[cfg(feature = "async")]
#[test]
fn cancelling_an_async_add_prevents_finalization() {
    use futures_util::io::{AsyncRead, Cursor};
    use std::{
        pin::{Pin, pin},
        task::{Context, Poll, Waker},
    };
    struct Pending;
    impl AsyncRead for Pending {
        fn poll_read(
            self: Pin<&mut Self>,
            _: &mut Context<'_>,
            _: &mut [u8],
        ) -> Poll<io::Result<usize>> {
            Poll::Pending
        }
    }
    let mut output = Cursor::new(Vec::new());
    let mut writer = aio::Writer::new(&mut output).unwrap();
    {
        let mut add = pin!(writer.add(WriteEntry::file("file", 3), Pending));
        assert!(
            add.as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
    }
    assert_eq!(
        futures_executor::block_on(writer.finish())
            .unwrap_err()
            .kind(),
        ErrorKind::InvalidRequest
    );
    assert_eq!(output.into_inner(), [] as [u8; 0]);
}

#[cfg(feature = "async")]
#[test]
fn cancelling_async_finalization_during_flush_poisons_the_writer() {
    use futures_util::io::AsyncWrite;
    use std::{
        pin::{Pin, pin},
        task::{Context, Poll, Waker},
    };

    #[derive(Default)]
    struct PendingFlush {
        bytes: Vec<u8>,
        flushes: usize,
    }

    impl AsyncWrite for PendingFlush {
        fn poll_write(
            mut self: Pin<&mut Self>,
            _: &mut Context<'_>,
            bytes: &[u8],
        ) -> Poll<io::Result<usize>> {
            assert_eq!(self.flushes, 0, "a poisoned writer must not touch the sink");
            Poll::Ready(self.bytes.write(bytes))
        }

        fn poll_flush(mut self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
            assert!(self.bytes.ends_with(b"Z*01"));
            self.flushes += 1;
            Poll::Pending
        }

        fn poll_close(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
            panic!("finish must leave the output open")
        }
    }

    let mut writer = aio::Writer::new(PendingFlush::default()).unwrap();
    let mut context = Context::from_waker(Waker::noop());
    {
        let mut finish = pin!(writer.finish());
        assert!(finish.as_mut().poll(&mut context).is_pending());
    }
    let Poll::Ready(retry) = pin!(writer.finish()).poll(&mut context) else {
        panic!("a poisoned writer must reject finalization before flushing")
    };
    assert_eq!(retry.unwrap_err().kind(), ErrorKind::InvalidRequest);
    assert_eq!(
        futures_executor::block_on(writer.add_metadata(WriteEntry::directory("next")))
            .unwrap_err()
            .kind(),
        ErrorKind::InvalidRequest
    );
    assert_eq!(writer.into_inner().flushes, 1);
}
