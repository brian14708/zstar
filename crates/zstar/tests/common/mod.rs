use bytes::Bytes;
use zstar::{WriteEntry, Writer, WriterOptions};

pub(super) fn archive(page_size: usize) -> Bytes {
    let mut writer = Writer::with_options(
        Vec::new(),
        WriterOptions {
            frame_size: 2048,
            page_size,
            ..WriterOptions::default()
        },
    )
    .unwrap();
    writer.add_metadata(WriteEntry::directory("a")).unwrap();
    writer.add_bytes("a-b", b"first").unwrap();
    writer.add_bytes("a/file", &pattern(0, 5120)).unwrap();
    writer.add_bytes("empty", b"").unwrap();
    writer
        .add_metadata(WriteEntry::symlink("link", "../a//file"))
        .unwrap();
    writer.add_bytes("z", b"final").unwrap();
    writer.finish().unwrap();
    writer.into_inner().into()
}

pub(super) fn pattern(start: u64, length: u64) -> Vec<u8> {
    // The period does not divide the fixture's 2,048-byte frame size.
    (start..start + length)
        .map(|i| u8::try_from(i % 251).unwrap())
        .collect()
}
