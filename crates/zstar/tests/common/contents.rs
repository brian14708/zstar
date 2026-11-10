use zstar::{EntryReader, ExternalResolver, Source};

#[track_caller]
pub(super) fn assert_contents(
    reader: &EntryReader<impl Source, impl ExternalResolver>,
    expected: &[u8],
) {
    assert_eq!(reader.metadata().size, expected.len() as u64);
    assert_read_at(reader, 0, expected);
}

#[track_caller]
pub(super) fn assert_read_at(
    reader: &EntryReader<impl Source, impl ExternalResolver>,
    offset: u64,
    expected: &[u8],
) {
    let position = reader.position();
    let mut actual = vec![0xaa; expected.len()];
    reader.read_exact_at(&mut actual, offset).unwrap();
    assert_eq!(actual, expected, "read at offset {offset}");
    assert_eq!(reader.position(), position);
}
