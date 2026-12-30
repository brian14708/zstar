//! Exact local-file ranges and immutable-snapshot checks.

use std::io::{Seek, SeekFrom, Write};
use zstar::{ErrorKind, FileSource, Source};

#[cfg(unix)]
#[test]
fn file_source_rejects_directories() -> zstar::Result<()> {
    let directory = tempfile::tempdir()?;
    let error = FileSource::new(std::fs::File::open(directory.path())?).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidRequest);
    Ok(())
}

#[test]
fn file_ranges_are_exact_bounded_and_detect_changes() -> zstar::Result<()> {
    let mut file = tempfile::NamedTempFile::new()?;
    file.write_all(b"abcdefgh")?;
    file.flush()?;
    let mut handle = file.reopen()?;
    handle.seek(SeekFrom::Start(3))?;
    let source = FileSource::new(handle)?.with_max_range_bytes(4);
    assert_eq!(source.size(), 8);
    assert_eq!(source.max_range_bytes(), 4);
    assert_eq!(source.read_range(2..6)?, b"cdef".as_slice());
    assert!(source.read_range(8..8)?.is_empty());
    assert_eq!(
        source.read_range(0..5).unwrap_err().kind(),
        ErrorKind::ResourceLimit
    );
    #[expect(
        clippy::reversed_empty_ranges,
        reason = "reversed ranges must be rejected"
    )]
    let invalid = [7..9, 9..9, u64::MAX..u64::MAX, 1..u64::MAX, 5..4];
    for range in invalid {
        assert_eq!(
            source.read_range(range).unwrap_err().kind(),
            ErrorKind::InvalidRequest
        );
    }
    let handle = source.into_inner();
    #[cfg(unix)]
    assert_eq!((&handle).stream_position()?, 3);
    let source = FileSource::try_from(handle)?;
    file.seek(SeekFrom::Start(0))?;
    file.write_all(b"ABCDEFGH")?;
    file.flush()?;
    file.as_file()
        .set_times(std::fs::FileTimes::new().set_modified(std::time::SystemTime::UNIX_EPOCH))?;
    assert_eq!(
        source.read_range(0..4).unwrap_err().kind(),
        ErrorKind::Transport
    );
    Ok(())
}

#[test]
fn a_detected_change_invalidates_cached_results_across_handles() -> zstar::Result<()> {
    use std::io::Read;
    use zstar::{Archive, Writer, WriterOptions};

    let file = tempfile::NamedTempFile::new().unwrap();
    let mut writer = Writer::with_options(
        file.as_file(),
        WriterOptions {
            frame_size: 512,
            ..WriterOptions::default()
        },
    )?;
    writer.add_bytes("warm", b"abc")?;
    writer.add_bytes("cold", b"xyz")?;
    writer.finish()?;

    let source = FileSource::open(file.path())?;
    let archive = Archive::new(&source)?;
    let clone = archive.clone();
    let warm = archive.get("warm")?.unwrap();
    let mut cursor = warm.open()?;
    cursor.read_exact(&mut [0])?;
    let mut scan = clone.entries();
    scan.next().unwrap()?;
    let mut dest = Writer::new(Vec::new())?;
    let error = dest
        .reference_entry(&warm, |_| {
            file.as_file().set_len(0)?;
            let error = archive
                .by_name("cold")?
                .read_exact_at(&mut [0], 0)
                .unwrap_err();
            assert_eq!(error.kind(), ErrorKind::Transport);
            Ok("stale".into())
        })
        .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Transport);
    assert!(source.check_valid().is_err());
    assert_eq!(clone.get("warm").unwrap_err().kind(), ErrorKind::Transport);
    assert!(cursor.read_exact_at(&mut [0], 0).is_err());
    assert!(cursor.read_exact_at(&mut [], 0).is_err());
    assert!(cursor.read_exact(&mut [0]).is_err());
    assert_eq!(
        scan.next().unwrap().unwrap_err().kind(),
        ErrorKind::Transport
    );
    assert!(scan.next().is_none());
    assert!(dest.copy_archive_extensions(&archive).is_err());
    assert!(dest.reference_entry(&warm, |_| unreachable!()).is_err());
    assert!(dest.materialize_entry(&warm).is_err());
    dest.add_bytes("warm", b"new")?;
    Ok(())
}
