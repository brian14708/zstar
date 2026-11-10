use std::{
    fs::{File, Metadata},
    io,
    ops::Range,
    path::Path,
    sync::atomic::{AtomicBool, Ordering},
    time::SystemTime,
};

use bytes::Bytes;

use crate::{
    Error, Result,
    error::{invalid, transport},
    limits::{address, allocate},
    source::{DEFAULT_MAX_RANGE_BYTES, SourceBounds},
};

/// A local file opened once and read by exact byte range.
///
/// Replacing the path leaves this source attached to the original file. The file
/// must remain immutable: length and modification metadata are checked before
/// and after every read (including Unix change timestamps), but these checks
/// cannot provide isolation from arbitrary concurrent in-place writes. Publish
/// archives by replacing files rather than modifying an open archive.
/// Metadata-only changes (including renames on some filesystems) may also fail.
/// A detected change invalidates future reads, including cached content and
/// metadata. Open a new archive to read the replacement.
/// Reads use explicit offsets (`pread` on Unix, `seek_read` on Windows), so
/// concurrent reads need no lock. On Windows, `seek_read` also moves the
/// handle's cursor; do not share duplicated handles with other readers.
#[derive(Debug)]
pub struct FileSource {
    file: File,
    stamp: Stamp,
    changed: AtomicBool,
    max_range_bytes: u64,
}

#[derive(Debug, Eq, PartialEq)]
struct Stamp {
    len: u64,
    modified: SystemTime,
    #[cfg(unix)]
    changed: (i64, i64),
}

impl Stamp {
    fn new(metadata: &Metadata) -> Result<Self> {
        Ok(Self {
            len: metadata.len(),
            modified: metadata.modified()?,
            #[cfg(unix)]
            changed: {
                use std::os::unix::fs::MetadataExt;
                (metadata.ctime(), metadata.ctime_nsec())
            },
        })
    }
}

impl FileSource {
    fn verify_stamp(&self) -> Result<()> {
        if Stamp::new(&self.file.metadata()?)? != self.stamp {
            self.changed.store(true, Ordering::Release);
        }
        crate::Source::check_valid(self)
    }

    /// Open an immutable file with a 64 MiB per-range allocation limit.
    ///
    /// # Errors
    /// Returns file access or metadata errors, or rejects a non-regular file.
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        Self::new(File::open(path)?)
    }

    /// Take ownership of an immutable file with a 64 MiB per-range limit.
    ///
    /// # Errors
    /// Returns metadata errors, or rejects a non-regular file.
    pub fn new(file: File) -> Result<Self> {
        let metadata = file.metadata()?;
        if !metadata.is_file() {
            return Err(invalid("source is not a regular file"));
        }
        Ok(Self {
            file,
            stamp: Stamp::new(&metadata)?,
            changed: AtomicBool::new(false),
            max_range_bytes: DEFAULT_MAX_RANGE_BYTES,
        })
    }

    /// Set the adapter's allocation limit, independently of archive limits.
    #[must_use]
    pub const fn with_max_range_bytes(mut self, bytes: u64) -> Self {
        self.max_range_bytes = bytes;
        self
    }

    /// Return the original file. On Windows, reads may have moved its cursor.
    #[must_use]
    pub fn into_inner(self) -> File {
        self.file
    }
}

impl TryFrom<File> for FileSource {
    type Error = Error;

    fn try_from(file: File) -> Result<Self> {
        Self::new(file)
    }
}

impl crate::Source for FileSource {
    fn size(&self) -> u64 {
        self.stamp.len
    }

    fn max_range_bytes(&self) -> u64 {
        self.max_range_bytes
    }

    fn check_valid(&self) -> Result<()> {
        if self.changed.load(Ordering::Acquire) {
            return Err(transport("source file changed"));
        }
        Ok(())
    }

    fn read_range(&self, range: Range<u64>) -> Result<Bytes> {
        SourceBounds::new(self.size(), self.max_range_bytes()).check(&range)?;
        let file = &self.file;
        self.verify_stamp()?;
        let length = address(range.end - range.start)?;
        let mut bytes = allocate(length, "source range allocation failed")?;
        let read = read_exact_at(file, &mut bytes, length, range.start);
        self.verify_stamp()?;
        read?;
        Ok(bytes.into())
    }
}

fn read_exact_at(file: &File, bytes: &mut Vec<u8>, length: usize, offset: u64) -> io::Result<()> {
    #[cfg(target_os = "linux")]
    // Spare capacity can exceed the reservation. Only hand it to pread when
    // the buffer covers exactly the requested range.
    if bytes.capacity() == length {
        while bytes.len() < length {
            let position = offset + bytes.len() as u64;
            match rustix::io::pread(file, rustix::buffer::spare_capacity(bytes), position) {
                Ok(0) => return Err(io::Error::from(io::ErrorKind::UnexpectedEof)),
                Ok(_) | Err(rustix::io::Errno::INTR) => {}
                Err(error) => return Err(error.into()),
            }
        }
        return Ok(());
    }

    bytes.resize(length, 0);
    #[cfg(unix)]
    {
        std::os::unix::fs::FileExt::read_exact_at(file, bytes, offset)
    }
    #[cfg(windows)]
    {
        windows_read_at(file, bytes, offset)
    }
}

#[cfg(windows)]
fn windows_read_at(file: &File, mut bytes: &mut [u8], mut offset: u64) -> io::Result<()> {
    use std::os::windows::fs::FileExt;
    while !bytes.is_empty() {
        match file.seek_read(bytes, offset) {
            Ok(0) => return Err(io::Error::from(io::ErrorKind::UnexpectedEof)),
            Ok(count) => {
                offset += count as u64;
                bytes = &mut bytes[count..];
            }
            Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
            Err(error) => return Err(error),
        }
    }
    Ok(())
}
