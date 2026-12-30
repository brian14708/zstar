use std::ops::Range;

use crate::{Entry, EntryKind, ExtensionFields, Limits};

/// Metadata for a new member.
/// Paths may arrive in any order. Parents must exist by finalization.
/// Start with [`WriteEntry::file`], [`WriteEntry::directory`], or [`WriteEntry::symlink`].
#[derive(Clone, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub struct WriteEntry {
    /// Relative archive path with explicit parent directories.
    pub path: String,
    /// Member kind, including a symlink's target; only regular files may have content.
    pub kind: EntryKind,
    /// Unix permission and special mode bits, in `0..=0o7777`.
    pub mode: u16,
    /// Numeric user identifier stored in metadata and PAX headers.
    pub uid: u64,
    /// Numeric group identifier stored in metadata and PAX headers.
    pub gid: u64,
    /// Modification time in nanoseconds relative to the Unix epoch.
    pub mtime_ns: i64,
    /// Logical file length, zero for directories and symlinks.
    /// For [`crate::Writer::add_extents`], zero lets the writer infer the length.
    pub size: u64,
    /// Optional `x-` fields attached to this member.
    pub optional_attributes: ExtensionFields,
}

impl WriteEntry {
    /// Set Unix permission and special mode bits, checked when adding the member.
    #[must_use]
    pub const fn with_mode(mut self, mode: u16) -> Self {
        self.mode = mode;
        self
    }

    /// Set the numeric user identifier.
    #[must_use]
    pub const fn with_uid(mut self, uid: u64) -> Self {
        self.uid = uid;
        self
    }

    /// Set the numeric group identifier.
    #[must_use]
    pub const fn with_gid(mut self, gid: u64) -> Self {
        self.gid = gid;
        self
    }

    /// Set the modification time in nanoseconds relative to the Unix epoch.
    #[must_use]
    pub const fn with_mtime_ns(mut self, mtime_ns: i64) -> Self {
        self.mtime_ns = mtime_ns;
        self
    }

    /// Attach validated optional attributes to this entry.
    #[must_use]
    pub fn with_attributes(mut self, attributes: ExtensionFields) -> Self {
        self.optional_attributes = attributes;
        self
    }

    pub(crate) fn into_metadata(self) -> Entry {
        Entry {
            path: self.path,
            kind: self.kind,
            mode: self.mode,
            uid: self.uid,
            gid: self.gid,
            mtime_ns: self.mtime_ns,
            size: self.size,
            extents: Vec::new(),
            optional_attributes: self.optional_attributes,
        }
    }

    pub(crate) fn from_metadata(entry: &Entry) -> Self {
        Self {
            path: entry.path.clone(),
            kind: entry.kind.clone(),
            mode: entry.mode,
            uid: entry.uid,
            gid: entry.gid,
            mtime_ns: entry.mtime_ns,
            size: entry.size,
            optional_attributes: entry.optional_attributes.clone(),
        }
    }

    /// Create a regular file with mode `0o644` and zeroed ownership and time.
    #[must_use]
    pub fn file(path: impl Into<String>, size: u64) -> Self {
        Self {
            path: path.into(),
            kind: EntryKind::File,
            mode: 0o644,
            uid: 0,
            gid: 0,
            mtime_ns: 0,
            size,
            optional_attributes: ExtensionFields::default(),
        }
    }

    /// Create a directory with mode `0o755` and zeroed ownership and time.
    #[must_use]
    pub fn directory(path: impl Into<String>) -> Self {
        Self {
            kind: EntryKind::Directory,
            mode: 0o755,
            ..Self::file(path, 0)
        }
    }

    /// Create a symlink with mode `0o777` and the exact supplied target.
    #[must_use]
    pub fn symlink(path: impl Into<String>, target: impl Into<String>) -> Self {
        Self {
            kind: EntryKind::Symlink {
                target: target.into(),
            },
            mode: 0o777,
            ..Self::file(path, 0)
        }
    }
}

/// Writer resource policy. Small dense members share frames of up to 128 KiB.
///
/// Override individual fields with struct update syntax.
/// `WriterOptions { compression_level: 6, ..WriterOptions::default() }`.
#[derive(Clone, Debug, Eq, PartialEq)]
#[expect(
    clippy::exhaustive_structs,
    reason = "support struct updates from Default"
)]
pub struct WriterOptions {
    /// Maximum decoded bytes per tar frame; must be positive. Defaults to 1 MiB.
    pub frame_size: usize,
    /// Target decoded metadata page size; a single entry may exceed it.
    /// When a copied page is split, each output page retains its optional fields and attributes.
    /// Defaults to 64 KiB.
    pub page_size: usize,
    /// Zstandard level in `-5..=9`; defaults to 3. Higher levels reserve more workspace.
    pub compression_level: i32,
    /// Byte limit for the pending frame, staged entries, extensions, and page bookkeeping.
    /// Uses conservative size estimates. Defaults to `u64::MAX` (unlimited).
    pub max_staging_bytes: u64,
    /// Resource limits checked before input, allocation, and frame output.
    pub limits: Limits,
}

impl Default for WriterOptions {
    fn default() -> Self {
        Self {
            frame_size: 1 << 20,
            page_size: 64 << 10,
            compression_level: 3,
            max_staging_bytes: u64::MAX,
            limits: Limits::default(),
        }
    }
}

pub(crate) fn tar_padding(size: u64) -> &'static [u8] {
    const ZERO_BLOCK: [u8; 512] = [0; 512];
    let size = (size % 512) as usize;
    &ZERO_BLOCK[..(512 - size) % 512]
}

pub(crate) fn stored_ranges(entry: &Entry) -> impl Iterator<Item = Range<u64>> + '_ {
    let mut end = 0;
    entry.extents.iter().filter_map(move |extent| {
        let start = end;
        // The entry decoder already checked the cumulative length.
        end += extent.length;
        (!extent.is_sparse()).then_some(start..end)
    })
}
