mod extensions;
mod wire;

pub use extensions::ExtensionFields;
pub(crate) use extensions::{CopyExtensions, PageExtensions};

use std::{collections::BTreeSet, ops::Range, sync::Arc};

use crate::{
    Error, ErrorKind, Limits, Result, cbor,
    error::{add, invalid, malformed},
    footer::Footer,
    frame,
    limits::{allocate, check},
};
use bytes::Bytes;

/// The three member kinds supported by the core tar profile.
#[derive(Clone, Debug, Eq, Hash, PartialEq)]
#[non_exhaustive]
pub enum EntryKind {
    /// A regular file with zero or more content extents.
    File,
    /// A symbolic link. Readers preserve the target verbatim and never follow it.
    Symlink {
        /// The exact stored link target.
        target: String,
    },
    /// An explicit directory with no content extents.
    Directory,
}

impl EntryKind {
    /// Whether this is a regular file.
    #[must_use]
    pub const fn is_file(&self) -> bool {
        matches!(self, Self::File)
    }

    /// Whether this is an explicit directory.
    #[must_use]
    pub const fn is_dir(&self) -> bool {
        matches!(self, Self::Directory)
    }

    /// Whether this is a symbolic link.
    #[must_use]
    pub const fn is_symlink(&self) -> bool {
        matches!(self, Self::Symlink { .. })
    }

    /// The stored target of a symbolic link, or `None` for other kinds.
    #[must_use]
    pub fn symlink_target(&self) -> Option<&str> {
        match self {
            Self::Symlink { target } => Some(target),
            Self::File | Self::Directory => None,
        }
    }

    pub(crate) const fn wire_code(&self) -> u8 {
        match self {
            Self::File => 0,
            Self::Symlink { .. } => 2,
            Self::Directory => 5,
        }
    }
}

const MAX_PATH_BYTES: usize = 4096;

pub(crate) fn is_valid_link_target(target: &str) -> bool {
    !target.is_empty() && target.len() <= MAX_PATH_BYTES && !target.contains('\0')
}

/// The source selected by a file extent.
#[derive(Clone, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum ExtentSource {
    /// A complete Zstandard frame in the current archive.
    Local {
        /// Byte offset of the encoded frame in the archive.
        frame_offset: u64,
        /// Encoded frame length.
        frame_size: u64,
    },
    /// A range in a decoded source opened by an external resolver.
    External {
        /// Opaque identifier for one immutable decoded object, preserved byte for byte.
        locator: String,
    },
    /// A range supplied as zero bytes.
    Zero,
}

/// A byte range contributing to a regular file's logical contents.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Extent {
    /// The source of this extent.
    pub source: ExtentSource,
    /// Byte offset in the decoded source.
    pub offset: u64,
    /// Number of logical bytes contributed to the file.
    pub length: u64,
}

impl Extent {
    /// Select a range from a complete frame in this archive.
    #[must_use]
    pub const fn local(frame_offset: u64, frame_size: u64, offset: u64, length: u64) -> Self {
        Self {
            source: ExtentSource::Local {
                frame_offset,
                frame_size,
            },
            offset,
            length,
        }
    }

    /// Select a range from an external decoded source. Use a new locator
    /// whenever the decoded content changes.
    #[must_use]
    pub fn external(locator: impl Into<String>, offset: u64, length: u64) -> Self {
        Self {
            source: ExtentSource::External {
                locator: locator.into(),
            },
            offset,
            length,
        }
    }

    /// Supply `length` zero bytes. The source offset is always zero.
    #[must_use]
    pub const fn zero(length: u64) -> Self {
        Self {
            source: ExtentSource::Zero,
            offset: 0,
            length,
        }
    }

    /// Whether this extent supplies zero bytes without reading a frame.
    #[must_use]
    pub const fn is_sparse(&self) -> bool {
        matches!(self.source, ExtentSource::Zero)
    }

    /// Whether reading this extent requires an external resolver.
    #[must_use]
    pub const fn is_external(&self) -> bool {
        matches!(self.source, ExtentSource::External { .. })
    }

    pub(crate) const fn heap_bytes(&self) -> u64 {
        match &self.source {
            ExtentSource::External { locator } => locator.capacity() as u64,
            ExtentSource::Local { .. } | ExtentSource::Zero => 0,
        }
    }
}

/// Detached member metadata. Lookup preserves symlink targets verbatim.
///
/// Optional extension values are validated and retained for archive copies.
/// Archive handles expose this value immutably. Detached copies may be edited
/// without changing what those handles read.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Entry {
    /// Exact relative archive path, validated when read from an archive.
    pub path: String,
    /// Member kind, without following symlinks.
    pub kind: EntryKind,
    /// Unix permission and special mode bits, in `0..=0o7777`.
    pub mode: u16,
    /// Numeric user identifier.
    pub uid: u64,
    /// Numeric group identifier.
    pub gid: u64,
    /// Modification time in nanoseconds relative to the Unix epoch.
    pub mtime_ns: i64,
    /// Logical content length; zero for directories and symlinks.
    pub size: u64,
    /// Ordered selections whose concatenation is the file's content.
    pub extents: Vec<Extent>,
    /// Optional member attributes preserved when copying.
    pub optional_attributes: ExtensionFields,
}

#[derive(Debug)]
pub(crate) struct PageRef {
    pub(crate) offset: u64,
    pub(crate) encoded: u64,
    pub(crate) decoded: u64,
}

#[derive(Debug)]
pub(crate) struct EntryPageRef {
    pub(crate) last_path: String,
    pub(crate) page: PageRef,
    pub(crate) attributes: ExtensionFields,
}

#[derive(Debug)]
pub(crate) struct Directory {
    pub(crate) footer: Footer,
    pub(crate) pages: Vec<EntryPageRef>,
    pub(crate) fields: ExtensionFields,
}

pub(crate) struct DecodedPage {
    pub(crate) entries: Vec<Entry>,
    pub(crate) extensions: Option<Arc<PageExtensions>>,
}

pub(crate) fn is_valid_path(path: &str) -> bool {
    !path.is_empty()
        && path.len() <= MAX_PATH_BYTES
        && !path.contains('\0')
        && path
            .split('/')
            .all(|part| !part.is_empty() && part != "." && part != ".." && part.len() <= 255)
}

fn check_path(path: &str) -> Result<()> {
    if is_valid_path(path) {
        Ok(())
    } else {
        Err(malformed("invalid archive path"))
    }
}

const MAX_SOURCE_BYTES: usize = 4096;
pub(crate) const SPARSE_SOURCE: &str = "zero:";
pub(crate) const LOCAL_PREFIX: &str = "urn:zstar:self:";

pub(crate) fn check_locator(locator: &str) -> Result<()> {
    if locator.is_empty()
        || locator.len() > MAX_SOURCE_BYTES
        || locator == SPARSE_SOURCE
        || is_local(locator)
    {
        return Err(invalid("invalid external extent locator"));
    }
    Ok(())
}

pub(crate) fn is_local(source: &str) -> bool {
    source
        .get(..LOCAL_PREFIX.len())
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case(LOCAL_PREFIX))
}

fn decimal(text: &str) -> Result<u64> {
    if text.is_empty()
        || (text.len() > 1 && text.starts_with('0'))
        || !text.bytes().all(|byte| byte.is_ascii_digit())
    {
        return Err(malformed("invalid archive-local extent number"));
    }
    text.parse()
        .map_err(|_| malformed("archive-local extent number exceeds uint64"))
}

fn local_frame(source: &str) -> Result<(u64, u64)> {
    let rest = source
        .strip_prefix(LOCAL_PREFIX)
        .ok_or_else(|| malformed("invalid archive-local extent prefix"))?;
    let (frame_size, frame_offset) = rest
        .split_once('@')
        .ok_or_else(|| malformed("invalid archive-local frame range"))?;
    let frame_size = decimal(frame_size)?;
    if frame_size == 0 {
        return Err(malformed("zero archive-local frame size"));
    }
    Ok((decimal(frame_offset)?, frame_size))
}

/// A lookup retains its target and possible ancestors; listings retain all paths.
pub(crate) fn selected_path(path: &str, name: Option<&str>) -> bool {
    name.is_none_or(|name| {
        name == path || name.starts_with(path) && name.as_bytes().get(path.len()) == Some(&b'/')
    })
}

fn page_ref(page: PageRef, end: &mut u64, decoded: &mut u64) -> Result<PageRef> {
    if page.offset != *end
        || page.encoded <= 8
        || page.encoded > u64::from(u32::MAX) + 8
        || page.decoded == 0
    {
        return Err(malformed("invalid or noncontiguous page range"));
    }
    *end = add(*end, page.encoded)?;
    *decoded = add(*decoded, page.decoded)?;
    Ok(page)
}

fn decode_page_descriptors(
    descriptors: Vec<wire::Descriptor<'_>>,
    end: &mut u64,
    decoded: &mut u64,
) -> Result<Vec<EntryPageRef>> {
    let mut pages = Vec::new();
    for descriptor in descriptors {
        let attributes = descriptor.attributes;
        let last_path = descriptor.last_path;
        check_path(last_path)?;
        if pages
            .last()
            .is_some_and(|page: &EntryPageRef| page.last_path.as_str() >= last_path)
        {
            return Err(malformed("page separators are not strictly sorted"));
        }
        let page = page_ref(
            PageRef {
                offset: descriptor.offset,
                encoded: descriptor.encoded,
                decoded: descriptor.decoded,
            },
            end,
            decoded,
        )?;
        pages.push(EntryPageRef {
            last_path: last_path.to_owned(),
            page,
            attributes,
        });
    }
    Ok(pages)
}

impl Directory {
    pub(crate) fn decode(bytes: Bytes, footer: Footer, limits: &Limits) -> Result<Self> {
        let raw = frame::wrapper(bytes, footer.decoded_directory, limits)?;
        let (directory, fields) =
            cbor::decode(&raw, limits, |decoder| wire::directory(decoder, limits))?;
        if directory.version != 1 {
            return Err(Error::new(
                ErrorKind::UnsupportedVersion,
                "unsupported manifest version",
            ));
        }
        let mut end = 0;
        let mut decoded = footer.decoded_directory;
        let pages = decode_page_descriptors(directory.pages, &mut end, &mut decoded)?;
        if end != footer.directory.start - footer.metadata.start
            || decoded != footer.decoded_metadata
        {
            return Err(malformed(
                "metadata coverage or aggregate decoded length mismatch",
            ));
        }
        Ok(Self {
            footer,
            pages,
            fields,
        })
    }

    pub(crate) fn route(&self, path: &str) -> Option<usize> {
        let i = self
            .pages
            .partition_point(|page| page.last_path.as_str() < path);
        (i < self.pages.len()).then_some(i)
    }

    pub(crate) fn page_range(&self, page: &PageRef, limits: &Limits) -> Result<Range<u64>> {
        check(
            page.encoded,
            limits.max_frame_bytes,
            "encoded page budget exceeded",
        )?;
        check(
            page.decoded,
            limits.max_frame_bytes,
            "decoded page budget exceeded",
        )?;
        let start = add(self.footer.metadata.start, page.offset)?;
        Ok(start..add(start, page.encoded)?)
    }

    pub(crate) fn decode_page(
        &self,
        index: usize,
        bytes: Bytes,
        limits: &Limits,
        name: Option<&str>,
    ) -> Result<DecodedPage> {
        let reference = &self.pages[index];
        let raw = frame::wrapper(bytes, reference.page.decoded, limits)?;
        let (entries, fields) = cbor::decode(&raw, limits, |decoder| {
            wire::page(decoder, limits, |decoder, count| {
                let capacity = name.map_or(count, |name| name.split('/').count().min(count));
                let mut entries = allocate(capacity, "entry allocation failed")?;
                let mut previous = index
                    .checked_sub(1)
                    .map(|i| self.pages[i].last_path.as_str());
                for _ in 0..count {
                    let value = wire::entry(decoder, limits)?;
                    let path = value.path;
                    if previous.is_some_and(|p| p >= path) {
                        return Err(malformed("entries violate page interval or path ordering"));
                    }
                    previous = Some(path);
                    // Lookups validate every entry but retain just the target and ancestors.
                    if let Some(entry) = entry(
                        value,
                        self.footer.metadata.start,
                        limits,
                        selected_path(path, name),
                    )? {
                        entries.push(entry);
                    }
                }
                if previous != Some(reference.last_path.as_str()) {
                    return Err(malformed("page separator does not match final entry"));
                }
                Ok(entries)
            })
        })?;
        Ok(DecodedPage {
            entries,
            extensions: (!fields.is_empty() || !reference.attributes.is_empty()).then(|| {
                Arc::new(PageExtensions {
                    fields,
                    attributes: reference.attributes.clone(),
                })
            }),
        })
    }
}

fn entry(
    value: wire::Entry<'_>,
    metadata_start: u64,
    limits: &Limits,
    retain: bool,
) -> Result<Option<Entry>> {
    let name = value.path;
    check_path(name)?;
    if !matches!(value.kind, 0 | 2 | 5) {
        return Err(malformed("unsupported entry kind"));
    }
    let mode = u16::try_from(value.mode)
        .ok()
        .filter(|&mode| mode <= 0o7777)
        .ok_or_else(|| malformed("entry mode outside 0..4095"))?;
    let values = value.extents;
    if value.kind != 0 && values.len() != 0 {
        return Err(malformed("non-file has extents"));
    }
    let mut extents = if retain {
        allocate(values.len(), "extent allocation failed")?
    } else {
        Vec::new()
    };
    let mut size = 0;
    let mut has_sparse = false;
    let mut has_external = false;
    let mut previous_sparse = false;
    let mut data_run = 0_u64;
    let mut unaligned_run = false;
    for wire_extent in values.into_values() {
        let extent = decode_extent(&wire_extent, metadata_start, limits)?;
        size = add(size, extent.length)?;
        if extent.is_sparse() {
            has_sparse = true;
        } else {
            has_external |= extent.is_external();
            if previous_sparse {
                unaligned_run |= !data_run.is_multiple_of(512);
                data_run = 0;
            }
            data_run = add(data_run, extent.length)?;
        }
        previous_sparse = extent.is_sparse();
        if retain {
            extents.push(extent);
        }
    }
    if has_sparse && !has_external && (size > i64::MAX as u64 || unaligned_run) {
        return Err(malformed("invalid GNU PAX sparse logical size or data run"));
    }
    let linkname = value.linkname;
    let optional_attributes = value.attributes;
    let valid_link = match linkname {
        Some(target) => value.kind == 2 && is_valid_link_target(target),
        None => value.kind != 2,
    };
    if !valid_link {
        return Err(malformed(
            "invalid or missing symlink target or linkname on non-symlink",
        ));
    }
    if !retain {
        return Ok(None);
    }
    let kind = match (value.kind, linkname) {
        (2, Some(target)) => EntryKind::Symlink {
            target: target.to_owned(),
        },
        (5, _) => EntryKind::Directory,
        _ => EntryKind::File,
    };
    Ok(Some(Entry {
        path: name.to_owned(),
        kind,
        mode,
        uid: value.uid,
        gid: value.gid,
        mtime_ns: value.mtime_ns,
        size,
        extents,
        optional_attributes,
    }))
}

fn decode_extent(value: &wire::Extent<'_>, metadata_start: u64, limits: &Limits) -> Result<Extent> {
    let length = value.length;
    if length == 0 || value.offset == Some(0) {
        return Err(malformed("zero extent length or explicit zero offset"));
    }
    let offset = value.offset.unwrap_or(0);
    if value.source == SPARSE_SOURCE {
        if value.offset.is_some() {
            return Err(malformed("sparse extents cannot specify an offset"));
        }
        return Ok(Extent::zero(length));
    }
    let decoded_end = add(offset, length)?;
    if !is_local(value.source) {
        check_locator(value.source)
            .map_err(|error| error.with_kind(ErrorKind::MalformedMetadata))?;
        return Ok(Extent::external(value.source, offset, length));
    }
    let (frame_offset, frame_size) = local_frame(value.source)?;
    check(
        decoded_end,
        limits.max_frame_bytes,
        "extent selection exceeds decoded source budget",
    )?;
    check(
        frame_size,
        limits.max_frame_bytes,
        "extent source exceeds encoded source budget",
    )?;
    let encoded_end = add(frame_offset, frame_size)?;
    if encoded_end > metadata_start {
        return Err(malformed("extent source exceeds data region"));
    }
    Ok(Extent::local(frame_offset, frame_size, offset, length))
}

#[derive(Default)]
pub(crate) struct MetadataScan {
    entries: u64,
    directories: BTreeSet<String>,
    last_parent: String,
}

impl MetadataScan {
    pub(crate) fn under(parent: &str) -> Self {
        Self {
            directories: BTreeSet::from([parent.to_owned()]),
            ..Self::default()
        }
    }

    pub(crate) fn contains_directory(&self, path: &str) -> bool {
        self.directories.contains(path)
    }

    pub(crate) fn accept(&mut self, entry: &Entry, max_entries: u64) -> Result<()> {
        // A validated parent proves the entire ancestor chain. Adjacent
        // siblings can reuse that check even across page boundaries.
        if let Some((parent, _)) = entry.path.rsplit_once('/')
            && parent != self.last_parent
        {
            if !self.directories.contains(parent) {
                return Err(malformed("missing explicit directory ancestor"));
            }
            parent.clone_into(&mut self.last_parent);
        }
        self.entries = add(self.entries, 1)?;
        check(self.entries, max_entries, "total entry budget exceeded")?;
        if entry.kind.is_dir() {
            self.directories.insert(entry.path.clone());
        }
        Ok(())
    }

    pub(crate) fn retain_future_parents(&mut self, last_path: &str) {
        self.directories.retain(|path| {
            // A directory's descendants start with `path/`. A path such as
            // `a!` can precede all descendants of `a`, while `a0` follows them.
            last_path
                .strip_prefix(path.as_str())
                .is_some_and(|tail| tail.as_bytes().first().is_none_or(|&next| next <= b'/'))
        });
    }
}

#[cfg(test)]
mod tests {
    use serde::Serialize;

    use super::*;

    #[test]
    fn locator_validation_only_checks_wire_constraints() {
        for locator in [
            "urn:example:asset",
            "https://example.com/a#fragment",
            "application key",
        ] {
            assert!(check_locator(locator).is_ok());
        }
        for locator in ["", "zero:", &"é".repeat(2049)] {
            assert!(check_locator(locator).is_err());
        }
        assert!(check_locator(&"é".repeat(2048)).is_ok());
    }

    #[test]
    fn extent_offsets_reject_zero_sparse_and_overflow() {
        for extent in [
            wire::Extent {
                source: "urn:example:data",
                length: 1,
                offset: Some(0),
            },
            wire::Extent {
                source: SPARSE_SOURCE,
                length: 1,
                offset: Some(1),
            },
            wire::Extent {
                source: "urn:example:data",
                length: 1,
                offset: Some(u64::MAX),
            },
        ] {
            assert_eq!(
                decode_extent(&extent, u64::MAX, &Limits::default())
                    .unwrap_err()
                    .kind(),
                ErrorKind::MalformedMetadata,
            );
        }
    }

    type TestExtent<'a> = (&'a str, u8);
    type TestEntry<'a> = (&'a str, u8, u8, u8, u8, i64, Vec<TestExtent<'a>>);

    #[derive(Serialize)]
    struct EntryPage<'a> {
        entries: Vec<TestEntry<'a>>,
    }

    #[test]
    fn optional_member_and_page_fields_are_detectable_after_decoding() {
        #[derive(Serialize)]
        struct ExtendedEntryPage<T> {
            #[serde(rename = "x-page")]
            extension: bool,
            entries: [T; 1],
        }
        let extents: Vec<TestExtent<'_>> = Vec::new();
        let attributes = std::collections::BTreeMap::from([("x-member", true)]);
        let member = ("file", 0, 0, 0, 0, 0, extents, attributes);
        let page = ExtendedEntryPage {
            extension: true,
            entries: [member],
        };
        let mut raw = Vec::new();
        ciborium::into_writer(&page, &mut raw).unwrap();
        let limits = Limits::default();
        let (value, page_fields) = cbor::decode(&raw, &limits, |decoder| {
            wire::page(decoder, &limits, |decoder, _| wire::entry(decoder, &limits))
        })
        .unwrap();
        assert!(!page_fields.is_empty());

        let entry = entry(value, u64::MAX, &limits, true).unwrap().unwrap();
        assert!(!entry.optional_attributes.is_empty());
    }

    #[test]
    fn external_extents_are_retained_in_metadata() {
        let page = EntryPage {
            entries: vec![(
                "file",
                0,
                0,
                0,
                0,
                0,
                vec![("https://example.com/object", 1)],
            )],
        };
        let mut raw = Vec::new();
        ciborium::into_writer(&page, &mut raw).unwrap();
        let limits = Limits::default();
        let (entry, _) = cbor::decode(&raw, &limits, |decoder| {
            wire::page(decoder, &limits, |decoder, _| wire::entry(decoder, &limits))
        })
        .unwrap();
        let entry = super::entry(entry, u64::MAX, &limits, true)
            .unwrap()
            .unwrap();
        assert_eq!(
            entry.extents[0],
            Extent::external("https://example.com/object", 0, 1)
        );
    }
}
