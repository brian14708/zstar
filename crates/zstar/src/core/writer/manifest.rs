//! Plan the manifest before finalizing, then write its pages, directory and footer.

use std::{collections::BTreeMap, ops::Range};

use minicbor::{
    Encode, Encoder as CborEncoder,
    encode::{Error as EncodeError, Write as CborWrite},
};

use super::{
    Budget, Counter, DirectoryChange, Encoder, State, TAR_END, WriteSink, offsets, reserve_record,
    write_local_urn,
};
use crate::{
    Entry, Error, ErrorKind, ExtensionFields, ExtentSource, Result, cbor,
    error::{add, invalid, limit},
    footer::{FOOTER_SIZE, Footer, WRAPPER_MAGIC},
    limits::{address, allocate, check},
    metadata::{PageExtensions, SPARSE_SOURCE},
};

const WRAPPER_HEADER_SIZE: usize = 8;
const PAGE_DESCRIPTOR_BYTES: u64 = 128;
const _: () = {
    assert!(2 * size_of::<PageDescriptor>() as u64 <= PAGE_DESCRIPTOR_BYTES);
};

pub(super) fn single_page_size(entry: &Entry, page: Option<&PageExtensions>) -> Result<u64> {
    encoded_size(&Page {
        entries: std::iter::once(entry),
        fields: page.map(|page| &page.fields),
    })
}

impl Encoder {
    pub(crate) fn copy_directory_fields(&mut self, fields: ExtensionFields) -> Result<()> {
        self.ready()?;
        let fields = self.stage_directory_fields(fields)?;
        self.save_directory_fields(fields);
        Ok(())
    }

    pub(super) fn stage_directory_fields(
        &mut self,
        fields: ExtensionFields,
    ) -> Result<DirectoryChange> {
        let mut budget = self.directory_budget;
        if fields.is_empty() || self.directory_fields.contains(&fields) {
            return Ok(DirectoryChange {
                fields: ExtensionFields::default(),
                budget,
            });
        }
        let mut merged = self.directory_map();
        for (key, value) in fields.values() {
            if let Some(previous) = merged.insert(key, value) {
                if previous != value {
                    return Err(invalid("conflicting optional archive metadata"));
                }
            } else {
                budget.field(value, 1);
            }
        }
        budget.check(&self.options.limits)?;
        check(
            encoded_size(&Directory {
                pages: &[],
                fields: merged,
            })?,
            self.options.limits.max_frame_bytes,
            "writer directory exceeds metadata budget",
        )?;
        self.check_staging(fields.memory())?;
        reserve_record(&mut self.directory_fields)?;
        Ok(DirectoryChange { fields, budget })
    }

    pub(super) fn save_directory_fields(&mut self, change: DirectoryChange) {
        let DirectoryChange { fields, budget } = change;
        if !fields.is_empty() {
            self.directory_budget = budget;
            self.directory_bytes += fields.memory();
            self.directory_fields.push(fields);
        }
    }

    pub(crate) async fn finish(&mut self, output: &mut impl WriteSink) -> Result<()> {
        if self.state == State::Finished {
            return Ok(());
        }
        let batch = self.prepare_entries()?;
        let pages = self.plan_pages()?;
        // The final frame cannot be selected by another member. Its
        // coordinates are already in the manifest, so skip the payload index.
        if let Some((bytes, terminator)) = &batch {
            let size = self.batch.len() + if *terminator { TAR_END.len() } else { 0 };
            self.advance_frame(bytes.len(), size)?;
            self.batch = Vec::new();
        }
        self.names = BTreeMap::new();
        self.payloads = Vec::new();
        self.state = State::Finalizing;
        let terminator_written = if let Some((bytes, terminator)) = batch {
            output.write_all(&bytes).await?;
            terminator
        } else {
            false
        };
        if !terminator_written {
            for chunk in TAR_END.chunks(self.frame_size()) {
                output.write_all(&self.frame(chunk)?).await?;
            }
        }
        self.write_manifest(output, pages).await?;
        output.flush().await?;
        self.state = State::Finished;
        Ok(())
    }

    fn prepare_entries(&mut self) -> Result<Option<(Vec<u8>, bool)>> {
        self.ready()?;
        for record in &self.entries {
            let path = &record.entry.path;
            if let Some((parent, _)) = path.rsplit_once('/')
                && !self.names.contains_key(parent)
            {
                return Err(invalid(format!(
                    "missing directory {parent:?} required by {path:?}"
                )));
            }
        }
        // A failed page plan is retryable. Keep lookups and the pending
        // batch valid even after reordering the entries.
        self.batch_start = 0;
        self.entries
            .sort_unstable_by(|a, b| a.entry.path.cmp(&b.entry.path));
        for (i, index) in self.names.values_mut().enumerate() {
            *index = i;
        }
        if self.batch.is_empty() {
            return Ok(None);
        }
        let terminator = self.batch_fits(TAR_END.len())
            && self
                .check_staging(self.batch_growth(self.batch.len() + TAR_END.len()))
                .is_ok();
        Ok(Some((self.encode_batch(terminator)?, terminator)))
    }

    fn plan_pages(&mut self) -> Result<Vec<PageDescriptor>> {
        let mut pages = Vec::new();
        let mut plan_bytes = 0;
        let mut start = 0;
        let mut directory = self.directory_budget;
        let limits = &self.options.limits;
        directory.check(limits)?;
        while start < self.entries.len() {
            let page = self.entries[start].page.as_ref();
            let mut budget = Budget::page(page.map(AsRef::as_ref));
            let fields = page.map(|page| &page.fields);
            // The empty page includes a one-byte array header. Its width grows
            // with the number of entries.
            let header_size = encoded_size(&Page {
                entries: std::iter::empty::<&Entry>(),
                fields,
            })? - 1;
            let mut entries_size = 0;
            let mut end = start;
            for record in &self.entries[start..] {
                if page != record.page.as_ref() {
                    break;
                }
                let extents = &record.entry.extents;
                let mut next = budget;
                next.record(&record.entry, extents.len() as u64, offsets(extents));
                let exceeds_items = next.items > limits.max_items;
                if end != start && exceeds_items {
                    break;
                }
                next.check(limits)?;
                let next_entries_size = add(entries_size, encoded_size(&Record(&record.entry))?)?;
                let array_header = cbor_argument_size((end - start + 1) as u64);
                let next_size = add(add(header_size, array_header)?, next_entries_size)?;
                if end > start && next_size > self.options.page_size as u64 {
                    break;
                }
                check(
                    next_size,
                    self.options.limits.max_frame_bytes,
                    "writer entry cannot fit in a decoded metadata page",
                )?;
                entries_size = next_entries_size;
                budget = next;
                end += 1;
            }
            let page_count = add(pages.len() as u64, 1)?;
            check(
                page_count,
                self.options.limits.max_pages,
                "writer page budget exceeded",
            )?;
            let path = &self.entries[end - 1].entry.path;
            directory.descriptor(page.map(AsRef::as_ref));
            directory.check(limits)?;
            plan_bytes = add(plan_bytes, PAGE_DESCRIPTOR_BYTES + path.len() as u64)?;
            self.check_staging(plan_bytes)?;
            reserve_record(&mut pages)?;
            pages.push(PageDescriptor {
                end,
                last_path: path.clone(),
                offset: 0,
                encoded: 0,
                decoded: header_size + cbor_argument_size((end - start) as u64) + entries_size,
                attributes: page
                    .map_or_else(ExtensionFields::default, |page| page.attributes.clone()),
            });
            start = end;
        }
        self.check_wrappers(&mut pages)?;
        Ok(pages)
    }

    fn check_wrappers(&mut self, pages: &mut [PageDescriptor]) -> Result<()> {
        let limit = self.options.limits.max_frame_bytes;
        let fits = |decoded: u64| {
            usize::try_from(decoded).is_ok_and(|size| {
                let bound = zstd_safe::compress_bound(size) as u64;
                u32::try_from(bound).is_ok() && bound + WRAPPER_HEADER_SIZE as u64 <= limit
            })
        };
        let lower = encoded_size(&Directory {
            pages,
            fields: self.directory_map(),
        })?;
        check(lower, limit, "writer directory exceeds metadata budget")?;
        // Each page's offset and encoded size can each add up to eight
        // bytes to their minimum CBOR width. Only trial-compress when the
        // bound is inconclusive. This keeps normal finalization single-pass.
        let upper = add(lower, 16 * pages.len() as u64)?;
        let trial = upper > limit || !fits(upper);
        let mut start = 0;
        let mut position = 0;
        for page in &mut *pages {
            if trial || !fits(page.decoded) {
                let bytes = self.page_frame(start..page.end, page.decoded)?;
                page.offset = position;
                page.encoded = bytes.len() as u64;
                position = add(position, page.encoded)?;
            }
            start = page.end;
        }
        if trial {
            self.directory_frame(pages)?;
        }
        Ok(())
    }

    fn encode(value: &impl Encode<()>, decoded: u64, limits: &crate::Limits) -> Result<Vec<u8>> {
        check(
            decoded,
            limits.max_frame_bytes,
            "writer decoded frame budget exceeded",
        )?;
        let size = address(decoded)?;
        let mut raw = allocate(size, "metadata allocation failed")?;
        CborEncoder::new(&mut raw).encode(value).map_err(|source| {
            Error::with_source(
                ErrorKind::ResourceLimit,
                "writer metadata allocation or byte budget exceeded",
                source,
            )
        })?;
        debug_assert_eq!(size, raw.len());
        cbor::validate(&raw, limits)?;
        Ok(raw)
    }

    fn wrapper(&mut self, raw: &[u8]) -> Result<Vec<u8>> {
        let mut bytes = self.compress(raw, WRAPPER_HEADER_SIZE)?;
        let size = u32::try_from(bytes.len() - WRAPPER_HEADER_SIZE)
            .map_err(|_| limit("metadata wrapper exceeds uint32"))?;
        bytes[..4].copy_from_slice(&WRAPPER_MAGIC.to_le_bytes());
        bytes[4..WRAPPER_HEADER_SIZE].copy_from_slice(&size.to_le_bytes());
        Ok(bytes)
    }

    fn page_frame(&mut self, records: Range<usize>, decoded: u64) -> Result<Vec<u8>> {
        let entries = &self.entries[records];
        let page = Page {
            entries: entries.iter().map(|record| &record.entry),
            fields: entries[0].page.as_ref().map(|page| &page.fields),
        };
        let raw = Self::encode(&page, decoded, &self.options.limits)?;
        self.wrapper(&raw)
    }

    fn directory_map(&self) -> BTreeMap<&str, &cbor::Value> {
        self.directory_fields
            .iter()
            .flat_map(ExtensionFields::values)
            .map(|(key, value)| (key.as_str(), value))
            .collect()
    }

    fn directory_frame(&mut self, pages: &[PageDescriptor]) -> Result<(Vec<u8>, u64)> {
        let directory = Directory {
            pages,
            fields: self.directory_map(),
        };
        let decoded = encoded_size(&directory)?;
        let raw = Self::encode(&directory, decoded, &self.options.limits)?;
        Ok((self.wrapper(&raw)?, decoded))
    }

    async fn write_manifest(
        &mut self,
        output: &mut impl WriteSink,
        mut pages: Vec<PageDescriptor>,
    ) -> Result<()> {
        let metadata_start = self.position;
        let mut decoded_metadata = 0;
        let mut start = 0;
        for page in &mut pages {
            let bytes = self.page_frame(start..page.end, page.decoded)?;
            page.offset = self.position - metadata_start;
            page.encoded = bytes.len() as u64;
            self.position = add(self.position, page.encoded)?;
            decoded_metadata = add(decoded_metadata, page.decoded)?;
            output.write_all(&bytes).await?;
            start = page.end;
        }
        self.entries = Vec::new();
        self.entry_bytes = 0;
        let (bytes, decoded_directory) = self.directory_frame(&pages)?;
        drop(pages);
        self.directory_fields = Vec::new();
        self.directory_bytes = 0;
        let directory_start = self.position;
        self.position = add(self.position, bytes.len() as u64)?;
        let footer = Footer {
            metadata: metadata_start..self.position,
            directory: directory_start..self.position,
            decoded_metadata: add(decoded_metadata, decoded_directory)?,
            decoded_directory,
        };
        self.position = add(self.position, FOOTER_SIZE)?;
        output.write_all(&bytes).await?;
        drop(bytes);
        output.write_all(&footer.encode()).await?;
        Ok(())
    }
}

struct Record<'a>(&'a Entry);
impl Encode<()> for Record<'_> {
    fn encode<W: CborWrite>(
        &self,
        encoder: &mut CborEncoder<W>,
        (): &mut (),
    ) -> std::result::Result<(), EncodeError<W::Error>> {
        let entry = self.0;
        let target = entry.kind.symlink_target();
        let attributes = &entry.optional_attributes;
        let has_attributes = target.is_some() || !attributes.is_empty();
        encoder
            .array(if has_attributes { 8 } else { 7 })?
            .str(&entry.path)?
            .u8(entry.kind.wire_code())?
            .u16(entry.mode)?
            .u64(entry.uid)?
            .u64(entry.gid)?
            .i64(entry.mtime_ns)?
            .array(entry.extents.len() as u64)?;
        // Reuse the same formatting buffer across all local selections.
        let mut urn = String::new();
        for extent in &entry.extents {
            encoder.array(if extent.offset == 0 { 2 } else { 3 })?;
            match &extent.source {
                ExtentSource::External { locator } => encoder.str(locator)?,
                ExtentSource::Zero => encoder.str(SPARSE_SOURCE)?,
                ExtentSource::Local {
                    frame_offset,
                    frame_size,
                } => {
                    urn.clear();
                    write_local_urn(&mut urn, *frame_offset, *frame_size)
                        .expect("writing into a String cannot fail");
                    encoder.str(&urn)?
                }
            };
            encoder.u64(extent.length)?;
            if extent.offset != 0 {
                encoder.u64(extent.offset)?;
            }
        }
        if has_attributes {
            encoder.map(attributes.values().len() as u64 + u64::from(target.is_some()))?;
            if let Some(target) = target {
                encoder.str("linkname")?.str(target)?;
            }
            attributes.encode_fields(encoder)?;
        }
        Ok(())
    }
}

struct Page<'a, I> {
    entries: I,
    fields: Option<&'a ExtensionFields>,
}

impl<'a, I: Clone + ExactSizeIterator<Item = &'a Entry>> Encode<()> for Page<'_, I> {
    fn encode<W: CborWrite>(
        &self,
        encoder: &mut CborEncoder<W>,
        (): &mut (),
    ) -> std::result::Result<(), EncodeError<W::Error>> {
        encoder
            .map(1 + self.fields.map_or(0, |fields| fields.values().len() as u64))?
            .str("entries")?
            .array(self.entries.len() as u64)?;
        for entry in self.entries.clone() {
            encoder.encode(Record(entry))?;
        }
        if let Some(fields) = self.fields {
            fields.encode_fields(encoder)?;
        }
        Ok(())
    }
}

// One directory `pages` record, encoded as a positional CBOR array.
struct PageDescriptor {
    end: usize, // exclusive index in the sorted entry table, not encoded
    last_path: String,
    offset: u64,
    encoded: u64,
    decoded: u64,
    attributes: ExtensionFields,
}

struct Directory<'a> {
    pages: &'a [PageDescriptor],
    fields: BTreeMap<&'a str, &'a cbor::Value>,
}

impl Encode<()> for Directory<'_> {
    fn encode<W: CborWrite>(
        &self,
        encoder: &mut CborEncoder<W>,
        (): &mut (),
    ) -> std::result::Result<(), EncodeError<W::Error>> {
        encoder
            .map(2 + self.fields.len() as u64)?
            .str("pages")?
            .array(self.pages.len() as u64)?;
        for page in self.pages {
            let has_attributes = !page.attributes.is_empty();
            encoder
                .array(if has_attributes { 5 } else { 4 })?
                .str(&page.last_path)?
                .u64(page.offset)?
                .u64(page.encoded)?
                .u64(page.decoded)?;
            if has_attributes {
                encoder.map(page.attributes.values().len() as u64)?;
                page.attributes.encode_fields(encoder)?;
            }
        }
        encoder.str("version")?.u8(1)?;
        for (key, value) in &self.fields {
            encoder.str(key)?.encode(*value)?;
        }
        Ok(())
    }
}

// Deterministic CBOR uses the same argument width for integers and array lengths.
pub(super) const fn cbor_argument_size(value: u64) -> u64 {
    match value {
        0..=23 => 1,
        24..=0xff => 2,
        0x100..=0xffff => 3,
        0x1_0000..=0xffff_ffff => 5,
        _ => 9,
    }
}

fn encoded_size(value: &impl Encode<()>) -> Result<u64> {
    let mut count = Counter(0);
    CborEncoder::new(minicbor::encode::write::Writer::new(&mut count))
        .encode(value)
        .map_err(|source| {
            Error::with_source(ErrorKind::ResourceLimit, "metadata size overflow", source)
        })?;
    Ok(count.0)
}
