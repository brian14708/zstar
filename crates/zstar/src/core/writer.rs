mod budget;
mod header;
mod manifest;
mod operation;

use budget::Budget;
use manifest::{cbor_argument_size, single_page_size};

#[cfg(feature = "async")]
pub(crate) use operation::AppendInput;
pub(crate) use operation::{Append, WriteSink};

use std::{
    collections::BTreeMap,
    fmt,
    io::{self, Cursor, Write as _},
    ops::Range,
    sync::Arc,
};

use super::entry_memory;
use crate::{
    Entry, EntryKind, Error, ErrorKind, ExtensionFields, Extent, ExtentSource, Result, WriteEntry,
    WriterOptions,
    error::{add, invalid, limit, not_directory},
    limits::{address, allocate, check},
    metadata::{
        CopyExtensions, LOCAL_PREFIX, PageExtensions, SPARSE_SOURCE, check_locator,
        is_valid_link_target, is_valid_path,
    },
    writer::tar_padding,
};

const TAR_END: &[u8] = &[0; 1024];
const RECORD_EXTRA_BYTES: u64 = (2 * size_of::<WriteRecord>()).saturating_sub(256) as u64;
// A B-tree key and its slot, plus the path bytes charged separately.
const NAME_INDEX_BYTES: u64 = 64;
const PAYLOAD_INDEX_BYTES: u64 = 2 * size_of::<PayloadFrame>() as u64;

// Entry and descriptor accounting covers twice their Vec slot size. Grow
// geometrically from one slot, without the larger minimum of Vec::try_reserve.
fn reserve_record<T>(records: &mut Vec<T>) -> Result<()> {
    if records.len() == records.capacity() {
        records
            .try_reserve_exact(records.len().max(1))
            .map_err(|source| {
                Error::with_source(
                    ErrorKind::ResourceLimit,
                    "writer record allocation failed",
                    source,
                )
            })?;
    }
    Ok(())
}

/// Archive state shared across append and finish operations.
pub(crate) struct Encoder {
    options: WriterOptions,
    entries: Vec<WriteRecord>,
    names: BTreeMap<Box<str>, usize>,
    payloads: Vec<PayloadFrame>,
    logical_bytes: u64,
    directory_fields: Vec<ExtensionFields>,
    directory_budget: Budget,
    directory_bytes: u64,
    entry_bytes: u64,
    position: u64,
    decoded_data: u64,
    batch: Vec<u8>,
    batch_start: usize,
    state: State,
    codec: zstd_safe::CCtx<'static>,
    codec_window_log: u32,
}

struct WriteRecord {
    entry: Entry,
    page: Option<Arc<PageExtensions>>,
    pending: bool,
}

struct PayloadFrame {
    offset: u64,
    encoded: u64,
    decoded: u64,
}

struct Projection {
    count: u64,
    retained: u64,
    batch: usize,
    capacity: usize,
    directory: Budget,
}

// A copy can contribute archive-level fields. Keep their cost provisional
// until the entire operation, including any locators, passes preflight.
struct DirectoryChange {
    fields: ExtensionFields,
    budget: Budget,
}

struct PlannedPointer {
    entry: Entry,
    page: Option<Arc<PageExtensions>>,
    directory: DirectoryChange,
}

struct PlannedMember {
    entry: Entry,
    count: u64,
    header: Vec<u8>,
    packed_size: Option<usize>,
}

#[derive(PartialEq)]
enum State {
    Ready,
    Appending,
    Finalizing,
    Finished,
}

struct SparseLayout {
    runs: Vec<Range<u64>>,
    logical_size: u64,
    data_size: u64,
    map_size: u64,
}

enum SparseSegment {
    Hole(u64),
    Data(Range<u64>),
}

impl SparseLayout {
    const fn is_dense(&self) -> bool {
        self.data_size == self.logical_size
    }

    fn is_compatible(&self) -> bool {
        i64::try_from(self.logical_size).is_ok()
            && self
                .data_size
                .checked_add(self.map_size)
                .is_some_and(|size| i64::try_from(size).is_ok())
            && self
                .runs
                .iter()
                .rev()
                .skip(1)
                .all(|run| (run.end - run.start).is_multiple_of(512))
    }

    /// Preflight and streaming visit the same holes and data runs.
    fn segments(&self) -> impl Iterator<Item = SparseSegment> + '_ {
        let mut runs = self.runs.iter().peekable();
        let mut offset = 0;
        std::iter::from_fn(move || {
            let start = runs.peek().map_or(self.logical_size, |run| run.start);
            if offset < start {
                let gap = start - offset;
                offset = start;
                return Some(SparseSegment::Hole(gap));
            }
            let run = runs.next()?;
            offset = run.end;
            Some(SparseSegment::Data(run.clone()))
        })
    }

    const fn physical_size(&self) -> u64 {
        self.data_size + self.map_size
    }

    fn map(&self) -> Result<Vec<u8>> {
        let size = address(self.map_size)?;
        let mut map = allocate(size, "sparse map allocation failed")?;
        writeln!(map, "{}", self.runs.len() + 1)?;
        for run in &self.runs {
            writeln!(map, "{}\n{}", run.start, run.end - run.start)?;
        }
        writeln!(map, "{}\n0", self.logical_size)?;
        map.resize(size, 0);
        Ok(map)
    }
}

impl Encoder {
    #[cfg(feature = "bindings")]
    pub(crate) const fn checkpoint(&self) -> Option<usize> {
        match self.state {
            State::Ready | State::Finished => Some(self.entries.len()),
            State::Appending | State::Finalizing => None,
        }
    }

    pub(crate) const fn frame_size(&self) -> usize {
        self.options.frame_size
    }

    pub(crate) fn new(options: WriterOptions) -> Result<Self> {
        if options.frame_size == 0 || options.page_size == 0 {
            return Err(invalid("frame and page sizes must be positive"));
        }
        if !(-5..=9).contains(&options.compression_level) {
            return Err(invalid("compression level must be in -5..=9"));
        }
        check(
            options.frame_size as u64,
            options.limits.max_frame_bytes,
            "writer frame budget exceeded",
        )?;
        check(
            options.page_size as u64,
            options.limits.max_frame_bytes,
            "writer page budget exceeded",
        )?;
        let mut codec = zstd_safe::CCtx::try_create()
            .ok_or_else(|| limit("compression context allocation failed"))?;
        for parameter in [
            zstd_safe::CParameter::CompressionLevel(options.compression_level),
            zstd_safe::CParameter::ChecksumFlag(true),
        ] {
            codec
                .set_parameter(parameter)
                .map_err(|code| invalid(zstd_safe::get_error_name(code)))?;
        }
        Ok(Self {
            options,
            entries: Vec::new(),
            names: BTreeMap::new(),
            payloads: Vec::new(),
            logical_bytes: 0,
            directory_fields: Vec::new(),
            directory_budget: Budget::directory(),
            directory_bytes: 0,
            entry_bytes: 0,
            position: 0,
            decoded_data: 0,
            batch: Vec::new(),
            batch_start: 0,
            state: State::Ready,
            codec,
            codec_window_log: 0,
        })
    }

    fn check_staging(&self, extra: u64) -> Result<()> {
        let retained = add(
            add(self.entry_bytes, self.directory_bytes)?,
            self.batch.capacity() as u64,
        )?;
        check(
            add(retained, extra)?,
            self.options.max_staging_bytes,
            "writer staging byte limit exceeded",
        )
    }

    fn batch_limit(&self) -> usize {
        self.frame_size().min(128 << 10)
    }

    fn batch_fits(&self, additional: usize) -> bool {
        additional <= self.batch_limit() - self.batch.len()
    }

    const fn batch_growth(&self, required: usize) -> u64 {
        required.saturating_sub(self.batch.capacity()) as u64
    }

    fn reserve_batch(&mut self, additional: usize) -> Result<()> {
        self.check_staging(self.batch_growth(self.batch.len() + additional))?;
        self.batch.try_reserve_exact(additional).map_err(|source| {
            Error::with_source(
                ErrorKind::ResourceLimit,
                "writer batch allocation failed",
                source,
            )
        })?;
        self.check_staging(0)
    }

    fn start_packed_member(&mut self, header: &[u8], total: usize) -> Result<usize> {
        self.reserve_batch(total)?;
        let start = self.batch.len();
        if start == 0 {
            self.batch_start = self.entries.len() - 1;
        }
        self.batch.extend_from_slice(header);
        self.batch.resize(start + total, 0);
        Ok(start + header.len())
    }

    fn record_packed_payload(&mut self, offset: usize, length: usize) {
        let record = self.entries.last_mut().expect("active member");
        record
            .entry
            .extents
            .push(Extent::local(0, 0, offset as u64, length as u64));
        record.pending = true;
    }

    // Make exact frame coordinates available for page planning. Keep the batch
    // pending until preflight succeeds so a failed finish can be retried.
    fn encode_batch(&mut self, terminator: bool) -> Result<Vec<u8>> {
        let original_len = self.batch.len();
        let original_capacity = self.batch.capacity();
        if terminator {
            self.reserve_batch(TAR_END.len())?;
            self.batch.extend_from_slice(TAR_END);
        }
        let mut raw = std::mem::take(&mut self.batch);
        let bytes = self.compress(&raw, 0);
        raw.truncate(original_len);
        if terminator && self.options.max_staging_bytes != u64::MAX {
            // The temporary end marker and the page plan need not share the budget.
            raw.shrink_to(original_capacity);
        }
        self.batch = raw;
        let bytes = bytes?;
        for record in &mut self.entries[self.batch_start..] {
            if record.pending {
                let extent = &mut record.entry.extents[0];
                extent.source = ExtentSource::Local {
                    frame_offset: self.position,
                    frame_size: bytes.len() as u64,
                };
            }
        }
        Ok(bytes)
    }

    fn flush_batch(&mut self) -> Result<Vec<u8>> {
        let bytes = self.encode_batch(false)?;
        let mut has_payload = false;
        for record in &mut self.entries[self.batch_start..] {
            has_payload |= record.pending;
            record.pending = false;
        }
        if has_payload {
            self.index_payload(self.position, bytes.len(), self.batch.len())?;
        }
        self.advance_frame(bytes.len(), self.batch.len())?;
        self.batch = Vec::new();
        Ok(bytes)
    }

    fn frame_capacity(&self, size: usize, prefix: usize) -> Result<usize> {
        check(
            size as u64,
            self.options.limits.max_frame_bytes,
            "writer decoded frame budget exceeded",
        )?;
        let maximum = address(self.options.limits.max_frame_bytes)?;
        let compressed_limit = maximum
            .checked_sub(prefix)
            .ok_or_else(|| limit("encoded metadata wrapper budget exceeded"))?;
        Ok(zstd_safe::compress_bound(size).min(compressed_limit) + prefix)
    }

    fn ready(&self) -> Result<()> {
        if self.state != State::Ready {
            return Err(invalid("writer has an incomplete or failed operation"));
        }
        Ok(())
    }

    fn sparse_layout(
        &self,
        size: u64,
        ranges: impl IntoIterator<Item = Range<u64>>,
    ) -> Result<SparseLayout> {
        let mut runs: Vec<Range<u64>> = Vec::new();
        let mut data_size = 0;
        for range in ranges {
            if range.is_empty() || range.end > size {
                return Err(invalid("sparse data range is empty or outside the file"));
            }
            data_size = add(data_size, range.end - range.start)?;
            if let Some(previous) = runs.last_mut() {
                if range.start < previous.end {
                    return Err(invalid("sparse data ranges are unordered or overlap"));
                }
                if range.start == previous.end {
                    previous.end = range.end;
                    continue;
                }
            }
            let count = runs.len() as u64 + 1;
            check(
                count,
                self.options.limits.max_extents,
                "writer extent budget exceeded",
            )?;
            self.check_staging(count.saturating_mul(2 * size_of::<Range<u64>>() as u64))?;
            reserve_record(&mut runs)?;
            runs.push(range);
        }
        let map_size = runs.iter().try_fold(
            decimal_line_size(runs.len() as u64 + 1) + decimal_line_size(size) + 2,
            |bytes, run| {
                add(
                    bytes,
                    decimal_line_size(run.start) + decimal_line_size(run.end - run.start),
                )
            },
        )?;
        Ok(SparseLayout {
            runs,
            logical_size: size,
            data_size,
            map_size: add(map_size, tar_padding(map_size).len() as u64)?,
        })
    }

    fn packed_size(&self, header_size: usize, payload_size: u64) -> Option<usize> {
        let payload = usize::try_from(payload_size).ok()?;
        let total = header_size
            .checked_add(payload)?
            .checked_add(tar_padding(payload_size).len())?;
        (total <= self.batch_limit()).then_some(total)
    }

    fn check_member_path(&self, path: &str) -> Result<()> {
        self.ready()?;
        if !is_valid_path(path) {
            return Err(invalid("invalid member path"));
        }
        Ok(())
    }

    // Check the namespace before allocating a sparse map or resolving locators.
    fn check_entry(&self, input: &WriteEntry) -> Result<()> {
        let path = &input.path;
        self.check_member_path(path)?;
        if self.names.contains_key(path.as_str()) {
            return Err(Error::with_source(
                ErrorKind::InvalidRequest,
                format!("duplicate member path {path:?}"),
                io::Error::new(io::ErrorKind::AlreadyExists, path.clone()),
            ));
        }
        for (end, _) in path.rmatch_indices('/') {
            let parent = &path[..end];
            if let Some(&index) = self.names.get(parent) {
                if !self.entries[index].entry.kind.is_dir() {
                    return Err(invalid_parent(parent, path));
                }
                // Previously accepted entries already rule out a file
                // anywhere above this directory.
                break;
            }
        }
        if !input.kind.is_dir()
            && self
                .names
                .last_key_value()
                .is_some_and(|(last, _)| &**last > path.as_str())
        {
            let first = format!("{path}/");
            if let Some((child, _)) = self
                .names
                .range::<str, _>((
                    std::ops::Bound::Included(first.as_str()),
                    std::ops::Bound::Unbounded,
                ))
                .next()
                && child.starts_with(&first)
            {
                return Err(invalid_parent(path, child));
            }
        }
        self.logical_bytes
            .checked_add(input.size)
            .ok_or_else(|| invalid("logical byte count overflow"))?;
        Ok(())
    }

    const fn projection(&self) -> Projection {
        Projection {
            count: self.entries.len() as u64,
            retained: self.entry_bytes + self.directory_bytes,
            batch: self.batch.len(),
            capacity: self.batch.capacity(),
            directory: self.directory_budget,
        }
    }

    // Project the whole group before emitting even the first parent. This
    // accounts for frame boundaries, including a batch rollover mid-group.
    pub(crate) fn missing_parents(&self, input: &WriteEntry) -> Result<Vec<usize>> {
        self.check_entry(input)?;
        let missing: Vec<_> = input
            .path
            .match_indices('/')
            .map(|(end, _)| end)
            .filter(|&end| !self.names.contains_key(&input.path[..end]))
            .collect();
        if !missing.is_empty() {
            let mut projected = self.projection();
            for &end in &missing {
                let parent = WriteEntry::directory(&input.path[..end]);
                self.plan_member(parent, None, None, &mut projected)?;
            }
            self.plan_member(input.clone(), None, None, &mut projected)?;
        }
        Ok(missing)
    }

    fn check_record(
        &self,
        entry: &Entry,
        page: Option<&PageExtensions>,
        count: u64,
        offsets: u64,
        mut directory: Budget,
    ) -> Result<()> {
        let limits = &self.options.limits;
        check(1, limits.max_pages, "writer page budget exceeded")?;
        let mut budget = Budget::page(page);
        budget.record(entry, count, offsets);
        budget.check(limits)?;
        directory.descriptor(page);
        directory.check(limits)
    }

    fn plan_member(
        &self,
        input: WriteEntry,
        page: Option<&PageExtensions>,
        layout: Option<&SparseLayout>,
        projected: &mut Projection,
    ) -> Result<PlannedMember> {
        if input.mode > 0o7777 || (!input.kind.is_file() && input.size != 0) {
            return Err(invalid("invalid member mode or size"));
        }
        if let EntryKind::Symlink { target } = &input.kind
            && !is_valid_link_target(target)
        {
            return Err(invalid("invalid symlink target"));
        }
        check(
            add(projected.count, 1)?,
            self.options.limits.max_entries,
            "writer entry budget exceeded",
        )?;
        let (count, mut extent_size) = self.extent_storage(input.size, layout)?;
        check(
            count,
            self.options.limits.max_extents,
            "writer extent budget exceeded",
        )?;
        let entry = input.into_metadata();
        let header = header::encode(
            &entry,
            layout.map_or(entry.size, SparseLayout::physical_size),
            layout.map(|_| self.entries.len()),
        )?;
        let packed_size = if layout.is_none() {
            self.packed_size(header.len(), entry.size)
        } else {
            None
        };
        let batch_start = packed_size
            .filter(|&size| size <= self.batch_limit() - projected.batch)
            .map_or(0, |_| projected.batch);
        let offset = packed_size.is_some() && count != 0;
        self.check_record(&entry, page, count, u64::from(offset), projected.directory)?;
        if offset {
            extent_size = add(
                extent_size,
                cbor_argument_size((header.len() + batch_start) as u64),
            )?;
        }
        let empty_page_size = single_page_size(&entry, page)?;
        let overhead = add(empty_page_size - 1, cbor_argument_size(count))?;
        check(
            add(overhead, extent_size)?,
            self.options.limits.max_frame_bytes,
            "writer entry cannot fit in a decoded metadata page",
        )?;
        let retained = add(
            record_memory(&entry)?,
            count
                .checked_mul(size_of::<Extent>() as u64 + PAYLOAD_INDEX_BYTES)
                .ok_or_else(|| limit("writer extent allocation overflow"))?,
        )?;
        // Header/PAX generation is bounded by the path and target limits above.
        let retained = add(retained, self.page_memory(page))?;
        let temporary = layout.map_or(Ok(0), |layout| {
            add(
                layout.map_size,
                layout.runs.capacity() as u64 * size_of::<Range<u64>>() as u64,
            )
        })?;
        projected.count += 1;
        projected.retained = add(projected.retained, retained)?;
        projected.batch = batch_start + packed_size.unwrap_or(0);
        let peak = projected.capacity.max(projected.batch);
        check(
            add(add(projected.retained, temporary)?, peak as u64)?,
            self.options.max_staging_bytes,
            "writer staging byte limit exceeded",
        )?;
        projected.capacity = if batch_start == 0 {
            projected.batch
        } else {
            peak
        };
        Ok(PlannedMember {
            entry,
            count,
            header,
            packed_size,
        })
    }

    fn begin_member(
        &mut self,
        input: WriteEntry,
        extensions: CopyExtensions,
        layout: Option<&SparseLayout>,
    ) -> Result<(Vec<u8>, Vec<u8>, Option<usize>)> {
        let directory = self.stage_directory_fields(extensions.directory)?;
        let mut projected = self.projection();
        projected.directory = directory.budget;
        let before = add(projected.retained, directory.fields.memory())?;
        projected.retained = before;
        let PlannedMember {
            mut entry,
            count,
            header,
            packed_size,
        } = self.plan_member(input, extensions.page.as_deref(), layout, &mut projected)?;
        entry.extents = allocate(address(count)?, "writer extent allocation failed")?;
        let map = layout
            .map(SparseLayout::map)
            .transpose()?
            .unwrap_or_default();
        self.save_record(
            entry,
            extensions.page,
            projected.retained - before,
            directory,
        )?;
        Ok((header, map, packed_size))
    }

    fn save_record(
        &mut self,
        entry: Entry,
        mut page: Option<Arc<PageExtensions>>,
        retained: u64,
        directory: DirectoryChange,
    ) -> Result<()> {
        reserve_record(&mut self.entries)?;
        if let Some(previous) = self.entries.last()
            && previous.page == page
        {
            page.clone_from(&previous.page);
        }
        self.entry_bytes = add(self.entry_bytes, retained)?;
        self.logical_bytes += entry.size;
        self.names
            .insert(entry.path.as_str().into(), self.entries.len());
        self.entries.push(WriteRecord {
            entry,
            page,
            pending: false,
        });
        self.save_directory_fields(directory);
        self.state = State::Appending;
        Ok(())
    }

    fn plan_pointer(
        &mut self,
        input: WriteEntry,
        extents: &[Extent],
        extensions: CopyExtensions,
    ) -> Result<PlannedPointer> {
        if !input.kind.is_file() || input.mode > 0o7777 || extents.is_empty() {
            return Err(invalid("invalid external entry metadata"));
        }
        check(
            add(self.entries.len() as u64, 1)?,
            self.options.limits.max_entries,
            "writer entry budget exceeded",
        )?;
        check(
            extents.len() as u64,
            self.options.limits.max_extents,
            "writer extent budget exceeded",
        )?;
        let directory = self.stage_directory_fields(extensions.directory)?;
        let entry = input.into_metadata();
        self.check_record(
            &entry,
            extensions.page.as_deref(),
            extents.len() as u64,
            offsets(extents),
            directory.budget,
        )?;
        Ok(PlannedPointer {
            entry,
            page: extensions.page,
            directory,
        })
    }

    fn check_pointer_page(&self, decoded: u64) -> Result<()> {
        check(
            decoded,
            self.options.limits.max_frame_bytes,
            "external entry cannot fit in a decoded metadata page",
        )
    }

    fn check_pointer_size(&self, plan: &PlannedPointer, pending: u64) -> Result<(u64, u64)> {
        // Empty placeholders and one-byte locators have the same CBOR header.
        let page = single_page_size(&plan.entry, plan.page.as_deref())?;
        let decoded = add(page, pending)?;
        self.check_pointer_page(decoded)?;
        let retained = add(
            add(record_memory(&plan.entry)?, pending)?,
            self.page_memory(plan.page.as_deref()),
        )?;
        self.check_staging(add(retained, plan.directory.fields.memory())?)?;
        Ok((retained, decoded))
    }

    fn begin_external(&mut self, plan: PlannedPointer) -> Result<(Vec<u8>, Vec<u8>)> {
        let (retained, _) = self.check_pointer_size(&plan, 0)?;
        let PlannedPointer {
            entry,
            page,
            directory,
        } = plan;
        let pointer = encode_pointer(&entry, |size| {
            self.check_staging(add(add(retained, directory.fields.memory())?, size)?)
        })?;
        let header = header::encode(&entry, pointer.len() as u64, None)?;
        self.save_record(entry, page, retained, directory)?;
        Ok((header, pointer))
    }

    fn index_payload(&mut self, offset: u64, encoded: usize, decoded: usize) -> Result<()> {
        reserve_record(&mut self.payloads)?;
        self.payloads.push(PayloadFrame {
            offset,
            encoded: encoded as u64,
            decoded: decoded as u64,
        });
        Ok(())
    }

    fn check_pointer_extent(&self, extent: &Extent) -> Result<()> {
        if extent.length == 0 {
            return Err(invalid("extent length must be positive"));
        }
        let end = extent
            .offset
            .checked_add(extent.length)
            .ok_or_else(|| invalid("extent selection overflows uint64"))?;
        match &extent.source {
            ExtentSource::External { locator } => check_locator(locator),
            ExtentSource::Local {
                frame_offset,
                frame_size,
            } => {
                let known = self
                    .payloads
                    .binary_search_by_key(frame_offset, |frame| frame.offset)
                    .is_ok_and(|index| {
                        let frame = &self.payloads[index];
                        frame.encoded == *frame_size && end <= frame.decoded
                    });
                if !known {
                    return Err(invalid(
                        "local extent must select a previously written payload frame",
                    ));
                }
                Ok(())
            }
            ExtentSource::Zero if extent.offset != 0 => {
                Err(invalid("sparse extents cannot specify an offset"))
            }
            ExtentSource::Zero => Ok(()),
        }
    }

    fn page_memory(&self, page: Option<&PageExtensions>) -> u64 {
        page.filter(|page| {
            !self
                .entries
                .last()
                .and_then(|record| record.page.as_deref())
                .is_some_and(|previous| previous == *page)
        })
        .map_or(0, PageExtensions::memory)
    }

    fn extent_storage(&self, size: u64, layout: Option<&SparseLayout>) -> Result<(u64, u64)> {
        let frame_size = self.options.frame_size as u64;
        // Minimum local source has one digit in each frame coordinate.
        let source_size = LOCAL_PREFIX.len() as u64 + 3;
        let extent_overhead = 1 + cbor_argument_size(source_size) + source_size;
        let data_storage = |length: u64| -> Result<(u64, u64)> {
            let full_extent_bytes = (length / frame_size)
                .checked_mul(extent_overhead + cbor_argument_size(frame_size))
                .ok_or_else(|| limit("writer entry page size overflow"))?;
            let tail_size = length % frame_size;
            let tail_extent_bytes = if tail_size == 0 {
                0
            } else {
                extent_overhead + cbor_argument_size(tail_size)
            };
            Ok((
                length.div_ceil(frame_size),
                add(full_extent_bytes, tail_extent_bytes)?,
            ))
        };
        let Some(layout) = layout else {
            return data_storage(size);
        };
        layout
            .segments()
            .try_fold((0, 0), |(count, bytes), segment| {
                let (added, extent_bytes) = match segment {
                    SparseSegment::Hole(length) => (
                        1,
                        2 + SPARSE_SOURCE.len() as u64 + cbor_argument_size(length),
                    ),
                    SparseSegment::Data(run) => data_storage(run.end - run.start)?,
                };
                Ok((add(count, added)?, add(bytes, extent_bytes)?))
            })
    }

    fn buffer(&self, remaining: u64) -> Result<Vec<u8>> {
        let size = remaining.min(self.options.frame_size as u64);
        let size = address(size)?;
        let mut bytes = allocate(size, "writer input allocation failed")?;
        bytes.resize(size, 0);
        Ok(bytes)
    }

    fn frame(&mut self, raw: &[u8]) -> Result<Vec<u8>> {
        let bytes = self.compress(raw, 0)?;
        self.advance_frame(bytes.len(), raw.len())?;
        Ok(bytes)
    }

    fn advance_frame(&mut self, encoded_size: usize, decoded_size: usize) -> Result<()> {
        let decoded_data = self
            .decoded_data
            .checked_add(decoded_size as u64)
            .ok_or_else(|| invalid("decoded tar length exceeds uint64"))?;
        self.position = add(self.position, encoded_size as u64)?;
        self.decoded_data = decoded_data;
        Ok(())
    }

    /// Encode a payload frame and record it as the active member's next extent.
    fn payload_frame(&mut self, raw: &[u8]) -> Result<Vec<u8>> {
        let frame_offset = self.position;
        let bytes = self.frame(raw)?;
        self.index_payload(frame_offset, bytes.len(), raw.len())?;
        self.entries
            .last_mut()
            .expect("active member")
            .entry
            .extents
            .push(Extent::local(
                frame_offset,
                bytes.len() as u64,
                0,
                raw.len() as u64,
            ));
        Ok(bytes)
    }

    fn sparse_hole(&mut self, length: u64) {
        self.entries
            .last_mut()
            .expect("active member")
            .entry
            .extents
            .push(Extent::zero(length));
    }

    fn compress(&mut self, raw: &[u8], prefix: usize) -> Result<Vec<u8>> {
        let capacity = self.frame_capacity(raw.len(), prefix)?;
        let mut bytes = allocate(capacity, "writer output allocation failed")?;
        bytes.resize(prefix, 0);
        let mut output = Cursor::new(bytes);
        output.set_position(prefix as u64);
        // Inputs already fit max_frame_bytes. Below 1 KiB, single-segment
        // frames use the content size as their window.
        let window = (raw.len() as u64).max(1024);
        let log = window.ilog2().min(30);
        // compress2 resets the session but retains parameters across frames.
        if self.codec_window_log != log {
            self.codec
                .set_parameter(zstd_safe::CParameter::WindowLog(log))
                .map_err(|code| invalid(zstd_safe::get_error_name(code)))?;
            self.codec_window_log = log;
        }
        self.codec
            .compress2(&mut output, raw)
            .map_err(|code| limit(zstd_safe::get_error_name(code)))?;
        Ok(output.into_inner())
    }
}

fn invalid_parent(parent: &str, child: &str) -> Error {
    not_directory(
        parent,
        format!("parent {parent:?} of {child:?} must be a directory"),
    )
}

fn offsets(extents: &[Extent]) -> u64 {
    extents.iter().filter(|extent| extent.offset != 0).count() as u64
}

fn record_memory(entry: &Entry) -> Result<u64> {
    add(
        entry_memory(entry)?,
        RECORD_EXTRA_BYTES + NAME_INDEX_BYTES + entry.path.len() as u64,
    )
}

const fn decimal_line_size(value: u64) -> u64 {
    match value.checked_ilog10() {
        Some(places) => places as u64 + 2,
        None => 2,
    }
}

struct PointerSource<'a>(&'a ExtentSource);

const fn needs_escape(byte: u8) -> bool {
    matches!(byte, 0..=b' ' | b'%' | 0x7f)
}

impl fmt::Display for PointerSource<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.0 {
            ExtentSource::External { locator } => {
                // Only ASCII bytes are escaped, so all slice boundaries are UTF-8.
                let mut start = 0;
                for (i, byte) in locator.bytes().enumerate() {
                    if needs_escape(byte) {
                        formatter.write_str(&locator[start..i])?;
                        write!(formatter, "%{byte:02X}")?;
                        start = i + 1;
                    }
                }
                formatter.write_str(&locator[start..])
            }
            ExtentSource::Zero => formatter.write_str(SPARSE_SOURCE),
            ExtentSource::Local {
                frame_offset,
                frame_size,
            } => write_local_urn(formatter, *frame_offset, *frame_size),
        }
    }
}

fn write_local_urn(mut out: impl fmt::Write, offset: u64, size: u64) -> fmt::Result {
    write!(out, "{LOCAL_PREFIX}{size}@{offset}")
}

fn write_pointer(mut output: impl io::Write, entry: &Entry) -> io::Result<()> {
    writeln!(output, "version zstar-external-v1")?;
    writeln!(output, "size {}", entry.size)?;
    for extent in &entry.extents {
        write!(
            output,
            "extent {} {}",
            PointerSource(&extent.source),
            extent.length
        )?;
        if extent.offset != 0 {
            write!(output, "@{}", extent.offset)?;
        }
        writeln!(output)?;
    }
    Ok(())
}

fn pointer_size(entry: &Entry) -> Result<u64> {
    let mut size = Counter(0);
    write_pointer(&mut size, entry)?;
    Ok(size.0)
}

pub(super) fn encode_pointer(
    entry: &Entry,
    check_size: impl FnOnce(u64) -> Result<()>,
) -> Result<Vec<u8>> {
    let size = pointer_size(entry)?;
    check_size(size)?;
    let mut bytes = allocate(address(size)?, "external pointer allocation failed")?;
    write_pointer(&mut bytes, entry)?;
    Ok(bytes)
}

struct Counter(u64);

impl io::Write for Counter {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0 = self
            .0
            .checked_add(bytes.len() as u64)
            .ok_or_else(|| io::Error::other("size overflow"))?;
        Ok(bytes.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}
