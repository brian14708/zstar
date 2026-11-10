use std::{
    collections::VecDeque,
    io::SeekFrom,
    ops::Range,
    sync::{Arc, Mutex, PoisonError},
};

use super::{Archive, ReadRequest, ReadSource};
use crate::{
    Entry, EntryKind, Extent, ExtentSource, Result,
    error::{add, invalid, limit, malformed},
    frame,
    limits::{address, allocate, check},
};
use bytes::Bytes;

const MAX_CACHED_FRAMES: usize = 4;

/// Verified local frames shared by readers of the same archive snapshot.
#[derive(Default)]
pub(super) struct FrameCache(Mutex<VecDeque<(Range<u64>, Bytes)>>);

impl FrameCache {
    fn get(&self, range: &Range<u64>) -> Option<Bytes> {
        let mut frames = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        let index = frames.iter().position(|(key, _)| key == range)?;
        let frame = frames.remove(index)?;
        let bytes = frame.1.clone();
        frames.push_front(frame);
        drop(frames);
        Some(bytes)
    }

    fn store(&self, range: Range<u64>, bytes: &Bytes) {
        let mut frames = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(index) = frames.iter().position(|(key, _)| *key == range) {
            frames.remove(index);
        } else if frames.len() == MAX_CACHED_FRAMES {
            frames.pop_back();
        }
        frames.push_front((range, bytes.clone()));
    }
}

pub(crate) struct File {
    archive: Arc<Archive>,
    entry: Arc<Entry>,
    // Empty and single-extent files use the size already stored on Entry.
    ends: Vec<u64>,
}

impl File {
    pub(crate) fn new(archive: Arc<Archive>, entry: Arc<Entry>) -> Result<Arc<Self>> {
        if !entry.kind.is_file() {
            return Err(invalid("entry is not a regular file"));
        }
        let mut ends = Vec::new();
        if entry.extents.len() > 1 {
            ends = allocate(entry.extents.len(), "extent index allocation failed")?;
            let mut end = 0;
            for extent in &entry.extents {
                end = add(end, extent.length)?;
                ends.push(end);
            }
        }
        Ok(Arc::new(Self {
            archive,
            entry,
            ends,
        }))
    }

    pub(crate) fn metadata(&self) -> &Entry {
        &self.entry
    }

    fn index(&self, position: u64) -> usize {
        self.ends.partition_point(|end| *end <= position)
    }

    fn extent_start(&self, index: usize) -> u64 {
        index.checked_sub(1).map_or(0, |i| self.ends[i])
    }

    async fn load_frame(&self, source: &impl ReadSource, index: usize) -> Result<DecodedSource> {
        let extent = &self.entry.extents[index];
        let ExtentSource::Local {
            frame_offset,
            frame_size,
        } = extent.source
        else {
            return Err(malformed("extent does not use an archive frame"));
        };
        let archive = &self.archive;
        let range = frame_offset..add(frame_offset, frame_size)?;
        if archive.max_cached_frame_bytes != 0
            && let Some(bytes) = archive.frames.get(&range)
        {
            let decoded = DecodedSource { index, bytes };
            decoded.selection(extent)?;
            return Ok(decoded);
        }

        let request = ReadRequest::archive(archive.bounds, range.clone())?;
        let encoded = request.fetch(source).await?;
        let bytes = frame::decode(&encoded, &archive.limits)?;
        let cacheable = bytes.capacity() as u64 <= archive.max_cached_frame_bytes;
        let decoded = DecodedSource {
            index,
            bytes: bytes.into(),
        };
        decoded.selection(extent)?;
        if cacheable {
            archive.frames.store(range, &decoded.bytes);
        }
        Ok(decoded)
    }

    pub(crate) async fn load(
        &self,
        source: &impl ReadSource,
        plan: ReadPlan,
    ) -> Result<DecodedSource> {
        let extent = &self.entry.extents[plan.index];
        if let ExtentSource::External { locator } = &extent.source {
            let range = plan.start..plan.start + plan.count as u64;
            let bytes = read_external(source, extent, locator, range).await?;
            return Ok(DecodedSource {
                index: plan.index,
                bytes,
            });
        }
        self.load_frame(source, plan.index).await
    }
}

async fn read_external(
    source: &impl ReadSource,
    extent: &Extent,
    locator: &str,
    range: Range<u64>,
) -> Result<Bytes> {
    // Metadata validation bounds the full extent end.
    let offset = extent.offset;
    ReadRequest::External {
        locator,
        range: offset + range.start..offset + range.end,
        extent_end: offset + extent.length,
    }
    .fetch(source)
    .await
}

#[derive(Clone)]
pub(crate) struct DecodedSource {
    index: usize,
    bytes: Bytes,
}

impl DecodedSource {
    fn matches(&self, file: &File, extent: &Extent) -> bool {
        let cached = &file.entry.extents[self.index];
        matches!(extent.source, ExtentSource::Local { .. }) && cached.source == extent.source
    }

    fn selection(&self, extent: &Extent) -> Result<&[u8]> {
        let end = add(extent.offset, extent.length)?;
        if end > self.bytes.len() as u64 {
            return Err(malformed(
                "complete extent selection exceeds decoded source",
            ));
        }
        Ok(&self.bytes[address(extent.offset)?..address(end)?])
    }

    fn copy_to(&self, extent: &Extent, start: u64, output: &mut [u8]) -> Result<()> {
        let bytes = self.selection(extent)?;
        let start = address(start)?;
        output.copy_from_slice(&bytes[start..start + output.len()]);
        Ok(())
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) struct ReadPlan {
    index: usize,
    start: u64,
    count: usize,
}

#[derive(Clone)]
pub(crate) struct FileCursor {
    file: Arc<File>,
    pub(crate) position: u64,
    decoded: Option<DecodedSource>,
}

impl FileCursor {
    pub(crate) const fn new(file: Arc<File>) -> Self {
        Self {
            file,
            position: 0,
            decoded: None,
        }
    }

    pub(crate) fn metadata(&self) -> &Entry {
        self.file.metadata()
    }

    pub(crate) fn checked_read_len(&self, offset: u64, length: u64) -> Result<usize> {
        let size = self.file.entry.size;
        if offset > size || length > size - offset {
            return Err(invalid("invalid logical file range"));
        }
        check(
            length,
            self.file.archive.limits.max_read_bytes,
            "file read budget exceeded",
        )?;
        check(length, isize::MAX as u64, "read exceeds host address space")?;
        address(length)
    }

    pub(crate) async fn read_exact_at(
        &self,
        source: &impl ReadSource,
        mut output: &mut [u8],
        offset: u64,
    ) -> Result<()> {
        source.check_snapshot()?;
        self.checked_read_len(offset, output.len() as u64)?;

        let file = &self.file;
        let mut index = file.index(offset);
        let mut start = offset - file.extent_start(index);
        // Keep the stream's frame intact and reuse one temporary frame across extents.
        let mut loaded: Option<DecodedSource> = None;
        while !output.is_empty() {
            let extent = &file.entry.extents[index];
            let count = (extent.length - start).min(output.len() as u64);
            let (chunk, rest) = output.split_at_mut(address(count)?);
            match &extent.source {
                ExtentSource::Zero => chunk.fill(0),
                ExtentSource::External { locator } => {
                    let bytes =
                        read_external(source, extent, locator, start..start + count).await?;
                    chunk.copy_from_slice(&bytes);
                }
                ExtentSource::Local { .. } => {
                    let cached = self
                        .decoded
                        .iter()
                        .chain(&loaded)
                        .find(|frame| frame.matches(file, extent));
                    let frame = if let Some(frame) = cached {
                        frame
                    } else {
                        drop(loaded.take());
                        loaded.insert(file.load_frame(source, index).await?)
                    };
                    frame.copy_to(extent, start, chunk)?;
                }
            }
            output = rest;
            start = 0;
            index += 1;
        }
        Ok(())
    }

    pub(crate) const fn file(&self) -> &Arc<File> {
        &self.file
    }

    #[inline]
    pub(crate) fn plan(&self, capacity: usize) -> Result<Option<ReadPlan>> {
        if capacity == 0 || self.position == self.file.entry.size {
            return Ok(None);
        }
        let index = self.file.index(self.position);
        let extent = &self.file.entry.extents[index];
        let start = self.position - self.file.extent_start(index);
        let maximum = self.file.archive.limits.max_read_bytes;
        if maximum == 0 {
            return Err(limit("file read budget is zero"));
        }
        let count = (capacity as u64).min(extent.length - start).min(maximum);
        Ok(Some(ReadPlan {
            index,
            start,
            count: address(count)?,
        }))
    }

    #[inline]
    pub(crate) fn read_cached(
        &mut self,
        plan: ReadPlan,
        output: &mut [u8],
    ) -> Result<Option<usize>> {
        let extent = &self.file.entry.extents[plan.index];
        if extent.is_sparse() {
            output[..plan.count].fill(0);
        } else if let Some(source) = self
            .decoded
            .as_ref()
            .filter(|frame| frame.matches(&self.file, extent))
        {
            source.copy_to(extent, plan.start, &mut output[..plan.count])?;
        } else {
            return Ok(None);
        }
        self.position += plan.count as u64;
        Ok(Some(plan.count))
    }

    pub(crate) fn clear_source(&mut self) {
        self.decoded = None;
    }

    pub(crate) fn read_loaded(
        &mut self,
        plan: ReadPlan,
        source: DecodedSource,
        output: &mut [u8],
    ) -> Result<usize> {
        if self.file.entry.extents[plan.index].is_external() {
            output[..plan.count].copy_from_slice(&source.bytes);
            self.position += plan.count as u64;
            return Ok(plan.count);
        }
        self.decoded = Some(source);
        self.read_cached(plan, output)?
            .ok_or_else(|| malformed("decoded source does not match read plan"))
    }

    pub(crate) fn seek(&mut self, from: SeekFrom) -> Result<u64> {
        let position = match from {
            SeekFrom::Start(position) => Some(position),
            SeekFrom::Current(offset) => self.position.checked_add_signed(offset),
            SeekFrom::End(offset) => self.file.entry.size.checked_add_signed(offset),
        }
        .filter(|position| *position <= self.file.entry.size)
        .ok_or_else(|| invalid("seek is outside the logical file"))?;
        self.position = position;
        Ok(position)
    }
}

pub(crate) fn entry_memory(entry: &Entry) -> Result<u64> {
    let target_bytes = match &entry.kind {
        EntryKind::Symlink { target } => target.capacity() as u64,
        EntryKind::File | EntryKind::Directory => 0,
    };
    let source_bytes = entry
        .extents
        .iter()
        .try_fold(0_u64, |total, extent| add(total, extent.heap_bytes()))?;
    let total = add(
        add(
            add(entry.path.capacity() as u64 + 256, target_bytes)?,
            source_bytes,
        )?,
        (entry.extents.capacity() as u64)
            .checked_mul(size_of::<Extent>() as u64)
            .ok_or_else(|| malformed("entry memory overflow"))?,
    )?;
    add(total, entry.optional_attributes.memory())
}
