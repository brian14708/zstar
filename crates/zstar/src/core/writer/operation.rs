//! The encoder stays in Appending or Finalizing until I/O succeeds.

use std::{
    future::{Future, ready},
    io,
    ops::Range,
};

use super::{
    Encoder, PlannedPointer, SparseLayout, SparseSegment, State, cbor_argument_size, needs_escape,
    pointer_size,
};
use crate::{
    Entry, Extent, ExtentSource, Result, WriteEntry,
    error::{add, invalid},
    limits::{address, allocate},
    metadata::{CopyExtensions, check_locator},
    writer::{stored_ranges, tar_padding},
};

// A named input keeps the read future's Send bound visible to executors
// across the lifetime of each borrowed output slice.
pub(crate) trait AppendInput {
    fn fill_chunk(&mut self, offset: u64, chunk: &mut [u8])
    -> impl Future<Output = io::Result<()>>;
}

impl<F: FnMut(u64, &mut [u8]) -> io::Result<()>> AppendInput for F {
    fn fill_chunk(
        &mut self,
        offset: u64,
        chunk: &mut [u8],
    ) -> impl Future<Output = io::Result<()>> {
        ready(self(offset, chunk))
    }
}

pub(crate) trait WriteSink {
    fn write_all(&mut self, bytes: &[u8]) -> impl Future<Output = io::Result<()>>;
    fn flush(&mut self) -> impl Future<Output = io::Result<()>>;
}

pub(crate) struct Append<'a> {
    encoder: &'a mut Encoder,
    // Header, then an optional sparse map or text pointer.
    prefix: [Vec<u8>; 2],
    packed_size: Option<usize>,
    dense: Option<Range<u64>>,
    layout: Option<SparseLayout>,
    padding: &'static [u8],
}

impl Encoder {
    pub(crate) fn file(&mut self, entry: WriteEntry) -> Result<Append<'_>> {
        self.check_entry(&entry)?;
        if !entry.kind.is_file() {
            return Err(invalid("add requires a regular file"));
        }
        self.member(entry, CopyExtensions::default(), None)
    }

    pub(crate) fn sparse(
        &mut self,
        entry: WriteEntry,
        ranges: &[Range<u64>],
    ) -> Result<Append<'_>> {
        self.check_entry(&entry)?;
        if !entry.kind.is_file() {
            return Err(invalid("add_sparse requires a regular file"));
        }
        let layout = self.sparse_layout(entry.size, ranges.iter().cloned())?;
        let layout = (!layout.is_dense()).then_some(layout);
        self.member(entry, CopyExtensions::default(), layout)
    }

    pub(crate) fn metadata(&mut self, entry: WriteEntry) -> Result<Append<'_>> {
        self.check_entry(&entry)?;
        if entry.kind.is_file() {
            return Err(invalid("add_metadata requires a directory or symlink"));
        }
        self.member(entry, CopyExtensions::default(), None)
    }

    pub(crate) fn copy(
        &mut self,
        source: &Entry,
        extensions: CopyExtensions,
    ) -> Result<Append<'_>> {
        let entry = WriteEntry::from_metadata(source);
        self.check_entry(&entry)?;
        let layout = if source.extents.iter().any(Extent::is_sparse) {
            let layout = self.sparse_layout(source.size, stored_ranges(source))?;
            layout.is_compatible().then_some(layout)
        } else {
            None
        };
        self.member(entry, extensions, layout)
    }

    pub(crate) async fn reference<'a, F: Future<Output = Result<String>>>(
        &mut self,
        source: &'a Entry,
        extensions: CopyExtensions,
        mut locate: impl FnMut(&'a Extent) -> F,
        check_snapshot: impl Fn() -> Result<()>,
    ) -> Result<Append<'_>> {
        let entry = WriteEntry::from_metadata(source);
        self.check_entry(&entry)?;
        if source.extents.is_empty() {
            return self.member(entry, extensions, None);
        }
        if source.extents.iter().all(Extent::is_sparse) {
            let layout = self.sparse_layout(source.size, [])?;
            return self.member(entry, extensions, Some(layout));
        }
        let mut plan = self.plan_pointer(entry, &source.extents, extensions)?;
        // Use the shortest legal locator for every local extent. Measure the
        // whole record and pointer before a callback performs external work.
        self.check_staging((source.extents.len() * size_of::<Extent>()) as u64)?;
        let mut extents = allocate(source.extents.len(), "writer extent allocation failed")?;
        let mut pending = 0;
        for extent in &source.extents {
            extents.push(if matches!(extent.source, ExtentSource::Local { .. }) {
                pending += 1;
                Extent::external(String::new(), extent.offset, extent.length)
            } else {
                extent.clone()
            });
        }
        plan.entry.extents = extents;
        if pending > 0 {
            let (retained, mut decoded) = self.check_pointer_size(&plan, pending)?;
            let mut staged = if self.options.max_staging_bytes == u64::MAX {
                None
            } else {
                let bytes = add(
                    add(retained, plan.directory.fields.memory())?,
                    add(pointer_size(&plan.entry)?, pending)?,
                )?;
                self.check_staging(bytes)?;
                Some(bytes)
            };
            for (extent, original) in plan.entry.extents.iter_mut().zip(&source.extents) {
                if matches!(original.source, ExtentSource::Local { .. }) {
                    let locator = locate(original).await?;
                    // The callback may have detected a changed source while
                    // publishing a frame. Stop before the next callback or write.
                    check_snapshot()?;
                    check_locator(&locator)?;
                    // Replace the one-byte minimum in the CBOR record, retained
                    // string and escaped pointer before asking for another locator.
                    let len = locator.len() as u64;
                    decoded = add(decoded, cbor_argument_size(len) + len - 2)?;
                    self.check_pointer_page(decoded)?;
                    if let Some(bytes) = &mut staged {
                        let escaped = locator.bytes().filter(|&b| needs_escape(b)).count() as u64;
                        *bytes = add(*bytes, locator.capacity() as u64 + len + 2 * escaped - 2)?;
                        self.check_staging(*bytes)?;
                    }
                    extent.source = ExtentSource::External { locator };
                }
            }
        }
        self.pointer(plan)
    }

    pub(crate) fn extents(
        &mut self,
        mut entry: WriteEntry,
        extents: Vec<Extent>,
    ) -> Result<Append<'_>> {
        if !entry.kind.is_file() {
            return Err(invalid("add_extents requires a regular file"));
        }
        let mut size = 0_u64;
        let mut has_external = false;
        for extent in &extents {
            self.check_pointer_extent(extent)?;
            has_external |= extent.is_external();
            size = size
                .checked_add(extent.length)
                .ok_or_else(|| invalid("logical file size overflows uint64"))?;
        }
        if !has_external {
            return Err(invalid("add_extents requires at least one external extent"));
        }
        if entry.size != 0 && entry.size != size {
            return Err(invalid(format!(
                "declared size {} does not match total extent length {size}",
                entry.size
            )));
        }
        entry.size = size;
        self.check_entry(&entry)?;
        let mut plan = self.plan_pointer(entry, &extents, CopyExtensions::default())?;
        plan.entry.extents = extents;
        self.pointer(plan)
    }

    fn pointer(&mut self, plan: PlannedPointer) -> Result<Append<'_>> {
        let (header, pointer) = self.begin_external(plan)?;
        let size = pointer.len() as u64;
        Ok(Append {
            encoder: self,
            prefix: [header, pointer],
            packed_size: None,
            dense: None,
            layout: None,
            padding: tar_padding(size),
        })
    }

    fn member(
        &mut self,
        entry: WriteEntry,
        extensions: CopyExtensions,
        layout: Option<SparseLayout>,
    ) -> Result<Append<'_>> {
        if layout
            .as_ref()
            .is_some_and(|layout| !layout.is_compatible())
        {
            return Err(invalid("file layout cannot use GNU PAX sparse 1.0"));
        }
        let size = entry.size;
        let physical = layout.as_ref().map_or(size, SparseLayout::physical_size);
        let (header, map, packed_size) = self.begin_member(entry, extensions, layout.as_ref())?;
        Ok(Append {
            encoder: self,
            prefix: [header, map],
            packed_size,
            dense: layout.is_none().then_some(0..size),
            layout,
            padding: tar_padding(physical),
        })
    }

    pub(crate) async fn flush_entry(
        &mut self,
        output: &mut impl WriteSink,
        path: &str,
    ) -> Result<&[Extent]> {
        self.check_member_path(path)?;
        let index = *self.names.get(path).ok_or_else(|| {
            crate::Error::new(crate::ErrorKind::NotFound, "member has not been added")
        })?;
        if self.entries[index].pending {
            self.state = State::Appending;
            output.write_all(&self.flush_batch()?).await?;
            self.state = State::Ready;
        }
        Ok(&self.entries[index].entry.extents)
    }
}

impl Append<'_> {
    pub(crate) async fn write(
        self,
        output: &mut impl WriteSink,
        mut input: impl AppendInput,
    ) -> Result<()> {
        let Self {
            encoder,
            prefix,
            packed_size,
            dense,
            layout,
            padding,
        } = self;

        if let Some(size) = packed_size {
            if !encoder.batch_fits(size) {
                output.write_all(&encoder.flush_batch()?).await?;
            }
            let offset = encoder.start_packed_member(&prefix[0], size)?;
            drop(prefix);
            let length = address(dense.expect("packed members are dense").end)?;
            if length != 0 {
                encoder.record_packed_payload(offset, length);
                input
                    .fill_chunk(0, &mut encoder.batch[offset..offset + length])
                    .await?;
            }
        } else {
            if !encoder.batch.is_empty() {
                output.write_all(&encoder.flush_batch()?).await?;
            }
            for bytes in prefix {
                for chunk in bytes.chunks(encoder.frame_size()) {
                    output.write_all(&encoder.frame(chunk)?).await?;
                }
            }

            let mut buffer = Vec::new();
            let segments = dense
                .into_iter()
                .map(SparseSegment::Data)
                .chain(layout.iter().flat_map(SparseLayout::segments));
            for segment in segments {
                match segment {
                    SparseSegment::Hole(length) => encoder.sparse_hole(length),
                    SparseSegment::Data(mut range) => {
                        if buffer.is_empty() && !range.is_empty() {
                            let size = layout
                                .as_ref()
                                .map_or(range.end - range.start, |l| l.data_size);
                            buffer = encoder.buffer(size)?;
                        }
                        while !range.is_empty() {
                            let count =
                                address((range.end - range.start).min(buffer.len() as u64))?;
                            input.fill_chunk(range.start, &mut buffer[..count]).await?;
                            output
                                .write_all(&encoder.payload_frame(&buffer[..count])?)
                                .await?;
                            range.start += count as u64;
                        }
                    }
                }
            }
            for chunk in padding.chunks(encoder.frame_size()) {
                output.write_all(&encoder.frame(chunk)?).await?;
            }
        }

        encoder.state = State::Ready;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::{
        future::{Future, pending, ready},
        io,
        pin::pin,
        task::{Context, Waker},
    };

    use super::{Encoder, WriteSink};
    use crate::{Result, WriteEntry, WriterOptions, driver::poll_ready};

    #[derive(Default)]
    struct TestSink {
        check_frame: bool,
        last_write: usize,
        flush_pending: bool,
    }

    impl WriteSink for TestSink {
        fn write_all(&mut self, bytes: &[u8]) -> impl Future<Output = io::Result<()>> {
            if self.check_frame {
                assert_eq!(
                    zstd_safe::find_frame_compressed_size(bytes),
                    Ok(bytes.len())
                );
            }
            self.last_write = bytes.len();
            ready(Ok(()))
        }

        async fn flush(&mut self) -> io::Result<()> {
            assert_eq!(self.last_write, 44);
            if self.flush_pending {
                pending::<()>().await;
            }
            Ok(())
        }
    }

    #[test]
    fn sparse_reads_follow_logical_offsets_and_frame_boundaries() -> Result<()> {
        let mut encoder = Encoder::new(WriterOptions {
            frame_size: 257,
            ..WriterOptions::default()
        })?;
        let append = encoder.sparse(WriteEntry::file("file", 2048), &[10..522, 1024..1027])?;
        let mut reads = Vec::new();
        let mut sink = TestSink {
            check_frame: true,
            ..TestSink::default()
        };
        poll_ready(append.write(&mut sink, |offset, buffer: &mut [u8]| {
            reads.push((offset, buffer.len()));
            buffer.fill(42);
            Ok(())
        }))?;
        assert_eq!(reads, [(10, 257), (267, 255), (1024, 3)]);
        Ok(())
    }

    #[test]
    fn only_an_acknowledged_flush_finishes_the_archive() -> Result<()> {
        let mut cancelled = Encoder::new(WriterOptions::default())?;
        let mut blocked = TestSink {
            flush_pending: true,
            ..TestSink::default()
        };
        {
            let mut finish = pin!(cancelled.finish(&mut blocked));
            assert!(
                finish
                    .as_mut()
                    .poll(&mut Context::from_waker(Waker::noop()))
                    .is_pending()
            );
        }
        blocked.flush_pending = false;
        assert!(poll_ready(cancelled.finish(&mut blocked)).is_err());

        let mut completed = Encoder::new(WriterOptions::default())?;
        let mut sink = TestSink::default();
        poll_ready(completed.finish(&mut sink))?;
        sink.last_write = 0;
        poll_ready(completed.finish(&mut sink))?;
        assert_eq!(sink.last_write, 0);
        Ok(())
    }
}
