//! Walk frame boundaries from byte zero. A tar record can straddle any
//! number of frames, and a pointer can select a past or future frame.

use std::collections::BTreeMap;

use crate::{
    Error, ErrorKind, Extent, ExtentSource, Result,
    core::{Archive, ReadRequest, ReadSource},
    error::{add, limit, malformed},
    frame,
    limits::{address, allocate, check},
    writer::tar_padding,
};

pub(super) struct Stream<'a, S> {
    archive: &'a Archive,
    source: &'a S,
    encoded: Vec<u8>,
    next: usize,
    position: u64,
    frame: u64,
    raw: Vec<u8>,
    cursor: usize,
    // Only mixed pointers may select arbitrary frame offsets. Ordinary
    // local selections are checked at the current tar position.
    pointers: BTreeMap<(u64, u64), u64>,
}

impl<'a, S: ReadSource> Stream<'a, S> {
    pub(super) const fn new(archive: &'a Archive, source: &'a S) -> Self {
        Self {
            archive,
            source,
            encoded: Vec::new(),
            next: 0,
            position: 0,
            frame: 0,
            raw: Vec::new(),
            cursor: 0,
            pointers: BTreeMap::new(),
        }
    }

    pub(super) fn pointer(&mut self, extent: &Extent) {
        if let ExtentSource::Local {
            frame_offset,
            frame_size,
        } = extent.source
        {
            let end = self.pointers.entry((frame_offset, frame_size)).or_default();
            // The manifest decoder checked the addition.
            *end = (*end).max(extent.offset + extent.length);
        }
    }

    const fn remaining(&self) -> u64 {
        self.archive.directory.footer.metadata.start - self.position
    }

    fn available(&self) -> &[u8] {
        &self.encoded[self.next..]
    }

    async fn ensure(&mut self, need: usize) -> Result<()> {
        let cap = self.archive.limits.max_frame_bytes;
        check(need as u64, cap, "encoded frame budget exceeded")?;
        if need as u64 > self.remaining() {
            return Err(Error::new(
                ErrorKind::MalformedFrame,
                "truncated data frame",
            ));
        }
        if self.available().len() >= need {
            return Ok(());
        }
        self.encoded.drain(..self.next);
        self.next = 0;
        while self.encoded.len() < need {
            let have = self.encoded.len() as u64;
            let size = (need as u64 - have)
                .max(128 << 10)
                .min(self.remaining().min(cap) - have)
                .min(self.archive.bounds.max_range_bytes);
            let start = self.position + have;
            let request = ReadRequest::archive(self.archive.bounds, start..start + size)?;
            let bytes = request.fetch(self.source).await?;
            self.encoded
                .try_reserve(bytes.len())
                .map_err(|_| limit("verification buffer allocation failed"))?;
            self.encoded.extend_from_slice(&bytes);
        }
        Ok(())
    }

    async fn next_frame(&mut self) -> Result<()> {
        if self.cursor != self.raw.len() {
            return Ok(());
        }
        if self.remaining() == 0 {
            return Err(malformed("truncated tar stream"));
        }
        let limits = &self.archive.limits;
        // At most 18 bytes for the complete standard Zstandard header.
        self.ensure(address(
            18.min(self.remaining()).min(limits.max_frame_bytes),
        )?)
        .await?;
        let mut size = frame::header_length(self.available(), limits)?;
        loop {
            let end = size
                .checked_add(3)
                .ok_or_else(|| limit("frame size overflow"))?;
            self.ensure(end).await?;
            let block = &self.available()[size..end];
            let header = u32::from_le_bytes([block[0], block[1], block[2], 0]);
            let length = match (header >> 1) & 3 {
                1 => 1, // run length encoded
                3 => return Err(Error::new(ErrorKind::MalformedFrame, "reserved block type")),
                _ => (header >> 3) as usize,
            };
            size = end
                .checked_add(length)
                .ok_or_else(|| limit("frame size overflow"))?;
            if header & 1 != 0 {
                break;
            }
        }
        size = size
            .checked_add(4)
            .ok_or_else(|| limit("frame size overflow"))?;
        self.ensure(size).await?;
        self.raw = frame::decode(&self.available()[..size], limits)?;
        self.cursor = 0;
        if let Some(end) = self.pointers.remove(&(self.position, size as u64))
            && end > self.raw.len() as u64
        {
            return Err(malformed("pointer selection exceeds decoded frame"));
        }
        self.next += size;
        self.frame = self.position;
        self.position = add(self.position, size as u64)?;
        Ok(())
    }

    pub(super) async fn local(&mut self, extent: &Extent) -> Result<()> {
        self.next_frame().await?;
        let id = ExtentSource::Local {
            frame_offset: self.frame,
            frame_size: self.position - self.frame,
        };
        if extent.source != id
            || extent.offset != self.cursor as u64
            || extent.length > (self.raw.len() - self.cursor) as u64
        {
            return Err(malformed("manifest extent does not cover the tar payload"));
        }
        self.cursor += address(extent.length)?;
        Ok(())
    }

    pub(super) async fn read(&mut self, mut output: &mut [u8]) -> Result<()> {
        while !output.is_empty() {
            self.next_frame().await?;
            let n = output.len().min(self.raw.len() - self.cursor);
            output[..n].copy_from_slice(&self.raw[self.cursor..self.cursor + n]);
            self.cursor += n;
            output = &mut output[n..];
        }
        Ok(())
    }

    pub(super) async fn expect(&mut self, mut expected: &[u8]) -> Result<()> {
        while !expected.is_empty() {
            self.next_frame().await?;
            let n = expected.len().min(self.raw.len() - self.cursor);
            if expected[..n] != self.raw[self.cursor..self.cursor + n] {
                return Err(malformed("incorrect tar pointer, padding, or end records"));
            }
            self.cursor += n;
            expected = &expected[n..];
        }
        Ok(())
    }

    pub(super) async fn pax(&mut self, size: u64) -> Result<Vec<u8>> {
        check(
            size,
            self.archive.limits.max_frame_bytes.max(64 << 10),
            "PAX record budget exceeded",
        )?;
        let len = address(size)?;
        let mut bytes = allocate(len, "PAX allocation failed")?;
        bytes.resize(len, 0);
        self.read(&mut bytes).await?;
        self.expect(tar_padding(size)).await?;
        Ok(bytes)
    }

    pub(super) fn finish(self) -> Result<()> {
        if self.cursor != self.raw.len() || self.remaining() != 0 {
            return Err(malformed("trailing tar data"));
        }
        if !self.pointers.is_empty() {
            return Err(malformed("pointer does not select a complete data frame"));
        }
        self.source.check_snapshot()
    }
}
