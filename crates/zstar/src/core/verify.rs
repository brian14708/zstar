//! Full physical verification is independent of indexed lookups and reads.

mod header;
mod stream;

use std::{collections::BTreeMap, sync::Arc};

use super::{Archive, ReadSource, writer::encode_pointer};
use crate::{
    Entry, Extent, Result,
    error::{add, malformed},
    writer::{stored_ranges, tar_padding},
};
use header::Header;
use stream::Stream;

impl Archive {
    pub(crate) async fn verify(self: &Arc<Self>, source: &impl ReadSource) -> Result<()> {
        let mut scan = self.entries("", None);
        let mut members = BTreeMap::new();
        let mut stream = Stream::new(self, source);
        let mut logical = 0;
        while let Some(record) = scan.next(source).await? {
            let entry = record.metadata();
            logical = add(logical, entry.size)?;
            if entry.extents.iter().any(Extent::is_external) {
                for extent in &entry.extents {
                    stream.pointer(extent);
                }
            }
            members.insert(entry.path.clone(), record);
        }
        // Physical order is independent of manifest order. Removing each
        // matched member enforces the bijection, including unique names.
        let mut block = [0; 512];
        while !members.is_empty() {
            stream.read(&mut block).await?;
            let mut header = Header::parse(&block)?;
            if header.kind == b'x' {
                let pax = stream.pax(header.size).await?;
                stream.read(&mut block).await?;
                header = Header::parse(&block)?;
                header.apply(&pax)?;
            }
            let record = members
                .remove(header.name()?)
                .ok_or_else(|| malformed("unexpected or duplicate tar member"))?;
            verify_member(&mut stream, &header, record.metadata()).await?;
            stream.expect(tar_padding(header.size)).await?;
        }
        stream.expect(&[0; 1024]).await?;
        stream.finish()
    }
}

async fn verify_member(
    stream: &mut Stream<'_, impl ReadSource>,
    header: &Header,
    entry: &Entry,
) -> Result<()> {
    let pointer = entry.extents.iter().any(Extent::is_external);
    let sparse = !pointer && entry.extents.iter().any(Extent::is_sparse);
    header.check(entry, sparse)?;
    if pointer {
        let expected = encode_pointer(entry, |size| {
            if size != header.size {
                return Err(malformed("incorrect pointer size"));
            }
            Ok(())
        })?;
        return stream.expect(&expected).await;
    }
    if sparse {
        let stored: u64 = stored_ranges(entry).map(|r| r.end - r.start).sum();
        let size = header
            .size
            .checked_sub(stored)
            .ok_or_else(|| malformed("insufficient sparse payload"))?;
        verify_sparse(stream, entry, size).await?;
    } else if header.size != entry.size {
        return Err(malformed("tar size disagrees with manifest"));
    }
    for extent in &entry.extents {
        if !extent.is_sparse() {
            stream.local(extent).await?;
        }
    }
    Ok(())
}

// Read the GNU map a block at a time. Never allocate from its declared
// count. Tar and manifest are allowed to split the same run differently.
async fn verify_sparse(
    stream: &mut Stream<'_, impl ReadSource>,
    entry: &Entry,
    size: u64,
) -> Result<()> {
    if !size.is_multiple_of(512) {
        return Err(malformed("unaligned sparse map"));
    }
    let mut runs = stored_ranges(entry).peekable();
    let mut pairs = None;
    let mut offset = None;
    let mut previous_length: u64 = 0;
    let mut number = None;
    let mut block = [0; 512];
    for i in 0..size / 512 {
        stream.read(&mut block).await?;
        for (j, &byte) in block.iter().enumerate() {
            if byte.is_ascii_digit() {
                number = Some(
                    u64::checked_mul(number.unwrap_or(0), 10)
                        .and_then(|n| n.checked_add(u64::from(byte - b'0')))
                        .ok_or_else(|| malformed("sparse number overflow"))?,
                );
                continue;
            }
            if byte != b'\n' || number.is_none() {
                return Err(malformed("invalid sparse map line"));
            }
            let n = number.take().expect("decimal number");
            let Some(left) = &mut pairs else {
                if n == 0 {
                    return Err(malformed("empty sparse map"));
                }
                pairs = Some(n);
                continue;
            };
            let Some(start) = offset.take() else {
                offset = Some(n);
                continue;
            };
            *left -= 1;
            let end = add(start, n)?;
            if n == 0 {
                if *left != 0 || start != entry.size {
                    return Err(malformed("invalid sparse end marker"));
                }
            } else {
                if !previous_length.is_multiple_of(512) {
                    return Err(malformed("unaligned non-final sparse run"));
                }
                previous_length = n;
                let mut pos = start;
                while pos < end {
                    let run = runs
                        .peek_mut()
                        .filter(|run| run.start == pos)
                        .ok_or_else(|| malformed("sparse map does not match manifest"))?;
                    pos = run.end.min(end);
                    run.start = pos;
                    if pos == run.end {
                        runs.next();
                    }
                }
            }
            if *left == 0 {
                if i + 1 != size / 512
                    || block[j + 1..].iter().any(|&b| b != 0)
                    || end != entry.size
                    || runs.next().is_some()
                {
                    return Err(malformed("inconsistent sparse map or padding"));
                }
                return Ok(());
            }
        }
    }
    Err(malformed("incomplete GNU sparse map"))
}
