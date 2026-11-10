//! Encode member headers as POSIX ustar, with PAX records when needed.

use std::borrow::Cow;

use super::TAR_END;
use crate::{Entry, Result};

const SIZE_LIMIT: u64 = 1 << 33;
const NANOS_PER_SECOND: i64 = 1_000_000_000;

// Stay within the octal field widths of POSIX ustar. The tar crate switches
// to its binary extension for larger values.
fn plain_ustar(entry: &Entry, name: &str, physical_size: u64) -> Option<tar::Header> {
    const ID_LIMIT: u64 = 1 << 21;

    if entry.uid >= ID_LIMIT
        || entry.gid >= ID_LIMIT
        || physical_size >= SIZE_LIMIT
        || entry.mtime_ns % NANOS_PER_SECOND != 0
    {
        return None;
    }
    let seconds = u64::try_from(entry.mtime_ns / NANOS_PER_SECOND).ok()?;
    if seconds >= SIZE_LIMIT {
        return None;
    }
    let mut header = tar::Header::new_ustar();
    // The archive path is already validated. Preserve its bytes without
    // parsing it as a host path, including literal backslashes on Windows.
    let fields = header.as_ustar_mut()?;
    let mut suffix = name.as_bytes();
    if suffix.len() > fields.name.len() {
        // Split on a component boundary, never the trailing directory slash.
        let slash = entry
            .path
            .bytes()
            .take(fields.prefix.len() + 1)
            .rposition(|b| b == b'/')?;
        fields.prefix[..slash].copy_from_slice(&suffix[..slash]);
        suffix = &suffix[slash + 1..];
    }
    fields.name.get_mut(..suffix.len())?.copy_from_slice(suffix);
    if let Some(target) = entry.kind.symlink_target() {
        header.set_link_name_literal(target).ok()?;
    }
    header.set_mode(u32::from(entry.mode));
    header.set_uid(entry.uid);
    header.set_gid(entry.gid);
    header.set_mtime(seconds);
    header.set_size(physical_size);
    header.set_entry_type(tar::EntryType::new(b'0' + entry.kind.wire_code()));
    header.set_cksum();
    Some(header)
}

pub(super) fn encode(
    entry: &Entry,
    physical_size: u64,
    sparse_index: Option<usize>,
) -> Result<Vec<u8>> {
    let name = if entry.kind.is_dir() {
        Cow::Owned(format!("{}/", entry.path))
    } else {
        Cow::Borrowed(entry.path.as_str())
    };
    if sparse_index.is_none()
        && let Some(header) = plain_ustar(entry, &name, physical_size)
    {
        return Ok(header.as_bytes().to_vec());
    }
    let magnitude = entry.mtime_ns.unsigned_abs();
    let time = format!(
        "{}{}.{:09}",
        if entry.mtime_ns < 0 { "-" } else { "" },
        magnitude / 1_000_000_000,
        magnitude % 1_000_000_000
    );
    // Some tar readers use PAX size to skip the following header even
    // after decoding a sparse map. Prefer the ustar field when it fits.
    let ustar_size = sparse_index.is_some() && physical_size < SIZE_LIMIT;
    let size = (!ustar_size).then(|| physical_size.to_string());
    let fields = [
        ("uid", entry.uid.to_string()),
        ("gid", entry.gid.to_string()),
        ("mtime", time),
    ];
    let path = sparse_index.is_none().then_some(("path", name.as_bytes()));
    let logical_size = sparse_index.map(|_| entry.size.to_string());
    let sparse = logical_size.as_ref().map(|logical_size| {
        [
            ("GNU.sparse.major", b"1".as_slice()),
            ("GNU.sparse.minor", b"0".as_slice()),
            ("GNU.sparse.name", entry.path.as_bytes()),
            ("GNU.sparse.realsize", logical_size.as_bytes()),
        ]
    });
    let mut builder = tar::Builder::new(Vec::new());
    builder.append_pax_extensions(
        path.into_iter()
            .chain(size.as_ref().map(|size| ("size", size.as_bytes())))
            .chain(fields.iter().map(|(key, value)| (*key, value.as_bytes())))
            .chain(sparse.into_iter().flatten())
            .chain(
                entry
                    .kind
                    .symlink_target()
                    .map(|target| ("linkpath", target.as_bytes())),
            ),
    )?;
    let mut bytes = builder.into_inner()?;
    // Keep the temporary builder's PAX sequence, excluding its tar terminator.
    bytes.truncate(bytes.len() - TAR_END.len());
    let mut header = tar::Header::new_ustar();
    if let Some(index) = sparse_index {
        header.set_path(format!("GNUSparseFile.{index}/member"))?;
    } else {
        header.set_path("member")?;
    }
    header.set_mode(u32::from(entry.mode));
    header.set_uid(0);
    header.set_gid(0);
    header.set_mtime(0);
    header.set_size(if ustar_size { physical_size } else { 0 });
    header.set_entry_type(tar::EntryType::new(b'0' + entry.kind.wire_code()));
    header.set_cksum();
    bytes.extend_from_slice(header.as_bytes());
    Ok(bytes)
}
