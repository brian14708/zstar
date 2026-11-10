//! Strict ustar and local PAX fields. Parse even the overridden ustar fields.

use std::collections::BTreeMap;

use crate::{Entry, Result, error::malformed};

pub(super) struct Header {
    path: String,
    pub(super) size: u64,
    pub(super) kind: u8,
    mode: u64,
    uid: u64,
    gid: u64,
    time: i128,
    link: String,
    sparse: Option<u64>,
}

fn text(bytes: &[u8]) -> Result<&str> {
    let end = bytes.iter().position(|&b| b == 0).unwrap_or(bytes.len());
    if bytes[end..].iter().any(|&b| b != 0) {
        return Err(malformed("nonzero tar string padding"));
    }
    std::str::from_utf8(&bytes[..end]).map_err(|_| malformed("invalid UTF-8 in tar header"))
}

fn octal(bytes: &[u8]) -> Result<u64> {
    let first = bytes.iter().position(|&b| b != b' ').unwrap_or(bytes.len());
    let bytes = &bytes[first..];
    let mut value = 0;
    for (i, &b) in bytes.iter().enumerate() {
        if !(b'0'..=b'7').contains(&b) {
            if !bytes[i..].iter().all(|&c| c == b' ' || c == 0) {
                return Err(malformed("invalid tar octal field"));
            }
            break;
        }
        value = (value << 3) | u64::from(b - b'0');
    }
    Ok(value)
}

fn decimal(value: &str) -> Result<u64> {
    if !value.as_bytes().iter().all(u8::is_ascii_digit) {
        return Err(malformed("invalid PAX decimal"));
    }
    value.parse().map_err(|_| malformed("invalid PAX decimal"))
}

fn timestamp(value: &str) -> Result<i128> {
    let unsigned = value.strip_prefix('-').unwrap_or(value);
    let (whole, fraction) = unsigned
        .split_once('.')
        .map_or((unsigned, None), |(s, f)| (s, Some(f)));
    let mut time = i128::from(decimal(whole)?) * 1_000_000_000;
    if let Some(fraction) = fraction {
        if fraction.is_empty()
            || !fraction.as_bytes().iter().all(u8::is_ascii_digit)
            || fraction.bytes().skip(9).any(|b| b != b'0')
        {
            return Err(malformed("PAX time is not an exact nanosecond"));
        }
        let mut unit = 100_000_000;
        for digit in fraction.bytes().take(9) {
            time += i128::from(digit - b'0') * unit;
            unit /= 10;
        }
    }
    Ok(if unsigned == value { time } else { -time })
}

impl Header {
    pub(super) fn parse(block: &[u8; 512]) -> Result<Self> {
        let checksum: u64 = block
            .iter()
            .enumerate()
            .map(|(i, &b)| u64::from(if (148..156).contains(&i) { b' ' } else { b }))
            .sum();
        if checksum != octal(&block[148..156])? {
            return Err(crate::Error::new(
                crate::ErrorKind::IntegrityFailure,
                "tar header checksum mismatch",
            ));
        }
        if &block[257..265] != b"ustar\x0000"
            || block[265..329].iter().chain(&block[500..]).any(|&b| b != 0)
            || octal(&block[329..337])? != 0
            || octal(&block[337..345])? != 0
        {
            return Err(malformed("invalid ustar fields or padding"));
        }
        let kind = match block[156] {
            0 | b'0' => b'0',
            b'2' | b'5' | b'x' => block[156],
            _ => return Err(malformed("unexpected tar member kind")),
        };
        let link = text(&block[157..257])?;
        if kind != b'2' && !link.is_empty() {
            return Err(malformed("unexpected tar link target"));
        }
        let name = text(&block[..100])?;
        let prefix = text(&block[345..500])?;
        let path = if prefix.is_empty() {
            name.to_owned()
        } else {
            format!("{prefix}/{name}")
        };
        Ok(Self {
            path,
            kind,
            link: link.to_owned(),
            sparse: None,
            mode: octal(&block[100..108])?,
            uid: octal(&block[108..116])?,
            gid: octal(&block[116..124])?,
            size: octal(&block[124..136])?,
            time: i128::from(octal(&block[136..148])?) * 1_000_000_000,
        })
    }

    pub(super) fn apply(&mut self, mut bytes: &[u8]) -> Result<()> {
        if bytes.is_empty() || self.kind == b'x' {
            return Err(malformed("empty or repeated PAX header"));
        }
        let mut fields = BTreeMap::new();
        while !bytes.is_empty() {
            let space = bytes
                .iter()
                .position(|&b| b == b' ')
                .ok_or_else(|| malformed("missing PAX record length"))?;
            let length = std::str::from_utf8(&bytes[..space])
                .map_err(|_| malformed("invalid PAX record length"))?;
            let length = crate::limits::address(decimal(length)?)?;
            let record = bytes
                .get(space + 1..length)
                .and_then(|s| s.strip_suffix(b"\n"))
                .and_then(|s| std::str::from_utf8(s).ok())
                .and_then(|s| s.split_once('='))
                .ok_or_else(|| malformed("invalid PAX record"))?;
            if fields.insert(record.0, record.1).is_some() {
                return Err(malformed("duplicate PAX key"));
            }
            bytes = &bytes[length..];
        }
        for (key, value) in &fields {
            match *key {
                "path" => (*value).clone_into(&mut self.path),
                "linkpath" if self.kind == b'2' => (*value).clone_into(&mut self.link),
                "mtime" => self.time = timestamp(value)?,
                "size" => self.size = decimal(value)?,
                "uid" => self.uid = decimal(value)?,
                "gid" => self.gid = decimal(value)?,
                "GNU.sparse.major"
                | "GNU.sparse.minor"
                | "GNU.sparse.name"
                | "GNU.sparse.realsize" => {}
                _ => return Err(malformed("invalid PAX key")),
            }
        }
        if fields.keys().any(|key| key.starts_with("GNU.sparse.")) {
            if self.kind != b'0'
                || fields.contains_key("path")
                || i64::try_from(self.size).is_err()
                || fields.get("GNU.sparse.major") != Some(&"1")
                || fields.get("GNU.sparse.minor") != Some(&"0")
            {
                return Err(malformed("invalid GNU PAX sparse header"));
            }
            self.path = fields
                .get("GNU.sparse.name")
                .ok_or_else(|| malformed("missing sparse name"))?
                .to_string();
            self.sparse = Some(decimal(
                fields
                    .get("GNU.sparse.realsize")
                    .ok_or_else(|| malformed("missing sparse size"))?,
            )?);
        }
        Ok(())
    }

    pub(super) fn name(&self) -> Result<&str> {
        if self.kind == b'5' {
            self.path
                .strip_suffix('/')
                .ok_or_else(|| malformed("missing directory slash"))
        } else {
            Ok(&self.path)
        }
    }

    pub(super) fn check(&self, entry: &Entry, sparse: bool) -> Result<()> {
        if self.kind != b'0' + entry.kind.wire_code()
            || self.mode != u64::from(entry.mode)
            || self.uid != entry.uid
            || self.gid != entry.gid
            || self.time != i128::from(entry.mtime_ns)
            || self.link != entry.kind.symlink_target().unwrap_or("")
            || self.sparse != sparse.then_some(entry.size)
        {
            return Err(malformed("tar header disagrees with manifest"));
        }
        Ok(())
    }
}
