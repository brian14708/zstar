//! Borrowed wire schemas decoded from validated manifest CBOR.

use minicbor::Decoder;

use super::ExtensionFields;
use crate::{
    Limits, Result,
    cbor::{self, invalid_encoding},
    error::malformed,
    limits::{address, allocate, check},
};

pub(super) struct Directory<'a> {
    pub version: u64,
    pub pages: Vec<Descriptor<'a>>,
}

pub(super) struct Descriptor<'a> {
    pub last_path: &'a str,
    pub offset: u64,
    pub encoded: u64,
    pub decoded: u64,
    pub attributes: ExtensionFields,
}

pub(super) struct Entry<'a> {
    pub path: &'a str,
    pub kind: u64,
    pub mode: u64,
    pub uid: u64,
    pub gid: u64,
    pub mtime_ns: i64,
    pub extents: Extents<'a>,
    pub linkname: Option<&'a str>,
    pub attributes: ExtensionFields,
}

pub(super) struct Extent<'a> {
    pub source: &'a str,
    pub length: u64,
    pub offset: Option<u64>,
}

pub(super) struct Extents<'a> {
    first: Option<Extent<'a>>,
    rest: Vec<Extent<'a>>,
}

impl<'a> Extents<'a> {
    fn read(decoder: &mut Decoder<'a>, limit: u64) -> Result<Self> {
        let count = array_len(decoder)?;
        check(count, limit, "manifest array exceeds its item limit")?;
        let first = if count == 0 {
            None
        } else {
            Some(extent(decoder)?)
        };
        // Inline the single extent used by files packed into one frame.
        let mut rest = allocate(
            address(count.saturating_sub(1))?,
            "manifest array allocation failed",
        )?;
        for _ in 1..count {
            rest.push(extent(decoder)?);
        }
        Ok(Self { first, rest })
    }

    pub(super) fn len(&self) -> usize {
        usize::from(self.first.is_some()) + self.rest.len()
    }

    pub(super) fn into_values(self) -> impl Iterator<Item = Extent<'a>> {
        self.first.into_iter().chain(self.rest)
    }
}

fn array_len(decoder: &mut Decoder<'_>) -> Result<u64> {
    Ok(decoder
        .array()
        .map_err(invalid_encoding)?
        .expect("validated definite array"))
}

fn tuple(decoder: &mut Decoder<'_>, required: u64) -> Result<bool> {
    let count = array_len(decoder)?;
    if count != required && count != required + 1 {
        return Err(malformed("invalid manifest tuple length"));
    }
    Ok(count > required)
}

fn map_len(decoder: &mut Decoder<'_>) -> Result<u64> {
    let count = decoder
        .map()
        .map_err(invalid_encoding)?
        .expect("validated definite map");
    if count == 0 {
        return Err(malformed("empty manifest map"));
    }
    Ok(count)
}

fn array<'a, T>(
    decoder: &mut Decoder<'a>,
    limit: u64,
    read: impl Fn(&mut Decoder<'a>) -> Result<T>,
) -> Result<Vec<T>> {
    let count = array_len(decoder)?;
    check(count, limit, "manifest array exceeds its item limit")?;
    let count = address(count)?;
    let mut values = allocate(count, "manifest array allocation failed")?;
    for _ in 0..count {
        values.push(read(decoder)?);
    }
    Ok(values)
}

fn extension(
    decoder: &mut Decoder<'_>,
    fields: &mut Vec<(String, cbor::Value)>,
    key: &str,
) -> Result<()> {
    if !key.starts_with("x-") {
        return Err(malformed("unknown field without x- prefix"));
    }
    fields.push((key.to_owned(), cbor::Value::read(decoder)?));
    Ok(())
}

pub(super) fn directory<'a>(
    decoder: &mut Decoder<'a>,
    limits: &Limits,
) -> Result<(Directory<'a>, ExtensionFields)> {
    let mut version = None;
    let mut pages = None;
    let mut fields = Vec::new();
    for _ in 0..map_len(decoder)? {
        match decoder.str().map_err(invalid_encoding)? {
            "version" => version = Some(decoder.u64().map_err(invalid_encoding)?),
            "pages" => pages = Some(array(decoder, limits.max_pages, descriptor)?),
            key => extension(decoder, &mut fields, key)?,
        }
    }
    Ok((
        Directory {
            version: version.ok_or_else(|| malformed("missing manifest version"))?,
            pages: pages.ok_or_else(|| malformed("missing page descriptors"))?,
        },
        ExtensionFields::new(fields),
    ))
}

fn descriptor<'a>(decoder: &mut Decoder<'a>) -> Result<Descriptor<'a>> {
    let attributes = tuple(decoder, 4)?;
    Ok(Descriptor {
        last_path: decoder.str().map_err(invalid_encoding)?,
        offset: decoder.u64().map_err(invalid_encoding)?,
        encoded: decoder.u64().map_err(invalid_encoding)?,
        decoded: decoder.u64().map_err(invalid_encoding)?,
        attributes: if attributes {
            attributes_map(decoder, false)?.1
        } else {
            ExtensionFields::default()
        },
    })
}

pub(super) fn page<'a, T>(
    decoder: &mut Decoder<'a>,
    limits: &Limits,
    mut read_entries: impl FnMut(&mut Decoder<'a>, usize) -> Result<T>,
) -> Result<(T, ExtensionFields)> {
    let mut entries = None;
    let mut fields = Vec::new();
    for _ in 0..map_len(decoder)? {
        match decoder.str().map_err(invalid_encoding)? {
            "entries" => {
                let count = array_len(decoder)?;
                check(
                    count,
                    limits.max_entries,
                    "manifest array exceeds its item limit",
                )?;
                if count == 0 {
                    return Err(malformed("empty entry page"));
                }
                entries = Some(read_entries(decoder, address(count)?)?);
            }
            key => extension(decoder, &mut fields, key)?,
        }
    }
    Ok((
        entries.ok_or_else(|| malformed("missing entries"))?,
        ExtensionFields::new(fields),
    ))
}

pub(super) fn entry<'a>(decoder: &mut Decoder<'a>, limits: &Limits) -> Result<Entry<'a>> {
    let has_attributes = tuple(decoder, 7)?;
    let mut entry = Entry {
        path: decoder.str().map_err(invalid_encoding)?,
        kind: decoder.u64().map_err(invalid_encoding)?,
        mode: decoder.u64().map_err(invalid_encoding)?,
        uid: decoder.u64().map_err(invalid_encoding)?,
        gid: decoder.u64().map_err(invalid_encoding)?,
        mtime_ns: decoder.i64().map_err(invalid_encoding)?,
        extents: Extents::read(decoder, limits.max_extents)?,
        linkname: None,
        attributes: ExtensionFields::default(),
    };
    if has_attributes {
        (entry.linkname, entry.attributes) = attributes_map(decoder, true)?;
    }
    Ok(entry)
}

fn extent<'a>(decoder: &mut Decoder<'a>) -> Result<Extent<'a>> {
    let has_offset = tuple(decoder, 2)?;
    Ok(Extent {
        source: decoder.str().map_err(invalid_encoding)?,
        length: decoder.u64().map_err(invalid_encoding)?,
        offset: if has_offset {
            Some(decoder.u64().map_err(invalid_encoding)?)
        } else {
            None
        },
    })
}

fn attributes_map<'a>(
    decoder: &mut Decoder<'a>,
    allow_linkname: bool,
) -> Result<(Option<&'a str>, ExtensionFields)> {
    let mut fields = Vec::new();
    let mut linkname = None;
    for _ in 0..map_len(decoder)? {
        match decoder.str().map_err(invalid_encoding)? {
            "linkname" if allow_linkname => {
                linkname = Some(decoder.str().map_err(invalid_encoding)?);
            }
            key => extension(decoder, &mut fields, key)?,
        }
    }
    Ok((linkname, ExtensionFields::new(fields)))
}
