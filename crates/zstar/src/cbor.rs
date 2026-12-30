//! Profile validation and typed decoding of CBOR metadata.

use minicbor::Decoder;

use crate::{
    Error, ErrorKind, Limits, Result,
    error::{limit, malformed},
    limits::check,
};

pub(crate) fn decode<'a, T>(
    bytes: &'a [u8],
    limits: &Limits,
    read: impl FnOnce(&mut Decoder<'a>) -> Result<T>,
) -> Result<T> {
    validate(bytes, limits)?;
    read(&mut Decoder::new(bytes))
}

pub(crate) fn validate(bytes: &[u8], limits: &Limits) -> Result<()> {
    let mut validator = Validator {
        input: Decoder::new(bytes),
        bytes,
        remaining_items: limits.max_items,
        max_depth: limits.max_depth.min(128),
        keys: Vec::new(),
    };
    validator.value(0)?;
    if validator.input.position() != bytes.len() {
        return Err(malformed("trailing CBOR bytes"));
    }
    Ok(())
}

pub(crate) fn invalid_encoding(source: minicbor::decode::Error) -> Error {
    Error::with_source(
        ErrorKind::MalformedMetadata,
        format!("invalid CBOR: {source}"),
        source,
    )
}

struct Validator<'de> {
    input: Decoder<'de>,
    bytes: &'de [u8],
    remaining_items: u64,
    max_depth: u32,
    keys: Vec<&'de str>,
}

impl Validator<'_> {
    fn count_item(&mut self, depth: u32) -> Result<()> {
        if depth > self.max_depth {
            return Err(limit(
                "CBOR nesting budget exceeded (implementation ceiling 128)",
            ));
        }
        self.remaining_items = self
            .remaining_items
            .checked_sub(1)
            .ok_or_else(|| limit("CBOR item budget exceeded"))?;
        Ok(())
    }

    fn value(&mut self, depth: u32) -> Result<()> {
        self.count_item(depth)?;
        let Some(&header) = self.bytes.get(self.input.position()) else {
            return Err(malformed("missing CBOR value"));
        };
        match header {
            0x00..=0x1b => self.input.u64().map(|_| ()),
            0x20..=0x3b => self.input.i64().map(|_| ()),
            0x40..=0x5b => self.input.bytes().map(|_| ()),
            0x60..=0x7b => self.input.str().map(|_| ()),
            0x80..=0x9b => return self.array(depth + 1),
            0xa0..=0xbb => return self.map(depth + 1),
            0xf4 | 0xf5 => self.input.bool().map(|_| ()),
            _ => return Err(malformed("unsupported CBOR value")),
        }
        .map_err(invalid_encoding)
    }

    fn container(&self, count: Option<u64>, items: u64) -> Result<usize> {
        let count = count.ok_or_else(|| malformed("indefinite CBOR container"))?;
        check(
            count,
            self.remaining_items / items,
            "CBOR item budget exceeded",
        )?;
        if count > (self.bytes.len() - self.input.position()) as u64 / items {
            return Err(malformed("truncated CBOR container"));
        }
        crate::limits::address(count)
    }

    fn array(&mut self, depth: u32) -> Result<()> {
        let count = self.input.array().map_err(invalid_encoding)?;
        let count = self.container(count, 1)?;
        for _ in 0..count {
            self.value(depth)?;
        }
        Ok(())
    }

    fn map(&mut self, depth: u32) -> Result<()> {
        let count = self.input.map().map_err(invalid_encoding)?;
        let count = self.container(count, 2)?;
        let first_key = self.keys.len();
        if count > 1 {
            self.keys.try_reserve_exact(count).map_err(|source| {
                Error::with_source(
                    ErrorKind::ResourceLimit,
                    "CBOR map key allocation failed",
                    source,
                )
            })?;
        }
        for _ in 0..count {
            self.count_item(depth)?;
            let key = self.input.str().map_err(invalid_encoding)?;
            self.value(depth)?;
            if count > 1 {
                self.keys.push(key);
            }
        }
        let keys = &mut self.keys[first_key..];
        keys.sort_unstable();
        if keys.windows(2).any(|pair| pair[0] == pair[1]) {
            return Err(malformed("duplicate CBOR map key"));
        }
        self.keys.truncate(first_key);
        Ok(())
    }
}

/// Values allowed in manifest extensions, with maps normalized for comparison.
/// Match with a fallback arm to accommodate future extension types.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Value {
    /// A nonnegative integer.
    Unsigned(u64),
    /// A negative integer.
    Negative(i64),
    /// A boolean.
    Bool(bool),
    /// UTF-8 text.
    Text(String),
    /// A byte string.
    Bytes(Vec<u8>),
    /// An ordered sequence.
    Array(Vec<Self>),
    /// A map with unique text keys.
    Map(Vec<(String, Self)>),
}

impl Value {
    pub(crate) fn normalize(&mut self, depth: u32) -> Result<()> {
        if depth > 128 {
            return Err(limit("extension nesting exceeds 128"));
        }
        match self {
            Self::Negative(n) if *n >= 0 => {
                return Err(crate::error::invalid("negative integer must be below zero"));
            }
            Self::Array(items) => {
                for item in items {
                    item.normalize(depth + 1)?;
                }
            }
            Self::Map(pairs) => {
                pairs.sort_unstable_by(|(a, _), (b, _)| (a.len(), a).cmp(&(b.len(), b)));
                if pairs.windows(2).any(|pair| pair[0].0 == pair[1].0) {
                    return Err(crate::error::invalid("duplicate extension map key"));
                }
                for (_, value) in pairs {
                    value.normalize(depth + 1)?;
                }
            }
            _ => {}
        }
        Ok(())
    }

    pub(crate) fn read(decoder: &mut Decoder<'_>) -> Result<Self> {
        use minicbor::data::Type;

        match decoder.datatype().map_err(invalid_encoding)? {
            Type::U8 | Type::U16 | Type::U32 | Type::U64 => {
                decoder.u64().map(Self::Unsigned).map_err(invalid_encoding)
            }
            Type::I8 | Type::I16 | Type::I32 | Type::I64 | Type::Int => {
                decoder.i64().map(Self::Negative).map_err(invalid_encoding)
            }
            Type::Bool => decoder.bool().map(Self::Bool).map_err(invalid_encoding),
            Type::String => decoder
                .str()
                .map(|s| Self::Text(s.to_owned()))
                .map_err(invalid_encoding),
            Type::Bytes => decoder
                .bytes()
                .map(|b| Self::Bytes(b.to_owned()))
                .map_err(invalid_encoding),
            Type::Array => {
                let count = decoder
                    .array()
                    .map_err(invalid_encoding)?
                    .expect("validated array");
                let mut values = crate::limits::allocate(
                    crate::limits::address(count)?,
                    "extension array allocation failed",
                )?;
                for _ in 0..count {
                    values.push(Self::read(decoder)?);
                }
                Ok(Self::Array(values))
            }
            Type::Map => {
                let count = decoder
                    .map()
                    .map_err(invalid_encoding)?
                    .expect("validated map");
                let mut fields = crate::limits::allocate(
                    crate::limits::address(count)?,
                    "extension map allocation failed",
                )?;
                for _ in 0..count {
                    let key = decoder.str().map_err(invalid_encoding)?.to_owned();
                    fields.push((key, Self::read(decoder)?));
                }
                fields.sort_unstable_by(|(a, _), (b, _)| (a.len(), a).cmp(&(b.len(), b)));
                Ok(Self::Map(fields))
            }
            _ => Err(malformed("unsupported extension value")),
        }
    }
}

impl<C> minicbor::Encode<C> for Value {
    fn encode<W: minicbor::encode::Write>(
        &self,
        encoder: &mut minicbor::Encoder<W>,
        context: &mut C,
    ) -> std::result::Result<(), minicbor::encode::Error<W::Error>> {
        match self {
            Self::Unsigned(value) => {
                encoder.u64(*value)?;
            }
            Self::Negative(value) => {
                encoder.i64(*value)?;
            }
            Self::Bool(value) => {
                encoder.bool(*value)?;
            }
            Self::Text(value) => {
                encoder.str(value)?;
            }
            Self::Bytes(value) => {
                encoder.bytes(value)?;
            }
            Self::Array(values) => {
                encoder.array(values.len() as u64)?;
                for value in values {
                    value.encode(encoder, context)?;
                }
            }
            Self::Map(fields) => {
                encoder.map(fields.len() as u64)?;
                for (key, value) in fields {
                    encoder.str(key)?;
                    value.encode(encoder, context)?;
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parser_budgets_distinguish_local_rejection() {
        let limits = Limits {
            max_depth: 1,
            ..Limits::default()
        };
        validate(b"\x81\x00", &limits).unwrap();
        assert_eq!(
            validate(b"\x81\x81\x00", &limits).unwrap_err().kind(),
            ErrorKind::ResourceLimit
        );
        let limits = Limits {
            max_items: 2,
            ..Limits::default()
        };
        assert_eq!(
            validate(b"\x82\x00\x00", &limits).unwrap_err().kind(),
            ErrorKind::ResourceLimit
        );
        assert_eq!(
            validate(b"\x9b\xff\xff\xff\xff\xff\xff\xff\xff", &Limits::default())
                .unwrap_err()
                .kind(),
            ErrorKind::ResourceLimit
        );
    }

    #[test]
    fn accepts_wide_arguments_and_rejects_duplicate_decoded_keys() {
        let limits = Limits::default();
        validate(b"\xa2\x61z\x18\x01\x78\x01a\x38\x00", &limits).unwrap();
        let duplicate = b"\xa2\x61a\x00\x78\x01a\x01";
        assert_eq!(
            validate(duplicate, &limits).unwrap_err().kind(),
            ErrorKind::MalformedMetadata
        );
    }

    #[test]
    fn null_is_rejected() {
        assert_eq!(
            validate(&[0xf6], &Limits::default()).unwrap_err().kind(),
            ErrorKind::MalformedMetadata
        );
    }
}
