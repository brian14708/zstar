use std::ops::Range;

use crate::{Error, ErrorKind, Result};

pub(crate) const FOOTER_SIZE: u64 = 44;
pub(crate) const WRAPPER_MAGIC: u32 = 0x184d_2a5e;
const FOOTER_MAGIC: u32 = 0x184d_2a5f;
const SIGNATURE: &[u8; 4] = b"Z*01";

#[derive(Debug)]
pub(crate) struct Footer {
    pub(crate) metadata: Range<u64>,
    pub(crate) directory: Range<u64>,
    pub(crate) decoded_metadata: u64,
    pub(crate) decoded_directory: u64,
}

impl Footer {
    pub(crate) fn encode(&self) -> [u8; 44] {
        let mut bytes = [0; 44];
        bytes[..4].copy_from_slice(&FOOTER_MAGIC.to_le_bytes());
        bytes[4..8].copy_from_slice(&36_u32.to_le_bytes());
        for (index, value) in [
            self.metadata.end - self.metadata.start,
            self.decoded_metadata,
            self.directory.end - self.directory.start,
            self.decoded_directory,
        ]
        .into_iter()
        .enumerate()
        {
            bytes[8 + index * 8..16 + index * 8].copy_from_slice(&value.to_le_bytes());
        }
        bytes[40..].copy_from_slice(SIGNATURE);
        bytes
    }

    pub(crate) fn parse(bytes: &[u8], archive_len: u64) -> Result<Self> {
        let bad = || {
            Error::new(
                ErrorKind::MalformedFooter,
                "invalid footer bounds or lengths",
            )
        };
        if bytes.len() as u64 != FOOTER_SIZE || archive_len < FOOTER_SIZE {
            return Err(Error::new(ErrorKind::NotZstar, "missing Zstar footer"));
        }
        if bytes[..4] != FOOTER_MAGIC.to_le_bytes() {
            return Err(Error::new(
                ErrorKind::NotZstar,
                "invalid Zstar footer magic",
            ));
        }
        if &bytes[40..] != SIGNATURE {
            if bytes[40..42] == *b"Z*" && bytes[42..].iter().all(u8::is_ascii_digit) {
                return Err(Error::new(
                    ErrorKind::UnsupportedVersion,
                    "unsupported terminal signature",
                ));
            }
            return Err(Error::new(
                ErrorKind::NotZstar,
                "invalid Zstar terminal signature",
            ));
        }
        if bytes[4..8] != 36_u32.to_le_bytes() {
            return Err(bad());
        }
        let integer = |offset| {
            bytes
                .get(offset..)
                .and_then(<[u8]>::first_chunk::<8>)
                .copied()
                .map(u64::from_le_bytes)
                .ok_or_else(bad)
        };
        let encoded = integer(8)?;
        let decoded_metadata = integer(16)?;
        let encoded_directory = integer(24)?;
        let decoded_directory = integer(32)?;
        let end = archive_len - FOOTER_SIZE;
        let start = end.checked_sub(encoded).ok_or_else(bad)?;
        let directory_start = end.checked_sub(encoded_directory).ok_or_else(bad)?;
        if start == 0
            || encoded < encoded_directory
            || encoded_directory <= 8
            || decoded_directory == 0
            || decoded_metadata < decoded_directory
        {
            return Err(bad());
        }
        Ok(Self {
            metadata: start..end,
            directory: directory_start..end,
            decoded_metadata,
            decoded_directory,
        })
    }
}
