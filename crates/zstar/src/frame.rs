use std::{cell::RefCell, ops::ControlFlow};

use crate::{
    Error, ErrorKind, Limits, Result,
    error::{limit, malformed},
    footer::WRAPPER_MAGIC,
    limits::{address, allocate, check},
};
use bytes::Bytes;

thread_local! {
    // One-shot decoding uses the caller's output buffer. Keep streaming
    // decoders separate because they can retain a large internal window.
    static SIZED_DECODER: RefCell<Option<zstd_safe::DCtx<'static>>> = const { RefCell::new(None) };
}

fn new_decoder() -> Result<zstd_safe::DCtx<'static>> {
    zstd_safe::DCtx::try_create().ok_or_else(|| limit("codec allocation failed"))
}

fn decompress_sized(bytes: &[u8], raw: &mut Vec<u8>, window_log: u32) -> Result<()> {
    let mut decode = |context: &mut zstd_safe::DCtx<'_>| {
        context
            .set_parameter(zstd_safe::DParameter::WindowLogMax(window_log))
            .map_err(codec)?;
        context.decompress(raw, bytes).map_err(codec)?;
        Ok(())
    };
    SIZED_DECODER
        .try_with(|slot| {
            let mut slot = slot.borrow_mut();
            let context = match &mut *slot {
                Some(context) => context,
                None => slot.insert(new_decoder()?),
            };
            decode(context)
        })
        .unwrap_or_else(|_| decode(&mut new_decoder()?))
}

fn bad(message: &str) -> Error {
    Error::new(ErrorKind::MalformedFrame, message)
}

fn codec(code: usize) -> Error {
    let message = zstd_safe::get_error_name(code);
    // libzstd exposes its stable checksum diagnostic through the safe API.
    let kind = if message == "Restored data doesn't match checksum" {
        ErrorKind::IntegrityFailure
    } else if message == "Allocation error : not enough memory" {
        ErrorKind::ResourceLimit
    } else {
        ErrorKind::MalformedFrame
    };
    Error::new(kind, message)
}

pub(crate) struct FrameScan {
    offset: usize,
    max_block: u64,
    decoded: Option<u64>,
    remaining: u64,
}

pub(crate) struct Frame {
    pub(crate) encoded: usize,
    decoded: Option<u64>,
}

/// Parse the standard frame header before allowing the codec to allocate a
/// window. In particular, single-segment frames use their content size as the
/// window, which `WindowLogMax` alone does not consistently bound.
pub(crate) fn header(bytes: &[u8], limits: &Limits, expected: Option<u64>) -> Result<FrameScan> {
    let Some((&magic, mut fields)) = bytes.split_first_chunk::<4>() else {
        return Err(bad("truncated frame header"));
    };
    if u32::from_le_bytes(magic) != 0xfd2f_b528 {
        return Err(bad("source is not a standard Zstandard frame"));
    }
    let descriptor = *fields
        .split_off_first()
        .ok_or_else(|| bad("truncated frame header"))?;
    if descriptor & 8 != 0 {
        return Err(bad("reserved frame-header bit"));
    }
    if descriptor & 4 == 0 {
        return Err(bad("Zstandard checksum is required"));
    }
    let single_segment = descriptor & 32 != 0;
    let mut window = if single_segment {
        0
    } else {
        let wd = *fields
            .split_off_first()
            .ok_or_else(|| bad("truncated window descriptor"))?;
        let base = 1_u64 << (10 + (wd >> 3));
        base + (base / 8) * u64::from(wd & 7)
    };
    let dict_width = [0, 1, 2, 4][usize::from(descriptor & 3)];
    let dictionary = fields
        .split_off(..dict_width)
        .ok_or_else(|| bad("truncated dictionary ID"))?;
    if dictionary.iter().any(|byte| *byte != 0) {
        return Err(bad("dictionary compression is forbidden"));
    }
    let size_width = [usize::from(single_segment), 2, 4, 8][usize::from(descriptor >> 6)];
    let content_size = if size_width == 0 {
        None
    } else {
        let encoded = fields
            .split_off(..size_width)
            .ok_or_else(|| bad("truncated content size"))?;
        let mut padded = [0; 8];
        padded[..size_width].copy_from_slice(encoded);
        let mut size = u64::from_le_bytes(padded);
        if size_width == 2 {
            size += 256;
        }
        check(
            size,
            limits.max_frame_bytes,
            "declared frame output exceeds decoded budget",
        )?;
        if single_segment {
            window = size;
        }
        Some(size)
    };
    check(
        window,
        limits.max_frame_bytes,
        "Zstandard window budget exceeded",
    )?;
    check(window, 1 << 31, "window exceeds codec implementation limit")?;
    if let (Some(size), Some(expected)) = (content_size, expected)
        && size != expected
    {
        return Err(bad("metadata decoded length mismatch"));
    }
    let decoded = content_size.or(expected);
    Ok(FrameScan {
        offset: bytes.len() - fields.len(),
        max_block: window.min(128 << 10),
        decoded,
        remaining: decoded.unwrap_or(0),
    })
}

impl FrameScan {
    // Indexed reads supply the complete frame. Verification can resume at
    // the next block header after fetching a longer prefix.
    pub(crate) fn scan(&mut self, prefix: &[u8]) -> Result<ControlFlow<Frame, usize>> {
        loop {
            let end = self
                .offset
                .checked_add(3)
                .ok_or_else(|| limit("frame size overflow"))?;
            let Some(&[a, b, c]) = prefix.get(self.offset..).and_then(<[u8]>::first_chunk) else {
                return Ok(ControlFlow::Continue(end));
            };
            let block = u32::from_le_bytes([a, b, c, 0]);
            let length = (block >> 3) as usize;
            if length as u64 > self.max_block {
                return Err(bad("oversized block"));
            }
            // Check the largest possible output before reserving a buffer.
            let (stored, output) = match (block >> 1) & 3 {
                0 => (length, length as u64),
                1 => (1, length as u64), // RLE
                2 => (length, self.max_block),
                _ => return Err(bad("reserved block type")),
            };
            self.remaining = self.remaining.saturating_sub(output);
            self.offset = end
                .checked_add(stored)
                .ok_or_else(|| limit("frame size overflow"))?;
            if block & 1 != 0 {
                if self.remaining != 0 {
                    return Err(bad("impossible decoded length"));
                }
                // The last block is followed by the mandatory checksum.
                let encoded = self
                    .offset
                    .checked_add(4)
                    .ok_or_else(|| limit("frame size overflow"))?;
                return Ok(ControlFlow::Break(Frame {
                    encoded,
                    decoded: self.decoded,
                }));
            }
        }
    }
}

pub(crate) fn decode(bytes: &[u8], limits: &Limits) -> Result<Vec<u8>> {
    decode_with_length(bytes, limits, None)
}

fn decode_with_length(
    bytes: &[u8],
    limits: &Limits,
    decoded_length: Option<u64>,
) -> Result<Vec<u8>> {
    check(
        bytes.len() as u64,
        limits.max_frame_bytes,
        "encoded frame budget exceeded",
    )?;
    let ControlFlow::Break(frame) = header(bytes, limits, decoded_length)?.scan(bytes)? else {
        return Err(bad("truncated block header"));
    };
    frame.decode(bytes, limits)
}

impl Frame {
    pub(crate) fn decode(self, bytes: &[u8], limits: &Limits) -> Result<Vec<u8>> {
        if self.encoded != bytes.len() {
            return Err(bad("expected one complete Zstandard frame"));
        }
        let window_log = (64 - (limits.max_frame_bytes.max(1024) - 1).leading_zeros()).min(31);
        if let Some(size) = self.decoded {
            // Metadata supplies a decoded length even when the frame omits one.
            // Decode directly into that bounded buffer and verify the checksum.
            let mut raw = allocate(address(size)?, "decoded output allocation failed")?;
            decompress_sized(bytes, &mut raw, window_log)?;
            if raw.is_empty() {
                return Err(bad("empty decoded source"));
            }
            return Ok(raw);
        }
        decompress_unsized(bytes, limits, window_log)
    }
}

fn decompress_unsized(bytes: &[u8], limits: &Limits, window_log: u32) -> Result<Vec<u8>> {
    let mut context = new_decoder()?;
    context
        .set_parameter(zstd_safe::DParameter::WindowLogMax(window_log))
        .map_err(codec)?;
    let mut input = zstd_safe::InBuffer::around(bytes);
    let mut raw = Vec::new();
    let mut scratch = [0_u8; 8192];
    let max_capacity = limits.max_frame_bytes.min(isize::MAX as u64);
    loop {
        let remaining = limits.max_frame_bytes - raw.len() as u64;
        let capacity = address(remaining.min(scratch.len() as u64))?;
        let mut output = zstd_safe::OutBuffer::around(&mut scratch[..capacity]);
        let before = input.pos;
        let hint = context
            .decompress_stream(&mut output, &mut input)
            .map_err(codec)?;
        let count = output.pos();
        let needed = raw.len() + count;
        if needed > raw.capacity() {
            let target = (raw.capacity() as u64 * 2)
                .min(max_capacity)
                .max(needed as u64);
            raw.try_reserve_exact(address(target)? - raw.len())
                .or_else(|_| raw.try_reserve_exact(count))
                .map_err(|source| {
                    Error::with_source(
                        ErrorKind::ResourceLimit,
                        "decoded output allocation failed",
                        source,
                    )
                })?;
        }
        raw.extend_from_slice(&scratch[..count]);
        if hint == 0 {
            if input.pos != bytes.len() {
                return Err(bad("trailing frame bytes"));
            }
            break;
        }
        if count == 0 && before == input.pos {
            return Err(if remaining == 0 {
                limit("decoded frame budget exceeded")
            } else {
                bad("truncated or stalled frame")
            });
        }
    }
    if raw.is_empty() {
        return Err(bad("empty decoded source"));
    }
    Ok(raw)
}

pub(crate) fn wrapper(bytes: Bytes, decoded_length: u64, limits: &Limits) -> Result<Vec<u8>> {
    check(
        bytes.len() as u64,
        limits.max_frame_bytes,
        "encoded metadata budget exceeded",
    )?;
    check(
        decoded_length,
        limits.max_frame_bytes,
        "decoded metadata budget exceeded",
    )?;
    let Some((magic, payload)) = bytes.split_first_chunk::<4>() else {
        return Err(malformed("invalid metadata wrapper"));
    };
    let Some((size, frame)) = payload.split_first_chunk::<4>() else {
        return Err(malformed("invalid metadata wrapper"));
    };
    if *magic != WRAPPER_MAGIC.to_le_bytes() || frame.is_empty() {
        return Err(malformed("invalid metadata wrapper"));
    }
    if u64::from(u32::from_le_bytes(*size)) != frame.len() as u64 {
        return Err(malformed("metadata wrapper length mismatch"));
    }
    let raw = decode_with_length(frame, limits, Some(decoded_length)).map_err(|error| {
        if error.kind() == ErrorKind::MalformedFrame {
            error.with_kind(ErrorKind::MalformedMetadata)
        } else {
            error
        }
    })?;
    drop(bytes);
    if raw.len() as u64 != decoded_length {
        return Err(malformed("metadata decoded length mismatch"));
    }
    Ok(raw)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn encode(raw: &[u8], content_size: bool) -> Vec<u8> {
        let mut context = zstd_safe::CCtx::create();
        context
            .set_parameter(zstd_safe::CParameter::ChecksumFlag(true))
            .unwrap();
        context
            .set_parameter(zstd_safe::CParameter::ContentSizeFlag(content_size))
            .unwrap();
        let mut encoded = Vec::with_capacity(zstd_safe::compress_bound(raw.len()));
        context.compress2(&mut encoded, raw).unwrap();
        encoded
    }

    #[test]
    fn sized_decoder_can_be_reused_after_a_checksum_failure() {
        let encoded = encode(b"payload", true);
        let mut corrupt = encoded.clone();
        *corrupt.last_mut().unwrap() ^= 1;
        let limits = Limits::default();
        assert_eq!(
            decode(&corrupt, &limits).unwrap_err().kind(),
            ErrorKind::IntegrityFailure
        );
        assert_eq!(decode(&encoded, &limits).unwrap(), b"payload");
    }

    #[test]
    fn block_scan_resumes_at_split_headers_and_stops_at_the_checksum() {
        let limits = Limits::default();
        let encoded = encode(b"hi!!!", true);
        // Two raw bytes followed by a three-byte RLE block.
        let mut bytes = vec![
            0x28, 0xb5, 0x2f, 0xfd, 0x24, 5, 16, 0, 0, b'h', b'i', 27, 0, 0, b'!',
        ];
        bytes.extend_from_slice(encoded.last_chunk::<4>().unwrap());
        let size = bytes.len();
        bytes.extend_from_slice(&encoded);

        let mut scan = header(&bytes[..6], &limits, None).unwrap();
        assert!(matches!(
            scan.scan(&bytes[..8]),
            Ok(ControlFlow::Continue(9))
        ));
        assert!(matches!(
            scan.scan(&bytes[..12]),
            Ok(ControlFlow::Continue(14))
        ));
        let ControlFlow::Break(frame) = scan.scan(&bytes).unwrap() else {
            panic!("missing frame boundary");
        };
        assert_eq!(frame.encoded, size);
        assert_eq!(frame.decode(&bytes[..size], &limits).unwrap(), b"hi!!!");
        assert_eq!(
            decode(&bytes, &limits).unwrap_err().kind(),
            ErrorKind::MalformedFrame
        );
        for end in 0..size {
            assert_eq!(
                decode(&bytes[..end], &limits).unwrap_err().kind(),
                ErrorKind::MalformedFrame,
                "truncated at byte {end}"
            );
        }
    }

    #[test]
    fn block_scan_rejects_invalid_size_claims_before_decoding() {
        let limits = Limits::default();
        // A five-byte window with a reserved, oversized, or too short final block.
        for block in [7, 49, 9] {
            let bytes = [0x28, 0xb5, 0x2f, 0xfd, 0x24, 5, block, 0, 0];
            let mut scan = header(&bytes, &limits, None).unwrap();
            assert!(
                matches!(scan.scan(&bytes), Err(error) if error.kind() == ErrorKind::MalformedFrame)
            );
        }
    }

    #[test]
    fn output_limits_apply_to_frames_with_and_without_content_sizes() {
        for declared_size in [false, true] {
            for length in [8191, 8192, 8193, 16384, 16385] {
                let raw = vec![b'x'; length];
                let encoded = encode(&raw, declared_size);
                let limits = Limits {
                    max_frame_bytes: 16384,
                    ..Limits::default()
                };
                let result = decode(&encoded, &limits);
                if length as u64 <= limits.max_frame_bytes {
                    let decoded = result.unwrap();
                    assert_eq!(decoded, raw);
                    assert!(decoded.capacity() as u64 <= limits.max_frame_bytes);
                } else {
                    assert_eq!(result.unwrap_err().kind(), ErrorKind::ResourceLimit);
                }
            }
        }
    }

    #[test]
    fn metadata_length_bounds_output_even_without_a_frame_content_size() {
        let limits = Limits::default();
        for declared_size in [false, true] {
            for length in [8191, 8192, 8193] {
                let raw = vec![b'x'; length];
                let encoded = encode(&raw, declared_size);
                let mut wrapper_bytes = WRAPPER_MAGIC.to_le_bytes().to_vec();
                wrapper_bytes
                    .extend_from_slice(&u32::try_from(encoded.len()).unwrap().to_le_bytes());
                wrapper_bytes.extend_from_slice(&encoded);
                let result = wrapper(wrapper_bytes.into(), 8192, &limits);
                if length == 8192 {
                    assert_eq!(result.unwrap(), raw);
                } else {
                    assert_eq!(result.unwrap_err().kind(), ErrorKind::MalformedMetadata);
                }
            }
        }
    }

    #[test]
    fn frame_cap_bounds_window_even_when_input_and_output_fit() {
        let mut encoded = encode(&[0; 512], false);
        assert_eq!(encoded[4] & 32, 0, "test requires a window descriptor");
        encoded[5] = 8; // Advertise a 2 KiB window for a 512-byte output.
        let limits = Limits {
            max_frame_bytes: 1024,
            ..Limits::default()
        };
        assert!(encoded.len() < 1024);
        let error = decode(&encoded, &limits).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::ResourceLimit);
        assert_eq!(error.to_string(), "Zstandard window budget exceeded");
        let limits = Limits {
            max_frame_bytes: 2048,
            ..limits
        };
        assert_eq!(decode(&encoded, &limits).unwrap(), [0; 512],);
    }
}
