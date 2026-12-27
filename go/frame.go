package zstar

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"sync"

	"github.com/klauspost/compress/zstd"
)

const (
	wrapperMagic = 0x184d2a5e
	footerMagic  = 0x184d2a5f
	footerSize   = 44
	signature    = "Z*01"
)

type footer struct {
	start, directory, end  uint64
	decoded, directorySize uint64
}

func parseFooter(data []byte, size uint64) (footer, error) {
	le := binary.LittleEndian
	if len(data) != footerSize || size < footerSize || le.Uint32(data) != footerMagic {
		return footer{}, ErrNotZstar
	}
	if string(data[40:]) != signature {
		if string(data[40:42]) == "Z*" && data[42]-'0' < 10 && data[43]-'0' < 10 {
			return footer{}, ErrUnsupportedVersion
		}
		return footer{}, ErrNotZstar
	}
	end := size - footerSize
	total, decoded := le.Uint64(data[8:]), le.Uint64(data[16:])
	dir, raw := le.Uint64(data[24:]), le.Uint64(data[32:])
	if le.Uint32(data[4:]) != 36 || total >= end || dir > total || dir <= 8 || dir > math.MaxUint32+8 || raw == 0 || raw > decoded {
		return footer{}, ErrMalformedFooter
	}
	return footer{start: end - total, directory: end - dir, end: end, decoded: decoded, directorySize: raw}, nil
}

func (f footer) encode() []byte {
	le := binary.LittleEndian
	b := make([]byte, footerSize)
	le.PutUint32(b, footerMagic)
	le.PutUint32(b[4:], 36)
	le.PutUint64(b[8:], f.end-f.start)
	le.PutUint64(b[16:], f.decoded)
	le.PutUint64(b[24:], f.end-f.directory)
	le.PutUint64(b[32:], f.directorySize)
	copy(b[40:], signature)
	return b
}

func newFrameDecoder(limit uint64) (*zstd.Decoder, error) {
	// The codec rounds tiny windows up to 1 KiB internally. Check the
	// actual advertised size separately, including single-segment frames.
	budget := max(1024, min(limit, math.MaxInt))
	return zstd.NewReader(nil, zstd.WithDecoderConcurrency(1),
		zstd.WithDecoderMaxMemory(budget), zstd.WithDecoderMaxWindow(min(budget, 1<<31)))
}

// DecodeAll is stateless. Reuse its workspace across independent frames
// and readers, keeping custom decoder limits private to their reader.
var defaultDecoders sync.Pool

func (r *Reader) decompress(data, dst []byte) ([]byte, error) {
	if r.codec != nil {
		return r.codec.DecodeAll(data, dst)
	}
	codec, ok := defaultDecoders.Get().(*zstd.Decoder)
	if !ok {
		var err error
		codec, err = newFrameDecoder(defaultFrameLimit)
		if err != nil {
			return nil, err
		}
	}
	raw, err := codec.DecodeAll(data, dst)
	defaultDecoders.Put(codec)
	return raw, err
}

func (r *Reader) loadFrame(id frameID, f *decodedFrame) (*decodedFrame, error) {
	if f == nil {
		var ok bool
		if f, ok = frameBuffers.Get().(*decodedFrame); !ok {
			f = &decodedFrame{}
		}
	}
	f.id = id
	var err error
	f.input, err = r.fetch(f.input, id.offset, id.size)
	if err != nil {
		return nil, err
	}
	f.raw, err = r.decode(f.input, f.raw[:0], 0)
	if err != nil {
		return nil, err
	}
	return f, nil
}

// expected is nonzero for metadata and includes only the decoded CBOR.
func (r *Reader) decode(data, dst []byte, expected uint64) ([]byte, error) {
	limit := r.opts.Limits.MaxFrameBytes
	if uint64(len(data)) > limit || expected > limit || expected > math.MaxInt {
		return nil, ErrLimit
	}
	bad := ErrMalformedFrame
	if expected != 0 {
		bad = ErrMalformedMetadata
		if len(data) <= 8 || binary.LittleEndian.Uint32(data) != wrapperMagic ||
			uint64(binary.LittleEndian.Uint32(data[4:])) != uint64(len(data)-8) {
			return nil, problem(bad, "invalid metadata wrapper")
		}
		data = data[8:]
	}
	data, size, err := r.scanFrame(data, expected, bad, nil)
	if err != nil {
		return nil, err
	}
	return r.decodeFrame(data, dst, size, bad)
}

// DecodeAll accepts concatenated and skippable frames. Walk the blocks once
// to isolate a checksummed frame. Indexed reads supply the exact bytes.
// Verification supplies the header and grows the prefix with peek.
func (r *Reader) scanFrame(data []byte, expected uint64, bad error, peek func(uint64) ([]byte, error)) ([]byte, uint64, error) {
	limit := r.opts.Limits.MaxFrameBytes
	var h zstd.Header
	if err := h.Decode(data); err != nil {
		return nil, 0, fmt.Errorf("%w: %w", bad, err)
	}
	if h.Skippable || !h.HasCheckSum || h.DictionaryID != 0 {
		return nil, 0, problem(bad, "invalid Zstandard frame header")
	}
	window := h.WindowSize
	if h.SingleSegment {
		window = h.FrameContentSize
	}
	if window > limit || window > 1<<31 || h.FrameContentSize > min(limit, math.MaxInt) {
		return nil, 0, problem(ErrLimit, "frame size or window")
	}
	if h.HasFCS && (h.FrameContentSize == 0 || (expected != 0 && h.FrameContentSize != expected)) {
		return nil, 0, problem(bad, "incorrect frame content size")
	}
	// Reject impossible size claims before allocating a destination.
	size := max(h.FrameContentSize, expected)
	need, maxBlock := size, min(window, 128<<10)
	pos := uint64(h.HeaderSize)
	for {
		if peek != nil {
			var err error
			data, err = peek(pos + 3)
			if err != nil {
				return nil, 0, err
			}
		} else if pos+3 > uint64(len(data)) {
			return nil, 0, problem(bad, "truncated block header")
		}
		header := uint64(data[pos]) | uint64(data[pos+1])<<8 | uint64(data[pos+2])<<16
		length := header >> 3
		if length > maxBlock {
			return nil, 0, problem(bad, "oversized block")
		}
		decoded := length
		switch header >> 1 & 3 {
		case 1:
			length = 1 // RLE stores one repeated byte.
		case 2:
			decoded = maxBlock
		case 3:
			return nil, 0, problem(bad, "reserved block type")
		}
		need -= min(need, decoded)
		pos += 3 + length
		if header&1 != 0 {
			break
		}
	}
	if need != 0 {
		return nil, 0, problem(bad, "impossible decoded length")
	}
	pos += 4 // checksum
	if peek != nil {
		frame, err := peek(pos)
		return frame, size, err
	}
	if pos != uint64(len(data)) {
		return nil, 0, problem(bad, "expected one complete Zstandard frame")
	}
	return data, size, nil
}

func (r *Reader) decodeFrame(data, dst []byte, size uint64, bad error) ([]byte, error) {
	// Exact capacity keeps frames at the configured limit eligible for sharing
	// and avoids rounding every power-of-two allocation up a size class.
	if size != 0 && size <= uint64(max(0, r.opts.MaxCachedFrameBytes)) && int64(cap(dst)) > r.opts.MaxCachedFrameBytes {
		dst = nil
	}
	if uint64(cap(dst)) < size {
		dst = make([]byte, 0, size)
	}
	raw, err := r.decompress(data, dst)
	if err != nil {
		switch {
		case errors.Is(err, zstd.ErrCRCMismatch):
			bad = ErrChecksum
		case errors.Is(err, zstd.ErrDecoderSizeExceeded), errors.Is(err, zstd.ErrWindowSizeExceeded):
			bad = ErrLimit
		}
		return nil, fmt.Errorf("%w: %w", bad, err)
	}
	if uint64(len(raw)) > r.opts.Limits.MaxFrameBytes {
		return nil, ErrLimit
	}
	if len(raw) == 0 || size != 0 && uint64(len(raw)) != size {
		return nil, problem(bad, "incorrect decoded length")
	}
	return raw, nil
}
