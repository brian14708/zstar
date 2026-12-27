package zstar

import (
	"bytes"
	"math"
	"slices"
)

// Walk data frames from byte zero. A tar record can straddle any number of
// frames. Only a pointer can select bytes from a past or future frame.
type tarStream struct {
	reader   *Reader
	pointers map[frameID]uint64 // maximum selected end by frame
	pos      uint64             // encoded position of next frame
	encoded  []byte
	next     int
	frame    frameID
	raw      []byte
	cursor   int
}

// Buffer adjacent small frames in one request. Keep the encoded frame
// contiguous for the same checksummed decoder used by indexed reads.
func (s *tarStream) peek(need uint64) ([]byte, error) {
	limit := min(s.reader.opts.Limits.MaxFrameBytes, math.MaxInt)
	left := s.reader.start - s.pos
	if need > limit {
		return nil, ErrLimit
	}
	if need > left {
		return nil, problem(ErrMalformedFrame, "truncated data frame")
	}
	have := len(s.encoded) - s.next
	if uint64(have) < need {
		copy(s.encoded, s.encoded[s.next:])
		s.next = 0
		n := min(max(need-uint64(have), 128<<10), min(left, limit)-uint64(have))
		s.encoded = slices.Grow(s.encoded[:have], int(n))[:have+int(n)]
		if err := s.reader.read(s.encoded[have:len(s.encoded):len(s.encoded)], s.pos+uint64(have)); err != nil {
			return nil, err
		}
	}
	return s.encoded[s.next : s.next+int(need)], nil
}

func (s *tarStream) nextFrame() error {
	if s.cursor < len(s.raw) {
		return nil
	}
	if s.pos == s.reader.start {
		return problem(ErrMalformedMetadata, "truncated tar stream")
	}
	// A full header with a four-byte dictionary ID can occupy 18 bytes.
	b, err := s.peek(min(18, s.reader.start-s.pos, s.reader.opts.Limits.MaxFrameBytes))
	if err != nil {
		return err
	}
	frame, decoded, err := s.reader.scanFrame(b, 0, ErrMalformedFrame, s.peek)
	if err != nil {
		return err
	}
	s.raw, err = s.reader.decodeFrame(frame, s.raw[:0], decoded, ErrMalformedFrame)
	if err != nil {
		return err
	}
	size := uint64(len(frame))
	s.frame = frameID{s.pos, size}
	if end, ok := s.pointers[s.frame]; ok {
		if end > uint64(len(s.raw)) {
			return problem(ErrMalformedMetadata, "pointer exceeds decoded frame")
		}
		delete(s.pointers, s.frame)
	}
	s.pos += size
	s.next += int(size)
	s.cursor = 0
	return nil
}

func (s *tarStream) local(x Extent) error {
	if err := s.nextFrame(); err != nil {
		return err
	}
	if x.FrameOffset != s.frame.offset || x.FrameSize != s.frame.size ||
		x.Offset != uint64(s.cursor) || x.Length > uint64(len(s.raw)-s.cursor) {
		return problem(ErrMalformedMetadata, "manifest extent does not cover the tar payload")
	}
	s.cursor += int(x.Length)
	return nil
}

func (s *tarStream) read(b []byte) error {
	for len(b) > 0 {
		if err := s.nextFrame(); err != nil {
			return err
		}
		n := copy(b, s.raw[s.cursor:])
		s.cursor += n
		b = b[n:]
	}
	return nil
}

func (s *tarStream) expect(b []byte) error {
	for len(b) > 0 {
		if err := s.nextFrame(); err != nil {
			return err
		}
		n := min(len(b), len(s.raw)-s.cursor)
		if !bytes.Equal(b[:n], s.raw[s.cursor:s.cursor+n]) {
			return problem(ErrMalformedMetadata, "incorrect tar pointer, padding, or end records")
		}
		s.cursor += n
		b = b[n:]
	}
	return nil
}
