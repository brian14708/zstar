package zstar

import (
	"bytes"
	"math"
	"slices"
	"strings"
)

// Verify scans the full manifest and all data frames, checking the tar
// headers, payload positions, sparse maps, external pointers and end records.
// It retains the manifest for the scan and never resolves external content.
func (r *Reader) Verify() error {
	members := make(map[string]*member)
	stream := tarStream{reader: r, pointers: make(map[frameID]uint64)}
	var logical uint64
	for e, err := range r.Entries() {
		if err != nil {
			return err
		}
		m := e.m
		if m.Size > math.MaxUint64-logical {
			return problem(ErrMalformedMetadata, "logical size overflow")
		}
		logical += m.Size
		if m.hasExternal() {
			for _, x := range m.extents {
				if x.Kind == Local {
					id := frameID{x.FrameOffset, x.FrameSize}
					stream.pointers[id] = max(stream.pointers[id], x.Offset+x.Length)
				}
			}
		}
		members[m.Name] = m
	}
	// Physical order is independent of path order. Remove each match to
	// enforce one-to-one correspondence in both directions.
	for len(members) > 0 {
		var h tarFields
		if err := stream.header(&h); err != nil {
			return err
		}
		name := h.path
		if h.kind == '5' {
			var ok bool
			if name, ok = strings.CutSuffix(name, "/"); !ok {
				return problem(ErrMalformedMetadata, "missing directory slash")
			}
		}
		m := members[name]
		if m == nil {
			return problem(ErrMalformedMetadata, "unexpected or duplicate tar member")
		}
		delete(members, name)
		if err := stream.member(&h, m); err != nil {
			return named("verify", name, err)
		}
		if err := stream.expect(padding(h.size)); err != nil {
			return err
		}
	}
	if err := stream.expect(tarEnd[:]); err != nil {
		return err
	}
	if stream.cursor != len(stream.raw) || stream.pos != r.start {
		return problem(ErrMalformedMetadata, "trailing tar data")
	}
	if len(stream.pointers) != 0 {
		return problem(ErrMalformedMetadata, "pointer does not select a complete data frame")
	}
	return r.check()
}

func (m *member) hasExternal() bool {
	return slices.ContainsFunc(m.extents, func(x Extent) bool { return x.Kind == External })
}

func (s *tarStream) header(h *tarFields) error {
	var block [blockSize]byte
	if err := s.read(block[:]); err != nil {
		return err
	}
	if err := h.parse(&block); err != nil || h.kind != 'x' {
		return err
	}
	if h.size > min(max(s.reader.opts.Limits.MaxFrameBytes, 64<<10), math.MaxInt) {
		return problem(ErrLimit, "PAX record budget exceeded")
	}
	raw := make([]byte, h.size)
	if err := s.read(raw); err != nil {
		return err
	}
	if err := s.expect(padding(h.size)); err != nil {
		return err
	}
	if err := s.read(block[:]); err != nil {
		return err
	}
	if err := h.parse(&block); err != nil {
		return err
	}
	return h.apply(raw)
}

func (s *tarStream) member(h *tarFields, m *member) error {
	external := m.hasExternal()
	sparse := !external && slices.ContainsFunc(m.extents, func(x Extent) bool { return x.Kind == Zero })
	if !h.matches(m, sparse) {
		return problem(ErrMalformedMetadata, "tar header disagrees with manifest")
	}
	if external {
		remaining := h.size
		for line := range m.pointerLines {
			if uint64(len(line)) > remaining {
				return problem(ErrMalformedMetadata, "incorrect pointer size")
			}
			if err := s.expect(line); err != nil {
				return err
			}
			remaining -= uint64(len(line))
		}
		if remaining != 0 {
			return problem(ErrMalformedMetadata, "incorrect pointer size")
		}
		return nil
	}
	if sparse {
		var stored uint64
		for _, x := range m.extents {
			if x.Kind == Local {
				stored += x.Length
			}
		}
		if h.size < stored {
			return problem(ErrMalformedMetadata, "insufficient sparse payload")
		}
		if err := s.sparseMap(m, h.size-stored); err != nil {
			return err
		}
	} else if h.size != m.Size {
		return problem(ErrMalformedMetadata, "tar size disagrees with manifest")
	}
	for _, x := range m.extents {
		if x.Kind == Local {
			if err := s.local(x); err != nil {
				return err
			}
		}
	}
	return nil
}

// A tar run may cover only part of a local extent or span several.
// Consume the ordered manifest selections without expanding holes.
type sparseCursor struct {
	extents        []Extent
	pos, remaining uint64
}

func (c *sparseCursor) next() bool {
	for c.remaining == 0 && len(c.extents) > 0 {
		x := c.extents[0]
		c.extents = c.extents[1:]
		if x.Kind == Zero {
			c.pos += x.Length
		} else {
			c.remaining = x.Length
		}
	}
	return c.remaining != 0
}

func (c *sparseCursor) consume(start, length uint64) bool {
	for length > 0 {
		if !c.next() || start != c.pos {
			return false
		}
		n := min(length, c.remaining)
		c.remaining -= n
		c.pos += n
		start += n
		length -= n
	}
	return true
}

// Stream the GNU sparse map a block at a time. The declared count never
// controls allocation and decimal numbers can cross block boundaries.
func (s *tarStream) sparseMap(m *member, size uint64) error {
	if size%blockSize != 0 {
		return problem(ErrMalformedMetadata, "unaligned sparse map")
	}
	runs := sparseCursor{extents: m.extents}
	var pairs, start, previous, number uint64
	var digits, haveStart bool
	var block [blockSize]byte
	for size > 0 {
		if err := s.read(block[:]); err != nil {
			return err
		}
		size -= blockSize
		for i, b := range block {
			if b >= '0' && b <= '9' {
				digit := uint64(b - '0')
				if number > (math.MaxUint64-digit)/10 {
					return problem(ErrMalformedMetadata, "sparse number overflow")
				}
				number = number*10 + digit
				digits = true
				continue
			}
			if b != '\n' || !digits {
				return problem(ErrMalformedMetadata, "invalid sparse map line")
			}
			n := number
			number, digits = 0, false
			if pairs == 0 {
				if n == 0 {
					return problem(ErrMalformedMetadata, "empty sparse map")
				}
				pairs = n
				continue
			}
			if !haveStart {
				start, haveStart = n, true
				continue
			}
			haveStart = false
			pairs--
			if n == 0 {
				if pairs != 0 || start != m.Size {
					return problem(ErrMalformedMetadata, "invalid sparse end marker")
				}
			} else if previous%blockSize != 0 || !runs.consume(start, n) {
				return problem(ErrMalformedMetadata, "sparse map disagrees with manifest")
			}
			previous = n
			if pairs == 0 {
				if size != 0 || start+n != m.Size || runs.next() || !bytes.Equal(block[i+1:], tarEnd[:blockSize-i-1]) {
					return problem(ErrMalformedMetadata, "inconsistent sparse map or padding")
				}
				return nil
			}
		}
	}
	return problem(ErrMalformedMetadata, "incomplete sparse map")
}
