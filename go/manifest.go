package zstar

import (
	"io/fs"
	"math"
	"strconv"
	"strings"
	"time"
)

type descriptor struct {
	last                     string
	offset, encoded, decoded uint64
	attrs                    fields
}

// Page and descriptor extensions travel with members even after cache eviction.
type pageFields struct {
	fields, attrs fields
}

// Directory listings retain the header without retaining file extents.
// Keep attributes encoded until the caller asks for a public Header.
type storedHeader struct {
	Header
	attrs fields
}

type member struct {
	storedHeader
	extents []Extent
	index   *extentIndex
	page    *pageFields
}

// Only files spanning several extents need a binary search index.
type extentIndex struct {
	ends []uint64 // exclusive logical ends
}

// A small file usually has just one extent. Allocate it with the member
// so keeping one Entry alive never retains unrelated records on its page.
func makeMember(h Header, single bool) *member {
	if !single {
		return &member{Header: h}
	}
	m := &struct {
		member
		first [1]Extent
	}{}
	m.Header = h
	m.extents = m.first[:0]
	return &m.member
}

func decodedMember(h Header, n int) *member {
	if n <= 1 {
		m := makeMember(h, n == 1)
		m.extents = m.extents[:n]
		return m
	}
	// Allocate the index with its owner, keeping small members compact.
	m := &struct {
		member
		extentIndex
	}{}
	m.Header = h
	m.extents = make([]Extent, n)
	m.ends = make([]uint64, n)
	m.index = &m.extentIndex
	return &m.member
}

func (d *decoder) optional(depth uint32, required uint64) bool {
	n := d.value(depth, array)
	if n != required && n != required+1 {
		d.fail(ErrMalformedMetadata, "invalid tuple length")
	}
	return n == required+1
}

func (r *Reader) directory(raw []byte, f footer) error {
	limits := r.opts.Limits
	d := newDecoder(raw, limits)
	var hasVersion bool
	r.fields = d.fields(0, func(k string) bool {
		switch k {
		case "version":
			if d.number(1) != 1 {
				d.fail(ErrUnsupportedVersion, "manifest version")
			}
			hasVersion = true
		case "pages":
			n := d.list(1, limits.MaxPages)
			if n > len(d.buf)/5 {
				d.fail(ErrMalformedMetadata, "truncated descriptors")
				return true
			}
			r.pages = make([]descriptor, n)
			end, total := uint64(0), f.directorySize
			for i := range n {
				attr := d.optional(2, 4)
				p := descriptor{last: d.text(3), offset: d.number(3), encoded: d.number(3), decoded: d.number(3)}
				if attr {
					p.attrs = d.fields(3, nil)
				}
				if !validName(p.last) || i > 0 && p.last <= r.pages[i-1].last {
					d.fail(ErrMalformedMetadata, "invalid page separator")
				}
				if p.offset != end || p.encoded <= 8 || p.encoded > math.MaxUint32+8 ||
					p.encoded > f.directory-f.start-end || p.decoded == 0 || p.decoded > f.decoded-total {
					d.fail(ErrMalformedMetadata, "invalid page range")
				}
				if d.err != nil {
					break
				}
				end += p.encoded
				total += p.decoded
				r.pages[i] = p
			}
			if end != f.directory-f.start || total != f.decoded {
				d.fail(ErrMalformedMetadata, "metadata totals disagree")
			}
		default:
			return false
		}
		return true
	})
	if !hasVersion || r.pages == nil {
		d.fail(ErrMalformedMetadata, "incomplete directory")
	}
	return d.done()
}

func (r *Reader) parsePage(index int, raw []byte) ([]*member, error) {
	limits := r.opts.Limits
	d := newDecoder(raw, limits)
	ref := &r.pages[index]
	previous := ""
	if index > 0 {
		previous = r.pages[index-1].last
	}
	var entries []*member
	extra := d.fields(0, func(key string) bool {
		if key != "entries" {
			return false
		}
		n := d.list(1, limits.MaxEntries)
		if n == 0 || n > len(d.buf)/8 {
			d.fail(ErrMalformedMetadata, "empty or truncated page")
			return true
		}
		entries = make([]*member, 0, n)
		for range n {
			m := d.member(r.start, limits)
			if m.Name <= previous || m.Name > ref.last {
				d.fail(ErrMalformedMetadata, "entry outside page interval or out of order")
			}
			if d.err != nil {
				break
			}
			previous = m.Name
			entries = append(entries, m)
		}
		return true
	})
	if previous != ref.last {
		d.fail(ErrMalformedMetadata, "missing final entry")
	}
	if err := d.done(); err != nil {
		return nil, err
	}
	if len(extra) > 0 || len(ref.attrs) > 0 {
		page := &pageFields{extra, ref.attrs}
		for _, m := range entries {
			m.page = page
		}
	}
	return entries, nil
}

func (d *decoder) member(start uint64, limits Limits) *member {
	hasAttrs := d.optional(2, 7)
	h := Header{Name: d.text(3)}
	switch d.number(3) {
	case 0:
	case 2:
		h.Mode = fs.ModeSymlink
	case 5:
		h.Mode = fs.ModeDir
	default:
		d.fail(ErrMalformedMetadata, "unknown member kind")
	}
	mode := d.number(3)
	if mode > 0o7777 {
		d.fail(ErrMalformedMetadata, "invalid Unix mode")
	}
	h.Mode |= fs.FileMode(mode) & fs.ModePerm
	if mode&0o4000 != 0 {
		h.Mode |= fs.ModeSetuid
	}
	if mode&0o2000 != 0 {
		h.Mode |= fs.ModeSetgid
	}
	if mode&0o1000 != 0 {
		h.Mode |= fs.ModeSticky
	}
	h.UID = d.number(3)
	h.GID = d.number(3)
	h.ModTime = time.Unix(0, d.signed(3)).UTC()
	n := d.list(3, limits.MaxExtents)
	if n > len(d.buf)/3 || !h.Mode.IsRegular() && n != 0 {
		d.fail(ErrMalformedMetadata, "invalid extent count")
		return &member{}
	}
	m := decodedMember(h, n)
	var sparse, external, unaligned bool
	var run uint64
	for i := range n {
		x := d.extent(start, limits.MaxFrameBytes)
		if x.Length > math.MaxUint64-m.Size {
			d.fail(ErrMalformedMetadata, "file size overflow")
		}
		if d.err != nil {
			return m
		}
		if x.Kind == Zero {
			sparse = true
		} else {
			external = external || x.Kind == External
			if i > 0 && m.extents[i-1].Kind == Zero {
				unaligned = unaligned || run%512 != 0
				run = 0
			}
			run += x.Length
		}
		m.Size += x.Length
		m.extents[i] = x
		if n > 1 {
			m.index.ends[i] = m.Size
		}
	}
	if sparse && !external && (m.Size > math.MaxInt64 || unaligned) {
		d.fail(ErrMalformedMetadata, "invalid sparse size or run alignment")
	}
	if hasAttrs {
		m.attrs = d.fields(3, func(key string) bool {
			if key != "linkname" || m.Mode.Type() != fs.ModeSymlink {
				return false
			}
			m.Linkname = d.text(4)
			return true
		})
	}
	if !m.valid() {
		d.fail(ErrMalformedMetadata, "invalid name or member metadata")
	}
	return m
}

func decimal(s string) (uint64, bool) {
	if s == "" || len(s) > 1 && s[0] == '0' {
		return 0, false
	}
	n, err := strconv.ParseUint(s, 10, 64)
	return n, err == nil
}

func (d *decoder) extent(start, limit uint64) Extent {
	hasOffset := d.optional(4, 2)
	raw := d.textBytes(5)
	source := string(raw)
	x := Extent{Length: d.number(5)}
	if hasOffset {
		x.Offset = d.number(5)
		if x.Offset == 0 {
			d.fail(ErrMalformedMetadata, "explicit zero offset")
		}
	}
	switch {
	case source == "zero:":
		x.Kind = Zero
	case strings.HasPrefix(source, localPrefix):
		size, pos, sep := strings.Cut(source[len(localPrefix):], "@")
		var okSize, okPos bool
		x.FrameSize, okSize = decimal(size)
		x.FrameOffset, okPos = decimal(pos)
		if !sep || !okSize || !okPos {
			d.fail(ErrMalformedMetadata, "invalid local URN")
		}
	default:
		x.Kind = External
		x.Locator = string(raw) // Only external locators outlive the decoder.
	}
	if !x.valid() {
		d.fail(ErrMalformedMetadata, "invalid extent")
		return x
	}
	if x.Kind == Local {
		if x.FrameSize > limit || x.Offset+x.Length > limit {
			d.fail(ErrLimit, "local extent exceeds frame limit")
		}
		if x.FrameOffset+x.FrameSize > start {
			d.fail(ErrMalformedMetadata, "frame outside data region")
		}
	}
	return x
}

func decimalWidth(n uint64) uint64 {
	width := uint64(1)
	for n >= 10 {
		width++
		n /= 10
	}
	return width
}

func (x Extent) internalSize() uint64 {
	if x.Kind == Zero {
		return uint64(len("zero:"))
	}
	return uint64(len(localPrefix)+1) + decimalWidth(x.FrameSize) + decimalWidth(x.FrameOffset)
}

// Local URNs and zero markers need no escaping in a tar pointer.
func (x Extent) encodeLocator(dst []byte) []byte {
	if x.Kind == Zero {
		return append(dst, "zero:"...)
	}
	dst = append(dst, localPrefix...)
	dst = strconv.AppendUint(dst, x.FrameSize, 10)
	dst = append(dst, '@')
	return strconv.AppendUint(dst, x.FrameOffset, 10)
}
