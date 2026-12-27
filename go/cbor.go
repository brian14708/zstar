package zstar

import (
	"encoding/binary"
	"maps"
	"math"
	"slices"
	"strings"
	"unicode/utf8"
)

// Only the definite-length subset used by the manifest is supported.
// The same cursor reads schema values and arbitrary nested extension data.
const (
	unsigned byte = iota
	negative
	byteString
	textString
	array
	object
	tag
	simple
)

type decoder struct {
	buf   []byte
	items uint64
	depth uint32
	peak  uint32
	err   error
}

func newDecoder(raw []byte, limits Limits) *decoder {
	return &decoder{buf: raw, items: limits.MaxItems, depth: limits.MaxDepth}
}

// Keep the first error. Once set, reads consume no more input and containers
// report zero elements. Each top-level decode must end with done().
func (d *decoder) fail(kind error, why string) {
	if d.err == nil {
		d.err = problem(kind, why)
	}
}

func (d *decoder) done() error {
	if len(d.buf) > 0 {
		d.fail(ErrMalformedMetadata, "trailing CBOR bytes")
	}
	return d.err
}

func (d *decoder) take(n uint64) []byte {
	if d.err != nil {
		return nil
	}
	if n > uint64(len(d.buf)) {
		d.fail(ErrMalformedMetadata, "truncated CBOR")
		return nil
	}
	b := d.buf[:n]
	d.buf = d.buf[n:]
	return b
}

func (d *decoder) head(depth uint32) (byte, uint64) {
	if d.err != nil {
		return 0, 0
	}
	if d.items == 0 || depth > d.depth {
		d.fail(ErrLimit, "CBOR item or depth budget")
		return 0, 0
	}
	d.items--
	d.peak = max(d.peak, depth)
	if len(d.buf) == 0 {
		d.fail(ErrMalformedMetadata, "missing CBOR item")
		return 0, 0
	}
	initial := d.buf[0]
	d.buf = d.buf[1:]
	kind, info := initial>>5, initial&31
	if info > 27 || kind == tag || (kind == simple && info != 20 && info != 21) {
		d.fail(ErrMalformedMetadata, "unsupported CBOR value")
		return 0, 0
	}
	n := uint64(info)
	if info >= 24 {
		n = 0
		for _, b := range d.take(1 << (info - 24)) {
			n = n<<8 | uint64(b)
		}
	}
	if kind == negative && n > math.MaxInt64 {
		d.fail(ErrMalformedMetadata, "negative integer outside int64")
	}
	return kind, n
}

func (d *decoder) value(depth uint32, want byte) uint64 {
	kind, n := d.head(depth)
	if kind != want {
		d.fail(ErrMalformedMetadata, "unexpected CBOR type")
		return 0
	}
	return n
}

func (d *decoder) number(depth uint32) uint64 { return d.value(depth, unsigned) }

func (d *decoder) signed(depth uint32) int64 {
	kind, n := d.head(depth)
	if kind == negative {
		return ^int64(n)
	}
	if kind != unsigned || n > math.MaxInt64 {
		d.fail(ErrMalformedMetadata, "expected signed timestamp")
	}
	return int64(n)
}

func (d *decoder) textBytes(depth uint32) []byte {
	raw := d.take(d.value(depth, textString))
	if !utf8.Valid(raw) {
		d.fail(ErrMalformedMetadata, "invalid UTF-8")
	}
	return raw
}

func (d *decoder) text(depth uint32) string { return string(d.textBytes(depth)) }

// Check cardinality against both remaining budgets before using it as an
// allocation size. One map pair needs at least two CBOR items and bytes.
func (d *decoder) count(kind byte, n, limit uint64) int {
	per := uint64(1)
	if kind == object {
		per = 2
	}
	if n > limit || n > d.items/per {
		d.fail(ErrLimit, "manifest item count")
		return 0
	}
	if n > uint64(len(d.buf))/per {
		d.fail(ErrMalformedMetadata, "truncated container")
		return 0
	}
	return int(n)
}

func (d *decoder) list(depth uint32, limit uint64) int {
	return d.count(array, d.value(depth, array), limit)
}

// Schema maps may contain recognized fields and x- extensions. In a nested
// extension map all UTF-8 text keys are allowed. Compare decoded keys, since
// the same key can have multiple legal CBOR length encodings.
func (d *decoder) fields(depth uint32, known func(string) bool) fields {
	n := d.count(object, d.value(depth, object), math.MaxUint64)
	if n == 0 {
		d.fail(ErrMalformedMetadata, "empty manifest map")
	}
	seen := make(map[string]bool)
	var result fields
	for range n {
		key := d.text(depth + 1)
		if d.err != nil {
			break
		}
		if seen[key] {
			d.fail(ErrMalformedMetadata, "duplicate map key")
			break
		}
		seen[key] = true
		if known != nil && known(key) {
			continue
		}
		if !strings.HasPrefix(key, "x-") {
			d.fail(ErrMalformedMetadata, "unknown manifest key")
			break
		}
		if result == nil {
			result = make(fields)
		}
		var value encoded
		d.peak = depth + 1
		before := d.items
		d.extension(depth+1, &value)
		result[key] = attribute{string(value), before - d.items, d.peak - (depth + 1)}
	}
	return result
}

// Canonicalize extension values for semantic comparison across archives.
// These private strings hold encoded CBOR, including arbitrary byte strings.
type fields map[string]attribute

// Account for map storage in addition to the encoded key and value bytes.
const attributeOverhead = 128

// Counts let a copy enforce tighter output limits without decoding the
// extension again. Depth is relative to the root of the encoded value.
type attribute struct {
	raw   string
	items uint64
	depth uint32
}

func (d *decoder) extension(depth uint32, out *encoded) {
	kind, n := d.head(depth)
	if d.err != nil {
		return
	}
	out.head(kind, n)
	switch kind {
	case byteString, textString:
		data := d.take(n)
		if kind == textString && !utf8.Valid(data) {
			d.fail(ErrMalformedMetadata, "invalid UTF-8")
		}
		*out = append(*out, data...)
	case array:
		for range d.count(kind, n, math.MaxUint64) {
			d.extension(depth+1, out)
			if d.err != nil {
				return
			}
		}
	case object:
		entries := make(fields)
		for range d.count(kind, n, math.MaxUint64) {
			key := d.text(depth + 1)
			if _, ok := entries[key]; ok {
				d.fail(ErrMalformedMetadata, "duplicate extension key")
				return
			}
			var v encoded
			d.extension(depth+1, &v)
			if d.err != nil {
				return
			}
			entries[key] = attribute{raw: string(v)}
		}
		out.fields(entries)
	}
}

type encoded []byte

func (b *encoded) head(kind byte, n uint64) {
	lead := kind << 5
	switch {
	case n < 24:
		*b = append(*b, lead|byte(n))
	case n <= math.MaxUint8:
		*b = append(*b, lead|24, byte(n))
	case n <= math.MaxUint16:
		*b = binary.BigEndian.AppendUint16(append(*b, lead|25), uint16(n))
	case n <= math.MaxUint32:
		*b = binary.BigEndian.AppendUint32(append(*b, lead|26), uint32(n))
	default:
		*b = binary.BigEndian.AppendUint64(append(*b, lead|27), n)
	}
}

func (b *encoded) text(s string) {
	b.head(textString, uint64(len(s)))
	*b = append(*b, s...)
}

func (b *encoded) fields(f fields) {
	for _, k := range slices.Sorted(maps.Keys(f)) {
		b.text(k)
		*b = append(*b, f[k].raw...)
	}
}
