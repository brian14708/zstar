package zstar

import (
	"io/fs"
	"maps"
	"reflect"
	"slices"
	"strings"
	"unicode/utf8"
)

// Attributes holds optional member metadata. Names start with "x-". Values
// are bool, integer, string, []byte, []any, or map[string]any. Nested map
// keys can be any UTF-8 string. A writer snapshots values before reading data.
// Nonnegative integers decode as uint64 and negative ones as int64.
type Attributes map[string]any

// Each call owns its buffers, including nested byte strings.
func (h storedHeader) decode() Header {
	if len(h.attrs) == 0 {
		return h.Header
	}
	h.Attributes = make(Attributes, len(h.attrs))
	for key, v := range h.attrs {
		d := decoder{buf: []byte(v.raw), items: v.items, depth: v.depth}
		h.Attributes[key] = d.attributeValue(0)
	}
	return h.Header
}

func (d *decoder) attributeValue(depth uint32) any {
	kind, n := d.head(depth)
	switch kind {
	case unsigned:
		return n
	case negative:
		return ^int64(n)
	case simple:
		return n == 21
	case textString:
		return string(d.take(n))
	case byteString:
		return slices.Clip(d.take(n))
	case array:
		items := make([]any, n)
		for i := range items {
			items[i] = d.attributeValue(depth + 1)
		}
		return items
	case object:
		items := make(map[string]any, n)
		for range n {
			key := d.text(depth + 1)
			items[key] = d.attributeValue(depth + 1)
		}
		return items
	default:
		panic("invalid internal extension type")
	}
}

// Keep accounting on the same path as encoding, including map keys.
type attributeEncoder struct {
	encoded
	remaining uint64
	maxBytes  uint64
	maxDepth  uint32
	peak      uint32
}

func (b *attributeEncoder) value(v any, depth uint32) error {
	if depth > b.maxDepth || b.remaining == 0 || uint64(len(b.encoded)) >= b.maxBytes {
		return ErrLimit
	}
	b.remaining--
	b.peak = max(b.peak, depth)
	switch x := v.(type) {
	case bool:
		if x {
			b.head(simple, 21)
		} else {
			b.head(simple, 20)
		}
	case uint, uint8, uint16, uint32, uint64:
		b.head(unsigned, reflect.ValueOf(x).Uint())
	case int, int8, int16, int32, int64:
		n := reflect.ValueOf(x).Int()
		if n < 0 {
			b.head(negative, uint64(^n))
		} else {
			b.head(unsigned, uint64(n))
		}
	case string:
		if !utf8.ValidString(x) {
			return problem(fs.ErrInvalid, "invalid UTF-8 in an extension")
		}
		if uint64(len(x)) > b.maxBytes-uint64(len(b.encoded)) {
			return ErrLimit
		}
		b.text(x)
	case []byte:
		if uint64(len(x)) > b.maxBytes-uint64(len(b.encoded)) {
			return ErrLimit
		}
		b.head(byteString, uint64(len(x)))
		b.encoded = append(b.encoded, x...)
	case []any:
		b.head(array, uint64(len(x)))
		for _, item := range x {
			if err := b.value(item, depth+1); err != nil {
				return err
			}
		}
	case map[string]any:
		if uint64(len(x)) > b.remaining/2 {
			return ErrLimit
		}
		b.head(object, uint64(len(x)))
		for _, key := range slices.Sorted(maps.Keys(x)) {
			if err := b.value(key, depth+1); err != nil {
				return err
			}
			if err := b.value(x[key], depth+1); err != nil {
				return err
			}
		}
	default:
		return problem(fs.ErrInvalid, "unsupported extension value")
	}
	if uint64(len(b.encoded)) > b.maxBytes {
		return ErrLimit
	}
	return nil
}

func (w *Writer) encodeAttributes(attrs Attributes) (fields, error) {
	if len(attrs) == 0 {
		return nil, nil
	}
	limits := w.opts.Limits
	b := attributeEncoder{remaining: limits.MaxItems, maxBytes: min(limits.MaxFrameBytes, w.opts.MaxStagingBytes-w.staged), maxDepth: limits.MaxDepth}
	if uint64(len(attrs)) > b.remaining/2 {
		return nil, ErrLimit
	}
	result := make(fields, len(attrs))
	for key, value := range attrs {
		if !strings.HasPrefix(key, "x-") || !utf8.ValidString(key) {
			return nil, problem(fs.ErrInvalid, "expected UTF-8 extension name starting with x-")
		}
		if b.remaining == 0 || uint64(len(key)) > b.maxBytes {
			return nil, ErrLimit
		}
		b.remaining--
		b.maxBytes -= uint64(len(key))
		before := b.remaining
		b.encoded = b.encoded[:0]
		b.peak = 0
		if err := b.value(value, 0); err != nil {
			return nil, err
		}
		result[key] = attribute{raw: string(b.encoded), items: before - b.remaining, depth: b.peak}
		b.maxBytes -= uint64(len(b.encoded))
	}
	return result, nil
}
