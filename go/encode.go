package zstar

import (
	"io"
	"maps"
	"math"
)

// The same schema emits bytes and measures pages before any finalization
// I/O. Counting includes the array length widths at page boundaries.
type manifestEncoder struct {
	out         *encoded
	size, items uint64
	depth       uint32
}

func argumentSize(n uint64) uint64 {
	switch {
	case n < 24:
		return 1
	case n <= math.MaxUint8:
		return 2
	case n <= math.MaxUint16:
		return 3
	case n <= math.MaxUint32:
		return 5
	default:
		return 9
	}
}

func (b *manifestEncoder) head(depth uint32, kind byte, n uint64) {
	if b.out != nil {
		b.out.head(kind, n)
		return
	}
	b.items++
	b.size += argumentSize(n)
	b.depth = max(b.depth, depth)
}

func (b *manifestEncoder) text(depth uint32, s string) {
	if b.out != nil {
		b.out.text(s)
		return
	}
	b.head(depth, textString, uint64(len(s)))
	b.size += uint64(len(s))
}

func (b *manifestEncoder) fields(depth uint32, f fields) {
	if b.out != nil {
		b.out.fields(f)
		return
	}
	for k, v := range f {
		b.text(depth, k)
		b.size += uint64(len(v.raw))
		b.items += v.items
		b.depth = max(b.depth, depth+v.depth)
	}
}

func (b *manifestEncoder) descriptor(p *descriptor) {
	n := uint64(4)
	if len(p.attrs) != 0 {
		n++
	}
	b.head(2, array, n)
	b.text(3, p.last)
	b.head(3, unsigned, p.offset)
	b.head(3, unsigned, p.encoded)
	b.head(3, unsigned, p.decoded)
	if len(p.attrs) != 0 {
		b.head(3, object, uint64(len(p.attrs)))
		b.fields(4, p.attrs)
	}
}

func (b *manifestEncoder) directory(n int, f fields) {
	b.head(0, object, 2+uint64(len(f)))
	b.fields(1, f)
	b.text(1, "version")
	b.head(1, unsigned, 1)
	b.text(1, "pages")
	b.head(1, array, uint64(n))
}

func (b *manifestEncoder) page(n int, page *pageFields) {
	var f fields
	if page != nil {
		f = page.fields
	}
	b.head(0, object, 1+uint64(len(f)))
	b.fields(1, f)
	b.text(1, "entries")
	b.head(1, array, uint64(n))
}

func (b *manifestEncoder) extent(x Extent) {
	n := uint64(2)
	if x.Offset != 0 {
		n++
	}
	b.head(4, array, n)
	switch {
	case x.Kind == External:
		b.text(5, x.Locator)
	case b.out == nil:
		size := x.internalSize()
		b.head(5, textString, size)
		b.size += size
	default:
		var buf [len(localPrefix) + 20 + 1 + 20]byte // two decimal uint64s
		b.text(5, string(x.encodeLocator(buf[:0])))
	}
	b.head(5, unsigned, x.Length)
	if x.Offset != 0 {
		b.head(5, unsigned, x.Offset)
	}
}

func (b *manifestEncoder) record(m *member, count uint64) {
	kind, mode := m.wireMode()
	attrs := uint64(len(m.attrs))
	if m.Linkname != "" {
		attrs++
	}
	n := uint64(7)
	if attrs != 0 {
		n++
	}
	b.head(2, array, n)
	b.text(3, m.Name)
	b.head(3, unsigned, uint64(kind))
	b.head(3, unsigned, uint64(mode))
	b.head(3, unsigned, m.UID)
	b.head(3, unsigned, m.GID)
	if ns := m.modTimeNS(); ns < 0 {
		b.head(3, negative, uint64(^ns))
	} else {
		b.head(3, unsigned, uint64(ns))
	}
	b.head(3, array, count)
	for _, x := range m.extents {
		b.extent(x)
	}
	if attrs != 0 {
		b.head(3, object, attrs)
		if m.Linkname != "" {
			b.text(4, "linkname")
			b.text(4, m.Linkname)
		}
		b.fields(4, m.attrs)
	}
}

func (b *manifestEncoder) fits(l Limits) bool {
	return b.size <= min(l.MaxFrameBytes, math.MaxInt, 1<<31) &&
		b.items <= l.MaxItems && b.depth <= l.MaxDepth
}

func samePage(a, b *pageFields) bool {
	return a == b || a != nil && b != nil && maps.Equal(a.attrs, b.attrs) && maps.Equal(a.fields, b.fields)
}

// A page plan is also the output directory. The compressed sizes and
// relative offsets become known as the writer emits each wrapper.
type pagePlan struct {
	descriptor
	end int
}

func (w *Writer) planPages() ([]pagePlan, error) {
	var pages []pagePlan
	var dir manifestEncoder
	trial := false
	cost := uint64(0)
	for start := 0; start < len(w.entries); {
		page := w.entries[start].page
		var b manifestEncoder
		b.page(0, page)
		end := start
		for ; end < len(w.entries); end++ {
			m := w.entries[end]
			if !samePage(page, m.page) {
				break
			}
			next := b
			count := uint64(end - start)
			next.size += argumentSize(count+1) - argumentSize(count)
			next.record(m, uint64(len(m.extents)))
			if end > start && (next.size > w.opts.PageSize || !next.fits(w.opts.Limits)) {
				break
			}
			if !next.fits(w.opts.Limits) {
				return nil, problem(ErrLimit, "entry does not fit a metadata page")
			}
			b = next
		}
		if uint64(len(pages)) >= w.opts.Limits.MaxPages {
			return nil, problem(ErrLimit, "page count")
		}
		p := pagePlan{end: end}
		p.last, p.decoded = w.entries[end-1].Name, b.size
		trial = trial || !w.wrapperFits(p.decoded)
		if page != nil {
			p.attrs = page.attrs
		}
		cost += 160 + uint64(len(p.last))
		if !w.room(cost) {
			return nil, problem(ErrLimit, "page bookkeeping")
		}
		dir.descriptor(&p.descriptor)
		if !dir.fits(w.opts.Limits) {
			return nil, problem(ErrLimit, "directory exceeds metadata budget")
		}
		pages = append(pages, p)
		start = end
	}
	dir.directory(len(pages), w.fields)
	if !dir.fits(w.opts.Limits) {
		return nil, problem(ErrLimit, "directory exceeds metadata budget")
	}
	// Offset and encoded size can each grow from one to nine CBOR bytes.
	// Only compress twice when the bounds are inconclusive. Use separate
	// buffers so a failed Close leaves the pending payload batch intact.
	if trial || !w.wrapperFits(dir.size+16*uint64(len(pages))) {
		probe := Writer{
			writerBuffers: &writerBuffers{codec: w.codec},
			dst:           io.Discard, opts: w.opts, entries: w.entries, fields: w.fields,
		}
		if err := probe.writeManifest(pages); err != nil {
			return nil, err
		}
	}
	return pages, nil
}

func (w *Writer) wrapperFits(decoded uint64) bool {
	if decoded > min(w.opts.Limits.MaxFrameBytes, math.MaxInt, 1<<31) {
		return false
	}
	bound := w.codec.MaxEncodedSize(int(decoded))
	return bound > 0 && uint64(bound)+8 <= w.opts.Limits.MaxFrameBytes
}

func (w *Writer) writeManifest(pages []pagePlan) error {
	f := footer{start: w.pos}
	raw := encoded(w.batch[:0]) // All payloads have been written.
	b := manifestEncoder{out: &raw}
	start := 0
	for i := range pages {
		p := &pages[i]
		if uint64(cap(raw)) < p.decoded {
			raw = make(encoded, 0, p.decoded)
		}
		raw = raw[:0]
		b.page(p.end-start, w.entries[start].page)
		for _, m := range w.entries[start:p.end] {
			b.record(m, uint64(len(m.extents)))
		}
		if p.decoded > math.MaxUint64-f.decoded {
			return ErrLimit
		}
		f.decoded += p.decoded
		p.offset = w.pos - f.start
		if err := w.wrapper(raw); err != nil {
			return err
		}
		p.encoded = w.pos - f.start - p.offset
		start = p.end
	}
	f.directory = w.pos
	raw = raw[:0]
	b.directory(len(pages), w.fields)
	for i := range pages {
		b.descriptor(&pages[i].descriptor)
		if uint64(len(raw)) > w.opts.Limits.MaxFrameBytes {
			return ErrLimit
		}
	}
	f.directorySize = uint64(len(raw))
	if f.directorySize > math.MaxUint64-f.decoded {
		return ErrLimit
	}
	f.decoded += f.directorySize
	if err := w.wrapper(raw); err != nil {
		return err
	}
	f.end = w.pos
	return w.write(f.encode())
}
