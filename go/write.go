package zstar

import (
	"io"
	"io/fs"
	"math"
	"slices"
)

// For streaming inputs the ranges arrive consecutively. Materialization
// instead uses the logical offset to skip holes in the source.
type readBody func([]byte, uint64) error

// Require progress or an error before using a caller's byte count.
func readSome(src io.Reader, p []byte) (int, error) {
	for range 100 {
		n, err := src.Read(p)
		if n < 0 || n > len(p) {
			return 0, fs.ErrInvalid
		}
		if n != 0 || err != nil {
			return n, err
		}
	}
	return 0, io.ErrNoProgress
}

func bodyReader(src io.Reader) readBody {
	return func(p []byte, _ uint64) error {
		for len(p) > 0 {
			n, err := readSome(src, p)
			p = p[n:]
			if err != nil {
				return exactRead(len(p) == 0, err)
			}
		}
		return nil
	}
}

// Allow for each retained selection and its payload frame index.
const extentCost = 128

type writePlan struct {
	m               *member
	layout          *sparseLayout
	header          []byte
	physical, count uint64
	pageBytes       uint64 // record in a single-entry page
	packed          int
}

// Preflight and emission must use exactly the same sequence of holes and
// data runs. Pointers have their own physical payload.
func (p *writePlan) segments(yield func(Range, bool) bool) {
	if p.layout == nil {
		if len(p.m.extents) == 0 && p.m.Size > 0 {
			yield(Range{0, p.m.Size}, true)
		}
		return
	}
	var pos uint64
	for _, r := range p.layout.runs {
		if pos < r.Start && !yield(Range{pos, r.Start}, false) {
			return
		}
		if !yield(r, true) {
			return
		}
		pos = r.End
	}
	if pos < p.m.Size {
		yield(Range{pos, p.m.Size}, false)
	}
}

// Measure the smallest possible record before accepting a body. Local
// frame coordinates are unknown until compression, so use one digit each.
// A huge declared length must be rejected without iterating over its bytes.
func (p *writePlan) measure(o *WriterOptions, batchStart int) error {
	var b manifestEncoder
	b.page(1, p.m.page)
	p.count = uint64(len(p.m.extents))
	for r, data := range p.segments {
		n := r.End - r.Start
		if !data {
			b.extent(Extent{Kind: Zero, Length: n})
			p.count++
			continue
		}
		full, tail := n/o.FrameSize, n%o.FrameSize
		if full > min(o.Limits.MaxExtents, math.MaxInt/extentCost, 1<<31) {
			return ErrLimit
		}
		var x Extent
		x.FrameSize = 1
		if p.packed != 0 {
			x.Offset = uint64(batchStart + len(p.header))
		}
		if full != 0 {
			x.Length = o.FrameSize
			var one manifestEncoder
			one.extent(x)
			b.size += one.size * full
			b.items += one.items * full
			b.depth = max(b.depth, one.depth)
			p.count += full
		}
		if tail != 0 {
			x.Length = tail
			b.extent(x)
			p.count++
		}
		if !b.fits(o.Limits) {
			return ErrLimit
		}
	}
	if p.count > min(o.Limits.MaxExtents, math.MaxInt/extentCost) {
		return problem(ErrLimit, "extent count")
	}
	b.record(p.m, p.count)
	if !b.fits(o.Limits) {
		return problem(ErrLimit, "entry does not fit a metadata page")
	}
	p.pageBytes = b.size
	return nil
}

func (v attribute) cost(key string) uint64 {
	return attributeOverhead + uint64(len(key)) + uint64(len(v.raw))
}

func (f fields) cost() uint64 {
	var size uint64
	for k, v := range f {
		size += v.cost(k)
	}
	return size
}

// Keep counters tentative until the member and all implicit parents pass validation.
type writeBudget struct {
	cost, tarSize uint64
	batch         int
	fields        fields
	entry         writePlan
	parents       []writePlan // implicit directories emitted before the entry
}

// Visit the same plans in the same order for preflight and emission.
func (state *writeBudget) plans(yield func(int, *writePlan) bool) {
	for i := range state.parents {
		if !yield(i, &state.parents[i]) {
			return
		}
	}
	yield(len(state.parents), &state.entry)
}

func (p *writePlan) prepare(w *Writer, state *writeBudget, i int) error {
	h := p.m.Header
	p.physical = h.Size
	var temporary uint64
	if p.layout != nil {
		p.physical = p.layout.data + uint64(len(p.layout.block))
		temporary = uint64(len(p.layout.block)) + uint64(cap(p.layout.runs))*16
	} else if len(p.m.extents) != 0 {
		if err := p.measure(&w.opts, 0); err != nil {
			return err
		}
		var locators uint64
		p.physical, locators = p.m.pointerSizes()
		if p.physical > math.MaxInt {
			return ErrLimit
		}
		temporary = p.physical
		state.cost += locators
	}
	p.header = tarHeader(p.header, h, p.physical, p.layout != nil, len(w.entries)+i)
	overhead := uint64(len(p.header) + len(padding(p.physical)))
	if overhead > math.MaxUint64-1024-state.tarSize || p.physical > math.MaxUint64-1024-state.tarSize-overhead {
		return problem(fs.ErrInvalid, "tar size overflow")
	}
	total := overhead + p.physical
	state.tarSize += total
	if temporary == 0 && total <= uint64(w.batchLimit()) {
		p.packed = int(total)
	}
	if p.packed == 0 || state.batch+p.packed > w.batchLimit() {
		state.batch = 0
	}
	if len(p.m.extents) == 0 {
		if err := p.measure(&w.opts, state.batch); err != nil {
			return err
		}
	}
	state.batch += p.packed
	state.cost += 288 + uint64(len(h.Name)+len(h.Linkname)) + extentCost*p.count + p.m.attrs.cost()
	if page := p.m.page; page != nil && (len(w.entries) == 0 || w.entries[len(w.entries)-1].page != page) {
		state.cost += page.fields.cost() + page.attrs.cost()
	}
	if state.cost+temporary+uint64(state.batch) > w.opts.MaxStagingBytes-w.staged {
		return problem(ErrLimit, "writer staging budget")
	}
	return nil
}

// A single preflight covers the entire WriteFile call, including implicit
// ancestors. Nothing is committed and no inputs are read on rejection.
func (state *writeBudget) prepare(w *Writer, m pendingMember, layout *sparseLayout, directory fields) error {
	if uint64(len(w.entries))+uint64(len(m.implicit))+1 > w.opts.Limits.MaxEntries {
		return named("write", m.Name, problem(ErrLimit, "entry count"))
	}
	if m.Size > math.MaxUint64-w.logical {
		return named("write", m.Name, problem(fs.ErrInvalid, "logical byte count overflow"))
	}
	fields, cost, err := w.mergeFields(directory)
	if err != nil {
		return named("write", m.Name, err)
	}
	if len(fields) != 0 || m.page != nil {
		// Even a single page requires a descriptor in the directory.
		var b manifestEncoder
		b.directory(1, fields)
		d := descriptor{last: "x"}
		if m.page != nil {
			d.attrs = m.page.attrs
		}
		b.descriptor(&d)
		if !b.fits(w.opts.Limits) {
			return named("write", m.Name, problem(ErrLimit, "directory exceeds metadata budget"))
		}
	}
	if len(m.implicit) > 0 {
		state.parents = make([]writePlan, len(m.implicit))
		for i, dir := range m.implicit {
			h := Header{Name: dir, Mode: fs.ModeDir | 0o755}
			state.parents[i].m = &member{Header: h}
		}
	}
	state.entry = writePlan{m: m.member, layout: layout, header: w.header}
	state.cost = cost + 64*uint64(len(m.required))
	state.tarSize, state.batch, state.fields = w.tarSize, len(w.batch), fields
	for i, p := range state.plans {
		if err := p.prepare(w, state, i); err != nil {
			return named("write", p.m.Name, err)
		}
	}
	return nil
}

func (w *Writer) writeMember(m pendingMember, layout *sparseLayout, read readBody, directory fields) error {
	var state writeBudget
	if err := state.prepare(w, m, layout, directory); err != nil {
		return err
	}
	w.failure = errIncomplete
	w.header = state.entry.header
	w.fields = state.fields
	w.staged += state.cost
	w.tarSize = state.tarSize
	w.logical += m.Size
	for _, name := range m.required {
		w.names[name] = nil
	}
	for _, p := range state.plans {
		w.entries = append(w.entries, p.m)
		w.names[p.m.Name] = p.m
		if err := w.emit(p, read); err != nil {
			w.writerState = writerState{failure: named("write", p.m.Name, err)}
			return w.failure
		}
	}
	w.failure = nil
	return nil
}

func (w *Writer) emit(p *writePlan, read readBody) error {
	if p.packed == 0 || len(w.batch)+p.packed > w.batchLimit() {
		if err := w.flushBatch(); err != nil {
			return err
		}
	}
	if p.packed != 0 {
		start := len(w.batch)
		w.batch = slices.Grow(w.batch, p.packed)[:start+p.packed]
		offset := start + copy(w.batch[start:], p.header)
		end := offset + int(p.m.Size)
		clear(w.batch[end:])
		if end == offset {
			return nil
		}
		p.m.extents = append(p.m.extents, Extent{Kind: Local, Offset: uint64(offset), Length: p.m.Size})
		w.pending = append(w.pending, p.m)
		return read(w.batch[offset:end:end], 0)
	}
	if err := w.frames(p.header); err != nil {
		return err
	}
	if p.layout != nil {
		if err := w.frames(p.layout.block); err != nil {
			return err
		}
	} else if len(p.m.extents) != 0 {
		pointer := make([]byte, 0, p.physical)
		for line := range p.m.pointerLines {
			pointer = append(pointer, line...)
		}
		if err := w.frames(pointer); err != nil {
			return err
		}
	}
	if uint64(cap(p.m.extents)) < p.count {
		p.m.extents = make([]Extent, 0, p.count)
	}
	// The previous batch has been flushed. Reuse its storage for reads,
	// keeping its length zero so Close never emits a streaming body twice.
	for r, data := range p.segments {
		if !data {
			p.m.extents = append(p.m.extents, Extent{Kind: Zero, Length: r.End - r.Start})
			continue
		}
		for off := r.Start; off < r.End; {
			n := min(w.opts.FrameSize, r.End-off)
			if uint64(cap(w.batch)) < n {
				w.batch = make([]byte, 0, n)
			}
			buf := w.batch[:n:n]
			if err := read(buf, off); err != nil {
				return err
			}
			if err := w.compress(buf, 0); err != nil {
				return err
			}
			frame := frameID{w.pos, uint64(len(w.out))}
			if err := w.write(w.out); err != nil {
				return err
			}
			w.payloads[frame] = n
			p.m.extents = append(p.m.extents, Extent{Kind: Local, FrameOffset: frame.offset, FrameSize: frame.size, Length: n})
			off += n
		}
	}
	return w.frames(padding(p.physical))
}
