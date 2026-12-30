package zstar

import (
	"errors"
	"io/fs"
	"maps"
	"math"
	"slices"
)

// CopyArchiveExtensions preserves the manifest directory's x- fields even
// for an empty archive. Materialize and Reference already copy these fields.
// Conflicting values are rejected before mutation.
func (w *Writer) CopyArchiveExtensions(src *Reader) error {
	if err := w.ready(); err != nil {
		return err
	}
	if src == nil {
		return fs.ErrInvalid
	}
	if err := src.check(); err != nil {
		return err
	}
	merged, cost, err := w.mergeFields(src.fields)
	if err != nil {
		return err
	}
	w.fields = merged
	w.staged += cost
	return nil
}

func (w *Writer) mergeFields(f fields) (fields, uint64, error) {
	var cost uint64
	for k, v := range f {
		if old, ok := w.fields[k]; ok {
			if old != v {
				return nil, 0, problem(fs.ErrInvalid, "conflicting directory fields")
			}
		} else {
			cost += v.cost(k)
		}
	}
	if cost == 0 {
		return w.fields, 0, nil
	}
	if !w.room(cost) {
		return nil, 0, ErrLimit
	}
	combined := make(fields, len(w.fields)+len(f))
	maps.Copy(combined, w.fields)
	maps.Copy(combined, f)
	var b manifestEncoder
	b.directory(0, combined)
	if !b.fits(w.opts.Limits) {
		return nil, 0, ErrLimit
	}
	return combined, cost, nil
}

func (w *Writer) copyMember(e Entry) (pendingMember, error) {
	// Copy the encoded attributes below without decoding them for Header.
	var h Header
	if e.m != nil {
		h = e.m.Header
	}
	m, err := w.newMember(h, false)
	if err != nil {
		return pendingMember{}, err
	}
	if err := e.r.check(); err != nil {
		return pendingMember{}, err
	}
	m.attrs, m.page = e.m.attrs, e.m.page
	if n := len(w.entries); n != 0 && samePage(w.entries[n-1].page, m.page) {
		m.page = w.entries[n-1].page
	}
	return m, nil
}

// Materialize copies an entry and its extensions, reading content into
// local frames. Holes are preserved when GNU sparse 1.0 can represent them.
func (w *Writer) Materialize(e Entry) error {
	m, err := w.copyMember(e)
	if err != nil {
		return err
	}
	return w.materialize(m, e)
}

func (w *Writer) materialize(m pendingMember, e Entry) (err error) {
	var layout *sparseLayout
	if slices.ContainsFunc(e.m.extents, func(x Extent) bool { return x.Kind == Zero }) {
		ranges := func(yield func(Range) bool) {
			var off uint64
			for _, x := range e.m.extents {
				if x.Kind != Zero && !yield(Range{off, off + x.Length}) {
					return
				}
				off += x.Length
			}
		}
		layout, err = w.sparseMap(m.Size, ranges)
		if err != nil && !errors.Is(err, fs.ErrInvalid) {
			return named("copy", m.Name, err)
		}
	}
	c := content{e: e}
	read := func(p []byte, off uint64) error {
		for len(p) != 0 {
			n := min(uint64(len(p)), e.r.opts.Limits.MaxReadBytes)
			if _, err := c.read(p[:n], off); err != nil {
				return err
			}
			off += n
			p = p[n:]
		}
		return nil
	}
	defer func() {
		if c.last == nil && c.first == nil {
			return
		}
		previous := w.failure
		w.failure = errIncomplete
		if cleanup := c.release(); cleanup != nil {
			err = errors.Join(err, named("copy", m.Name, cleanup))
			w.writerState = writerState{failure: err}
		} else {
			w.failure = previous
		}
	}()
	return w.writeMember(m, layout, read, e.r.fields)
}

// Reference copies metadata without reading payloads. For each local extent,
// locate supplies an immutable locator for its entire decoded frame.
// Existing external selections and holes are retained. locate may be nil
// if none are local.
func (w *Writer) Reference(e Entry, locate func(Extent) (string, error)) error {
	m, err := w.copyMember(e)
	if err != nil {
		return err
	}
	if !slices.ContainsFunc(e.m.extents, func(x Extent) bool { return x.Kind != Zero }) {
		// Directories, links, empty members and all-hole files need no I/O.
		return w.materialize(m, e)
	}
	if uint64(len(e.m.extents)) > w.extentLimit() {
		return named("reference", m.Name, ErrLimit)
	}
	m.extents = slices.Clone(e.m.extents)
	// Use the shortest legal locator to reject known resource and
	// extension conflicts before a callback performs any external work.
	local := false
	for i, x := range m.extents {
		if x.Kind == Local {
			if locate == nil {
				return named("reference", m.Name, fs.ErrInvalid)
			}
			local = true
			m.extents[i] = Extent{Kind: External, Locator: "x", Offset: x.Offset, Length: x.Length}
		}
	}
	if local {
		var state writeBudget
		if err := state.prepare(w, m, nil, e.r.fields); err != nil {
			return err
		}
		page := state.entry.pageBytes
		staged := state.cost + state.entry.physical
		for i, x := range e.m.extents {
			if x.Kind != Local {
				continue
			}
			// Keep a callback from changing the namespace after preflight.
			w.failure = errIncomplete
			locator, err := locate(x)
			w.failure = nil
			if err == nil {
				err = e.r.check()
			}
			if err != nil {
				return named("reference", m.Name, err)
			}
			m.extents[i].Locator = locator
			if !m.extents[i].valid() {
				return named("reference", m.Name, problem(fs.ErrInvalid, "invalid external locator"))
			}
			// Replace each one-byte placeholder before the next callback.
			n := uint64(len(locator))
			page += argumentSize(n) + n - 2
			if page > min(w.opts.Limits.MaxFrameBytes, math.MaxInt, 1<<31) {
				return named("reference", m.Name, ErrLimit)
			}
			if w.opts.MaxStagingBytes != math.MaxUint64 {
				staged += n + escapedSize(locator) - 2 // retained string and pointer
				if staged > w.opts.MaxStagingBytes-w.staged {
					return named("reference", m.Name, ErrLimit)
				}
			}
		}
	}
	// The page decoder validated the size and selections. Only the
	// locators changed, and each was checked immediately after resolution.
	return w.writeMember(m, nil, nil, e.r.fields)
}
