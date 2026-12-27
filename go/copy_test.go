package zstar

import (
	"bytes"
	"errors"
	"io"
	"io/fs"
	"maps"
	"math"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"
)

func TestReferenceAndMaterialize(t *testing.T) {
	data := archive(t, WriterOptions{FrameSize: 2048, PageSize: 50}, func(w *Writer) {
		must(t, w.WriteFile("dir/small", []byte("hello"), 0o644))
		must(t, w.WriteEntry(Header{Name: "link", Mode: fs.ModeSymlink, Linkname: "../target"}, nil))
		must(t, w.WriteSparseEntry(Header{Name: "hole", Size: 25}, nil, nil))
		must(t, w.WriteSparseEntry(Header{Name: "sparse", Size: 5120}, []Range{{2, 514}, {3000, 3004}}, bytes.NewReader(append(bytes.Repeat([]byte("a"), 512), "tail"...))))
		must(t, w.WriteExtents(Header{Name: "mixed"}, []Extent{
			{Kind: External, Locator: "input", Length: 2}, {Kind: Zero, Length: 2}, {Kind: External, Locator: "input", Length: 1, Offset: 2},
		}))
	})
	src := &recorder{Source: bytes.NewReader(data)}
	r, err := NewReader(src)
	must(t, err)
	src.calls.Store(0)
	sources := map[string][]byte{"input": []byte("123")}
	refs := archive(t, WriterOptions{}, func(w *Writer) {
		for e, err := range r.Entries() {
			must(t, err)
			must(t, w.Reference(e, func(x Extent) (string, error) {
				equal(t, x.Kind, Local)
				key := "decoded frame " + strconv.FormatUint(x.FrameOffset, 10)
				sources[key] = decodeZstd(t, data[x.FrameOffset:x.FrameOffset+x.FrameSize])
				return key, nil
			}))
		}
	})
	equal(t, src.calls.Load(), 0)
	opens, closes := 0, 0
	resolver := func(name string) (Source, error) {
		content, ok := sources[name]
		if !ok {
			return nil, fs.ErrNotExist
		}
		opens++
		s := bytes.NewReader(content)
		return closingSource{s, func() error { closes++; return nil }}, nil
	}
	in := reader(t, refs, ReaderOptions{Limits: Limits{MaxReadBytes: 3}, Resolver: ResolverFunc(resolver)})
	must(t, in.Verify())
	equal(t, opens, 0)
	x := slices.Collect(lookup(t, in, "dir/small").Extents())[0]
	equal(t, x.Kind, External)
	equal(t, x.Offset, 1024)
	copied := archive(t, WriterOptions{FrameSize: 101}, func(w *Writer) {
		must(t, w.AddFS(in))
	})
	equal(t, opens, 4) // One packed frame, two sparse runs and one repeated external locator.
	equal(t, closes, opens)
	out := reader(t, copied)
	must(t, out.Verify())
	for e, err := range out.Entries() {
		must(t, err)
		h := e.Header()
		equalHeader(t, h, lookup(t, r, h.Name).Header())
		for x := range e.Extents() {
			if x.Kind == External || h.Name == "mixed" && x.Kind == Zero {
				t.Fatalf("unmaterialized selection %+v for %q", x, h.Name)
			}
		}
		if h.Mode.IsRegular() && h.Name != "mixed" {
			equal(t, contents(t, out, h.Name), contents(t, r, h.Name))
		}
	}
	equal(t, contents(t, out, "mixed"), "12\x00\x003")
	equal(t, slices.Collect(lookup(t, out, "sparse").Extents())[0].Kind, Zero)
}

func TestLocalPointerRequiresWrittenFrame(t *testing.T) {
	var b bytes.Buffer
	w, err := NewWriter(&b)
	must(t, err)
	_, err = w.FlushEntry("../source")
	wantErr(t, err, fs.ErrInvalid)
	_, err = w.FlushEntry("source")
	wantErr(t, err, fs.ErrNotExist)
	must(t, w.WriteFile("source", []byte("abc"), 0o644))
	equal(t, b.Len(), 0)
	xs, err := w.FlushEntry("source")
	must(t, err)
	equal(t, len(xs), 1)
	equal(t, xs[0].FrameSize, uint64(b.Len()))
	original := xs[0]
	h := Header{Name: "pointer"}
	xs = append(xs, Extent{Kind: External, Locator: "object", Length: 2})
	xs[0].Length = 1024
	wantErr(t, w.WriteExtents(h, xs), fs.ErrInvalid)
	xs[0].Length = 1
	xs[0].Offset++
	h.Size = 4
	wantErr(t, w.WriteExtents(h, xs), fs.ErrInvalid)
	h.Size = 3
	must(t, w.WriteExtents(h, xs))
	xs[0].Offset = 100
	must(t, w.Close())
	store := &fixedResolver{strings.NewReader("xy")}
	r := reader(t, b.Bytes(), ReaderOptions{Resolver: store})
	must(t, r.Verify())
	equal(t, slices.Collect(lookup(t, r, "source").Extents())[0], original)
	equal(t, contents(t, r, "pointer"), "bxy")
}

func TestOptionalAttributes(t *testing.T) {
	blob := []byte{0, 255}
	attrs := Attributes{"x-": []any{int64(math.MinInt64), uint64(math.MaxUint64), true, "雪", map[string]any{"data": blob}}}
	buf := archive(t, WriterOptions{}, func(w *Writer) {
		for _, invalid := range []Attributes{{"bad": false}, {"x-str": "\xff"}, {"x-empty": nil}, {"x-number": 1.5}} {
			wantErr(t, w.WriteEntry(Header{Name: "f", Size: 1, Attributes: invalid}, panicReader{}), fs.ErrInvalid)
		}
		must(t, w.WriteEntry(Header{Name: "f", Mode: fs.ModeSymlink, Linkname: "s", Attributes: attrs}, nil))
		must(t, w.WriteSparseEntry(Header{Name: "s", Size: 7, Attributes: attrs}, nil, nil))
		must(t, w.WriteExtents(Header{Name: "e", Attributes: attrs}, []Extent{{Kind: External, Locator: "id", Length: 1}}))
		// The caller can reuse attribute storage as soon as the body is read.
		body := io.TeeReader(strings.NewReader("x"), writeFunc(func(p []byte) (int, error) {
			blob[0] = 9
			return len(p), nil
		}))
		must(t, w.WriteEntry(Header{Name: "regular", Size: 1, Attributes: attrs}, body))
	})
	r := reader(t, buf)
	must(t, r.Verify())
	blob[0] = 0
	for e, err := range r.Entries() {
		must(t, err)
		h := e.Header()
		equal(t, reflect.DeepEqual(h.Attributes, attrs), true)
		info, err := r.Stat(h.Name)
		must(t, err)
		sys, ok := info.Sys().(Header)
		if !ok {
			t.Fatalf("unexpected file metadata %T", info.Sys())
		}
		equalHeader(t, sys, h)
		delete(sys.Attributes, "x-")
		items, ok := h.Attributes["x-"].([]any)
		if !ok {
			t.Fatal("missing array")
		}
		items[0] = false
		equal(t, reflect.DeepEqual(e.Header().Attributes, attrs), true)
		equalHeader(t, info.Sys(), e.Header())
	}
}

func testFields(t *testing.T, raw string) fields {
	t.Helper()
	var l Limits
	l.defaults()
	d := newDecoder([]byte(raw), l)
	f := d.fields(0, nil)
	must(t, d.done())
	return f
}

func extensionArchive(t *testing.T) []byte {
	t.Helper()
	directory := testFields(t, "\xa1\x63x-z\x01")
	page := &pageFields{fields: testFields(t, "\xa1\x63x-p\x41p"), attrs: testFields(t, "\xa1\x63x-d\xf5")}
	other := &pageFields{fields: page.fields, attrs: testFields(t, "\xa1\x63x-d\xf4")}
	attrs := testFields(t, "\xa1\x63x-e\xa1\x61k\x85\x1b\x80\x00\x00\x00\x00\x00\x00\x00\x26\xf5\x63str\x41b")
	return archive(t, WriterOptions{}, func(w *Writer) {
		for _, name := range []string{"b", "c", "a"} {
			p := page
			if name == "c" {
				p = other
			}
			m, err := w.newMember(Header{Name: name, Size: 1}, false)
			must(t, err)
			m.attrs, m.page = attrs, p
			must(t, w.writeMember(m, nil, bodyReader(bytes.NewReader([]byte(name))), directory))
		}
	})
}

func TestCopyExtensionScopes(t *testing.T) {
	src := reader(t, extensionArchive(t), ReaderOptions{MetadataCacheBytes: -1})
	directory := src.fields
	equal(t, len(src.pages), 2)
	// Independent lookups decode equivalent fields into separate allocations.
	joined := archive(t, WriterOptions{}, func(w *Writer) {
		for _, name := range []string{"a", "b", "c"} {
			must(t, w.Materialize(lookup(t, src, name)))
		}
	})
	equal(t, len(reader(t, joined).pages), 2)
	for _, reference := range []bool{false, true} {
		out := archive(t, WriterOptions{PageSize: 1}, func(w *Writer) {
			for e, err := range src.Entries() {
				must(t, err)
				if reference {
					must(t, w.Reference(e, func(Extent) (string, error) { return "object", nil }))
				} else {
					must(t, w.Materialize(e))
				}
			}
		})
		r := reader(t, out)
		equal(t, len(r.pages), 3)
		equal(t, maps.Equal(r.fields, directory), true)
		for e, err := range r.Entries() {
			must(t, err)
			want := lookup(t, src, e.Header().Name).m
			equal(t, samePage(e.m.page, want.page), true)
			equal(t, maps.Equal(e.m.attrs, want.attrs), true)
		}
	}
	empty := archive(t, WriterOptions{}, func(w *Writer) {
		must(t, w.CopyArchiveExtensions(src))
		equivalent := &Reader{fields: testFields(t, "\xa1\x63x-z\x18\x01")}
		must(t, w.CopyArchiveExtensions(equivalent))
		conflict := &Reader{fields: testFields(t, "\xa1\x63x-z\x02")}
		wantErr(t, w.CopyArchiveExtensions(conflict), fs.ErrInvalid)
	})
	copied := archive(t, WriterOptions{}, func(w *Writer) {
		must(t, w.AddFS(reader(t, empty)))
	})
	equal(t, maps.Equal(reader(t, copied).fields, directory), true)
}

func TestCopyPreflight(t *testing.T) {
	r := reader(t, sample(t))
	e := lookup(t, r, "a/b/π")
	for _, limits := range []Limits{{MaxEntries: 1}, {MaxItems: 15}, {MaxDepth: 4}, {MaxExtents: 1}} {
		archive(t, WriterOptions{Limits: limits}, func(w *Writer) {
			must(t, w.WriteFile("first", nil, 0o644))
			wantErr(t, w.Reference(e, func(Extent) (string, error) {
				t.Fatal("destination limits must precede locator calls")
				return "", nil
			}), ErrLimit)
		})
	}
	for _, opts := range []WriterOptions{
		{FrameSize: 128, PageSize: 128, Limits: Limits{MaxFrameBytes: 128}},
		{MaxStagingBytes: 2048},
	} {
		archive(t, opts, func(w *Writer) {
			calls := 0
			wantErr(t, w.Reference(e, func(Extent) (string, error) {
				calls++
				return strings.Repeat("%", 512), nil
			}), ErrLimit)
			equal(t, calls, 1)
		})
	}
	failure := errors.New("locator")
	buf := archive(t, WriterOptions{}, func(w *Writer) {
		wantErr(t, w.Reference(e, nil), fs.ErrInvalid)
		wantErr(t, w.Reference(e, func(Extent) (string, error) {
			// A reentrant callback cannot commit or change the namespace.
			wantErr(t, w.Close(), ErrTransport)
			wantErr(t, w.WriteFile("a", nil, 0o644), ErrTransport)
			return "", failure
		}), failure)
		for _, locator := range []string{"", "zero:", "URN:ZSTAR:SELF:invalid"} {
			wantErr(t, w.Reference(e, func(Extent) (string, error) { return locator, nil }), fs.ErrInvalid)
		}
		must(t, w.WriteFile("a", nil, 0o644))
		wantErr(t, w.Reference(e, func(Extent) (string, error) {
			t.Fatal("invalid ancestor should be rejected before locating")
			return "", nil
		}), fs.ErrInvalid)
	})
	equal(t, contents(t, reader(t, buf), "a"), "")
}
