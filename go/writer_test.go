package zstar

import (
	"archive/tar"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/klauspost/compress/zstd"
)

func decodeZstd(t testing.TB, data []byte) []byte {
	t.Helper()
	d, err := zstd.NewReader(nil, zstd.WithDecoderConcurrency(1))
	must(t, err)
	defer d.Close()
	raw, err := d.DecodeAll(data, nil)
	must(t, err)
	return raw
}

func TestEmptyAndPacked(t *testing.T) {
	data := archive(t, WriterOptions{}, func(*Writer) {})
	r := reader(t, data)
	must(t, r.Verify())
	equal(t, len(r.pages), 0)
	equal(t, bytes.Equal(decodeZstd(t, data), make([]byte, 1024)), true)
	for _, err := range r.Entries() {
		must(t, err)
		t.Fatal("empty archive yielded an entry")
	}
	data = archive(t, WriterOptions{}, func(w *Writer) {
		must(t, w.WriteFile("d/z", []byte("Z"), 0o644))
		must(t, w.WriteFile("d/a", []byte("abc"), 0o644))
	})
	r = reader(t, data)
	a := slices.Collect(lookup(t, r, "d/a").Extents())
	z := slices.Collect(lookup(t, r, "d/z").Extents())
	equal(t, len(a), 1)
	equal(t, len(z), 1)
	equal(t, a[0], Extent{Kind: Local, Length: 3, Offset: 2048, FrameSize: r.start})
	equal(t, z[0], Extent{Kind: Local, Length: 1, Offset: 1024, FrameSize: r.start})
	raw := decodeZstd(t, data)
	equal(t, len(raw), 3584)
	equal(t, bytes.Equal(raw[len(raw)-1024:], make([]byte, 1024)), true)
	tr := tar.NewReader(bytes.NewReader(raw))
	for _, name := range []string{"d/", "d/z", "d/a"} {
		h, err := tr.Next()
		must(t, err)
		equal(t, h.Name, name)
		equal(t, h.Format, tar.FormatUSTAR)
	}
	_, err := tr.Next()
	wantErr(t, err, io.EOF)
}

type freshBody byte

func (v freshBody) Read(p []byte) (int, error) {
	for i := range p {
		if p[i] != 0 {
			return 0, errors.New("input buffer exposed a previous archive")
		}
		p[i] = byte(v)
	}
	return len(p), nil
}

func TestWriterBufferReuse(t *testing.T) {
	// Alternate packed and streamed members across independent writers.
	// Each first body fits a single read and must see clean storage.
	for i, opts := range []WriterOptions{{}, {}, {CompressionLevel: -5}, {PageSize: 1}, {CompressionLevel: 9}, {}} {
		first := uint64(32)
		if i%2 == 0 {
			first = 192 << 10
		}
		value := byte(i + 1)
		data := archive(t, opts, func(w *Writer) {
			h := Header{Name: "first", Size: first}
			must(t, w.WriteEntry(h, freshBody(value)))
			wantErr(t, w.WriteEntry(h, panicReader{}), fs.ErrExist)
			must(t, w.WriteFile("large", bytes.Repeat([]byte{value}, 300<<10), 0o644))
			must(t, w.WriteFile("last", []byte{value}, 0o644))
		})
		r := reader(t, data)
		equal(t, contents(t, r, "first"), strings.Repeat(string(value), int(first)))
		equal(t, contents(t, r, "large"), strings.Repeat(string(value), 300<<10))
		equal(t, contents(t, r, "last"), string(value))
	}
}

func TestTarProfile(t *testing.T) {
	long := strings.Repeat("🍎", 63)
	link := "../" + long + "//abc/."
	sparse := make([]byte, 2000)
	copy(sparse[3:515], bytes.Repeat([]byte{'x'}, 512))
	copy(sparse[1500:], "end")
	data := archive(t, WriterOptions{FrameSize: 67, PageSize: 1}, func(w *Writer) {
		must(t, w.WriteEntry(Header{
			Name: long, Size: 3, Mode: fs.ModeSetuid | fs.ModeSetgid | 0o014,
			UID: 1 << 24, GID: 1 << 25, ModTime: time.Unix(0, math.MinInt64).UTC(),
		}, strings.NewReader("xyz")))
		must(t, w.WriteEntry(Header{Name: "link", Mode: fs.ModeSymlink, Linkname: link, ModTime: time.Unix(0, math.MaxInt64).UTC()}, nil))
		must(t, w.WriteSparseEntry(Header{Name: "sparse", Size: 2000}, []Range{{3, 10}, {10, 515}, {1500, 1503}}, bytes.NewReader(append(bytes.Repeat([]byte{'x'}, 512), "end"...))))
		must(t, w.WriteSparseEntry(Header{Name: "hole", Size: 37}, nil, nil))
		must(t, w.WriteExtents(Header{Name: "pointer"}, []Extent{
			{Kind: Zero, Length: 2},
			{Kind: External, Locator: "a %20\x00\n\x7f雪", Length: 7, Offset: 42},
		}))
	})
	r := reader(t, data)
	equal(t, contents(t, r, "sparse"), string(sparse))
	equal(t, contents(t, r, "hole"), string(make([]byte, 37)))
	raw := decodeZstd(t, data)
	tr := tar.NewReader(bytes.NewReader(raw))
	h, err := tr.Next()
	must(t, err)
	equal(t, h.Name, long)
	equal(t, h.Mode, 0o6014)
	equal(t, h.Uid, 1<<24)
	equal(t, h.Gid, 1<<25)
	equal(t, h.ModTime.UnixNano(), math.MinInt64)
	b, err := io.ReadAll(tr)
	must(t, err)
	equal(t, string(b), "xyz")
	h, err = tr.Next()
	must(t, err)
	equal(t, h.Linkname, link)
	equal(t, h.ModTime.UnixNano(), math.MaxInt64)
	for _, expect := range [][]byte{sparse, make([]byte, 37)} {
		h, err = tr.Next()
		must(t, err)
		equal(t, h.PAXRecords["GNU.sparse.major"], "1")
		equal(t, h.PAXRecords["GNU.sparse.minor"], "0")
		_, ordinary := h.PAXRecords["path"]
		equal(t, ordinary, false)
		b, err = io.ReadAll(tr)
		must(t, err)
		equal(t, bytes.Equal(b, expect), true)
	}
	h, err = tr.Next()
	must(t, err)
	equal(t, h.Name, "pointer")
	b, err = io.ReadAll(tr)
	must(t, err)
	equal(t, string(b), "version zstar-external-v1\nsize 9\nextent zero: 2\nextent a%20%2520%00%0A%7F雪 7@42\n")
	_, err = tr.Next()
	wantErr(t, err, io.EOF)
	equal(t, bytes.Equal(raw[len(raw)-1024:], make([]byte, 1024)), true)
}

func TestHeaderMetadata(t *testing.T) {
	// Compare the Go metadata with archive/tar's independent interpretation.
	headers := []Header{
		{Name: "empty"},
		{Name: "dir", Mode: fs.ModeDir | fs.ModeSticky | 0o751, ModTime: time.Unix(0, math.MinInt64)},
		{Name: "dir/file", Mode: fs.ModeSetuid | 0o750, ModTime: time.Unix(0, math.MaxInt64)},
		{Name: "link", Mode: fs.ModeSymlink | 0o777, Linkname: "dir/file", ModTime: time.Unix(1, 9).In(time.FixedZone("east", 3600))},
		{Name: "group", Mode: fs.ModeSetgid | 0o640, ModTime: time.Unix(123, 0)},
	}
	data := archive(t, WriterOptions{}, func(w *Writer) {
		for _, h := range headers {
			must(t, w.WriteEntry(h, nil))
		}
	})
	r := reader(t, data)
	tr := tar.NewReader(bytes.NewReader(decodeZstd(t, data)))
	for _, h := range headers {
		if h.ModTime.IsZero() {
			h.ModTime = time.Unix(0, 0)
		}
		h.ModTime = h.ModTime.UTC()
		equalHeader(t, lookup(t, r, h.Name).Header(), h)
		info, err := r.Stat(h.Name)
		must(t, err)
		equalHeader(t, info.Sys(), h)
		th, err := tr.Next()
		must(t, err)
		equal(t, th.FileInfo().Mode(), h.Mode)
		equal(t, th.ModTime.UTC(), h.ModTime)
		equal(t, th.Linkname, h.Linkname)
	}
}

func TestUnsignedMetadataAndPaths(t *testing.T) {
	name := strings.Repeat(strings.Repeat("a", 255)+"/", 15) + strings.Repeat("b", 254) + "/c"
	equal(t, len(name), 4096)
	h := Header{Name: "odd\\name\n=", UID: math.MaxUint64, GID: 1 << 63, ModTime: time.Unix(0, -1).UTC()}
	data := archive(t, WriterOptions{}, func(w *Writer) {
		must(t, w.WriteFile(name, nil, 0o644))
		must(t, w.WriteEntry(h, nil))
	})
	r := reader(t, data)
	equalHeader(t, lookup(t, r, h.Name).Header(), h)
	equal(t, lookup(t, r, name).Header().Name, name)
	raw := decodeZstd(t, data)
	for _, field := range []string{"uid=18446744073709551615\n", "gid=9223372036854775808\n", "mtime=-0.000000001\n"} {
		equal(t, bytes.Contains(raw, []byte(field)), true)
	}
}

func TestWriterPreflightAndRetry(t *testing.T) {
	var dst bytes.Buffer
	opts := WriterOptions{FrameSize: 1024, Limits: Limits{MaxEntries: 5, MaxExtents: 2}}
	w, err := NewWriter(&dst, opts)
	must(t, err)
	opts.Limits.MaxEntries = 1
	input := strings.NewReader("abcTAIL")
	for _, h := range []Header{
		{Name: "../bad", Size: 1},
		{Name: "a", Mode: 0o10000},
		{Name: "a", Mode: 0o4755}, // Go uses fs.ModeSetuid, not raw Unix bits.
		{Name: "bad", Mode: fs.ModeSocket},
		{Name: "bad", Mode: fs.ModeDir | fs.ModeSymlink},
		{Name: "a", Mode: fs.ModeDir, Size: 1},
		{Name: "bad", Mode: fs.ModeSymlink, Linkname: "\x00"},
		{Name: "time", ModTime: time.Unix(0, math.MinInt64).Add(-time.Nanosecond)},
		{Name: "time", ModTime: time.Unix(0, math.MaxInt64).Add(time.Nanosecond)},
	} {
		wantErr(t, w.WriteEntry(h, input), fs.ErrInvalid)
	}
	wantErr(t, w.WriteEntry(Header{Name: "missing", Size: 1}, nil), fs.ErrInvalid)
	wantErr(t, w.WriteEntry(Header{Name: "big", Size: 2049}, input), ErrLimit)
	wantErr(t, w.WriteFile("a/b/c/d/e/f", nil, 0o644), ErrLimit)
	wantErr(t, w.WriteSparseEntry(Header{Name: "s", Size: 512}, []Range{{1, 2}, {3, 4}}, input), fs.ErrInvalid)
	wantErr(t, w.WriteSparseEntry(Header{Name: "s", Size: 512}, []Range{{1, 2}, {1, 2}}, input), fs.ErrInvalid)
	wantErr(t, w.WriteSparseEntry(Header{Name: "s", Size: math.MaxUint64}, nil, nil), fs.ErrInvalid)
	wantErr(t, w.WriteSparseEntry(Header{Name: "s", Size: math.MaxInt64}, []Range{{0, math.MaxInt64 - 1}}, input), fs.ErrInvalid)
	wantErr(t, w.WriteExtents(Header{Name: "ptr"}, []Extent{{Kind: Zero, Length: 1}}), fs.ErrInvalid)
	for _, h := range []Header{
		{Name: "ptr", Mode: fs.ModeDir},
		{Name: "ptr", Mode: fs.ModeSymlink, Linkname: "target"},
		{Name: "ptr", Size: 2},
	} {
		wantErr(t, w.WriteExtents(h, []Extent{{Kind: External, Locator: "key", Length: 1}}), fs.ErrInvalid)
	}
	wantErr(t, w.WriteExtents(Header{Name: "ptr"}, []Extent{
		{Kind: External, Locator: "key", Offset: math.MaxUint64, Length: 1},
	}), fs.ErrInvalid)
	wantErr(t, w.WriteExtents(Header{Name: "ptr"}, []Extent{
		{Kind: External, Locator: "key", Length: math.MaxUint64},
		{Kind: Zero, Length: 1},
	}), fs.ErrInvalid)
	equal(t, input.Len(), 7)
	equal(t, dst.Len(), 0)
	must(t, w.WriteEntry(Header{Name: "missing/ok", Size: 3}, input))
	equal(t, input.Len(), 4)
	wantErr(t, w.WriteEntry(Header{Name: "missing/ok", Size: 2}, input), fs.ErrExist)
	wantErr(t, w.WriteFile("missing/ok/child", nil, 0o644), fs.ErrInvalid)
	// A file ancestor takes precedence over the extent limit.
	wantErr(t, w.WriteExtents(Header{Name: "missing/ok/child"}, make([]Extent, 3)), fs.ErrInvalid)
	wantErr(t, w.WriteFile("missing", nil, 0o644), fs.ErrInvalid)
	wantErr(t, w.Close(), fs.ErrInvalid)
	equal(t, dst.Len(), 0)
	equal(t, input.Len(), 4)
	must(t, w.WriteEntry(Header{Name: "missing", Mode: fs.ModeDir | 0o700}, nil))
	// WriteFile must fill the missing "a" above an explicit directory.
	must(t, w.WriteEntry(Header{Name: "a/dir", Mode: fs.ModeDir | 0o710}, nil))
	must(t, w.WriteFile("a/dir/x", []byte("also"), 0o644))
	must(t, w.Close())
	n := dst.Len()
	must(t, w.Close())
	wantErr(t, w.WriteFile("late", nil, 0o644), fs.ErrClosed)
	equal(t, dst.Len(), n)
	r := reader(t, dst.Bytes())
	equal(t, contents(t, r, "missing/ok"), "abc")
	equal(t, lookup(t, r, "missing").Header().Mode, fs.ModeDir|0o700)
	equal(t, lookup(t, r, "a/dir").Header().Mode, fs.ModeDir|0o710)
	equal(t, contents(t, r, "a/dir/x"), "also")
}

type writeFunc func([]byte) (int, error)

func (f writeFunc) Write(p []byte) (int, error) { return f(p) }

func TestStickyFailures(t *testing.T) {
	for _, n := range []uint64{10, 1 << 20} {
		var dst bytes.Buffer
		w, err := NewWriter(&dst, WriterOptions{FrameSize: n})
		must(t, err)
		err = w.WriteEntry(Header{Name: "short", Size: 4}, strings.NewReader("xyz"))
		wantErr(t, err, io.ErrUnexpectedEOF)
		wantErr(t, err, ErrTransport)
		size := dst.Len()
		equal(t, size > 0, n == 10)
		equal(t, w.Close(), err)
		equal(t, w.WriteFile("next", nil, 0o644), err)
		equal(t, dst.Len(), size)
	}
	for _, cause := range []error{nil, context.Canceled} {
		calls := 0
		dst := writeFunc(func(p []byte) (int, error) {
			calls++
			return len(p) - 1, cause
		})
		w, err := NewWriter(dst)
		must(t, err)
		must(t, w.WriteFile("packed", []byte("abc"), 0o644))
		err = w.Close()
		if cause != nil {
			wantErr(t, err, cause)
		} else {
			wantErr(t, err, io.ErrShortWrite)
		}
		wantErr(t, err, ErrTransport)
		equal(t, w.Close(), err)
		equal(t, w.WriteFile("more", nil, 0o644), err)
		equal(t, calls, 1)
	}
}

func TestWriterBudgets(t *testing.T) {
	input := strings.NewReader("0123456789")
	for _, o := range []WriterOptions{
		{MaxStagingBytes: 512},
		{Limits: Limits{MaxItems: 14}},
		{Limits: Limits{MaxDepth: 4}},
	} {
		var dst bytes.Buffer
		w, err := NewWriter(&dst, o)
		must(t, err)
		wantErr(t, w.WriteEntry(Header{Name: "name", Size: 10}, input), ErrLimit)
		equal(t, input.Len(), 10)
		equal(t, dst.Len(), 0)
		must(t, w.Close())
	}
	limits := Limits{MaxItems: 20}
	split := archive(t, WriterOptions{Limits: limits}, func(w *Writer) {
		must(t, w.WriteFile("a", []byte("a"), 0o644))
		must(t, w.WriteFile("b", []byte("b"), 0o644))
	})
	must(t, reader(t, split, ReaderOptions{Limits: limits}).Verify())

	var b bytes.Buffer
	w, err := NewWriter(&b, WriterOptions{PageSize: 1, Limits: Limits{MaxPages: 1}})
	must(t, err)
	must(t, w.WriteFile("one", nil, 0o644))
	must(t, w.WriteFile("two", nil, 0o644))
	wantErr(t, w.Close(), ErrLimit)
	equal(t, b.Len(), 0)

	// With 16 pages the directory grows from 120 to 136 bytes when each
	// encoded page length needs two CBOR bytes.
	w, err = NewWriter(&b, WriterOptions{FrameSize: 128, PageSize: 1, Limits: Limits{MaxFrameBytes: 128}})
	must(t, err)
	for i := range 16 {
		must(t, w.WriteFile(fmt.Sprintf("e%02d", i), nil, 0o644))
	}
	before := b.Len()
	wantErr(t, w.Close(), ErrLimit)
	equal(t, b.Len(), before)
	must(t, w.WriteFile("more", nil, 0o644))

	// Trial compression must not overwrite the final packed payload.
	data := archive(t, WriterOptions{FrameSize: 1024, PageSize: 1, Limits: Limits{MaxFrameBytes: 1024}}, func(w *Writer) {
		for i := range 72 {
			must(t, w.WriteFile(fmt.Sprintf("e%02d", i), []byte("packed"), 0o644))
		}
	})
	r := reader(t, data)
	must(t, r.Verify())
	equal(t, contents(t, r, "e71"), "packed")
}

func TestOptionValidationBeforeIO(t *testing.T) {
	source := &recorder{Source: bytes.NewReader(make([]byte, 100))}
	_, err := NewReader(source, ReaderOptions{}, ReaderOptions{})
	wantErr(t, err, fs.ErrInvalid)
	for _, o := range []ReaderOptions{{FooterPrefetchBytes: -2}, {MetadataCacheBytes: -2}, {MaxCachedFrameBytes: -2}} {
		_, err := NewReader(source, o)
		wantErr(t, err, fs.ErrInvalid)
	}
	equal(t, source.sizes.Load(), 0)
	equal(t, source.calls.Load(), 0)
	dst := writeFunc(func([]byte) (int, error) { t.Fatal("unexpected write"); return 0, nil })
	_, err = NewWriter(dst, WriterOptions{}, WriterOptions{})
	wantErr(t, err, fs.ErrInvalid)
	for _, o := range []WriterOptions{{CompressionLevel: 10}, {CompressionLevel: -6}, {FrameSize: math.MaxUint64}, {PageSize: math.MaxUint64}} {
		_, err := NewWriter(dst, o)
		if !errors.Is(err, fs.ErrInvalid) && !errors.Is(err, ErrLimit) {
			t.Fatalf("invalid options %+v: %v", o, err)
		}
	}
}

type panicReader struct{}

func (panicReader) Read([]byte) (int, error) { panic("callback") }

func TestInterruptedWriter(t *testing.T) {
	interrupt := func(operation func() error) {
		t.Helper()
		defer func() {
			equal(t, recover(), any("callback"))
		}()
		must(t, operation())
		t.Error("missing callback panic")
	}
	w, err := NewWriter(io.Discard)
	must(t, err)
	interrupt(func() error { return w.WriteEntry(Header{Name: "file", Size: 1}, panicReader{}) })
	wantErr(t, w.Close(), ErrTransport)
	w, err = NewWriter(writeFunc(func([]byte) (int, error) { panic("callback") }))
	must(t, err)
	interrupt(w.Close)
	wantErr(t, w.Close(), ErrTransport)
}

type interruptedBody struct{}

func (interruptedBody) Read(p []byte) (int, error) {
	return copy(p, "x"), errors.Join(io.EOF, context.Canceled)
}

func TestFinalByteFailure(t *testing.T) {
	var dst bytes.Buffer
	w, err := NewWriter(&dst)
	must(t, err)
	wantErr(t, w.WriteEntry(Header{Name: "cancelled", Size: 1}, interruptedBody{}), context.Canceled)
	wantErr(t, w.Close(), context.Canceled)
	equal(t, dst.Len(), 0)
}

func TestStoredExtentsTrackTarOffsets(t *testing.T) {
	// Each write to the sink is a single frame. Measure decoded positions
	// independently, then let archive/tar locate each physical payload.
	var out, raw bytes.Buffer
	positions := make(map[frameID]uint64)
	z, err := zstd.NewReader(nil, zstd.WithDecoderConcurrency(1))
	must(t, err)
	defer z.Close()
	dst := writeFunc(func(data []byte) (int, error) {
		if data[0] == 0x28 {
			positions[frameID{uint64(out.Len()), uint64(len(data))}] = uint64(raw.Len())
			part, err := z.DecodeAll(data, nil)
			must(t, err)
			raw.Write(part)
		}
		return out.Write(data)
	})
	w, err := NewWriter(dst, WriterOptions{FrameSize: 2048})
	must(t, err)
	must(t, w.WriteFile("z", []byte("first"), 0o644))
	must(t, w.WriteFile("a", []byte("second"), 0o644))
	must(t, w.WriteFile("data", bytes.Repeat([]byte("abc"), 3000), 0o644))
	must(t, w.WriteSparseEntry(Header{Name: "sparse", Size: 10000}, []Range{{10, 4106}, {9000, 9311}}, bytes.NewReader(make([]byte, 4096+311))))
	must(t, w.Close())
	r := reader(t, out.Bytes())
	input := bytes.NewReader(raw.Bytes())
	tr := tar.NewReader(input)
	for _, name := range []string{"z", "a", "data", "sparse"} {
		h, err := tr.Next()
		must(t, err)
		equal(t, h.Name, name)
		cursor := uint64(raw.Len() - input.Len())
		for x := range lookup(t, r, name).Extents() {
			if x.Kind == Zero {
				continue
			}
			base, ok := positions[frameID{x.FrameOffset, x.FrameSize}]
			equal(t, ok, true)
			equal(t, base+x.Offset, cursor)
			cursor += x.Length
		}
		_, err = io.Copy(io.Discard, tr)
		must(t, err)
		equal(t, uint64(raw.Len()-input.Len()), cursor)
	}
	_, err = tr.Next()
	wantErr(t, err, io.EOF)
	equal(t, input.Len(), 0)
}
