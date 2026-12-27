package zstar

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"iter"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/fstest"
	"time"
)

func must(t testing.TB, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func wantErr(t testing.TB, err, kind error) {
	t.Helper()
	if !errors.Is(err, kind) {
		t.Fatalf("got error %v, want %v", err, kind)
	}
}

func equal[T comparable](t testing.TB, got, want T) {
	t.Helper()
	if got != want {
		t.Fatalf("got %#v, want %#v", got, want)
	}
}

func equalHeader(t testing.TB, got any, want Header) {
	t.Helper()
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got header %#v, want %#v", got, want)
	}
}

func archive(t testing.TB, opts WriterOptions, build func(*Writer)) []byte {
	t.Helper()
	var b bytes.Buffer
	w, err := NewWriter(&b, opts)
	must(t, err)
	build(w)
	must(t, w.Close())
	return b.Bytes()
}

func reader(t testing.TB, b []byte, opts ...ReaderOptions) *Reader {
	t.Helper()
	r, err := NewReader(bytes.NewReader(b), opts...)
	must(t, err)
	return r
}

func lookup(t testing.TB, r *Reader, name string) Entry {
	t.Helper()
	e, err := r.Lookup(name)
	must(t, err)
	return e
}

func contents(t testing.TB, r *Reader, name string) string {
	t.Helper()
	b, err := fs.ReadFile(r, name)
	must(t, err)
	return string(b)
}

func mustReadAt(t testing.TB, r io.ReaderAt, p []byte, off int64) {
	t.Helper()
	n, err := r.ReadAt(p, off)
	must(t, err)
	equal(t, n, len(p))
}

func sample(t testing.TB) []byte {
	t.Helper()
	return archive(t, WriterOptions{FrameSize: 2048, PageSize: 1}, func(w *Writer) {
		must(t, w.WriteFile("z", []byte("last"), 0o644))
		must(t, w.WriteFile("a/b/π", bytes.Repeat([]byte("abc"), 1800), 0o644))
		must(t, w.WriteFile("a!", []byte("first"), 0o644))
		must(t, w.WriteFile("a/empty", nil, 0o644))
		must(t, w.WriteEntry(Header{
			Name: "link", Linkname: "/../a//b/π", ModTime: time.Unix(0, -1).UTC(),
			Mode: fs.ModeSymlink | fs.ModeSetuid | fs.ModeSetgid | fs.ModeSticky | 0o777,
		}, nil))
	})
}

func TestOpenReader(t *testing.T) {
	name := filepath.Join(t.TempDir(), "example.tar.zst")
	_, err := OpenReader(name)
	wantErr(t, err, fs.ErrNotExist)
	must(t, os.WriteFile(name, []byte("short"), 0o600))
	_, err = OpenReader(name)
	wantErr(t, err, ErrNotZstar)
	var pe *fs.PathError
	if !errors.As(err, &pe) || pe.Path != name {
		t.Fatalf("missing path for invalid archive: %v", err)
	}

	must(t, os.WriteFile(name, sample(t), 0o600))
	r, err := OpenReader(name, ReaderOptions{Limits: Limits{MaxReadBytes: 4}})
	must(t, err)
	_, err = r.ReadFile("a!")
	wantErr(t, err, ErrLimit)
	b, err := fs.ReadFile(r, "z")
	must(t, err)
	equal(t, string(b), "last")
	e, err := r.Lookup("z")
	must(t, err)
	must(t, r.Close())
	must(t, r.Close())
	_, err = r.file.ReadAt(b, 0)
	wantErr(t, err, fs.ErrClosed)
	// Both the page and frame were cached before Close.
	_, err = r.Lookup("z")
	wantErr(t, err, fs.ErrClosed)
	_, err = e.ReadAt(b, 0)
	wantErr(t, err, fs.ErrClosed)
}

type sizedReaderAt struct {
	io.ReaderAt
	size int64
}

func (s sizedReaderAt) Size() int64 { return s.size }

func TestSourceValidation(t *testing.T) {
	data := externalFile(t, Extent{Kind: External, Locator: "object", Length: 1})
	for _, src := range []Source{nil, (*FileSource)(nil), sizedReaderAt{size: -1}} {
		_, err := NewReader(src)
		wantErr(t, err, fs.ErrInvalid)
		r := reader(t, data, ReaderOptions{Resolver: &fixedResolver{src}})
		_, err = r.ReadFile("file")
		wantErr(t, err, fs.ErrInvalid)
	}
	r := reader(t, data, ReaderOptions{Resolver: ResolverFunc(nil)})
	_, err := r.ReadFile("file")
	wantErr(t, err, errors.ErrUnsupported)
	_, err = NewReader(sizedReaderAt{size: 0})
	wantErr(t, err, ErrNotZstar)
}

func TestNewReaderBorrowsFileSource(t *testing.T) {
	_, err := NewFileSource(nil)
	wantErr(t, err, fs.ErrInvalid)
	dir := t.TempDir()
	_, err = OpenFileSource(dir)
	wantErr(t, err, fs.ErrInvalid)
	f, err := os.CreateTemp(dir, "archive")
	must(t, err)
	empty, err := NewFileSource(f)
	must(t, err)
	_, err = NewReader(empty)
	wantErr(t, err, ErrNotZstar)
	data := sample(t)
	_, err = f.Write(data)
	must(t, err)
	_, err = f.Seek(7, io.SeekStart)
	must(t, err)
	src, err := NewFileSource(f)
	must(t, err)
	equal(t, src.Size(), int64(len(data)))
	r, err := NewReader(src)
	must(t, err)
	equal(t, contents(t, r, "z"), "last")
	pos, err := f.Seek(0, io.SeekCurrent)
	must(t, err)
	equal(t, pos, 7)
	must(t, f.Close())
	// Stat reports an invalid handle on Windows. Preserve the native cause.
	_, statErr := f.Stat()
	_, err = NewFileSource(f)
	if err == nil || !errors.Is(err, errors.Unwrap(statErr)) {
		t.Fatalf("NewFileSource on a closed file returned %v, want %v", err, statErr)
	}
}

func TestMemberAsSource(t *testing.T) {
	data := sample(t)
	outer := archive(t, WriterOptions{}, func(w *Writer) {
		must(t, w.WriteFile("nested", data, 0o644))
	})
	f, err := lookup(t, reader(t, outer), "nested").Open()
	must(t, err)
	equal(t, f.Size(), int64(len(data)))
	inner, err := NewReader(f)
	must(t, err)
	equal(t, contents(t, inner, "z"), "last")
	pos, err := f.Seek(0, io.SeekCurrent)
	must(t, err)
	equal(t, pos, 0)
	must(t, f.Close())
}

func TestFilesystem(t *testing.T) {
	r := reader(t, sample(t))
	want := []string{"a", "a!", "a/b", "a/b/π", "a/empty", "link", "z"}
	must(t, fstest.TestFS(r, want...))
	for range 2 {
		var names []string
		for e, err := range r.Entries() {
			must(t, err)
			names = append(names, e.Header().Name)
		}
		equal(t, slices.Equal(names, want), true)
	}
	target, err := fs.ReadLink(r, "link")
	must(t, err)
	equal(t, target, "/../a//b/π")
	info, err := fs.Lstat(r, "link")
	must(t, err)
	equal(t, info.Mode(), fs.ModeSymlink|fs.ModeSetuid|fs.ModeSetgid|fs.ModeSticky|0o777)
	equal(t, info.ModTime(), time.Unix(0, -1).UTC())
	info, err = fs.Stat(r, ".")
	must(t, err)
	equal(t, info.IsDir(), true)
	equal(t, info.Name(), ".")
	_, err = fs.ReadLink(r, "a")
	wantErr(t, err, fs.ErrInvalid)
	for _, name := range []string{"link", "a"} {
		e := lookup(t, r, name)
		_, err := e.Open()
		wantErr(t, err, fs.ErrInvalid)
		_, err = e.ReadAt(nil, 0)
		wantErr(t, err, fs.ErrInvalid)
		f, err := r.Open(name)
		must(t, err)
		_, err = f.Read(nil)
		wantErr(t, err, fs.ErrInvalid)
		must(t, f.Close())
		_, err = f.Stat()
		wantErr(t, err, fs.ErrClosed)
	}
	for _, name := range []string{"", ".", "..", "/a", "a/", "a//b", "a/../b", "\xff", "a\x00b", strings.Repeat("α", 128), strings.Repeat("a/", 2048) + "a"} {
		_, err := r.Lookup(name)
		wantErr(t, err, fs.ErrInvalid)
		var pe *fs.PathError
		if !errors.As(err, &pe) || pe.Path != name {
			t.Errorf("path error for %q: %v", name, err)
		}
		if name != "." {
			_, err = r.Open(name)
			wantErr(t, err, fs.ErrInvalid)
		}
	}
	for _, name := range []string{"A", "a/b/x", "zz"} {
		e, err := r.Lookup(name)
		wantErr(t, err, fs.ErrNotExist)
		equal(t, e, Entry{})
	}
}

func TestZeroEntry(t *testing.T) {
	var e Entry
	equalHeader(t, e.Header(), Header{})
	equal(t, len(slices.Collect(e.Extents())), 0)
	_, err := e.Open()
	wantErr(t, err, fs.ErrInvalid)
	_, err = e.ReadAt(nil, 0)
	wantErr(t, err, fs.ErrInvalid)
	w, err := NewWriter(io.Discard)
	must(t, err)
	wantErr(t, w.Materialize(e), fs.ErrInvalid)
	wantErr(t, w.Reference(e, nil), fs.ErrInvalid)
	must(t, w.Close())
	wantErr(t, w.Materialize(e), fs.ErrClosed)
}

type readAtFunc func(p []byte, off int64) (int, error)

func (f readAtFunc) ReadAt(p []byte, off int64) (int, error) { return f(p, off) }

type recorder struct {
	Source
	sizes, calls, bytes atomic.Int64
}

func (s *recorder) Size() int64 {
	s.sizes.Add(1)
	return s.Source.Size()
}

func (s *recorder) ReadAt(p []byte, off int64) (int, error) {
	s.calls.Add(1)
	s.bytes.Add(int64(len(p)))
	return s.Source.ReadAt(p, off)
}

func TestIndexedReadsAndCaching(t *testing.T) {
	data := sample(t)
	src := &recorder{Source: bytes.NewReader(data)}
	size := int64(len(data))
	opts := ReaderOptions{FooterPrefetchBytes: -1}
	r, err := NewReader(src, opts)
	must(t, err)
	f, err := parseFooter(data[size-footerSize:], uint64(size))
	must(t, err)
	equal(t, src.bytes.Load(), size-int64(f.directory))
	equal(t, src.calls.Load(), 2)
	// Opening and an early break only touch the directory and first page.
	for e, err := range r.Entries() {
		must(t, err)
		equal(t, e.Header().Name, "a")
		break
	}
	equal(t, src.calls.Load(), 3)
	e := lookup(t, r, "a/b/π")
	equal(t, src.calls.Load(), 5)
	mustReadAt(t, e, nil, int64(e.Header().Size))
	lookup(t, r, "a/b/π")
	equal(t, src.calls.Load(), 5)
	var b [6]byte
	mustReadAt(t, e, b[:], 2046)
	equal(t, string(b[:]), "abcabc")
	equal(t, src.calls.Load(), 7)
	mustReadAt(t, e, b[:], 2046)
	equal(t, src.calls.Load(), 7)
	equal(t, src.sizes.Load(), 1)
	opts.MetadataCacheBytes = -1
	opts.FooterPrefetchBytes = size
	r, err = NewReader(src, opts)
	must(t, err)
	for range 2 {
		lookup(t, r, "a/b/π")
	}
	equal(t, src.calls.Load(), 8)
	// With no prefetch or parsed cache, a directory listing starts at
	// its own page and visits only its prefix plus a boundary page.
	opts.FooterPrefetchBytes = -1
	r, err = NewReader(src, opts)
	must(t, err)
	src.calls.Store(0)
	list, err := fs.ReadDir(r, "a/b")
	must(t, err)
	equal(t, len(list), 1)
	equal(t, list[0].Name(), "π")
	equal(t, src.calls.Load(), 4)
}

func TestEntriesUnder(t *testing.T) {
	r := reader(t, sample(t))
	for _, tc := range []struct {
		name  string
		depth int
		paths []string
		err   error
	}{
		{".", 2, []string{"a", "a!", "a/b", "a/empty", "link", "z"}, nil},
		{"a", 0, []string{"a/b", "a/b/π", "a/empty"}, nil},
		{"a", 1, []string{"a/b", "a/empty"}, nil},
		{".", -1, nil, fs.ErrInvalid},
		{"link", 0, nil, fs.ErrInvalid},
		{"absent", 0, nil, fs.ErrNotExist},
	} {
		var paths []string
		var failure error
		for e, err := range r.EntriesUnder(tc.name, tc.depth) {
			must(t, failure) // The iterator stops after the first error.
			if err != nil {
				equal(t, e, Entry{})
				failure = err
			} else {
				paths = append(paths, e.Header().Name)
			}
		}
		wantErr(t, failure, tc.err)
		equal(t, slices.Equal(paths, tc.paths), true)
	}
}

func TestReadDirSkipsDescendantPages(t *testing.T) {
	// "a!" sorts before "a/" and "a0" immediately after its subtree.
	// Exercise both standalone pages and pages straddling a subtree boundary.
	for _, pageSize := range []uint64{1, 128, 512} {
		data := archive(t, WriterOptions{PageSize: pageSize}, func(w *Writer) {
			for _, name := range []string{"d/a!", "d/a0", "d/z/item", "e"} {
				must(t, w.WriteFile(name, nil, 0o644))
			}
			for i := range 128 {
				must(t, w.WriteFile(fmt.Sprintf("d/a/%03d/file", i), nil, 0o644))
			}
		})
		src := &recorder{Source: bytes.NewReader(data)}
		for dir, want := range map[string][]string{".": {"d", "e"}, "d": {"a", "a!", "a0", "z"}} {
			opts := ReaderOptions{FooterPrefetchBytes: -1, MetadataCacheBytes: -1}
			if pageSize == 1 {
				// The listing budget counts yielded children, including when
				// skipping requires a peek at the first descendant.
				opts.Limits.MaxEntries = uint64(len(want))
			}
			r, err := NewReader(src, opts)
			must(t, err)
			src.calls.Store(0)
			list, err := r.ReadDir(dir)
			must(t, err)
			equal(t, len(list), len(want))
			for i, name := range want {
				equal(t, list[i].Name(), name)
			}
			if calls := src.calls.Load(); calls > 8 {
				t.Fatalf("listing %q fetched %d pages for %d children", dir, calls, len(want))
			}
		}
	}
}

func TestSnapshotAndShortReads(t *testing.T) {
	data := sample(t)
	base := bytes.NewReader(data)
	var changed bool
	src := readAtFunc(func(p []byte, off int64) (int, error) {
		if changed {
			return 0, fmt.Errorf("validator: %w", ErrSnapshotChanged)
		}
		n, err := base.ReadAt(p, off)
		if err != nil {
			return n, err
		}
		return n, io.EOF
	})
	r, err := NewReader(io.NewSectionReader(src, 0, base.Size()))
	must(t, err)
	e := lookup(t, r, "a/b/π")
	f, err := e.Open()
	must(t, err)
	var b [1]byte
	_, err = f.Read(b[:])
	must(t, err)
	next, stop := iter.Pull2(r.Entries())
	defer stop()
	_, err, ok := next()
	must(t, err)
	equal(t, ok, true)
	dst, err := NewWriter(io.Discard)
	must(t, err)
	calls := 0
	err = dst.Reference(e, func(Extent) (string, error) {
		calls++
		changed = true
		_, readErr := f.ReadAt(b[:], 3000)
		wantErr(t, readErr, ErrSnapshotChanged)
		return "stale", nil
	})
	equal(t, calls, 1)
	wantErr(t, err, ErrSnapshotChanged)
	wantErr(t, err, ErrTransport)
	must(t, dst.WriteFile(e.Header().Name, nil, 0o644))
	must(t, dst.Close())
	changed = false
	_, err = r.Lookup("a/b/π")
	wantErr(t, err, ErrSnapshotChanged)
	_, err = e.ReadAt(nil, 0)
	wantErr(t, err, ErrSnapshotChanged)
	_, err = f.ReadAt(b[:], 0)
	wantErr(t, err, ErrSnapshotChanged)
	_, err, ok = next()
	equal(t, ok, true)
	wantErr(t, err, ErrSnapshotChanged)
	_, err, ok = next()
	must(t, err)
	equal(t, ok, false)
	must(t, f.Close())

	for _, cause := range []error{nil, io.EOF, io.ErrUnexpectedEOF} {
		bad := readAtFunc(func(p []byte, _ int64) (int, error) { return len(p) - 1, cause })
		_, err = NewReader(io.NewSectionReader(bad, 0, base.Size()))
		wantErr(t, err, io.ErrUnexpectedEOF)
		wantErr(t, err, ErrTransport)
	}
}

func TestCursorsAndReadLimits(t *testing.T) {
	r := reader(t, sample(t), ReaderOptions{Limits: Limits{MaxReadBytes: 5}})
	e := lookup(t, r, "a/b/π")
	a, err := e.Open()
	must(t, err)
	b, err := e.Open()
	must(t, err)
	var buf [12]byte
	n, err := a.Read(buf[:])
	must(t, err)
	equal(t, n, 5)
	equal(t, string(buf[:n]), "abcab")
	n, err = b.Read(buf[:1])
	must(t, err)
	equal(t, n, 1)
	equal(t, buf[0], byte('a'))
	for _, src := range []io.ReaderAt{e, a} {
		n, err = src.ReadAt(buf[:4], 5398)
		equal(t, err, io.EOF)
		equal(t, n, 2)
		equal(t, string(buf[:n]), "bc")
		n, err = src.ReadAt(buf[:1], 5400)
		equal(t, err, io.EOF)
		equal(t, n, 0)
		mustReadAt(t, src, nil, 5401)
		_, err = src.ReadAt(buf[:1], -1)
		wantErr(t, err, fs.ErrInvalid)
		_, err = src.ReadAt(buf[:], 5398)
		wantErr(t, err, ErrLimit)
	}
	pos, err := a.Seek(0, io.SeekCurrent)
	must(t, err)
	equal(t, pos, 5)
	_, err = a.Seek(-6, io.SeekCurrent)
	wantErr(t, err, fs.ErrInvalid)
	pos, err = a.Seek(100, io.SeekEnd)
	must(t, err)
	equal(t, pos, 5500)
	_, err = a.Read(buf[:1])
	wantErr(t, err, io.EOF)
	pos, err = a.Seek(math.MaxInt64, io.SeekCurrent)
	wantErr(t, err, fs.ErrInvalid)
	equal(t, pos, 5500)
	_, err = fs.ReadFile(r, e.Header().Name)
	wantErr(t, err, ErrLimit)
	_, err = a.Seek(0, io.SeekStart)
	must(t, err)
	all, err := io.ReadAll(a)
	must(t, err)
	equal(t, string(all), strings.Repeat("abc", 1800))
	must(t, a.Close())
	must(t, a.Close())
	_, err = a.Seek(0, io.SeekStart)
	wantErr(t, err, fs.ErrClosed)
	_, err = a.ReadAt(buf[:1], 0)
	wantErr(t, err, fs.ErrClosed)
	must(t, b.Close())
}

func TestConcurrentReads(t *testing.T) {
	r := reader(t, sample(t), ReaderOptions{FooterPrefetchBytes: -1, MetadataCacheBytes: 3000})
	e := lookup(t, r, "a/b/π")
	f, err := e.Open()
	must(t, err)
	sources := []io.ReaderAt{e, f}
	var wg sync.WaitGroup
	for i := range 16 {
		wg.Go(func() {
			b := make([]byte, 87)
			for j := range 10 {
				off := 3 * ((i + j) * 101 % 1700)
				n, err := sources[j%2].ReadAt(b, int64(off))
				if err != nil || n != len(b) || string(b) != strings.Repeat("abc", 29) {
					t.Errorf("read at %d: n=%d err=%v", off, n, err)
				}
				if _, err := r.Lookup("a/b/π"); err != nil {
					t.Error(err)
				}
			}
		})
	}
	wg.Wait()
	must(t, f.Close())
}

func TestFrameEvictionWithOpenCursors(t *testing.T) {
	for _, tt := range []struct {
		size  int
		limit int64
		calls int64
	}{
		{128 << 10, 128 << 10, 1},
		{256 << 10, 128 << 10, 2},
		{1 << 20, 0, 1},
		{1 << 20, -1, 2},
	} {
		size := tt.size
		raw := make([]byte, 12*size)
		for i := range raw {
			raw[i] = byte(i/size + 1)
		}
		data := archive(t, WriterOptions{FrameSize: uint64(size)}, func(w *Writer) {
			must(t, w.WriteFile("file", raw, 0o644))
		})
		src := &recorder{Source: bytes.NewReader(data)}
		r, err := NewReader(src, ReaderOptions{MaxCachedFrameBytes: tt.limit})
		must(t, err)
		e := lookup(t, r, "file")
		a, err := e.Open()
		must(t, err)
		b, err := e.Open()
		must(t, err)
		var p [16]byte
		src.calls.Store(0)
		for _, f := range []*File{a, b} {
			_, err := f.Read(p[:])
			must(t, err)
			equal(t, bytes.Equal(p[:], raw[:len(p)]), true)
		}
		equal(t, src.calls.Load(), tt.calls)
		// Evict the first frame and recycle multiple buffers while a still
		// holds the first frame. Mix positional and cursor reads.
		for i := 1; i < 12; i++ {
			_, err = b.ReadAt(p[:], int64(i*size))
			must(t, err)
			equal(t, bytes.Equal(p[:], raw[i*size:i*size+len(p)]), true)
		}
		must(t, b.Close())
		src.calls.Store(0)
		_, err = a.Read(p[:])
		must(t, err)
		equal(t, bytes.Equal(p[:], raw[len(p):2*len(p)]), true)
		equal(t, src.calls.Load(), 0)
		must(t, a.Close())
	}
}
