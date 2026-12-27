package zstar

import (
	"bytes"
	"errors"
	"io"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
)

type fixedResolver struct {
	source Source
}

func (r *fixedResolver) Resolve(string) (Source, error) {
	return r.source, nil
}

type closingSource struct {
	Source
	close func() error
}

func (r closingSource) Close() error { return r.close() }

func externalFile(t testing.TB, x ...Extent) []byte {
	t.Helper()
	return archive(t, WriterOptions{}, func(w *Writer) {
		must(t, w.WriteExtents(Header{Name: "file"}, x))
	})
}

func TestResolverBorrowsSectionsAndClosesOwnedFiles(t *testing.T) {
	f, err := lookup(t, reader(t, sample(t)), "z").Open()
	must(t, err)
	borrowed := &recorder{Source: io.NewSectionReader(f, 0, f.Size())}
	store := &fixedResolver{borrowed}
	data := externalFile(t,
		Extent{Kind: External, Locator: "z", Offset: 1, Length: 1},
		Extent{Kind: External, Locator: "z", Offset: 2, Length: 1})
	r := reader(t, data, ReaderOptions{Resolver: store})
	equal(t, contents(t, r, "file"), "as")
	equal(t, borrowed.sizes.Load(), 1)
	equal(t, borrowed.calls.Load(), 2)
	pos, err := f.Seek(0, io.SeekCurrent)
	must(t, err)
	equal(t, pos, 0)

	store.source = f
	equal(t, contents(t, r, "file"), "as")
	_, err = f.Stat()
	wantErr(t, err, fs.ErrClosed)
}

func TestFileSourceResolver(t *testing.T) {
	path := filepath.Join(t.TempDir(), "object")
	data := externalFile(t, Extent{Kind: External, Locator: "object", Length: 2})
	var src *FileSource
	resolve := func(string) (Source, error) {
		var err error
		src, err = OpenFileSource(path)
		return src, err
	}
	r := reader(t, data, ReaderOptions{Resolver: ResolverFunc(resolve)})
	_, err := r.ReadFile("file")
	wantErr(t, err, fs.ErrNotExist)
	must(t, os.WriteFile(path, []byte("xy"), 0o600))
	equal(t, contents(t, r, "file"), "xy")
	_, err = src.ReadAt(make([]byte, 1), 0)
	wantErr(t, err, fs.ErrClosed)
}

func TestExternalSourceReuse(t *testing.T) {
	const locator = "opaque %20\n\x00\x7f雪"
	data := externalFile(t,
		Extent{Kind: Zero, Length: 3},
		Extent{Kind: External, Locator: locator, Offset: 1, Length: 2},
		Extent{Kind: External, Locator: locator, Length: 3},
		Extent{Kind: Zero, Length: 1})
	e := lookup(t, reader(t, data), "file")
	b := bytes.Repeat([]byte{0xff}, 9)
	mustReadAt(t, e, b[:3], 0)
	equal(t, string(b[:3]), "\x00\x00\x00")
	n, err := e.ReadAt(b, 0)
	equal(t, n, 3)
	wantErr(t, err, errors.ErrUnsupported)
	var opens, closes atomic.Int64
	resolve := func(key string) (Source, error) {
		if key != locator {
			t.Errorf("wrong locator %q", key)
		}
		opens.Add(1)
		s := bytes.NewReader([]byte("1ab"))
		return closingSource{s, func() error { closes.Add(1); return nil }}, nil
	}
	r := reader(t, data, ReaderOptions{Resolver: ResolverFunc(resolve)})
	e = lookup(t, r, "file")
	f, err := e.Open()
	must(t, err)
	equal(t, opens.Load(), 0)
	var wg sync.WaitGroup
	for range 16 {
		wg.Go(func() {
			var p [5]byte
			n, err := f.ReadAt(p[:], 3)
			if err != nil || n != 5 || string(p[:]) != "ab1ab" {
				t.Errorf("ReadAt got %q, %d, %v", p, n, err)
			}
		})
	}
	wg.Wait()
	all, err := io.ReadAll(f)
	must(t, err)
	equal(t, string(all), "\x00\x00\x00ab1ab\x00")
	equal(t, opens.Load(), 1)
	equal(t, closes.Load(), 0)
	_, err = f.Seek(0, io.SeekStart)
	must(t, err)
	mustReadAt(t, e, b, 0)
	equal(t, string(b), string(all))
	reopened := reader(t, data, ReaderOptions{Resolver: ResolverFunc(resolve)})
	mustReadAt(t, lookup(t, reopened, "file"), b, 0)
	equal(t, string(b), string(all))
	equal(t, opens.Load(), 3)
	equal(t, closes.Load(), 2)
	must(t, f.Close())
	must(t, f.Close())
	equal(t, closes.Load(), 3)
}

func TestExternalBoundsAndCleanup(t *testing.T) {
	data := externalFile(t, Extent{Kind: External, Locator: "object", Offset: 2, Length: 5})
	closed := 0
	cleanup := errors.New("cleanup")
	entry := func(src Source) Entry {
		t.Helper()
		store := &fixedResolver{closingSource{src, func() error { closed++; return cleanup }}}
		return lookup(t, reader(t, data, ReaderOptions{Resolver: store}), "file")
	}
	noRead := readAtFunc(func([]byte, int64) (int, error) {
		t.Fatal("partial selection must not be fetched")
		return 0, nil
	})
	_, err := entry(sizedReaderAt{noRead, 5}).ReadAt(make([]byte, 1), 0)
	wantErr(t, err, cleanup)
	wantErr(t, err, ErrMalformedMetadata)
	equal(t, closed, 1)
	short := readAtFunc(func(p []byte, _ int64) (int, error) { return len(p) - 1, io.EOF })
	f, err := entry(sizedReaderAt{short, 7}).Open()
	must(t, err)
	_, err = f.Read(make([]byte, 5))
	wantErr(t, err, io.ErrUnexpectedEOF)
	wantErr(t, err, ErrTransport)
	wantErr(t, f.Close(), cleanup)
	wantErr(t, f.Close(), cleanup)
	equal(t, closed, 2)
	_, err = entry(sizedReaderAt{noRead, -1}).ReadAt(make([]byte, 1), 0)
	wantErr(t, err, fs.ErrInvalid)
	wantErr(t, err, cleanup)
	equal(t, closed, 3)
	w, err := NewWriter(io.Discard)
	must(t, err)
	wantErr(t, w.Materialize(entry(bytes.NewReader([]byte("1234567")))), cleanup)
	wantErr(t, w.Close(), cleanup)
	equal(t, closed, 4)
}

func TestExternalSnapshotIsolation(t *testing.T) {
	data := externalFile(t, Extent{Kind: External, Locator: "a", Length: 1}, Extent{Kind: External, Locator: "b", Length: 1})
	var requests, closed int
	resolve := func(name string) (Source, error) {
		if name == "a" {
			return sizedReaderAt{readAtFunc(func([]byte, int64) (int, error) {
				requests++
				return 0, ErrSnapshotChanged
			}), 1}, nil
		}
		return closingSource{bytes.NewReader([]byte(name)), func() error {
			closed++
			return nil
		}}, nil
	}
	r := reader(t, data, ReaderOptions{Resolver: ResolverFunc(resolve)})
	f, err := lookup(t, r, "file").Open()
	must(t, err)
	var p [1]byte
	for range 2 {
		_, err = f.ReadAt(p[:], 0)
		wantErr(t, err, ErrSnapshotChanged)
	}
	equal(t, requests, 1)
	for range 2 {
		mustReadAt(t, f, p[:], 1)
		equal(t, string(p[:]), "b")
	}
	lookup(t, r, "file")
	must(t, f.Close())
	equal(t, closed, 1)
	r = reader(t, data, ReaderOptions{Resolver: ResolverFunc(resolve), MaxExternalSources: 1})
	f, err = lookup(t, r, "file").Open()
	must(t, err)
	_, err = f.ReadAt(p[:], 1)
	must(t, err)
	_, err = f.ReadAt(p[:], 0)
	wantErr(t, err, ErrLimit)
	must(t, f.Close())
	equal(t, requests, 1)
	equal(t, closed, 2)
}

func TestReadAtSizeLimit(t *testing.T) {
	first := Extent{Kind: External, Locator: "first", Length: 1}
	r := reader(t, externalFile(t, first, Extent{Kind: Zero, Length: math.MaxInt64 - 1}))
	e := lookup(t, r, "file")
	b := []byte{0xff, 0xff}
	n, err := e.ReadAt(b, math.MaxInt64-1)
	equal(t, err, io.EOF)
	equal(t, n, 1)
	equal(t, b[0], byte(0))

	r = reader(t, externalFile(t, first, Extent{Kind: Zero, Length: math.MaxInt64}))
	e = lookup(t, r, "file")
	_, err = e.ReadAt(b, 0)
	wantErr(t, err, ErrLimit)
	_, err = e.Open()
	wantErr(t, err, ErrLimit)
	_, err = fs.Stat(r, "file")
	wantErr(t, err, ErrLimit)
	_, err = fs.ReadFile(r, "file")
	wantErr(t, err, ErrLimit)
}

func TestResolveFailureReleasesSource(t *testing.T) {
	data := externalFile(t, Extent{Kind: External, Locator: "test", Length: 2})
	released := 0
	closeErr := errors.New("failed release")
	resolve := func(string) (Source, error) {
		return closingSource{close: func() error { released++; return closeErr }}, fs.ErrNotExist
	}
	r := reader(t, data, ReaderOptions{Resolver: ResolverFunc(resolve)})
	_, err := lookup(t, r, "file").ReadAt(make([]byte, 1), 0)
	wantErr(t, err, fs.ErrNotExist)
	wantErr(t, err, closeErr)
	equal(t, released, 1)
}

func TestFileRetryDuringFailedSourceCleanup(t *testing.T) {
	data := externalFile(t, Extent{Kind: External, Locator: "a", Length: 1})
	var f *File
	opens := 0
	resolve := func(name string) (Source, error) {
		opens++
		if opens == 1 {
			return closingSource{close: func() error {
				// Cleanup can read the same locator through the open file.
				var p [1]byte
				mustReadAt(t, f, p[:], 0)
				equal(t, string(p[:]), "a")
				return nil
			}}, fs.ErrNotExist
		}
		return bytes.NewReader([]byte(name)), nil
	}
	r := reader(t, data, ReaderOptions{Resolver: ResolverFunc(resolve)})
	f, err := lookup(t, r, "file").Open()
	must(t, err)
	_, err = f.ReadAt(make([]byte, 1), 0)
	wantErr(t, err, fs.ErrNotExist)
	mustReadAt(t, f, make([]byte, 1), 0)
	equal(t, opens, 2)
	must(t, f.Close())
}

func TestFileRetriesFailedResolution(t *testing.T) {
	data := externalFile(t,
		Extent{Kind: External, Locator: "a", Length: 1},
		Extent{Kind: External, Locator: "b", Length: 1})
	var opens, closes atomic.Int64
	openErr, closeErr := errors.New("unavailable"), errors.New("failed cleanup")
	resolve := func(name string) (Source, error) {
		if name != "a" {
			t.Errorf("unexpected resolution of %q", name)
		}
		if opens.Add(1) == 1 {
			return closingSource{close: func() error { closes.Add(1); return closeErr }}, openErr
		}
		return closingSource{bytes.NewReader([]byte(name)), func() error { closes.Add(1); return nil }}, nil
	}
	r := reader(t, data, ReaderOptions{Resolver: ResolverFunc(resolve), MaxExternalSources: 1})
	f, err := lookup(t, r, "file").Open()
	must(t, err)
	var buf [1]byte
	n, err := f.Read(buf[:])
	equal(t, n, 0)
	wantErr(t, err, openErr)
	wantErr(t, err, closeErr)
	equal(t, closes.Load(), 1)
	// A failed open still consumes the locator's slot.
	_, err = f.ReadAt(buf[:], 1)
	wantErr(t, err, ErrLimit)

	var wg sync.WaitGroup
	for range 16 {
		wg.Go(func() {
			var p [1]byte
			if n, err := f.ReadAt(p[:], 0); err != nil || n != 1 || p[0] != 'a' {
				t.Errorf("retry got %q, %d, %v", p, n, err)
			}
		})
	}
	wg.Wait()
	_, err = io.ReadFull(f, buf[:])
	must(t, err)
	equal(t, string(buf[:]), "a")
	equal(t, opens.Load(), 2)
	must(t, f.Close())
	equal(t, closes.Load(), 2)
}
