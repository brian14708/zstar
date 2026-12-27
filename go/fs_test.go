package zstar

import (
	"errors"
	"io"
	"io/fs"
	"slices"
	"testing"
	"testing/fstest"
	"time"
)

func TestWriteFile(t *testing.T) {
	const name = "bin/run"
	data := archive(t, WriterOptions{}, func(w *Writer) {
		for _, mode := range []fs.FileMode{fs.ModeDir, fs.ModeSymlink, fs.ModeNamedPipe} {
			wantErr(t, w.WriteFile(name, nil, mode), fs.ErrInvalid)
		}
		must(t, w.WriteFile(name, []byte("run"), 0o750))
		err := w.WriteFile(name, []byte("replace"), 0o644)
		wantErr(t, err, fs.ErrExist)
		var pe *fs.PathError
		if !errors.As(err, &pe) || pe.Path != name || pe.Op != "write" {
			t.Fatalf("duplicate file: %v", err)
		}
		must(t, w.WriteFile("bin/empty", nil, 0))
	})
	r := reader(t, data)
	for path, mode := range map[string]fs.FileMode{"bin": fs.ModeDir | 0o755, name: 0o750, "bin/empty": 0} {
		info, err := fs.Stat(r, path)
		must(t, err)
		equal(t, info.Mode(), mode)
	}
	equal(t, contents(t, r, name), "run")
}

func TestAddFS(t *testing.T) {
	when := time.Unix(42, 123).UTC()
	src := fstest.MapFS{
		"site/empty":   {Mode: fs.ModeDir | 0o700},
		"site/bin/run": {Mode: 0o751, ModTime: when, Data: []byte("run"), Sys: Header{UID: 42}},
		"site/link":    {Mode: fs.ModeSymlink | 0o777, Data: []byte("../missing")},
		"outside":      {Data: []byte("excluded")},
	}
	tree, err := fs.Sub(src, "site")
	must(t, err)
	data := archive(t, WriterOptions{}, func(w *Writer) {
		must(t, w.AddFS(tree))
	})
	r := reader(t, data)
	must(t, r.Verify())
	must(t, fstest.TestFS(r, "bin", "bin/run", "empty", "link"))
	_, err = fs.Stat(r, "outside")
	wantErr(t, err, fs.ErrNotExist)
	info, err := fs.Stat(r, "bin/run")
	must(t, err)
	equal(t, info.Mode(), 0o751)
	equal(t, info.ModTime(), when)
	equal(t, lookup(t, r, "bin/run").Header().UID, 42)
	target, err := fs.ReadLink(r, "link")
	must(t, err)
	equal(t, target, "../missing")
	matches, err := fs.Glob(r, "bin/*")
	must(t, err)
	equal(t, slices.Equal(matches, []string{"bin/run"}), true)
	bin, err := fs.Sub(r, "bin")
	must(t, err)
	b, err := fs.ReadFile(bin, "run")
	must(t, err)
	equal(t, string(b), "run")
}

func TestAddFSFailure(t *testing.T) {
	w, err := NewWriter(io.Discard)
	must(t, err)
	wantErr(t, w.AddFS(nil), fs.ErrInvalid)
	wantErr(t, w.AddFS(fstest.MapFS{"pipe": {Mode: fs.ModeNamedPipe}}), errors.ErrUnsupported)
	must(t, w.WriteFile("z", nil, 0o644))
	wantErr(t, w.AddFS(fstest.MapFS{"z": {}}), fs.ErrExist)
	// The first file succeeds before the collision. Closing must not
	// produce a publishable archive containing only part of the tree.
	err = w.AddFS(fstest.MapFS{"a": {}, "z": {}})
	wantErr(t, err, fs.ErrExist)
	equal(t, w.Close(), err)
	equal(t, w.AddFS(fstest.MapFS{}), err)
}

// Supply the directory listing and the open file independently to simulate
// a file changing size between the walk and the read.
type changingFS struct {
	fstest.MapFS
	file fs.File
}

func (s changingFS) Open(name string) (fs.File, error) {
	if name == "file" {
		return s.file, nil
	}
	return s.MapFS.Open(name)
}

type closingFile struct {
	fs.File
	close func() error
}

func (f closingFile) Close() error { return errors.Join(f.File.Close(), f.close()) }

func TestAddFSClosesSources(t *testing.T) {
	cleanup := errors.New("cleanup")
	for _, tc := range []struct {
		body string
		want error
	}{
		{"", io.ErrUnexpectedEOF},
		{"x", nil},
		{"xy", fs.ErrInvalid},
	} {
		w, err := NewWriter(io.Discard)
		must(t, err)
		f, err := fstest.MapFS{"file": {Data: []byte(tc.body)}}.Open("file")
		must(t, err)
		closed := 0
		err = w.AddFS(changingFS{
			MapFS: fstest.MapFS{"file": {Data: []byte("x")}},
			file: closingFile{f, func() error {
				closed++
				wantErr(t, w.Close(), ErrTransport)
				return cleanup
			}},
		})
		if tc.want != nil {
			wantErr(t, err, tc.want)
		}
		wantErr(t, err, cleanup)
		equal(t, w.Close(), err)
		equal(t, closed, 1)
	}
}
