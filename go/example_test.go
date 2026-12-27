package zstar_test

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"

	zstar "github.com/brian14708/zstar/go"
)

func Example() {
	var dst bytes.Buffer
	w, err := zstar.NewWriter(&dst)
	if err != nil {
		panic(err)
	}
	if err := w.WriteFile("docs/readme.txt", []byte("hello world"), 0o644); err != nil {
		panic(err)
	}
	if err := w.Close(); err != nil {
		panic(err)
	}

	src := bytes.NewReader(dst.Bytes())
	r, err := zstar.NewReader(src)
	if err != nil {
		panic(err)
	}
	e, err := r.Lookup("docs/readme.txt")
	if err != nil {
		panic(err)
	}
	var word [5]byte
	if _, err := e.ReadAt(word[:], 6); err != nil {
		panic(err)
	}
	fmt.Println(string(word[:]))
	// Output: world
}

type records struct{}

func (records) Resolve(locator string) (zstar.Source, error) {
	if locator != "record:7:v1" {
		return nil, fs.ErrNotExist
	}
	return strings.NewReader("item-1234"), nil
}

func ExampleWriter_WriteExtents() {
	var dst bytes.Buffer
	w, err := zstar.NewWriter(&dst)
	if err != nil {
		panic(err)
	}
	x := zstar.Extent{Kind: zstar.External, Locator: "record:7:v1", Offset: 5, Length: 4}
	if err := w.WriteExtents(zstar.Header{Name: "label", Mode: 0o644}, []zstar.Extent{x}); err != nil {
		panic(err)
	}
	if err := w.Close(); err != nil {
		panic(err)
	}

	src := bytes.NewReader(dst.Bytes())
	r, err := zstar.NewReader(src, zstar.ReaderOptions{Resolver: records{}})
	if err != nil {
		panic(err)
	}
	data, err := r.ReadFile("label")
	if err != nil {
		panic(err)
	}
	fmt.Println(string(data))
	// Output: 1234
}

// Stage a replacement in the destination directory. The application owns
// publication, including any sync and permission policy it needs.
func replace(name string, fill func(*zstar.Writer) error) (err error) {
	file, err := os.CreateTemp(filepath.Dir(name), ".archive-*")
	if err != nil {
		return err
	}
	stage := file.Name()
	defer func() {
		if file != nil {
			err = errors.Join(err, file.Close())
		}
		if stage != "" {
			err = errors.Join(err, os.Remove(stage))
		}
	}()
	w, err := zstar.NewWriter(file)
	if err != nil {
		return err
	}
	if err := fill(w); err != nil {
		return err
	}
	if err := w.Close(); err != nil {
		return err
	}
	err = file.Close()
	file = nil
	if err != nil {
		return err
	}
	if err := os.Rename(stage, name); err != nil {
		return err
	}
	stage = ""
	return nil
}

func TestReplace(t *testing.T) {
	dir := t.TempDir()
	name := filepath.Join(dir, "index.tar.zst")
	if err := os.WriteFile(name, []byte("previous"), 0o600); err != nil {
		t.Fatal(err)
	}
	for _, fill := range []func(*zstar.Writer) error{
		func(w *zstar.Writer) error {
			return w.WriteEntry(zstar.Header{Name: "short", Size: 1 << 20}, strings.NewReader("partial"))
		},
		func(w *zstar.Writer) error {
			return w.WriteEntry(zstar.Header{Name: "missing/file"}, nil)
		},
	} {
		if err := replace(name, fill); err == nil {
			t.Fatal("unexpected success")
		}
		data, err := os.ReadFile(name)
		if err != nil || string(data) != "previous" {
			t.Fatalf("destination changed: %q, %v", data, err)
		}
		list, err := os.ReadDir(dir)
		if err != nil || len(list) != 1 {
			t.Fatalf("staging leaked: %v, %v", list, err)
		}
	}
	if err := replace(name, func(w *zstar.Writer) error {
		return w.WriteFile("message", []byte("new"), 0o644)
	}); err != nil {
		t.Fatal(err)
	}
	f, err := os.Open(name)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := f.Close(); err != nil {
			t.Error(err)
		}
	}()
	size, err := f.Seek(0, io.SeekEnd)
	if err != nil {
		t.Fatal(err)
	}
	src, err := zstar.NewFileSource(f)
	if err != nil {
		t.Fatal(err)
	}
	r, err := zstar.NewReader(src)
	if err != nil {
		t.Fatal(err)
	}
	b, err := fs.ReadFile(r, "message")
	if err != nil || string(b) != "new" {
		t.Fatalf("invalid replacement: %q, %v", b, err)
	}
	off, err := f.Seek(0, io.SeekCurrent)
	if err != nil || off != size {
		t.Fatalf("source position: %d, %v", off, err)
	}
}
