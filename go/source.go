package zstar

import (
	"errors"
	"io"
	"io/fs"
	"math"
	"os"
	"reflect"
	"sync/atomic"
)

// Source is an immutable archive or decoded external object. Size
// returns its total length in bytes. ReadAt must support concurrent calls
// and should report [ErrSnapshotChanged] if the version is lost.
//
// Pass a *[bytes.Reader], *[strings.Reader], *[io.SectionReader] or open
// *[File] directly. Use [NewFileSource] to adapt an open *[os.File].
type Source interface {
	io.ReaderAt
	Size() int64
}

// Resolver opens immutable decoded objects by locator. Every successful
// resolution of a locator must return the same length and bytes, even
// across archive reopens. Return an error if the original object is
// unavailable. Implementations must authorize each locator and support
// concurrent calls.
type Resolver interface {
	// Resolve returns the complete decoded object. If the source implements
	// [io.Closer], Zstar closes it once when done, even on failure.
	// To lend a shared file, return an [io.SectionReader].
	Resolve(locator string) (Source, error)
}

// ResolverFunc adapts a function to [Resolver].
type ResolverFunc func(locator string) (Source, error)

var errNoResolver = problem(errors.ErrUnsupported, "external content requires ReaderOptions.Resolver")

// Resolve calls f with the locator as stored in the archive.
func (f ResolverFunc) Resolve(locator string) (Source, error) {
	if f == nil {
		return nil, errNoResolver
	}
	return f(locator)
}

// FileSource adapts an open regular file to [Source]. Keep the file unchanged
// until the last read. Close closes the underlying file.
type FileSource struct {
	file *os.File
	size int64
}

// NewFileSource gets the size of f without changing its position.
// The caller retains ownership of f on error.
func NewFileSource(f *os.File) (*FileSource, error) {
	info, err := f.Stat()
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, named("open", f.Name(), fs.ErrInvalid)
	}
	return &FileSource{file: f, size: info.Size()}, nil
}

// OpenFileSource opens a local file for use as a [Source].
// Close it when done or return it from [Resolver.Resolve] for Zstar to close.
func OpenFileSource(name string) (*FileSource, error) {
	f, err := os.Open(name)
	if err != nil {
		return nil, err
	}
	src, err := NewFileSource(f)
	if err != nil {
		return nil, errors.Join(err, f.Close())
	}
	return src, nil
}

// Size returns the length in bytes recorded when the source was created.
func (s *FileSource) Size() int64 { return s.size }

// ReadAt reads from the file without moving its cursor.
func (s *FileSource) ReadAt(p []byte, off int64) (int, error) { return s.file.ReadAt(p, off) }

// Close closes the underlying file.
func (s *FileSource) Close() error { return s.file.Close() }

// A snapshot is shared by every operation using the same pin, including
// cache hits. Ordinary I/O failures are retryable. Loss of the pin is final.
type snapshot struct {
	src  Source
	lost atomic.Pointer[error]
}

// bindSource captures the size once. Retain a returned handle for cleanup even
// on failure, except for typed nils such as a failed OpenFileSource result.
func (s *snapshot) bindSource(src Source, err error) (uint64, error) {
	if v := reflect.ValueOf(src); v.Kind() == reflect.Pointer && v.IsNil() {
		src = nil
	}
	s.src = src
	if err != nil {
		return 0, transport(err)
	}
	if src == nil {
		return 0, fs.ErrInvalid
	}
	size := src.Size()
	if size < 0 {
		return 0, fs.ErrInvalid
	}
	return uint64(size), nil
}

func (s *snapshot) check() error {
	if err := s.lost.Load(); err != nil {
		return *err
	}
	return nil
}

func (s *snapshot) read(p []byte, off uint64) error {
	if err := s.check(); err != nil {
		return err
	}
	if off > math.MaxInt64 || uint64(len(p)) > math.MaxInt64-off {
		return ErrLimit
	}
	n, err := s.src.ReadAt(p, int64(off))
	if errors.Is(err, ErrSnapshotChanged) {
		failure := transport(err)
		s.lost.CompareAndSwap(nil, &failure)
		return s.check()
	}
	if err := exactRead(n == len(p), err); err != nil {
		return err
	}
	return s.check()
}
