package zstar

import (
	"errors"
	"io"
	"io/fs"
	"math"
	"path"
	"time"
)

// AddFS copies the contents of the directory tree rooted at "." into the
// archive, including empty directories. It streams regular files and uses
// [fs.ReadLink] for symbolic links. Keep fsys unchanged during the call.
// Given a [Reader] or [ReadCloser], AddFS materializes the archive while
// preserving extensions and representable holes. If an error occurs after
// writing has started, the writer cannot be reused.
func (w *Writer) AddFS(fsys fs.FS) error {
	if err := w.ready(); err != nil {
		return err
	}
	if fsys == nil {
		return fs.ErrInvalid
	}

	// Move the stream state out of reach of callbacks into w, including
	// those made while walking directories or closing source files.
	dst := Writer{writerState: w.writerState}
	w.writerState = writerState{failure: errIncomplete}
	start := len(dst.entries)
	err := dst.addFS(fsys)
	if err != nil && (dst.failure != nil || len(dst.entries) != start) {
		w.failure = err
	} else {
		w.writerState = dst.writerState
	}
	return err
}

func (w *Writer) addFS(fsys fs.FS) error {
	// Scan a Zstar index once instead of flattening sparse files and
	// performing a separate lookup for each path.
	if rc, ok := fsys.(*ReadCloser); ok {
		if rc == nil {
			return fs.ErrInvalid
		}
		fsys = rc.Reader
	}
	if r, ok := fsys.(*Reader); ok {
		if r == nil || len(r.pages) == 0 {
			return w.CopyArchiveExtensions(r)
		}
		for entry, err := range r.Entries() {
			if err != nil {
				return err
			}
			if err := w.Materialize(entry); err != nil {
				return err
			}
		}
		return nil
	}

	return fs.WalkDir(fsys, ".", func(name string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if name == "." {
			if !d.IsDir() {
				return named("addfs", name, fs.ErrInvalid)
			}
			return nil
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		h := Header{Name: name, Mode: info.Mode(), ModTime: info.ModTime()}
		if src, ok := info.Sys().(Header); ok {
			h.UID, h.GID, h.Attributes = src.UID, src.GID, src.Attributes
		}
		switch {
		case h.Mode.IsDir():
			return w.WriteEntry(h, nil)
		case h.Mode.Type() == fs.ModeSymlink:
			h.Linkname, err = fs.ReadLink(fsys, name)
			if err != nil {
				return err
			}
			return w.WriteEntry(h, nil)
		case !h.Mode.IsRegular():
			return named("addfs", name, errors.ErrUnsupported)
		}
		return w.addFile(fsys, h, info.Size())
	})
}

func (w *Writer) addFile(fsys fs.FS, h Header, size int64) (err error) {
	if size < 0 {
		return named("addfs", h.Name, fs.ErrInvalid)
	}
	h.Size = uint64(size)
	m, err := w.newMember(h, false)
	if err != nil {
		return err
	}
	f, err := fsys.Open(h.Name)
	if err != nil {
		return err
	}
	defer func() {
		if closeErr := f.Close(); closeErr != nil {
			err = errors.Join(err, named("close", h.Name, transport(closeErr)))
		}
	}()
	if err := w.writeMember(m, nil, bodyReader(f), nil); err != nil {
		return err
	}
	// AddFS promises the whole file. A stale size must not silently
	// truncate the source or hide an error reported on the final read.
	var extra [1]byte
	n, err := readSome(f, extra[:])
	if err := exactRead(true, err); err != nil {
		return named("read", h.Name, err)
	}
	if n != 0 {
		return named("read", h.Name, problem(fs.ErrInvalid, "file exceeds reported size"))
	}
	return nil
}

// The implicit root belongs to io/fs. It has no archive entry.
func (r *Reader) lookupFS(name string) (*member, error) {
	if name == "." {
		return &member{Name: ".", Mode: fs.ModeDir | 0o755, ModTime: time.Unix(0, 0).UTC()}, r.check()
	}
	return r.lookup(name)
}

// Open implements [fs.FS]. Regular files are *File values, directories
// implement [fs.ReadDirFile], and symlinks support only Stat and Close.
// Use [Entry.Open] for a statically typed, seekable file.
func (r *Reader) Open(name string) (fs.File, error) {
	m, err := r.lookupFS(name)
	if err != nil {
		return nil, named("open", name, err)
	}
	if m.Mode.IsRegular() {
		f, err := (Entry{r, m}).Open()
		if err != nil {
			return nil, err
		}
		return f, nil
	}
	return r.metadata(m.storedHeader), nil
}

// Stat returns metadata for name without following symlinks.
func (r *Reader) Stat(name string) (fs.FileInfo, error) {
	m, err := r.lookupFS(name)
	if err != nil {
		return nil, named("stat", name, err)
	}
	return dirEntry{m.storedHeader}.Info()
}

// Lstat implements [fs.ReadLinkFS]. It has the same behavior as Stat.
func (r *Reader) Lstat(name string) (fs.FileInfo, error) { return r.Stat(name) }

// ReadLink returns the stored symlink target verbatim.
func (r *Reader) ReadLink(name string) (string, error) {
	m, err := r.lookupFS(name)
	if err != nil {
		return "", named("readlink", name, err)
	}
	if m.Mode.Type() != fs.ModeSymlink {
		return "", named("readlink", name, fs.ErrInvalid)
	}
	return m.Linkname, nil
}

// ReadFile returns the contents of a regular file up to MaxReadBytes.
// Use Open to stream a larger file.
func (r *Reader) ReadFile(name string) ([]byte, error) {
	m, err := r.lookupFS(name)
	if err != nil {
		return nil, named("read", name, err)
	}
	if !m.Mode.IsRegular() {
		return nil, named("read", name, fs.ErrInvalid)
	}
	if m.Size > min(r.opts.Limits.MaxReadBytes, math.MaxInt) {
		return nil, named("read", name, ErrLimit)
	}
	b := make([]byte, m.Size)
	if _, err := (Entry{r, m}).ReadAt(b, 0); err != nil {
		return nil, err
	}
	return b, nil
}

// ReadDir returns the immediate children of name in sorted order.
// Use "." for the root directory.
func (r *Reader) ReadDir(name string) ([]fs.DirEntry, error) {
	m, err := r.lookupFS(name)
	if err != nil {
		return nil, named("readdir", name, err)
	}
	return r.metadata(m.storedHeader).ReadDir(-1)
}

// Only directories and symlinks share this metadata-only handle.
type metadataFile struct {
	r    *Reader
	h    storedHeader
	scan *scan
	err  error
}

func (r *Reader) metadata(h storedHeader) *metadataFile {
	f := &metadataFile{r: r, h: h}
	if h.Mode.IsDir() {
		f.scan = r.newScan(h.Name, 1)
	}
	return f
}

func (f *metadataFile) Stat() (fs.FileInfo, error) {
	if err := f.r.check(); err != nil {
		return nil, named("stat", f.h.Name, err)
	}
	if errors.Is(f.err, fs.ErrClosed) {
		return nil, named("stat", f.h.Name, fs.ErrClosed)
	}
	return dirEntry{f.h}.Info()
}

func (f *metadataFile) Read([]byte) (int, error) {
	if errors.Is(f.err, fs.ErrClosed) {
		return 0, named("read", f.h.Name, fs.ErrClosed)
	}
	return 0, named("read", f.h.Name, fs.ErrInvalid)
}

func (f *metadataFile) Close() error {
	f.scan = nil
	f.err = fs.ErrClosed
	return nil
}

func (f *metadataFile) ReadDir(n int) ([]fs.DirEntry, error) {
	if f.err != nil {
		return nil, named("readdir", f.h.Name, f.err)
	}
	s := f.scan
	if s == nil {
		return nil, named("readdir", f.h.Name, fs.ErrInvalid)
	}
	var entries []fs.DirEntry
	for n <= 0 || len(entries) < n {
		m, err := s.next(f.r)
		if m == nil && err == nil {
			if n > 0 && len(entries) == 0 {
				return nil, io.EOF
			}
			break
		}
		if err != nil {
			f.err = err
			return entries, named("readdir", f.h.Name, err)
		}
		entries = append(entries, dirEntry{m.storedHeader})
	}
	return entries, nil
}

// A DirEntry can still represent a name whose logical size exceeds
// int64. Only produce an fs.FileInfo after checking that conversion.
type (
	dirEntry struct{ h storedHeader }
	fileInfo struct{ dirEntry }
)

func (i dirEntry) Name() string       { return path.Base(i.h.Name) }
func (i fileInfo) Size() int64        { return int64(i.h.Size) }
func (i dirEntry) IsDir() bool        { return i.h.Mode.IsDir() }
func (i fileInfo) ModTime() time.Time { return i.h.ModTime }
func (i fileInfo) Mode() fs.FileMode  { return i.h.Mode }
func (i dirEntry) Type() fs.FileMode  { return i.h.Mode.Type() }
func (i fileInfo) Sys() any           { return i.h.decode() }

func (i dirEntry) Info() (fs.FileInfo, error) {
	if i.h.Size > math.MaxInt64 {
		return nil, named("stat", i.h.Name, ErrLimit)
	}
	return fileInfo{i}, nil
}
