package zstar

import (
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math"
	"slices"
	"sync"
	"sync/atomic"
)

type externalSource struct {
	snapshot
	mu    sync.Mutex
	ready atomic.Bool
	size  uint64
}

// Publish only successful opens. Keep the slot reserved on failure and
// hand any failed source back for cleanup outside the locator lock.
func (s *externalSource) open(resolver Resolver, locator string) (failed Source, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ready.Load() {
		return nil, nil
	}
	size, err := s.bindSource(resolver.Resolve(locator))
	if err != nil {
		failed, s.src = s.src, nil
		return failed, err
	}
	s.size = size
	s.ready.Store(true)
	return nil, nil
}

func closeSource(src Source) error {
	if closer, ok := src.(io.Closer); ok {
		if err := closer.Close(); err != nil {
			return transport(err)
		}
	}
	return nil
}

// content owns the open sources and last decoded frame for one file,
// Entry.ReadAt call or materialization.
type content struct {
	e        Entry
	last     *decodedFrame
	sourceMu *sync.Mutex // only open files can resolve locators concurrently
	firstKey string
	first    *externalSource
	more     map[string]*externalSource
}

// Reserve one slot per locator before invoking the resolver without the lock.
func (c *content) source(locator string) (*externalSource, error) {
	if c.sourceMu != nil {
		c.sourceMu.Lock()
		defer c.sourceMu.Unlock()
	}
	// The limit is always positive. Avoid a map for the common single locator.
	if c.first == nil {
		c.firstKey, c.first = locator, &externalSource{}
	}
	if locator == c.firstKey {
		return c.first, nil
	}
	if s := c.more[locator]; s != nil {
		return s, nil
	}
	if uint64(len(c.more))+1 >= c.e.r.opts.MaxExternalSources {
		return nil, problem(ErrLimit, "external source count")
	}
	if c.more == nil {
		c.more = make(map[string]*externalSource)
	}
	s := &externalSource{}
	c.more[locator] = s
	return s, nil
}

func (c *content) external(x Extent, dst []byte, off uint64) error {
	resolver := c.e.r.opts.Resolver
	if resolver == nil {
		return errNoResolver
	}
	s, err := c.source(x.Locator)
	if err != nil {
		return err
	}
	if !s.ready.Load() {
		if failed, err := s.open(resolver, x.Locator); err != nil {
			return errors.Join(err, closeSource(failed))
		}
	}
	end := x.Offset + x.Length
	if end > math.MaxInt64 {
		return ErrLimit
	}
	if end > s.size {
		return fmt.Errorf("%w: external extent end %d exceeds source size %d", ErrMalformedMetadata, end, s.size)
	}
	return s.read(dst, x.Offset+off)
}

// replaceFrame transfers a cursor pin under frameCache.mu. A concurrent
// ReadAt may have changed the pin while we were fetching a frame.
func (c *content) replaceFrame(f *decodedFrame) *decodedFrame {
	old := c.last
	c.last = f
	if f != nil {
		f.refs++
	}
	return old.drop()
}

func (c *content) release() error {
	if c.last != nil {
		cache := &c.e.r.frames
		cache.mu.Lock()
		old := c.replaceFrame(nil)
		cache.mu.Unlock()
		old.recycle()
	}
	if c.first == nil {
		return nil
	}
	var errs []error
	if err := closeSource(c.first.src); err != nil {
		errs = append(errs, err)
	}
	for _, s := range c.more {
		if err := closeSource(s.src); err != nil {
			errs = append(errs, err)
		}
	}
	c.first, c.more = nil, nil
	return errors.Join(errs...)
}

func (c *content) local(x Extent, dst []byte, off uint64) error {
	r := c.e.r
	id := frameID{x.FrameOffset, x.FrameSize}
	cache := &r.frames
	cache.mu.RLock()
	frame := c.last
	// A read without an open cursor can use the most recent frame under
	// this lock without acquiring a pin or updating the cache order.
	if frame == nil && c.sourceMu == nil {
		frame = cache.recent[0]
	}
	if frame != nil && frame.id == id {
		err := frame.read(x, dst, off)
		cache.mu.RUnlock()
		return err
	}
	cache.mu.RUnlock()

	cache.mu.Lock()
	hit := cache.get(id)
	free := c.replaceFrame(hit)
	if hit != nil {
		err := hit.read(x, dst, off)
		cache.mu.Unlock()
		free.recycle()
		return err
	}
	cache.mu.Unlock()

	// No locks during source I/O or decompression. The buffer stays
	// private until both the frame and the selection are verified.
	f, err := r.loadFrame(id, free)
	if err != nil {
		return err
	}
	if err := f.read(x, dst, off); err != nil {
		return err
	}
	cache.mu.Lock()
	old := c.replaceFrame(f)
	evicted := cache.put(f, r.opts.MaxCachedFrameBytes)
	cache.mu.Unlock()
	old.recycle()
	evicted.recycle()
	return nil
}

func (c *content) selectBytes(x Extent, dst []byte, off uint64) error {
	switch x.Kind {
	case Zero:
		clear(dst)
	case Local:
		return c.local(x, dst, off)
	case External:
		return c.external(x, dst, off)
	}
	return nil
}

// read fills an already bounds-checked logical range. No cursor is moved.
// On failure, report only bytes from completely verified selections.
func (c *content) read(p []byte, off uint64) (int, error) {
	m := c.e.m
	i := 0
	if m.index != nil {
		ends := m.index.ends
		// End offsets are exclusive. A nonempty read always starts below EOF.
		i, _ = slices.BinarySearch(ends, off+1)
		if i > 0 {
			off -= ends[i-1]
		}
	}
	n := 0
	for n < len(p) {
		if err := c.e.r.check(); err != nil {
			return n, err
		}
		x := m.extents[i]
		count := int(min(x.Length-off, uint64(len(p)-n)))
		if err := c.selectBytes(x, p[n:n+count], off); err != nil {
			return n, err
		}
		n += count
		i++
		off = 0
	}
	return n, c.e.r.check()
}

func (e Entry) checkFile(op string) error {
	if e.m == nil {
		return fs.ErrInvalid
	}
	if !e.m.Mode.IsRegular() {
		return named(op, e.m.Name, fs.ErrInvalid)
	}
	if e.m.Size > math.MaxInt64 {
		return named(op, e.m.Name, ErrLimit)
	}
	return named(op, e.m.Name, e.r.check())
}

// ReadAt implements [io.ReaderAt] for a regular entry. Each call releases
// its external sources before returning. Use [Entry.Open] to reuse sources
// across reads. Requests larger than MaxReadBytes return [ErrLimit].
func (e Entry) ReadAt(p []byte, off int64) (n int, err error) {
	if err := e.checkFile("readat"); err != nil {
		return 0, err
	}
	c := content{e: e}
	defer func() {
		if closeErr := c.release(); closeErr != nil {
			err = errors.Join(err, named("readat", e.m.Name, closeErr))
		}
	}()
	return c.readAt(p, off)
}

// File is an open regular member. A File must not be copied.
// Concurrent ReadAt calls are safe. Serialize
// operations on the cursor and close the file after all reads have finished.
type File struct {
	content
	mu       sync.Mutex // protects the source map for concurrent ReadAt calls
	pos      int64
	closed   bool
	closeErr error
}

// Open creates a new independent cursor for a regular member.
func (e Entry) Open() (*File, error) {
	if err := e.checkFile("open"); err != nil {
		return nil, err
	}
	f := &File{e: e}
	f.sourceMu = &f.mu
	return f, nil
}

func (f *File) check() error {
	if f.closed {
		return fs.ErrClosed
	}
	return f.e.r.check()
}

// Size returns the member's logical length in bytes.
func (f *File) Size() int64 { return int64(f.e.m.Size) }

// Read advances the cursor by the number of bytes returned. A read may be
// shortened to fit the reader's MaxReadBytes.
func (f *File) Read(p []byte) (int, error) {
	if err := f.check(); err != nil {
		return 0, named("read", f.e.m.Name, err)
	}
	if len(p) == 0 {
		return 0, nil
	}
	if uint64(f.pos) >= f.e.m.Size {
		return 0, io.EOF
	}
	length := min(uint64(len(p)), f.e.r.opts.Limits.MaxReadBytes, f.e.m.Size-uint64(f.pos))
	n, err := f.read(p[:length], uint64(f.pos))
	f.pos += int64(n)
	return n, named("read", f.e.m.Name, err)
}

// ReadAt implements [io.ReaderAt] without changing the cursor. Requests
// larger than MaxReadBytes fail even if they overlap EOF.
func (f *File) ReadAt(p []byte, off int64) (int, error) {
	if err := f.check(); err != nil {
		return 0, named("readat", f.e.m.Name, err)
	}
	return f.readAt(p, off)
}

func (c *content) readAt(p []byte, off int64) (int, error) {
	m := c.e.m
	if off < 0 {
		return 0, named("readat", m.Name, fs.ErrInvalid)
	}
	if uint64(len(p)) > c.e.r.opts.Limits.MaxReadBytes {
		return 0, named("readat", m.Name, ErrLimit)
	}
	if len(p) == 0 {
		return 0, nil
	}
	if uint64(off) >= m.Size {
		return 0, io.EOF
	}
	length := min(uint64(len(p)), m.Size-uint64(off))
	n, err := c.read(p[:length], uint64(off))
	if err != nil {
		return n, named("readat", m.Name, err)
	}
	if n < len(p) {
		return n, io.EOF
	}
	return n, nil
}

// Seek implements io.Seeker. Seeking beyond EOF is allowed. An invalid
// position leaves the previous cursor unchanged.
func (f *File) Seek(offset int64, whence int) (int64, error) {
	if err := f.check(); err != nil {
		return f.pos, named("seek", f.e.m.Name, err)
	}
	var base int64
	switch whence {
	case io.SeekStart:
	case io.SeekCurrent:
		base = f.pos
	case io.SeekEnd:
		base = f.Size()
	default:
		return f.pos, named("seek", f.e.m.Name, fs.ErrInvalid)
	}
	if offset < -base || offset > math.MaxInt64-base {
		return f.pos, named("seek", f.e.m.Name, fs.ErrInvalid)
	}
	f.pos = base + offset
	return f.pos, nil
}

// Stat describes the open member.
func (f *File) Stat() (fs.FileInfo, error) {
	if err := f.check(); err != nil {
		return nil, named("stat", f.e.m.Name, err)
	}
	return dirEntry{f.e.m.storedHeader}.Info()
}

// Close releases external sources exactly once. It never closes the archive source.
func (f *File) Close() error {
	if !f.closed {
		f.closed = true
		f.closeErr = named("close", f.e.m.Name, f.release())
	}
	return f.closeErr
}
