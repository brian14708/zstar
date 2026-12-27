package zstar

import (
	"errors"
	"io/fs"
	"iter"
	"math"
	"slices"
	"sort"
	"strings"
	"sync"

	"github.com/klauspost/compress/zstd"
)

// Reader indexes an immutable archive and implements [fs.FS] with root ".".
// Symlinks are never followed. Readers and their entries are safe for
// concurrent use. A Reader must not be copied. The caller keeps the
// source open and unchanged.
type Reader struct {
	snapshot
	opts          ReaderOptions
	codec         *zstd.Decoder
	start         uint64
	pages         []descriptor
	fields        fields
	prefetch      []byte
	prefetchStart uint64
	cache         pageCache
	frames        frameCache
}

// ReadCloser is a [Reader] that owns the file opened by [OpenReader].
type ReadCloser struct {
	*Reader
	file     *FileSource
	once     sync.Once
	closeErr error
}

// OpenReader opens a local archive. Pass at most one [ReaderOptions] value.
// Keep the file unchanged and close the returned reader when done.
func OpenReader(name string, opts ...ReaderOptions) (*ReadCloser, error) {
	src, err := OpenFileSource(name)
	if err != nil {
		return nil, err
	}
	r, err := NewReader(src, opts...)
	if err != nil {
		return nil, named("open", name, errors.Join(err, src.Close()))
	}
	return &ReadCloser{Reader: r, file: src}, nil
}

// Close closes the archive file and invalidates further reads, including
// cache hits. Close any open members first. Repeated calls return the same error.
func (r *ReadCloser) Close() error {
	r.once.Do(func() {
		r.lost.Store(&fs.ErrClosed)
		r.closeErr = r.file.Close()
	})
	return r.closeErr
}

// NewReader reads the footer and directory of src and loads entry pages
// lazily. It borrows src and never closes it. Pass at most one [ReaderOptions]
// value. For an [io.ReaderAt] of known size, use [io.NewSectionReader].
func NewReader(src Source, opts ...ReaderOptions) (*Reader, error) {
	r := &Reader{}
	if len(opts) > 1 {
		return nil, problem(fs.ErrInvalid, "expected at most one ReaderOptions value")
	}
	if len(opts) == 1 {
		r.opts = opts[0]
	}
	o := &r.opts
	if o.FooterPrefetchBytes < -1 || o.MetadataCacheBytes < -1 || o.MaxCachedFrameBytes < -1 {
		return nil, fs.ErrInvalid
	}
	size, err := r.bindSource(src, nil)
	if err != nil {
		return nil, err
	}
	if size < footerSize {
		return nil, ErrNotZstar
	}
	o.Limits.defaults()
	if o.FooterPrefetchBytes == 0 {
		o.FooterPrefetchBytes = 128 << 10
	}
	if o.MetadataCacheBytes == 0 {
		o.MetadataCacheBytes = 64 << 20
	}
	if o.MaxCachedFrameBytes == 0 {
		o.MaxCachedFrameBytes = defaultFrameSize
	}
	if o.MaxExternalSources == 0 {
		o.MaxExternalSources = 4096
	}

	limit := o.Limits.MaxFrameBytes
	n := max(footerSize, min(uint64(max(0, o.FooterPrefetchBytes)), size, limit))
	start := size - n
	suffix, err := r.fetch(nil, start, n)
	if err != nil {
		return nil, err
	}
	f, err := parseFooter(suffix[n-footerSize:], size)
	if err != nil {
		return nil, err
	}
	if f.end-f.directory > limit || f.directorySize > min(limit, math.MaxInt) {
		return nil, ErrLimit
	}
	var data []byte
	if f.directory < start {
		data, err = r.fetch(nil, f.directory, f.end-f.directory)
		if err != nil {
			return nil, err
		}
	} else {
		data = suffix[f.directory-start : n-footerSize]
	}
	r.start = f.start
	if limit != defaultFrameLimit {
		r.codec, err = newFrameDecoder(limit)
		if err != nil {
			return nil, err
		}
	}
	raw, err := r.decode(data, nil, f.directorySize)
	if err != nil {
		return nil, err
	}
	if err := r.directory(raw, f); err != nil {
		return nil, err
	}
	// Keep only complete encoded pages from the suffix. This is independent
	// of the parsed page cache and never makes prefetched data frames trusted.
	i := sort.Search(len(r.pages), func(i int) bool { return f.start+r.pages[i].offset >= start })
	if i < len(r.pages) {
		r.prefetchStart = r.pages[i].offset
		r.prefetch = slices.Clone(suffix[f.start+r.prefetchStart-start : f.directory-start])
	}
	return r, nil
}

func (r *Reader) fetch(b []byte, off, size uint64) ([]byte, error) {
	if size > math.MaxInt {
		return nil, ErrLimit
	}
	if uint64(cap(b)) < size {
		b = make([]byte, size)
	}
	b = b[:size]
	if err := r.read(b[:size:size], off); err != nil {
		return nil, err
	}
	return b, nil
}

func (r *Reader) page(i int) ([]*member, error) {
	if err := r.check(); err != nil {
		return nil, err
	}
	budget := r.opts.MetadataCacheBytes
	if budget > 0 {
		if entries := r.cache.get(i); entries != nil {
			return entries, nil
		}
	}
	p := &r.pages[i]
	limit := min(r.opts.Limits.MaxFrameBytes, math.MaxInt)
	if p.encoded > limit || p.decoded > limit {
		return nil, ErrLimit
	}
	var data []byte
	if r.prefetch != nil && p.offset >= r.prefetchStart {
		start := p.offset - r.prefetchStart
		data = r.prefetch[start : start+p.encoded]
	} else {
		var err error
		data, err = r.fetch(nil, r.start+p.offset, p.encoded)
		if err != nil {
			return nil, err
		}
	}
	raw, err := r.decode(data, nil, p.decoded)
	if err != nil {
		return nil, err
	}
	entries, err := r.parsePage(i, raw)
	if err != nil {
		return nil, err
	}
	if budget > 0 {
		// Decoded length covers string data. Charge separately for the
		// Go records, backing arrays, maps and cache bookkeeping.
		cost := p.decoded + 2048
		if page := entries[0].page; page != nil {
			cost += attributeOverhead * uint64(len(page.fields))
		}
		for _, m := range entries {
			cost += m.overhead()
		}
		r.cache.put(cachedPage{i, entries, cost}, uint64(budget))
	}
	return entries, nil
}

func (m *member) overhead() uint64 {
	return 224 + 80*uint64(len(m.extents)) + attributeOverhead*uint64(len(m.attrs))
}

func (r *Reader) route(name string) int {
	return sort.Search(len(r.pages), func(i int) bool { return r.pages[i].last >= name })
}

func parent(name string) string {
	return name[:max(0, strings.LastIndexByte(name, '/'))]
}

func (r *Reader) lookup(name string) (*member, error) {
	if !validName(name) {
		return nil, fs.ErrInvalid
	}
	if err := r.check(); err != nil {
		return nil, err
	}
	var result *member
	var entries []*member
	index := -1
	for path := name; path != ""; path = parent(path) {
		i := r.route(path)
		if i == len(r.pages) {
			return nil, fs.ErrNotExist
		}
		if index != i {
			var err error
			entries, err = r.page(i)
			if err != nil {
				return nil, err
			}
			index = i
		}
		j := sort.Search(len(entries), func(j int) bool { return entries[j].Name >= path })
		ok := j < len(entries) && entries[j].Name == path
		if result == nil {
			if !ok {
				return nil, fs.ErrNotExist
			}
			result = entries[j]
		} else if !ok || !entries[j].Mode.IsDir() {
			return nil, problem(ErrMalformedMetadata, "missing explicit directory ancestor")
		}
	}
	return result, r.check()
}

// Lookup returns an archive entry after validating its page and ancestors.
// A missing path returns an error matching [fs.ErrNotExist]. The implicit
// root "." has no entry.
func (r *Reader) Lookup(name string) (Entry, error) {
	m, err := r.lookup(name)
	if err != nil {
		return Entry{}, named("lookup", name, err)
	}
	return Entry{r, m}, nil
}

// A scan is also used by open directories, which can stop between children
// without leaving an iterator goroutine or reading the next page.
type scan struct {
	prefix    string
	maxDepth  int
	skip      string // descendants left at the start of the next page
	index     int
	remaining []*member
	dirs      map[string]bool
	lastDir   string
	count     uint64
}

func (r *Reader) newScan(name string, maxDepth int) *scan {
	s := &scan{dirs: make(map[string]bool), maxDepth: maxDepth}
	if name != "." {
		s.prefix = name + "/"
		s.index = r.route(s.prefix)
	}
	return s
}

// A sibling such as "a!" may sort between "a" and "a/b". Only skip
// after reaching a descendant, even when a directory ends a page.
func (s *scan) skipDescendants(r *Reader, name string) (bool, error) {
	end := len(s.prefix)
	for range s.maxDepth {
		i := strings.IndexByte(name[end:], '/')
		if i < 0 {
			return false, nil
		}
		end += i + 1
	}
	if !s.dirs[name[:end-1]] {
		return false, problem(ErrMalformedMetadata, "missing explicit directory ancestor")
	}
	prefix := name[:end]
	i := sort.Search(len(s.remaining), func(i int) bool { return !strings.HasPrefix(s.remaining[i].Name, prefix) })
	s.remaining = s.remaining[i:]
	if len(s.remaining) == 0 {
		s.skip = prefix
		pages := r.pages[s.index:]
		s.index += sort.Search(len(pages), func(i int) bool { return !strings.HasPrefix(pages[i].last, prefix) })
		s.finishPage(name)
	}
	return true, nil
}

func (s *scan) finishPage(last string) {
	// Retain only directories that can still have descendants in later pages.
	for dir := range s.dirs {
		tail, ok := strings.CutPrefix(last, dir)
		if !ok || tail != "" && tail[0] > '/' {
			delete(s.dirs, dir)
		}
	}
}

func (s *scan) next(r *Reader) (*member, error) {
	if err := r.check(); err != nil {
		return nil, err
	}
	for {
		if len(s.remaining) == 0 {
			if s.index == len(r.pages) {
				return nil, nil
			}
			page, err := r.page(s.index)
			if err != nil {
				return nil, err
			}
			s.index++
			s.remaining = page
			if s.skip != "" {
				// The page's validated separator is outside the skipped subtree.
				i := sort.Search(len(page), func(i int) bool { return !strings.HasPrefix(page[i].Name, s.skip) })
				s.remaining = page[i:]
				s.skip = ""
			}
		}
		m := s.remaining[0]
		s.remaining = s.remaining[1:]
		if s.prefix != "" {
			if m.Name < s.prefix {
				continue
			}
			if !strings.HasPrefix(m.Name, s.prefix) {
				s.index = len(r.pages)
				s.remaining = nil
				return nil, nil
			}
		}
		if s.maxDepth > 0 {
			skipped, err := s.skipDescendants(r, m.Name)
			if err != nil {
				return nil, err
			}
			if skipped {
				continue
			}
		}
		// A checked immediate parent proves the entire ancestor chain.
		// Adjacent siblings can reuse that proof across page boundaries.
		if dir := parent(m.Name); dir != s.lastDir && len(dir) >= len(s.prefix) && dir != "" {
			if !s.dirs[dir] {
				return nil, problem(ErrMalformedMetadata, "missing explicit directory ancestor")
			}
			s.lastDir = dir
		}
		if s.count == r.opts.Limits.MaxEntries {
			return nil, ErrLimit
		}
		s.count++
		if m.Mode.IsDir() {
			s.dirs[m.Name] = true
		}
		if len(s.remaining) == 0 {
			s.finishPage(m.Name)
		}
		return m, nil
	}
}

// Entries yields members in path order. Each traversal starts a fresh,
// lazy metadata scan. An error is yielded once with a zero entry.
func (r *Reader) Entries() iter.Seq2[Entry, error] {
	return r.EntriesUnder(".", 0)
}

// EntriesUnder yields descendants in path order, excluding the directory
// itself. Use "." for the root, 1 for direct children and 0 for all depths.
// A negative depth, missing directory or other error is yielded once.
func (r *Reader) EntriesUnder(name string, maxDepth int) iter.Seq2[Entry, error] {
	return func(yield func(Entry, error) bool) {
		if maxDepth < 0 {
			yield(Entry{}, named("entries", name, fs.ErrInvalid))
			return
		}
		if name != "." {
			dir, err := r.lookup(name)
			if err == nil && !dir.Mode.IsDir() {
				err = fs.ErrInvalid
			}
			if err != nil {
				yield(Entry{}, named("entries", name, err))
				return
			}
		}
		s := r.newScan(name, maxDepth)
		for {
			m, err := s.next(r)
			if m == nil {
				if err != nil {
					yield(Entry{}, err)
				}
				return
			}
			if !yield(Entry{r, m}, nil) {
				return
			}
		}
	}
}

// Entry is an immutable member handle tied to the archive snapshot.
// It is cheap to copy. The zero value has no metadata and cannot be read.
type Entry struct {
	r *Reader
	m *member
}

// Header returns a detached copy of the metadata, including any attributes.
func (e Entry) Header() Header {
	if e.m == nil {
		return Header{}
	}
	return e.m.decode()
}

// Extents yields decoded selections in logical file order.
func (e Entry) Extents() iter.Seq[Extent] {
	var extents []Extent
	if e.m != nil {
		extents = e.m.extents
	}
	return slices.Values(extents)
}
