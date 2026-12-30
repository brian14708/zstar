package zstar

import (
	"encoding/binary"
	"fmt"
	"io"
	"io/fs"
	"math"
	"math/bits"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/klauspost/compress/zstd"
)

// Keep this set across calls into user code. If a callback panics, even a
// recovered panic cannot turn a partially emitted member into a valid close.
var errIncomplete = problem(ErrTransport, "writer operation did not finish")

const defaultFrameSize = 1 << 20

// EncodeAll starts an independent frame on every call. Only pool the
// default codec configuration and buffers owned entirely by the SDK.
var defaultEncoders sync.Pool

type writerBuffers struct {
	codec *zstd.Encoder
	batch []byte
	out   []byte
}

func (o *WriterOptions) defaultEncoder() bool {
	return o.CompressionLevel == 3 && o.FrameSize == defaultFrameSize && o.PageSize <= defaultFrameSize
}

// Writer writes members to a borrowed output stream. The caller serializes
// its operations and publishes the destination only after Close succeeds.
// A Writer must not be copied.
type Writer struct {
	_ noCopy
	writerState
}

// AddFS can move the stream state while the caller retains the original Writer.
type writerState struct {
	*writerBuffers
	dst                   io.Writer
	opts                  WriterOptions
	header                []byte
	pos, tarSize, logical uint64
	entries               []*member
	names                 map[string]*member // nil marks a required, as yet missing directory
	fields                fields
	staged                uint64

	pending  []*member
	payloads map[frameID]uint64 // decoded lengths of emitted payload frames

	failure error
	closed  bool
}

// NewWriter creates an archive writer. Pass at most one [WriterOptions]
// value. The writer never closes or flushes the caller's stream.
func NewWriter(dst io.Writer, opts ...WriterOptions) (*Writer, error) {
	var o WriterOptions
	if len(opts) > 1 {
		return nil, problem(fs.ErrInvalid, "expected at most one WriterOptions value")
	}
	if len(opts) == 1 {
		o = opts[0]
	}
	if dst == nil || o.CompressionLevel < -5 || o.CompressionLevel > 9 {
		return nil, fs.ErrInvalid
	}
	o.Limits.defaults()
	if o.FrameSize == 0 {
		o.FrameSize = defaultFrameSize
	}
	if o.PageSize == 0 {
		o.PageSize = 64 << 10
	}
	if o.CompressionLevel == 0 {
		o.CompressionLevel = 3
	}
	if o.MaxStagingBytes == 0 {
		o.MaxStagingBytes = math.MaxUint64
	}
	if max(o.FrameSize, o.PageSize) > min(o.Limits.MaxFrameBytes, math.MaxInt, 1<<31) {
		return nil, problem(ErrLimit, "writer frame or page size")
	}
	w := &Writer{dst: dst, opts: o, names: make(map[string]*member), payloads: make(map[frameID]uint64)}
	if o.defaultEncoder() {
		if buffers, ok := defaultEncoders.Get().(*writerBuffers); ok {
			w.writerBuffers = buffers
			return w, nil
		}
	}
	// Frames are independent. A history larger than the frame target
	// only increases the encoder's working set. Round to a codec window.
	window := min(max(o.FrameSize, o.PageSize, 128<<10), 8<<20)
	codec, err := zstd.NewWriter(nil, zstd.WithEncoderConcurrency(1), zstd.WithEncoderCRC(true),
		zstd.WithWindowSize(1<<bits.Len64(window-1)), zstd.WithLowerEncoderMem(true),
		zstd.WithSingleSegment(true), zstd.WithEncoderLevel(zstd.EncoderLevelFromZstd(o.CompressionLevel)))
	if err != nil {
		return nil, err
	}
	w.writerBuffers = &writerBuffers{codec: codec}
	return w, nil
}

func (w *Writer) ready() error {
	if w.failure != nil {
		return w.failure
	}
	if w.closed {
		return fs.ErrClosed
	}
	return nil
}

// Keep missing parents with the proposed member until preflight succeeds.
type pendingMember struct {
	*member
	implicit []string // emit before this member, nearest parent last
	required []string // caller must supply by Close
}

// Check the namespace before preparing extents, calling locators or reading input.
func (w *Writer) newMember(h Header, auto bool) (pendingMember, error) {
	if err := w.ready(); err != nil {
		return pendingMember{}, err
	}
	if !h.valid() {
		return pendingMember{}, named("write", h.Name, problem(fs.ErrInvalid, "invalid member metadata"))
	}
	if t := h.ModTime; !t.IsZero() && (t.Before(time.Unix(0, math.MinInt64)) || t.After(time.Unix(0, math.MaxInt64))) {
		return pendingMember{}, named("write", h.Name, problem(fs.ErrInvalid, "modification time exceeds signed Unix nanoseconds"))
	}
	if m, exists := w.names[h.Name]; exists {
		if m != nil {
			return pendingMember{}, named("write", h.Name, fs.ErrExist)
		}
		if !h.Mode.IsDir() {
			return pendingMember{}, named("write", h.Name, problem(fs.ErrInvalid, "a descendant requires this directory"))
		}
	}
	var parents []string
	for name := parent(h.Name); name != ""; name = parent(name) {
		ancestor, exists := w.names[name]
		if ancestor != nil && !ancestor.Mode.IsDir() {
			return pendingMember{}, named("write", h.Name, problem(fs.ErrInvalid, "ancestor is not a directory"))
		}
		// Every indexed name already has all its ancestors in the map.
		// WriteFile must still fill any outstanding placeholders.
		if exists && (!auto || len(w.names) == len(w.entries)) {
			break
		}
		if ancestor == nil {
			parents = append(parents, name)
		}
	}
	m := makeMember(h, h.Size > 0 && h.Size <= w.opts.FrameSize)
	if h.Attributes != nil {
		attrs, err := w.encodeAttributes(h.Attributes)
		if err != nil {
			return pendingMember{}, named("write", h.Name, err)
		}
		// Retain only the encoded snapshot, never the caller's map.
		m.Attributes, m.attrs = nil, attrs
	}
	if auto {
		slices.Reverse(parents)
		return pendingMember{member: m, implicit: parents}, nil
	}
	return pendingMember{member: m, required: parents}, nil
}

// WriteFile writes data to a new regular file with permissions perm.
// Missing parent directories are created with mode 0o755. If name already
// exists, WriteFile returns an error matching [fs.ErrExist].
func (w *Writer) WriteFile(name string, data []byte, perm fs.FileMode) error {
	m, err := w.newMember(Header{Name: name, Mode: perm, Size: uint64(len(data))}, true)
	if err != nil {
		return err
	}
	if !perm.IsRegular() {
		return named("write", name, fs.ErrInvalid)
	}
	read := func(p []byte, off uint64) error {
		copy(p, data[off:])
		return nil
	}
	return w.writeMember(m, nil, read, nil)
}

// WriteEntry writes a member with explicit metadata. A regular file consumes
// exactly h.Size bytes and leaves any suffix unread. Directories and symlinks
// require a nil body. Supply any parent directories before [Writer.Close].
func (w *Writer) WriteEntry(h Header, body io.Reader) error {
	m, err := w.newMember(h, false)
	if err != nil {
		return err
	}
	if !h.Mode.IsRegular() && body != nil || h.Size > 0 && body == nil {
		return named("write", h.Name, fs.ErrInvalid)
	}
	return w.writeMember(m, nil, bodyReader(body), nil)
}

// WriteSparseEntry writes a regular file of logical size h.Size. The body
// supplies the concatenated bytes of the ordered, disjoint ranges. Gaps are
// zero-filled and adjacent ranges are coalesced. Each resulting data run
// except the last must have a length divisible by 512 bytes.
func (w *Writer) WriteSparseEntry(h Header, ranges []Range, body io.Reader) error {
	m, err := w.newMember(h, false)
	if err != nil {
		return err
	}
	if !h.Mode.IsRegular() || len(ranges) != 0 && body == nil {
		return named("write", h.Name, fs.ErrInvalid)
	}
	layout, err := w.sparseMap(h.Size, slices.Values(ranges))
	if err != nil {
		return named("write", h.Name, err)
	}
	return w.writeMember(m, layout, bodyReader(body), nil)
}

// WriteExtents writes a regular file backed by extents. Its size is
// the sum of their lengths. Set h.Size to zero or that sum. At least one
// extent must be external. Local extents must refer to a payload frame
// already written to this archive. Supply parent directories before [Writer.Close].
func (w *Writer) WriteExtents(h Header, extents []Extent) error {
	m, err := w.newMember(h, false)
	if err != nil {
		return err
	}
	if uint64(len(extents)) > w.extentLimit() {
		return named("write", h.Name, ErrLimit)
	}
	if !m.Mode.IsRegular() {
		return named("write", m.Name, problem(fs.ErrInvalid, "WriteExtents requires a regular file"))
	}
	var size uint64
	var external bool
	for i, x := range extents {
		if !x.valid() {
			if x.Locator != "" && x.Kind != External {
				return named("write", m.Name, fmt.Errorf("%w: extent %d with a locator requires Kind set to zstar.External", fs.ErrInvalid, i))
			}
			return named("write", m.Name, fmt.Errorf("%w: invalid extent at index %d", fs.ErrInvalid, i))
		}
		if x.Length > math.MaxUint64-size {
			return named("write", m.Name, problem(fs.ErrInvalid, "logical file size overflows uint64"))
		}
		if x.Kind == Local && x.Offset+x.Length > w.payloads[frameID{x.FrameOffset, x.FrameSize}] {
			return named("write", m.Name, problem(fs.ErrInvalid, "unknown or out of bounds payload frame"))
		}
		external = external || x.Kind == External
		size += x.Length
	}
	if !external {
		return named("write", m.Name, problem(fs.ErrInvalid, "WriteExtents requires at least one external extent"))
	}
	if m.Size != 0 && m.Size != size {
		return named("write", m.Name, fmt.Errorf("%w: Header.Size %d does not match total extent length %d", fs.ErrInvalid, m.Size, size))
	}
	m.Size = size
	m.extents = slices.Clone(extents)
	return w.writeMember(m, nil, nil, nil)
}

func (w *Writer) extentLimit() uint64 {
	return min(w.opts.Limits.MaxExtents, (w.opts.MaxStagingBytes-w.staged)/extentCost, math.MaxInt/extentCost)
}

func (w *Writer) write(data []byte) error {
	if uint64(len(data)) > math.MaxUint64-w.pos {
		return ErrLimit
	}
	n, err := w.dst.Write(slices.Clip(data))
	if err != nil {
		return transport(err)
	}
	if n != len(data) {
		return transport(io.ErrShortWrite)
	}
	w.pos += uint64(n)
	return nil
}

func (w *Writer) compress(raw []byte, prefix int) error {
	if uint64(len(raw)) > min(w.opts.Limits.MaxFrameBytes, 1<<31) {
		return ErrLimit
	}
	w.out = append(w.out[:0], tarEnd[:prefix]...)
	w.out = w.codec.EncodeAll(raw, w.out)
	if uint64(len(w.out)) > w.opts.Limits.MaxFrameBytes {
		return problem(ErrLimit, "encoded frame too large")
	}
	return nil
}

func (w *Writer) wrapper(raw []byte) error {
	if err := w.compress(raw, 8); err != nil {
		return err
	}
	if uint64(len(w.out)-8) > math.MaxUint32 {
		return ErrLimit
	}
	binary.LittleEndian.PutUint32(w.out, wrapperMagic)
	binary.LittleEndian.PutUint32(w.out[4:], uint32(len(w.out)-8))
	return w.write(w.out)
}

func (w *Writer) frames(b []byte) error {
	for len(b) > 0 {
		n := min(uint64(len(b)), w.opts.FrameSize)
		if err := w.compress(b[:n], 0); err != nil {
			return err
		}
		if err := w.write(w.out); err != nil {
			return err
		}
		b = b[n:]
	}
	return nil
}

func (w *Writer) batchLimit() int { return int(min(w.opts.FrameSize, 128<<10)) }

func (w *Writer) room(extra uint64) bool {
	return extra <= w.opts.MaxStagingBytes-w.staged-uint64(len(w.batch))
}

// Before planning pages the final batch needs real encoded coordinates.
// It may still be extended if preflight rejects Close.
func (w *Writer) encodeBatch(end bool) error {
	raw := w.batch
	if end {
		raw = append(raw, tarEnd[:]...)
	}
	if err := w.compress(raw, 0); err != nil {
		return err
	}
	for _, m := range w.pending {
		m.extents[0].FrameOffset = w.pos
		m.extents[0].FrameSize = uint64(len(w.out))
	}
	return nil
}

func (w *Writer) flushBatch() error {
	if len(w.batch) == 0 {
		return nil
	}
	if err := w.encodeBatch(false); err != nil {
		return err
	}
	if len(w.pending) > 0 {
		w.payloads[frameID{w.pos, uint64(len(w.out))}] = uint64(len(w.batch))
	}
	w.batch = w.batch[:0]
	w.pending = w.pending[:0]
	return w.write(w.out)
}

// FlushEntry emits any pending frame for name and returns detached extents.
// Local selections can be reused with WriteExtents. This can end a shared
// frame early. It does not close the archive or flush the borrowed output.
func (w *Writer) FlushEntry(name string) ([]Extent, error) {
	if err := w.ready(); err != nil {
		return nil, err
	}
	if !validName(name) {
		return nil, named("flush", name, fs.ErrInvalid)
	}
	m := w.names[name]
	if m == nil {
		return nil, named("flush", name, fs.ErrNotExist)
	}
	if slices.Contains(w.pending, m) {
		w.failure = errIncomplete
		if err := w.flushBatch(); err != nil {
			w.writerState = writerState{failure: named("flush", name, err)}
			return nil, w.failure
		}
		w.failure = nil
	}
	return slices.Clone(m.extents), nil
}

// Close validates the namespace, ends the tar stream and emits the manifest
// and footer. A missing directory may be written before retrying. Successful
// closes are idempotent. I/O failures are permanent and must prevent publication.
func (w *Writer) Close() error {
	if w.closed || w.failure != nil {
		return w.failure
	}
	if len(w.names) != len(w.entries) {
		for name, m := range w.names {
			if m == nil {
				return named("close", name, problem(fs.ErrInvalid, "missing directory"))
			}
		}
	}
	slices.SortFunc(w.entries, func(a, b *member) int { return strings.Compare(a.Name, b.Name) })
	end := len(w.batch) > 0 && len(w.batch)+len(tarEnd) <= w.batchLimit() && w.room(uint64(len(tarEnd)))
	if len(w.batch) > 0 {
		if err := w.encodeBatch(end); err != nil {
			return err
		}
	}
	pages, err := w.planPages()
	if err != nil {
		return err
	}
	w.failure = errIncomplete
	if len(w.batch) > 0 {
		err = w.write(w.out)
	}
	if err == nil && !end {
		err = w.frames(tarEnd[:])
	}
	if err == nil {
		err = w.writeManifest(pages)
	}
	if err == nil && w.opts.defaultEncoder() {
		// A later caller's io.Reader can inspect the supplied input buffer.
		clear(w.batch[:cap(w.batch)])
		w.batch = w.batch[:0]
		if cap(w.out) > 2*defaultFrameSize {
			w.out = nil
		}
		defaultEncoders.Put(w.writerBuffers)
	}
	w.writerState = writerState{closed: true, failure: err}
	return err
}

// The copylocks analyzer recognizes this marker via its pointer methods.
type noCopy struct{}

func (*noCopy) Lock()   {}
func (*noCopy) Unlock() {}
