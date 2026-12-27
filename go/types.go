package zstar

import (
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math"
	"strings"
	"time"
	"unicode/utf8"
)

// Archive errors are matched with errors.Is. Operations on named members
// use *fs.PathError and preserve errors from the underlying I/O.
var (
	ErrNotZstar           = errors.New("zstar: unrecognized archive")
	ErrUnsupportedVersion = errors.New("zstar: unsupported version")
	ErrMalformedFooter    = errors.New("zstar: malformed footer")
	ErrMalformedMetadata  = errors.New("zstar: malformed metadata")
	ErrMalformedFrame     = errors.New("zstar: malformed frame")
	ErrChecksum           = errors.New("zstar: checksum mismatch")
	ErrLimit              = errors.New("zstar: resource limit exceeded")
	ErrTransport          = errors.New("zstar: I/O failure")
	// ErrSnapshotChanged signals that an adapter can no longer guarantee
	// the original version. The affected snapshot becomes unusable.
	ErrSnapshotChanged = errors.New("zstar: snapshot changed")
)

func problem(kind error, message string) error {
	return fmt.Errorf("%w: %s", kind, message)
}

func named(op, name string, err error) error {
	if err == nil {
		return nil
	}
	return &fs.PathError{Op: op, Path: name, Err: err}
}

func transport(err error) error {
	return fmt.Errorf("%w: %w", ErrTransport, err)
}

// io.Reader and io.ReaderAt return io.EOF itself on normal exhaustion.
// An adapter can join EOF with another failure, which must not be discarded.
func exactRead(full bool, err error) error {
	if err != nil && err != io.EOF { //nolint:errorlint // Only a bare EOF signals normal completion.
		if !full && errors.Is(err, io.EOF) {
			err = errors.Join(io.ErrUnexpectedEOF, err)
		}
		return transport(err)
	}
	if !full {
		return transport(io.ErrUnexpectedEOF)
	}
	return nil
}

// Limits controls resource use. Zero fields select the documented defaults.
type Limits struct {
	MaxFrameBytes uint64 // Encoded bytes (including wrapper), decoded bytes and window per frame. Default 64 MiB.
	MaxReadBytes  uint64 // Bytes per positional request or streaming read. Default 64 MiB.
	MaxPages      uint64 // Directory descriptors. Default 1,000,000.
	MaxEntries    uint64 // Per page and per complete scan or archive written. Default 1,000,000.
	MaxExtents    uint64 // Per member. Default 1,000,000.
	MaxItems      uint64 // CBOR items per metadata payload. Default 4,000,000.
	MaxDepth      uint32 // CBOR nesting depth. Default 64, capped at 128.
}

const defaultFrameLimit = 64 << 20

func (l *Limits) defaults() {
	if l.MaxFrameBytes == 0 {
		l.MaxFrameBytes = defaultFrameLimit
	}
	if l.MaxReadBytes == 0 {
		l.MaxReadBytes = 64 << 20
	}
	if l.MaxPages == 0 {
		l.MaxPages = 1_000_000
	}
	if l.MaxEntries == 0 {
		l.MaxEntries = 1_000_000
	}
	if l.MaxExtents == 0 {
		l.MaxExtents = 1_000_000
	}
	if l.MaxItems == 0 {
		l.MaxItems = 4_000_000
	}
	if l.MaxDepth == 0 {
		l.MaxDepth = 64
	}
	l.MaxDepth = min(l.MaxDepth, 128)
}

// ReaderOptions configures one snapshot. Zero fields use defaults.
type ReaderOptions struct {
	Limits              Limits
	FooterPrefetchBytes int64  // Initial suffix, including the footer. Default 128 KiB, -1 reads only the footer.
	MetadataCacheBytes  int64  // Parsed page cache. Default 64 MiB, -1 disables it.
	MaxCachedFrameBytes int64  // Decoded buffer capacity for each of four shared frames. Default 1 MiB, -1 disables sharing.
	MaxExternalSources  uint64 // Distinct locators per open file or Entry.ReadAt call. Default 4096.
	// Resolver opens external objects on demand. When nil, reads requiring
	// external content return [errors.ErrUnsupported].
	Resolver Resolver
}

// WriterOptions controls encoding. Zero fields use defaults.
type WriterOptions struct {
	Limits           Limits
	FrameSize        uint64 // Maximum decoded data frame size. Default 1 MiB.
	PageSize         uint64 // Target decoded page size. Default 64 KiB.
	CompressionLevel int    // Zstandard level -5 through 9, rounded to codec presets. Zero selects 3.
	MaxStagingBytes  uint64 // Budget for staged metadata and pending data. Default unlimited.
}

// Header is the logical metadata of one member. Mode uses [fs.FileMode]
// flags for the file type and special permissions. A zero Mode describes
// a regular file with no permissions.
type Header struct {
	Name       string // Relative UTF-8 path without a trailing slash.
	Size       uint64 // Logical bytes. Zero for directories and symlinks.
	Mode       fs.FileMode
	UID, GID   uint64
	ModTime    time.Time  // UTC on read. A zero value writes the Unix epoch.
	Linkname   string     // Verbatim target for fs.ModeSymlink only.
	Attributes Attributes // Optional x- fields.
}

// ExtentKind identifies the source of a selection.
type ExtentKind uint8

// Supported extent sources.
const (
	Local    ExtentKind = iota // A complete frame in this archive.
	External                   // A decoded object opened by the resolver.
	Zero                       // A hole.
)

// Extent selects Length bytes at Offset in a decoded source. FrameOffset
// and FrameSize address the encoded local frame. Locator is external only
// and identifies one immutable decoded object. Changed content requires
// a new locator.
type Extent struct {
	Kind                   ExtentKind
	Offset, Length         uint64
	FrameOffset, FrameSize uint64
	Locator                string
}

// Range is a half-open logical interval [Start, End) in a sparse file.
type Range struct{ Start, End uint64 }

func validName(name string) bool {
	if len(name) > 4096 || name == "." || !fs.ValidPath(name) || strings.IndexByte(name, 0) >= 0 {
		return false
	}
	if len(name) <= 255 {
		return true
	}
	for part := range strings.SplitSeq(name, "/") {
		if len(part) > 255 {
			return false
		}
	}
	return true
}

func validLink(target string) bool {
	return target != "" && len(target) <= 4096 && utf8.ValidString(target) && strings.IndexByte(target, 0) < 0
}

func (h Header) valid() bool {
	const allowed = fs.ModeDir | fs.ModeSymlink | fs.ModePerm | fs.ModeSetuid | fs.ModeSetgid | fs.ModeSticky
	if !validName(h.Name) || h.Mode&^allowed != 0 {
		return false
	}
	switch {
	case h.Mode.IsRegular():
		return h.Linkname == ""
	case h.Mode.Type() == fs.ModeDir:
		return h.Size == 0 && h.Linkname == ""
	case h.Mode.Type() == fs.ModeSymlink:
		return h.Size == 0 && validLink(h.Linkname)
	default:
		return false
	}
}

// Tar and the manifest store the same type code and Unix permission bits.
func (h Header) wireMode() (byte, uint16) {
	var kind byte
	if h.Mode.IsDir() {
		kind = 5
	} else if h.Mode.Type() == fs.ModeSymlink {
		kind = 2
	}
	mode := uint16(h.Mode.Perm())
	if h.Mode&fs.ModeSetuid != 0 {
		mode |= 0o4000
	}
	if h.Mode&fs.ModeSetgid != 0 {
		mode |= 0o2000
	}
	if h.Mode&fs.ModeSticky != 0 {
		mode |= 0o1000
	}
	return kind, mode
}

func (h Header) modTimeNS() int64 {
	if h.ModTime.IsZero() {
		return 0
	}
	return h.ModTime.UnixNano()
}

const localPrefix = "urn:zstar:self:"

// The reserved namespace uses ASCII case folding only.
func localName(s string) bool {
	if len(s) < len(localPrefix) {
		return false
	}
	for i := range len(localPrefix) {
		b := s[i]
		if b >= 'A' && b <= 'Z' {
			b += 'a' - 'A'
		}
		if b != localPrefix[i] {
			return false
		}
	}
	return true
}

func (x Extent) valid() bool {
	if x.Length == 0 || x.Length > math.MaxUint64-x.Offset {
		return false
	}
	if x.Kind == Local {
		return x.Locator == "" && x.FrameSize > 0 && x.FrameSize <= math.MaxUint64-x.FrameOffset
	}
	if x.FrameOffset != 0 || x.FrameSize != 0 {
		return false
	}
	if x.Kind == Zero {
		return x.Locator == "" && x.Offset == 0
	}
	s := x.Locator
	return x.Kind == External && len(s) > 0 && len(s) <= 4096 && utf8.ValidString(s) && s != "zero:" && !localName(s)
}
