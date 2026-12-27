package zstar

import (
	"fmt"
	"io/fs"
	"iter"
	"math"
	"strconv"
)

const blockSize = 512

var tarEnd [2 * blockSize]byte

func padding(size uint64) []byte { return tarEnd[:(-size)&(blockSize-1)] }

// Emit the restricted ustar subset directly. archive/tar.Writer cannot
// represent the full unsigned ID range or write GNU sparse 1.0 maps.
func octal(dst []byte, n uint64) {
	dst[len(dst)-1] = 0
	for i := len(dst) - 2; i >= 0; i-- {
		dst[i] = '0' + byte(n&7)
		n >>= 3
	}
}

// putUstar fills one zeroed tar block.
func putUstar(b []byte, name string, kind byte, mode uint16, uid, gid, size, seconds uint64, target string) {
	copy(b[:100], name)
	octal(b[100:108], uint64(mode))
	octal(b[108:116], uid)
	octal(b[116:124], gid)
	octal(b[124:136], size)
	octal(b[136:148], seconds)
	copy(b[148:156], "        ")
	b[156] = kind
	copy(b[157:257], target)
	copy(b[257:265], "ustar\x0000")
	var sum uint64
	// Only the name, numeric fields, target and ustar signature can
	// contribute to the checksum. The rest is zero padding.
	for _, c := range b[:len(name)] {
		sum += uint64(c)
	}
	for _, c := range b[100 : 157+len(target)] {
		sum += uint64(c)
	}
	for _, c := range b[257:265] {
		sum += uint64(c)
	}
	octal(b[148:155], sum)
}

func paxRecord(b []byte, key, value string) []byte {
	// The record length includes its own decimal representation.
	body := len(key) + len(value) + 3
	n := body + 1
	for {
		size := body + len(strconv.Itoa(n))
		if n == size {
			break
		}
		n = size
	}
	b = strconv.AppendInt(b, int64(n), 10)
	b = append(b, ' ')
	b = append(b, key...)
	b = append(b, '=')
	b = append(b, value...)
	return append(b, '\n')
}

func timestamp(ns int64) string {
	sign := ""
	magnitude := uint64(ns)
	if ns < 0 {
		sign = "-"
		magnitude = -magnitude // Also handles MinInt64.
	}
	return fmt.Sprintf("%s%d.%09d", sign, magnitude/1e9, magnitude%1e9)
}

func tarHeader(b []byte, h Header, size uint64, sparse bool, index int) []byte {
	b = b[:0]
	b = append(b, make([]byte, blockSize)...)
	name := h.Name
	if h.Mode.IsDir() {
		name += "/"
	}
	kind, mode := h.wireMode()
	ns := h.modTimeNS()
	seconds := uint64(ns) / 1e9
	if !sparse && len(name) <= 100 && len(h.Linkname) <= 100 &&
		h.UID < 1<<21 && h.GID < 1<<21 && size < 1<<33 &&
		ns >= 0 && ns%1e9 == 0 && seconds < 1<<33 {
		putUstar(b, name, '0'+kind, mode, h.UID, h.GID, size, seconds, h.Linkname)
		return b
	}

	// Write the PAX records after their header, then fill in its size.
	fallback := "member"
	// Readers use the physical size to find the following header. Keep it
	// in ustar when possible. If PAX is required, the logical sparse size
	// must be the last size override for readers such as Python tarfile.
	var ustarSize uint64
	if sparse && size < 1<<33 {
		ustarSize = size
	} else {
		b = paxRecord(b, "size", strconv.FormatUint(size, 10))
	}
	if sparse {
		b = paxRecord(b, "GNU.sparse.major", "1")
		b = paxRecord(b, "GNU.sparse.minor", "0")
		b = paxRecord(b, "GNU.sparse.name", name)
		b = paxRecord(b, "GNU.sparse.realsize", strconv.FormatUint(h.Size, 10))
		fallback = "GNUSparseFile." + strconv.Itoa(index) + "/member"
	} else {
		b = paxRecord(b, "path", name)
	}
	b = paxRecord(b, "uid", strconv.FormatUint(h.UID, 10))
	b = paxRecord(b, "gid", strconv.FormatUint(h.GID, 10))
	b = paxRecord(b, "mtime", timestamp(ns))
	if h.Mode.Type() == fs.ModeSymlink {
		b = paxRecord(b, "linkpath", h.Linkname)
	}
	n := uint64(len(b) - blockSize)
	putUstar(b, "PaxHeader", 'x', 0, 0, 0, n, 0, "")
	b = append(b, padding(n)...)
	start := len(b)
	b = append(b, make([]byte, blockSize)...)
	putUstar(b[start:], fallback, '0'+kind, mode, 0, 0, ustarSize, 0, "")
	return b
}

// sparseLayout coalesces adjacent ranges. A dense layout uses the ordinary
// tar representation, including an empty file. A nonempty all-hole file
// still has a sparse map with the required final zero-length entry.
type sparseLayout struct {
	runs  []Range
	data  uint64
	block []byte
}

func (w *Writer) sparseMap(size uint64, ranges iter.Seq[Range]) (*sparseLayout, error) {
	limit := w.extentLimit()
	l := &sparseLayout{}
	for r := range ranges {
		if r.Start >= r.End || r.End > size {
			return nil, problem(fs.ErrInvalid, "invalid sparse data range")
		}
		n := len(l.runs)
		if n != 0 {
			last := &l.runs[n-1]
			if r.Start < last.End {
				return nil, problem(fs.ErrInvalid, "unordered or overlapping sparse data")
			}
			if r.Start == last.End {
				l.data += r.End - r.Start
				last.End = r.End
				continue
			}
		}
		if uint64(n) >= limit {
			return nil, ErrLimit
		}
		l.runs = append(l.runs, r)
		l.data += r.End - r.Start
	}
	if l.data == size {
		return nil, nil
	}
	if size > math.MaxInt64 {
		return nil, problem(fs.ErrInvalid, "sparse logical size exceeds int64")
	}
	line := func(n uint64) {
		l.block = append(strconv.AppendUint(l.block, n, 10), '\n')
	}
	line(uint64(len(l.runs)) + 1)
	for i, r := range l.runs {
		if i < len(l.runs)-1 && (r.End-r.Start)%blockSize != 0 {
			return nil, problem(fs.ErrInvalid, "unaligned non-final sparse run")
		}
		line(r.Start)
		line(r.End - r.Start)
	}
	line(size)
	line(0)
	l.block = append(l.block, padding(uint64(len(l.block)))...)
	if l.data > math.MaxInt64-uint64(len(l.block)) {
		return nil, problem(fs.ErrInvalid, "sparse physical size exceeds int64")
	}
	return l, nil
}

func needsEscape(c byte) bool { return c <= ' ' || c == '%' || c == 0x7f }

func escapedSize(s string) uint64 {
	n := uint64(len(s))
	for i := range len(s) {
		if needsEscape(s[i]) {
			n += 2
		}
	}
	return n
}

const pointerPrefix = "version zstar-external-v1\nsize "

// Measure the text and retained locators without constructing the pointer.
// Reference also uses this pass before calling a user-supplied locator.
func (m *member) pointerSizes() (physical, locators uint64) {
	physical = uint64(len(pointerPrefix)+1) + decimalWidth(m.Size)
	for _, x := range m.extents {
		physical += uint64(len("extent  \n")) + decimalWidth(x.Length)
		if x.Offset != 0 {
			physical += 1 + decimalWidth(x.Offset)
		}
		if x.Kind == External {
			locators += uint64(len(x.Locator))
			physical += escapedSize(x.Locator)
		} else {
			physical += x.internalSize()
		}
	}
	return physical, locators
}

// Reuse one scratch buffer for writing and checking pointer text.
// Each piece is valid only until the next iteration.
func (m *member) pointerLines(yield func([]byte) bool) {
	const hex = "0123456789ABCDEF"
	b := []byte(pointerPrefix)
	b = append(strconv.AppendUint(b, m.Size, 10), '\n')
	if !yield(b) {
		return
	}
	for _, x := range m.extents {
		b = append(b[:0], "extent "...)
		if x.Kind == External {
			start := 0
			for i := range len(x.Locator) {
				c := x.Locator[i]
				if needsEscape(c) {
					b = append(b, x.Locator[start:i]...)
					b = append(b, '%', hex[c>>4], hex[c&15])
					start = i + 1
				}
			}
			b = append(b, x.Locator[start:]...)
		} else {
			b = x.encodeLocator(b)
		}
		b = append(b, ' ')
		b = strconv.AppendUint(b, x.Length, 10)
		if x.Offset != 0 {
			b = append(b, '@')
			b = strconv.AppendUint(b, x.Offset, 10)
		}
		b = append(b, '\n')
		if !yield(b) {
			return
		}
	}
}
