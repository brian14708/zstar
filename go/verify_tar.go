package zstar

import (
	"bytes"
	"math"
	"strconv"
	"strings"
	"unicode/utf8"
)

type tarFields struct {
	path, link                    string
	mode, uid, gid, size, seconds uint64
	mtime                         *int64
	kind                          byte
	sparse                        *uint64
}

func tarText(b []byte) (string, bool) {
	if i := bytes.IndexByte(b, 0); i >= 0 {
		if len(bytes.Trim(b[i:], "\x00")) != 0 {
			return "", false
		}
		b = b[:i]
	}
	return string(b), utf8.Valid(b)
}

func tarOctal(b []byte) (uint64, bool) {
	b = bytes.TrimRight(bytes.TrimLeft(b, " "), " \x00")
	var value uint64
	for _, c := range b {
		if c < '0' || c > '7' {
			return 0, false
		}
		value = value*8 + uint64(c-'0')
	}
	return value, true
}

func (h *tarFields) parse(block *[blockSize]byte) error {
	sum, ok := tarOctal(block[148:156])
	if !ok {
		return problem(ErrMalformedMetadata, "invalid tar checksum field")
	}
	var checksum uint64
	for i, b := range block {
		if i >= 148 && i < 156 {
			b = ' '
		}
		checksum += uint64(b)
	}
	if checksum != sum {
		return problem(ErrChecksum, "tar header")
	}
	if string(block[257:265]) != "ustar\x0000" ||
		!bytes.Equal(block[265:329], tarEnd[:64]) || !bytes.Equal(block[500:], tarEnd[:12]) {
		return problem(ErrMalformedMetadata, "invalid ustar fields or padding")
	}
	*h = tarFields{kind: block[156]}
	switch h.kind {
	case 0:
		h.kind = '0'
	case '0', '2', '5', 'x':
	default:
		return problem(ErrMalformedMetadata, "unexpected tar type")
	}
	var major, minor uint64
	for _, field := range []struct {
		raw  []byte
		dest *uint64
	}{
		{block[100:108], &h.mode},
		{block[108:116], &h.uid},
		{block[116:124], &h.gid},
		{block[124:136], &h.size},
		{block[136:148], &h.seconds},
		{block[329:337], &major},
		{block[337:345], &minor},
	} {
		n, ok := tarOctal(field.raw)
		if !ok {
			return problem(ErrMalformedMetadata, "invalid tar octal field")
		}
		*field.dest = n
	}
	if major != 0 || minor != 0 {
		return problem(ErrMalformedMetadata, "unexpected device number")
	}
	name, nOK := tarText(block[:100])
	prefix, pOK := tarText(block[345:500])
	link, lOK := tarText(block[157:257])
	if !nOK || !pOK || !lOK || (link != "" && h.kind != '2') {
		return problem(ErrMalformedMetadata, "invalid tar text field")
	}
	if prefix != "" {
		name = prefix + "/" + name
	}
	h.path, h.link = name, link
	return nil
}

// Parse exact nanoseconds without floating point or a signed intermediate.
func paxTime(s string) (int64, bool) {
	s, minus := strings.CutPrefix(s, "-")
	sec, frac, dot := strings.Cut(s, ".")
	n, err := strconv.ParseUint(sec, 10, 64)
	if err != nil || n > (1<<63)/1_000_000_000 || dot && frac == "" {
		return 0, false
	}
	n *= 1e9
	unit := uint64(100_000_000)
	for i := range len(frac) {
		digit := frac[i]
		if digit < '0' || digit > '9' || (unit == 0 && digit != '0') {
			return 0, false
		}
		n += uint64(digit-'0') * unit
		unit /= 10
	}
	if minus {
		return -int64(n), n <= 1<<63
	}
	return int64(n), n <= math.MaxInt64
}

func (h *tarFields) apply(raw []byte) error {
	if len(raw) == 0 || h.kind == 'x' {
		return problem(ErrMalformedMetadata, "empty or repeated PAX header")
	}
	fields := make(map[string]string)
	for len(raw) > 0 {
		prefix, _, ok := bytes.Cut(raw, []byte(" "))
		n, err := strconv.ParseUint(string(prefix), 10, 64)
		if !ok || err != nil || n > uint64(len(raw)) || n <= uint64(len(prefix)+2) || raw[n-1] != '\n' {
			return problem(ErrMalformedMetadata, "invalid PAX record length")
		}
		key, val, ok := strings.Cut(string(raw[len(prefix)+1:n-1]), "=")
		if _, dup := fields[key]; dup || !ok || !utf8.ValidString(val) {
			return problem(ErrMalformedMetadata, "invalid or duplicate PAX record")
		}
		fields[key] = val
		raw = raw[n:]
	}
	var sparse bool
	for key, val := range fields {
		switch key {
		case "path":
			h.path = val
		case "linkpath":
			if h.kind != '2' {
				return problem(ErrMalformedMetadata, "unexpected PAX linkpath")
			}
			h.link = val
		case "uid", "gid", "size":
			n, err := strconv.ParseUint(val, 10, 64)
			if err != nil {
				return problem(ErrMalformedMetadata, "invalid PAX number")
			}
			switch key {
			case "size":
				h.size = n
			case "uid":
				h.uid = n
			case "gid":
				h.gid = n
			}
		case "mtime":
			t, ok := paxTime(val)
			if !ok {
				return problem(ErrMalformedMetadata, "invalid PAX timestamp")
			}
			h.mtime = &t
		case "GNU.sparse.major", "GNU.sparse.minor", "GNU.sparse.name", "GNU.sparse.realsize":
			sparse = true
		default:
			return problem(ErrMalformedMetadata, "unexpected PAX key")
		}
	}
	if sparse {
		size, err := strconv.ParseUint(fields["GNU.sparse.realsize"], 10, 63)
		_, hasPath := fields["path"]
		if err != nil || h.kind != '0' || hasPath || h.size > math.MaxInt64 ||
			fields["GNU.sparse.major"] != "1" || fields["GNU.sparse.minor"] != "0" || fields["GNU.sparse.name"] == "" {
			return problem(ErrMalformedMetadata, "invalid GNU PAX sparse header")
		}
		h.path, h.sparse = fields["GNU.sparse.name"], &size
	}
	return nil
}

func (h *tarFields) matches(m *member, sparse bool) bool {
	kind, mode := m.wireMode()
	if h.kind != '0'+kind || h.mode != uint64(mode) || h.uid != m.UID || h.gid != m.GID || h.link != m.Linkname ||
		(h.sparse != nil) != sparse || sparse && *h.sparse != m.Size {
		return false
	}
	if h.mtime != nil {
		return *h.mtime == m.modTimeNS()
	}
	return h.seconds <= math.MaxInt64/1_000_000_000 && int64(h.seconds)*1e9 == m.modTimeNS()
}
