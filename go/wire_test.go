package zstar

import (
	"bytes"
	"encoding/binary"
	"io/fs"
	"math"
	"slices"
	"testing"

	"github.com/klauspost/compress/zstd"
)

// Build wire inputs independently of the writer's page planning and schema.
// A metadata-only operation must never depend on the data region being tar.
func testFrame(t testing.TB, raw []byte) []byte {
	t.Helper()
	z, err := zstd.NewWriter(nil, zstd.WithEncoderConcurrency(1), zstd.WithSingleSegment(true), zstd.WithEncoderCRC(true))
	must(t, err)
	return z.EncodeAll(raw, nil)
}

func wrapped(t testing.TB, raw []byte) []byte {
	t.Helper()
	frame := testFrame(t, raw)
	b := binary.LittleEndian.AppendUint32(nil, wrapperMagic)
	b = binary.LittleEndian.AppendUint32(b, uint32(len(frame)))
	return append(b, frame...)
}

func wireArchive(t testing.TB, data []byte, last string, page []byte) []byte {
	t.Helper()
	p := wrapped(t, page)
	d := encoded("\xa2\x65pages\x81\x84")
	d.text(last)
	d.head(unsigned, 0)
	d.head(unsigned, uint64(len(p)))
	d.head(unsigned, uint64(len(page)))
	d = append(d, "\x67version\x01"...)
	q := wrapped(t, d)
	le := binary.LittleEndian
	b := slices.Concat(data, p, q)
	b = le.AppendUint32(b, footerMagic)
	b = le.AppendUint32(b, 36)
	b = le.AppendUint64(b, uint64(len(p)+len(q)))
	b = le.AppendUint64(b, uint64(len(page)+len(d)))
	b = le.AppendUint64(b, uint64(len(q)))
	b = le.AppendUint64(b, uint64(len(d)))
	return append(b, "Z*01"...)
}

const (
	pageHead    = "\xa1\x67entries"
	simpleEntry = "\x87\x61a\x00\x00\x00\x00\x00\x80"
	simplePage  = pageHead + "\x81" + simpleEntry
)

func TestWireFooter(t *testing.T) {
	b := wireArchive(t, []byte{1}, "a", []byte(simplePage))
	for _, tc := range []struct {
		index int
		value byte
		want  error
	}{
		{0, 0, ErrNotZstar},
		{40, '?', ErrNotZstar},
		{43, '?', ErrNotZstar},
		{43, '2', ErrUnsupportedVersion},
		{4, 0, ErrMalformedFooter},
		{15, 0xff, ErrMalformedFooter},
		{16, 0, ErrMalformedFooter},
		{24, 8, ErrMalformedFooter},
		{32, 0, ErrMalformedFooter},
	} {
		bad := bytes.Clone(b)
		bad[len(b)-44+tc.index] = tc.value
		_, err := NewReader(bytes.NewReader(bad))
		wantErr(t, err, tc.want)
	}
	_, err := NewReader(bytes.NewReader(b[:43]))
	wantErr(t, err, ErrNotZstar)
	bad := bytes.Clone(b)
	bad[len(b)-45] ^= 1
	_, err = NewReader(bytes.NewReader(bad))
	wantErr(t, err, ErrChecksum)
}

func TestDirectoryValidation(t *testing.T) {
	const desc = "\x84\x61a\x00\x09\x01"
	const start = "\xa2\x67version\x01\x65pages"
	for _, tc := range []struct {
		raw  string
		want error
	}{
		{start + "\x81" + desc, nil},
		{"\xa2\x65pages\x81" + desc + "\x67version\x02", ErrUnsupportedVersion},
		{start + "\x80", ErrMalformedMetadata},
		{start + "\x81\x84\x61.\x00\x09\x01", ErrMalformedMetadata},
		{start + "\x81\x84\x61a\x01\x09\x01", ErrMalformedMetadata},
		{start + "\x81\x84\x61a\x00\x08\x01", ErrMalformedMetadata},
		{start + "\x81\x84\x61a\x00\x09\x02", ErrMalformedMetadata},
		{start + "\x81\x85\x61a\x00\x09\x01\xa0", ErrMalformedMetadata},
		{start + "\x81" + desc + "\x00", ErrMalformedMetadata},
		{"\xa2\x65pages\x80\x78\x05pages\x80", ErrMalformedMetadata},
	} {
		r := &Reader{}
		r.opts.Limits.defaults()
		raw := []byte(tc.raw)
		f := footer{start: 1, directory: 10, decoded: uint64(len(raw) + 1), directorySize: uint64(len(raw))}
		wantErr(t, r.directory(raw, f), tc.want)
	}
}

func TestCBORProfile(t *testing.T) {
	var l Limits
	l.defaults()
	for _, bad := range []string{
		"\x61\xff", "\xf6", "\xf8\x14", "\xf9\x00\x00", "\xc0\x01", "\x9f\x01\xff",
		"\xa1\x01\x00", "\xa2\x61a\x01\x78\x01a\x02",
		"\x3b\x80\x00\x00\x00\x00\x00\x00\x00",
		"\x5b\xff\xff\xff\xff\xff\xff\xff\xff", "\x19\x01", "\x01\x02",
	} {
		d := newDecoder([]byte("\xa1\x62x-"+bad), l)
		d.fields(0, nil)
		wantErr(t, d.done(), ErrMalformedMetadata)
	}
	// All widths and map orders are permitted, including for nested values.
	nonminimal := "\xb8\x01\x78\x02x-\xa2\x61b\xf5\x61a\x98\x02\x18\x01\x41\xff"
	d := newDecoder([]byte(nonminimal), l)
	f := d.fields(0, nil)
	must(t, d.done())
	equal(t, f["x-"].raw, "\xa2\x61a\x82\x01\x41\xff\x61b\xf5")
	equal(t, f["x-"].items, 7)
	equal(t, f["x-"].depth, 2)
	for _, limits := range []Limits{{MaxDepth: 2}, {MaxItems: 8}} {
		limits.defaults()
		d := newDecoder([]byte(nonminimal), limits)
		d.fields(0, nil)
		wantErr(t, d.done(), ErrLimit)
	}
}

func TestPageValidation(t *testing.T) {
	const attrs = "\x88\x61a\x00\x00\x00\x00\x00\x80"
	for _, bad := range []string{
		"\x80", "\x82" + simpleEntry + simpleEntry,
		"\x81\x87\x61a\x01\x00\x00\x00\x00\x80",
		"\x81\x87\x61a\x00\x19\x10\x00\x00\x00\x00\x80",
		"\x81\x87\x61a\x02\x00\x00\x00\x00\x80",
		"\x81\x87\x61a\x05\x00\x00\x00\x00\x81\x82\x65zero:\x01",
		"\x81" + attrs + "\xa0",
		"\x81" + attrs + "\xa1\x68linkname\x61b",
		"\x81" + attrs + "\xa1\x61x\xf4",
	} {
		data := wireArchive(t, []byte{1}, "a", []byte(pageHead+bad))
		r := reader(t, data)
		_, err := r.Lookup("a")
		wantErr(t, err, ErrMalformedMetadata)
	}
	r := reader(t, wireArchive(t, []byte{1}, "b", []byte(simplePage)))
	_, err := r.Lookup("a")
	wantErr(t, err, ErrMalformedMetadata)
}

func TestInvalidExtents(t *testing.T) {
	const local = "urn:zstar:self:1@0"
	l := Limits{}
	l.defaults()
	for _, src := range []string{
		"", "URN:zstar:self:1@0", "urn:zstar:self:", local + "0", local + "x",
		"urn:zstar:self:01@0", "urn:zstar:self:1@+0", "urn:zstar:self:1@ 0", "urn:zstar:self:0@0",
		"urn:zstar:self:1@1", "urn:zstar:self:1@18446744073709551615",
	} {
		b := make(encoded, 1, len(src)+4)
		b[0] = 0x82
		b.text(src)
		b = append(b, 1)
		d := newDecoder(b, l)
		d.extent(1, l.MaxFrameBytes)
		wantErr(t, d.done(), ErrMalformedMetadata)
	}
	for _, xs := range []string{
		"\x81\x82\x61x\x00", "\x81\x83\x61x\x01\x00", "\x81\x83\x65zero:\x01\x01",
		"\x81\x83\x61x\x01\x1b\xff\xff\xff\xff\xff\xff\xff\xff",
		"\x81\x82\x65zero:\x1b\x80\x00\x00\x00\x00\x00\x00\x00",
		"\x83\x82\x72" + local + "\x01\x82\x65zero:\x01\x82\x72" + local + "\x01",
	} {
		d := newDecoder([]byte(simpleEntry[:len(simpleEntry)-1]+xs), l)
		d.member(1, l)
		wantErr(t, d.done(), ErrMalformedMetadata)
	}
}

func TestFrameProfile(t *testing.T) {
	r := reader(t, sample(t))
	frame := testFrame(t, []byte("hello"))
	noSize := slices.Concat(frame[:4], []byte{4, 0}, frame[6:])
	zeroDict := slices.Concat(frame[:4], []byte{0x25, 0}, frame[5:])
	for _, b := range [][]byte{frame, noSize, zeroDict} {
		raw, err := r.decode(b, nil, 0)
		must(t, err)
		equal(t, string(raw), "hello")
	}
	metadata := wrapped(t, []byte("hello"))
	copy(metadata[8:], noSize)
	raw, err := r.decode(metadata, nil, 5)
	must(t, err)
	equal(t, string(raw), "hello")
	_, err = r.decode(metadata, nil, 4)
	wantErr(t, err, ErrMalformedMetadata)
	badCRC := bytes.Clone(frame)
	badCRC[len(badCRC)-1] ^= 1
	_, err = r.decode(badCRC, nil, 0)
	wantErr(t, err, ErrChecksum)
	for _, bad := range [][]byte{
		{},
		frame[:5], frame[:len(frame)-1], slices.Concat(frame, frame),
		slices.Concat(frame, []byte{0}), slices.Concat(frame[:4], []byte{0x20}, frame[5:]),
		slices.Concat(frame[:4], []byte{0x25, 1}, frame[5:]),
		slices.Concat(frame[:5], []byte{4}, frame[6:]), slices.Concat(frame[:6], []byte{7, 0, 0, 0, 0, 0, 0}),
	} {
		_, err := r.decode(bad, nil, 0)
		wantErr(t, err, ErrMalformedFrame)
	}
	_, err = r.decode(wrapped(t, []byte("hello")), nil, 4)
	wantErr(t, err, ErrMalformedMetadata)
	window := bytes.Clone(noSize)
	window[5] = 0xff
	_, err = r.decode(window, nil, 0)
	wantErr(t, err, ErrLimit)
}

func TestFrameBoundariesMatchIndexedAndStreamingReads(t *testing.T) {
	// The first frame has two raw blocks. The second has a single RLE
	// block, whose header reports the decoded size, not the stored size.
	hello := testFrame(t, []byte("hello"))
	raw := slices.Concat(hello[:6], []byte{16, 0, 0, 'h', 'e', 25, 0, 0, 'l', 'l', 'o'}, hello[len(hello)-4:])
	repeated := testFrame(t, []byte("aaaaa"))
	rle := slices.Concat(repeated[:6], []byte{43, 0, 0, 'a'}, repeated[len(repeated)-4:])
	data := slices.Concat(raw, rle)
	r := reader(t, wireArchive(t, data, "a", []byte(simplePage)))
	_, err := r.decode(data, nil, 0)
	wantErr(t, err, ErrMalformedFrame)
	stream := tarStream{reader: r}
	for _, frame := range [][]byte{raw, rle} {
		want, err := r.decode(frame, nil, 0)
		must(t, err)
		must(t, stream.nextFrame())
		equal(t, stream.frame.size, uint64(len(frame)))
		equal(t, string(stream.raw), string(want))
		stream.cursor = len(stream.raw)
	}
	equal(t, stream.pos, uint64(len(data)))

	for _, header := range []byte{7, 49, 9} { // reserved, oversized, or too small for the declared size
		bad := slices.Concat(hello[:6], []byte{header, 0, 0, 'x', 0, 0, 0, 0})
		r := reader(t, wireArchive(t, bad, "a", []byte(simplePage)))
		_, err := r.decode(bad, nil, 0)
		wantErr(t, err, ErrMalformedFrame)
		stream := tarStream{reader: r}
		wantErr(t, stream.nextFrame(), ErrMalformedFrame)
	}
}

func TestChecksumAndWholeExtentBounds(t *testing.T) {
	frame := testFrame(t, []byte("data"))
	m := &member{Name: "a", extents: []Extent{{FrameSize: uint64(len(frame)), Length: 1}, {FrameSize: uint64(len(frame)), Length: 5}}}
	page := encoded(pageHead + "\x81")
	b := manifestEncoder{out: &page}
	b.record(m, 2)
	data := wireArchive(t, frame, "a", page)
	r := reader(t, data)
	e := lookup(t, r, "a")
	p := []byte{'?'}
	mustReadAt(t, e, p, 0)
	equal(t, p[0], byte('d'))
	_, err := e.ReadAt(p, 1)
	wantErr(t, err, ErrMalformedMetadata)
	data[len(frame)-1] ^= 1
	e = lookup(t, reader(t, data), "a")
	p[0] = '?'
	_, err = e.ReadAt(p, 0)
	wantErr(t, err, ErrChecksum)
	equal(t, p[0], byte('?'))
}

func TestLazyScanFailure(t *testing.T) {
	data := sample(t)
	r := reader(t, data)
	last := r.pages[len(r.pages)-1]
	data[r.start+last.offset+last.encoded-1] ^= 1
	r = reader(t, data)
	lookup(t, r, "a")
	check := func(r *Reader, count int, kind error) {
		t.Helper()
		n, fail := 0, 0
		for e, err := range r.Entries() {
			if err != nil {
				wantErr(t, err, kind)
				equal(t, e, Entry{})
				fail++
				continue
			}
			equal(t, fail, 0)
			n++
		}
		equal(t, n, count)
		equal(t, fail, 1)
	}
	check(r, 6, ErrChecksum)
	check(reader(t, data, ReaderOptions{Limits: Limits{MaxEntries: 2}}), 2, ErrLimit)
	page := pageHead + "\x82" + simpleEntry + "\x87\x63a/b\x00\x00\x00\x00\x00\x80"
	r = reader(t, wireArchive(t, []byte{1}, "a/b", []byte(page)))
	check(r, 1, ErrMalformedMetadata)
	_, err := r.Lookup("a/b")
	wantErr(t, err, ErrMalformedMetadata)
	_, err = r.Lookup("a/c")
	wantErr(t, err, fs.ErrNotExist)
}

func FuzzArchive(f *testing.F) {
	f.Add(sample(f))
	f.Add(wireArchive(f, []byte{1}, "a", []byte(simplePage)))
	f.Add([]byte("Z*01"))
	f.Fuzz(func(t *testing.T, b []byte) {
		l := Limits{MaxFrameBytes: 1 << 16, MaxPages: 64, MaxEntries: 128, MaxExtents: 256, MaxItems: 4096, MaxDepth: 16}
		r, err := NewReader(bytes.NewReader(b), ReaderOptions{Limits: l})
		if err != nil {
			return
		}
		var p [8]byte
		for e, err := range r.Entries() {
			if err != nil {
				return
			}
			h := e.Header()
			if h.Mode.IsRegular() && h.Size <= math.MaxInt64 {
				n := min(h.Size, uint64(len(p)))
				if _, err := e.ReadAt(p[:n], int64(h.Size-n)); err != nil {
					return
				}
			}
		}
	})
}

func FuzzMetadata(f *testing.F) {
	f.Add([]byte(simplePage))
	f.Add([]byte("\xa2\x65pages\x80\x67version\x01"))
	f.Add([]byte("\xa1\x62x-\x81\x41\x01"))
	f.Fuzz(func(t *testing.T, raw []byte) {
		l := Limits{MaxPages: 64, MaxEntries: 64, MaxExtents: 64, MaxItems: 4096}
		l.defaults()
		r := Reader{opts: ReaderOptions{Limits: l}, start: math.MaxInt64, pages: []descriptor{{last: "a"}}}
		if entries, err := r.parsePage(0, raw); err == nil {
			var page encoded
			b := manifestEncoder{out: &page}
			b.page(len(entries), entries[0].page)
			for _, m := range entries {
				b.record(m, uint64(len(m.extents)))
			}
			again, err := r.parsePage(0, page)
			must(t, err)
			equal(t, len(again), len(entries))
			for i, m := range entries {
				equalHeader(t, m.Header, again[i].Header)
				equal(t, slices.Equal(m.extents, again[i].extents), true)
			}
			return
		}
		r.pages = nil
		size := uint64(len(raw))
		f := footer{start: 1, directory: 1, decoded: size, directorySize: size}
		if err := r.directory(raw, f); err == nil {
			equal(t, len(r.pages), 0)
			var dir encoded
			b := manifestEncoder{out: &dir}
			b.directory(0, r.fields)
			must(t, r.directory(dir, f))
		}
	})
}

func FuzzFrame(f *testing.F) {
	frame := testFrame(f, []byte("hello"))
	f.Add(frame)
	f.Add(slices.Concat(frame[:4], []byte{4, 0}, frame[6:]))
	f.Add(testFrame(f, bytes.Repeat([]byte("abc"), 1024)))
	f.Add(slices.Concat(frame, frame))
	r := &Reader{opts: ReaderOptions{Limits: Limits{MaxFrameBytes: 64 << 10}}}
	var err error
	r.codec, err = newFrameDecoder(r.opts.Limits.MaxFrameBytes)
	must(f, err)
	f.Fuzz(func(t *testing.T, b []byte) {
		decoded, err := r.decode(b, nil, 0)
		if err != nil {
			return
		}
		if len(decoded) == 0 || len(decoded) > 64<<10 {
			t.Fatalf("invalid decoded length %d", len(decoded))
		}
		corrupt := bytes.Clone(b)
		corrupt[len(corrupt)-1] ^= 1
		_, err = r.decode(corrupt, nil, 0)
		wantErr(t, err, ErrChecksum)
	})
}
