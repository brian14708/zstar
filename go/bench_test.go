package zstar

import (
	"bytes"
	"fmt"
	"io"
	"math/rand/v2"
	"testing"
)

func (s *recorder) report(b *testing.B) {
	b.Helper()
	b.ReportMetric(float64(s.calls.Load())/float64(b.N), "reads/op")
	b.ReportMetric(float64(s.bytes.Load())/float64(b.N), "fetched-B/op")
}

func scanArchive(r *Reader) error {
	for _, err := range r.Entries() {
		if err != nil {
			return err
		}
	}
	return nil
}

func BenchmarkReader(b *testing.B) {
	data := archive(b, WriterOptions{PageSize: 4096, FrameSize: 64 << 10}, func(w *Writer) {
		for i := range 4096 {
			must(b, w.WriteFile(fmt.Sprintf("dir/%04d", i), []byte("payload"), 0o644))
		}
		must(b, w.WriteFile("large", bytes.Repeat([]byte("abcd"), 1<<20), 0o644))
	})
	for _, mode := range []string{"lookup-cold", "lookup-warm", "scan-cold", "scan-warm", "readdir-cold", "range-warm", "cross-frame", "stream"} {
		b.Run(mode, func(b *testing.B) {
			src := &recorder{Source: bytes.NewReader(data)}
			b.ReportAllocs()
			opts := ReaderOptions{FooterPrefetchBytes: -1}
			r, err := NewReader(src, opts)
			must(b, err)
			e := lookup(b, r, "large")
			small := lookup(b, r, "dir/2048")
			var buf [7]byte
			switch mode {
			case "scan-warm":
				must(b, scanArchive(r))
			case "range-warm":
				mustReadAt(b, small, buf[:], 0)
			}
			src.calls.Store(0)
			src.bytes.Store(0)
			switch mode {
			case "lookup-cold", "lookup-warm", "scan-cold", "scan-warm", "readdir-cold":
				cold := mode == "lookup-cold" || mode == "scan-cold" || mode == "readdir-cold"
				for b.Loop() {
					if cold {
						r, err = NewReader(src, opts)
						if err != nil {
							b.Fatal(err)
						}
					}
					switch mode {
					case "scan-warm", "scan-cold":
						if err := scanArchive(r); err != nil {
							b.Fatal(err)
						}
					case "readdir-cold":
						if list, err := r.ReadDir("."); err != nil || len(list) != 2 {
							b.Fatalf("listed %d entries: %v", len(list), err)
						}
					default:
						if _, err := r.Lookup("dir/2048"); err != nil {
							b.Fatal(err)
						}
					}
				}
			case "range-warm":
				for b.Loop() {
					if _, err := small.ReadAt(buf[:], 0); err != nil {
						b.Fatal(err)
					}
				}
			case "cross-frame":
				var p [128]byte
				b.SetBytes(int64(len(p)))
				i := 0
				for b.Loop() {
					if _, err := e.ReadAt(p[:], int64((i%63+1)<<16)-64); err != nil {
						b.Fatal(err)
					}
					i += 3
				}
			case "stream":
				benchmarkStream(b, e)
			}
			src.report(b)
		})
	}
}

func benchmarkStream(b *testing.B, e Entry) {
	b.Helper()
	b.SetBytes(int64(e.Header().Size))
	for b.Loop() {
		f, err := e.Open()
		if err != nil {
			b.Fatal(err)
		}
		if n, err := io.Copy(io.Discard, f); err != nil || n != int64(e.Header().Size) {
			b.Fatalf("copied %d bytes: %v", n, err)
		}
		if err := f.Close(); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkExternal(b *testing.B) {
	const size = 4096
	data := externalFile(b, Extent{Kind: External, Locator: "object", Length: size})
	store := &fixedResolver{bytes.NewReader(make([]byte, size))}
	r := reader(b, data, ReaderOptions{Resolver: store})
	e := lookup(b, r, "file")
	f, err := e.Open()
	must(b, err)
	// Entry resolves the locator on every call. File reuses its first source.
	for _, tc := range []struct {
		name string
		src  io.ReaderAt
	}{{"entry", e}, {"file", f}} {
		b.Run(tc.name, func(b *testing.B) {
			buf := make([]byte, size)
			b.ReportAllocs()
			b.SetBytes(size)
			for b.Loop() {
				if _, err := tc.src.ReadAt(buf, 0); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
	must(b, f.Close())
}

// Default-sized frames with high-entropy data exercise the encoded input
// and output buffers as well as the decoder's destination.
func BenchmarkIncompressible(b *testing.B) {
	data := make([]byte, 4<<20)
	_, err := rand.NewChaCha8([32]byte{}).Read(data)
	must(b, err)
	b.Run("read", func(b *testing.B) {
		b.ReportAllocs()
		archiveData := archive(b, WriterOptions{}, func(w *Writer) { must(b, w.WriteFile("large", data, 0o644)) })
		src := &recorder{Source: bytes.NewReader(archiveData)}
		// All four frames would otherwise fit in the shared cache after one pass.
		r, err := NewReader(src, ReaderOptions{MaxCachedFrameBytes: -1})
		must(b, err)
		e := lookup(b, r, "large")
		src.calls.Store(0)
		src.bytes.Store(0)
		benchmarkStream(b, e)
		src.report(b)
	})
	b.Run("write", func(b *testing.B) {
		b.ReportAllocs()
		b.SetBytes(int64(len(data)))
		for b.Loop() {
			w, err := NewWriter(io.Discard)
			if err != nil {
				b.Fatal(err)
			}
			if err := w.WriteFile("large", data, 0o644); err != nil {
				b.Fatal(err)
			}
			if err := w.Close(); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func BenchmarkWriter(b *testing.B) {
	data := bytes.Repeat([]byte("abcd"), 1<<20)
	names := make([]string, 1024)
	for i := range names {
		names[i] = fmt.Sprintf("dir/%04d", i)
	}
	for _, mode := range []string{"small", "stream"} {
		b.Run(mode, func(b *testing.B) {
			b.ReportAllocs()
			if mode == "stream" {
				b.SetBytes(int64(len(data)))
			}
			for b.Loop() {
				w, err := NewWriter(io.Discard)
				if err != nil {
					b.Fatal(err)
				}
				if mode == "small" {
					for _, name := range names {
						if err := w.WriteFile(name, data[:100], 0o644); err != nil {
							b.Fatal(err)
						}
					}
				} else if err := w.WriteEntry(Header{Name: "large", Size: uint64(len(data))}, bytes.NewReader(data)); err != nil {
					b.Fatal(err)
				}
				if err := w.Close(); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
