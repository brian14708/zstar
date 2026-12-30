# Zstar Go SDK

Read and write [indexed `.tar.zst` archives](https://github.com/brian14708/zstar/blob/main/spec/draft.md)
in pure Go with Go 1.27.3 or newer.

## Installation

Run this command in your Go module. For a new project, run
`go mod init example.com/zstar-demo` in an empty directory first.

```sh
go get github.com/brian14708/zstar/go
```

The [SDK package](https://pkg.go.dev/github.com/brian14708/zstar/go)
declares the name `zstar`, so the import needs no alias.

## Create an archive and read a range

Save this example as `main.go` and run `go run .`. It writes an archive
to a buffer, reads five bytes at offset 6 and prints `world`.

```go
package main

import (
	"bytes"
	"fmt"
	"log"

	"github.com/brian14708/zstar/go"
)

func main() {
	var dst bytes.Buffer
	w, err := zstar.NewWriter(&dst)
	if err != nil {
		log.Fatal(err)
	}
	if err := w.WriteFile("docs/readme.txt", []byte("hello world"), 0o644); err != nil {
		log.Fatal(err)
	}
	if err := w.Close(); err != nil {
		log.Fatal(err)
	}

	src := bytes.NewReader(dst.Bytes())
	r, err := zstar.NewReader(src)
	if err != nil {
		log.Fatal(err)
	}
	entry, err := r.Lookup("docs/readme.txt")
	if err != nil {
		log.Fatal(err)
	}
	var word [5]byte
	if _, err := entry.ReadAt(word[:], 6); err != nil {
		log.Fatal(err)
	}
	fmt.Println(string(word[:])) // world
}
```

## Read an archive

For a local path, `OpenReader` opens the file and returns a
`*zstar.ReadCloser`. Close it after the last member and iterator.

```go
func readMessage(path string) ([]byte, error) {
	r, err := zstar.OpenReader(path)
	if err != nil {
		return nil, err
	}
	defer r.Close()
	return r.ReadFile("docs/readme.txt")
}
```

`NewReader(src)` borrows a `zstar.Source`. This interface combines
`io.ReaderAt` with `Size() int64`, the total length in bytes. If the source
needs closing, close it after the last read. The same interface works for
[external content](#external-content).

| Input | How to pass it to `NewReader` |
| --- | --- |
| `*bytes.Reader`, `*strings.Reader`, `*io.SectionReader` or an open `*zstar.File` | Pass it directly. |
| Open regular file (`*os.File`) | Call `src, err := zstar.NewFileSource(f)` and check the error. It gets the size from the same handle without moving the cursor. |
| Other `io.ReaderAt` with a known size | Pass `io.NewSectionReader(r, 0, size)`. |

Keep the archive unchanged while reading. Readers and entries support
concurrent use. You can copy entries. Keep readers, writers and open
files as pointers.

| Operation | Result |
| --- | --- |
| `r.ReadFile(name)` | The entire file, up to `MaxReadBytes`. Use `r.Open(name)` and `io.Copy` to stream larger files. |
| `r.Lookup(name)` | An entry handle after validating its page and ancestors. |
| `entry.ReadAt(buf, off)` | Reads at an `int64` byte offset and returns `(n, err)` without opening a file. |
| `entry.Open()` | An independent, seekable `*zstar.File` that reuses the entry's metadata. |
| `r.EntriesUnder("docs", 1)` | Direct children of `docs`. Use `"."` for the root and depth `0` for all descendants. |
| `r.Entries()` | All entries in UTF-8 path order. Check the error on each iteration. Breaking stops the scan. |

Opening checks the footer and manifest directory. Scans validate the pages
they visit. Exhaust `Entries()` to check the entire namespace. Reading bytes
verifies the selected frames and extent bounds. Call `r.Verify()` to check
every frame, tar record, sparse map, payload position and external pointer.
It retains the manifest during the scan and never calls the resolver.

Both `zstar.Entry` and `*zstar.File` implement `io.ReaderAt`. You can pass
either to `io.NewSectionReader` and make concurrent `ReadAt` calls. A read
across EOF returns a short count and `io.EOF`. Requests larger than
`MaxReadBytes` return `ErrLimit`.

Use `entry.Open()` for streaming or to reuse external sources across reads.
`ReadAt` leaves the file cursor unchanged. `Seek` allows positions past EOF.
Serialize cursor operations and call `Close` after all reads finish. Repeated
closes return the same result.

### Standard filesystem operations

Pass the reader directly to functions that accept an `fs.FS`, such as
`fs.WalkDir(r, ".", visit)`, `fs.Glob(r, "docs/*.txt")` and
`fs.Sub(r, "docs")`. The reader also implements `fs.StatFS`, `fs.ReadFileFS`,
`fs.ReadDirFS` and `fs.ReadLinkFS`.

- The implicit root `"."` has no entry in `Lookup` or `Entries`. Other names
  are exact relative UTF-8 paths without a trailing slash.
- `ReadDir` lists sorted direct children. Open directories support incremental
  reads through `fs.ReadDirFile`.
- Symlinks are never followed. `Stat` and `Lstat` report the link. `ReadLink`
  returns its target verbatim. Opening a link allows `Stat` and `Close` only.

### Metadata

`entry.Header()` and `fs.FileInfo.Sys()` return a `zstar.Header`. Its `Mode`
uses `fs.FileMode` type and permission bits. Zero means a regular file with
zero permissions. Use `fs.ModeDir` for directories and `fs.ModeSymlink` with
`Linkname` for links.

`UID` and `GID` are unsigned 64-bit values. `ModTime` is a UTC `time.Time` on
read. A zero time writes the Unix epoch. Other times must fit signed 64-bit
Unix nanoseconds. `Header.Size` preserves the archive's unsigned size. For
files larger than `math.MaxInt64`, `ReadAt`, `Open` and `Stat` return `ErrLimit`.

`Header.Attributes` holds optional `x-` fields. Each call to `entry.Header()`
or `fs.FileInfo.Sys()` returns a fresh copy, including nested maps and byte
slices. Nonnegative integers decode as `uint64` and negative ones as `int64`.
Because `Header` contains a map, compare the fields you need individually.

## Write and publish an archive

`NewWriter` borrows an `io.Writer`. Keep the `*zstar.Writer` it returns.
`go vet` flags copies of the writer value.

Serialize calls and write each path once. The tar stream follows write
order. The writer buffers pending data and retains metadata to build the
sorted index. You can reuse input slices after each call.

| Method | Input |
| --- | --- |
| `w.WriteFile(name, data, perm)` | Writes a byte slice with the given `fs.FileMode` permissions and creates missing parents with mode `0o755`. |
| `w.AddFS(fsys)` | Copies a directory tree from an `fs.FS`, including empty directories and symlinks. |
| `w.WriteEntry(h, body)` | Uses a `zstar.Header` and reads exactly `h.Size` bytes from an `io.Reader`. Directories and symlinks require zero size and a nil body. |
| `w.WriteSparseEntry(h, ranges, body)` | Takes ordered, disjoint, nonempty half-open `zstar.Range` values. Supply their bytes in order. Gaps become holes. An empty list gives an all-hole file. |
| `w.WriteExtents(h, extents)` | Derives the logical size from the extents. Supply a zero or matching header size and at least one external extent. |

`WriteFile` takes the same arguments as `os.WriteFile`. It stores permissions
exactly, sets ownership and modification time to zero, and returns
`fs.ErrExist` for a duplicate path. When writing a header, supply parent
directories in any order before `Close`. `WriteEntry` leaves any bytes
after `h.Size` unread. Sparse and external entries must be regular files.

Sparse writes merge adjacent ranges. GNU PAX sparse 1.0 requires the
length of each resulting data run except the last to be a multiple of 512
bytes.

Set `h.Attributes` on any header, for example
`h.Attributes = zstar.Attributes{"x-revision": 7}`. Values can be booleans,
integers, strings, `[]byte`, `[]any` or nested `map[string]any`. The writer
copies them before reading input.

### Copy a directory tree

Use `AddFS` with `os.DirFS`, `embed.FS` or a subtree returned by `fs.Sub`.
For example, this function writes the contents of a local directory.

```go
func archiveDir(dst io.Writer, dir string) error {
	w, err := zstar.NewWriter(dst)
	if err != nil {
		return err
	}
	if err := w.AddFS(os.DirFS(dir)); err != nil {
		return err
	}
	return w.Close()
}
```

Keep the source stable and place the destination outside the tree.
`AddFS` skips the root `"."`, preserves permissions and modification times,
and streams regular files using their reported sizes. It copies symlink
targets through `fs.ReadLink`. Other special files return `errors.ErrUnsupported`.

### Publish the archive

A duplicate name or other preflight error leaves the writer usable. If
`Close` reports a missing parent, add it and retry. Once writing a member
starts, an input, output or cleanup failure is permanent. Discard partial
output on failure. If `AddFS` fails after adding part of a tree, `Close`
also reports the failure.

**Check `w.Close()` before publishing.** It writes the tar terminator, index
and footer. The caller must flush and close the destination. To replace a
file, write to a temporary file in the same directory and rename it only
after both closes succeed. See the [replacement example](example_test.go).

## External content

`w.WriteExtents` joins extents in order. Include at least one `zstar.External`
extent. Its `Locator` identifies the decoded object, and `Offset` and `Length`
select the bytes. You can also include `zstar.Zero` holes and `zstar.Local`
ranges from payload frames already written to this archive. Inspect the
selections with `entry.Extents()`.

Set `ReaderOptions.Resolver` to a `zstar.Resolver`. The interface has one
method, `Resolve(locator string) (zstar.Source, error)`. Pass a store
that implements it directly or wrap a function with `zstar.ResolverFunc`.

```go
resolve := func(locator string) (zstar.Source, error) {
	if locator != "record:7:v1" {
		return nil, fs.ErrNotExist
	}
	return strings.NewReader("item-1234"), nil
}
opts := zstar.ReaderOptions{Resolver: zstar.ResolverFunc(resolve)}
```

Without a resolver you can still inspect metadata and copy references.
If a read needs external bytes, `errors.Is(err, errors.ErrUnsupported)`
returns true. The entire extent must fit the object even for a one-byte read.
[External sources](https://github.com/brian14708/zstar/blob/main/docs/src/content/docs/external-sources.mdx)
shows how to write the reference and read it using a resolver.

Authorize each locator and return the complete decoded object. The same
locator must always yield the same length and bytes, even across archive
reopens. Assign a new locator to changed content and return an error if
the referenced version is unavailable.

Both `Resolve` and `ReadAt` must support concurrent calls. An open member
reuses one source per locator across reads and seeks until `File.Close`.
If resolution fails, a later read can retry the same locator. The first
attempt still counts toward `MaxExternalSources`.
Each `Entry.ReadAt` or `Materialize` call has its own sources.

If a resolver result implements `io.Closer`, Zstar closes it once when
done, including on failure. It joins read and cleanup errors. To open
a fresh file for each resolution, return `zstar.OpenFileSource(path)`
for an authorized path. To lend a shared file, return
`io.NewSectionReader(f, 0, size), nil` so you retain ownership.

### Copy an archive or selected members

Pass a `*zstar.Reader` or `*zstar.ReadCloser` to `w.AddFS(src)` to copy an
entire archive into local frames. This scans the index once, preserves
representable holes and retains extension fields even for an empty archive.
The source needs a resolver if a member references external data.
`AddFS` releases external sources after each member.

`Materialize` stores logical bytes locally and preserves representable holes.
`Reference` keeps holes and external selections without reading payloads.
For each local extent it calls `locate func(zstar.Extent) (string, error)`
for an immutable locator to the **entire decoded frame**.

Both methods preserve extension fields on the member, page, page descriptor
and manifest directory. Use `w.CopyArchiveExtensions(r)` to copy just the
manifest directory fields. Conflicting directory fields fail before writing.

## Custom storage

Implement `zstar.Source` to read either an archive or a decoded object.
When opening a file from an `fs.FS`, check that it also implements
`io.ReaderAt`. Use `f.Stat()` on that handle to get the size for
`io.NewSectionReader`.

For remote reads, bind deadlines and cancellation to your adapter. Pin an
object version for the lifetime of the reader. For example, use an S3
version ID or a strong HTTP ETag with `If-Match`, identity encoding and
range response checks. For external objects, bind the version ID or the
resource and its expected ETag to the locator across opens. If the object
changes, return `errors.Join(zstar.ErrSnapshotChanged, err)` from `ReadAt`.
This invalidates the snapshot, including cached reads.

## Options and errors

Omit options for the defaults. To customize a reader, pass one
`zstar.ReaderOptions` value as the last argument to `OpenReader` or
`NewReader`. For example, `zstar.OpenReader(path, zstar.ReaderOptions{Resolver: store})`
enables external reads. `NewWriter` takes one optional `zstar.WriterOptions`
value. Both option types include `Limits`. Zero fields select defaults.

Set the Zstandard level when creating the writer, for example
`zstar.NewWriter(dst, zstar.WriterOptions{CompressionLevel: 6})`.
The Go codec groups levels into presets, so nearby levels can produce
identical archives.

| Setting | Default |
| --- | --- |
| `FooterPrefetchBytes`, `MetadataCacheBytes` | 128 KiB initial suffix and 64 MiB of parsed pages. Set either to `-1` to disable. |
| `MaxCachedFrameBytes` | Up to four verified frames with 1 MiB decoded capacity each. Set to `-1` to disable sharing. A file can still retain its current frame. |
| `MaxExternalSources` | 4,096 distinct locators per open file or `Entry.ReadAt` call, counted from the first open attempt. |
| `FrameSize`, `PageSize` | 1 MiB decoded data frame and 64 KiB target page size. A single record can exceed the page target. |
| `CompressionLevel`, `MaxStagingBytes` | Level 3, with levels −5 through 9 mapped to codec presets. Unlimited staging for pending data and metadata. |
| `MaxFrameBytes`, `MaxReadBytes` | 64 MiB each. The frame limit covers encoded bytes including wrappers, decoded bytes and decoder windows. The read limit applies per request. |
| `MaxPages`, `MaxEntries`, `MaxExtents` | 1,000,000 each. Limits apply per directory, per page and full scan, and per member respectively. |
| `MaxItems`, `MaxDepth` | 4,000,000 CBOR items per payload and depth 64, capped at 128. |

Use `errors.Is` for categories and `errors.As` for underlying causes. Named
operations wrap errors in `*fs.PathError`. Standard errors include
`fs.ErrNotExist`, `fs.ErrExist`, `fs.ErrInvalid`, `fs.ErrClosed`,
`io.ErrUnexpectedEOF` and `io.ErrShortWrite`.

| Condition | Zstar sentinel |
| --- | --- |
| Unrecognized format or unsupported version | `ErrNotZstar`, `ErrUnsupportedVersion` |
| Invalid structure | `ErrMalformedFooter`, `ErrMalformedMetadata`, `ErrMalformedFrame` |
| Checksum failure or exceeded budget | `ErrChecksum`, `ErrLimit` |
| I/O failure or changed snapshot | `ErrTransport`, `ErrSnapshotChanged` |

## Development

Run these commands from the repository root.

```sh
go doc -all ./go
go test -race ./...
go vet ./...
go test -run '^$' -bench . -benchmem ./go
```
