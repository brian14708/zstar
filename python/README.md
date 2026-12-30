# Zstar Python SDK

Create [indexed `.tar.zst` archives](https://github.com/brian14708/zstar/blob/main/spec/draft.md)
and read individual files or byte ranges.
The sync and async APIs share the same Rust implementation.

## Installation

Install [`zstar-py`](https://pypi.org/project/zstar-py/) on CPython 3.11 or
newer. Import it as `zstar`.

```sh
python -m pip install zstar-py
```

Local files, buffers and streams need no extra packages. See [Storage](#storage)
for remote backends. The standard wheel supports CPython 3.11–3.15. The
free-threaded builds for 3.14t and 3.15t are in beta and need matching wheels.

## Create an archive and read a range

```python
from pathlib import Path

import zstar

path = Path("example.tar.zst")
member = Path("docs") / "readme.txt"

with zstar.open(path, "w") as writer:
    writer.add(member, b"hello world")

with zstar.open(path) as archive:
    assert archive.read(member) == b"hello world"
    assert archive.read(member, 5, offset=6) == b"world"
    assert [entry.path for entry in archive] == ["docs", "docs/readme.txt"]
```

The default mode, `"r"`, opens an immutable snapshot. With `"w"`, paths and
URLs publish a whole replacement on successful context exit. A borrowed
[binary output](#binary-streams) receives bytes as the writer emits them.

Use relative strings or `os.PathLike[str]` objects for member names.
`pathlib` paths use `/` on every platform. Strings are exact, so use `/`
between components and omit the trailing slash. Readers return names as strings.

## Read members

| What you need | Operation |
| --- | --- |
| File contents | `archive.read(path)` returns bytes. |
| Part of a file | `archive.read(path, 5, offset=6)` reads up to five bytes starting at byte 6. |
| A binary stream | `archive.open(path)` gives each caller an independent cursor. |
| Metadata | `archive.get(path)` returns an immutable `Entry` or `None` if absent. |
| All members | `for entry in archive` visits entries in UTF-8 path order. |
| A directory listing | `archive.entries("docs", max_depth=1)` yields direct children. Omit `max_depth` for all descendants. Use `""` or `Path()` for the root. |

### Inspect a member

Use `entry.kind` to tell members apart.

- `"file"` — Read the contents or inspect `entry.extents` for stored ranges.
- `"directory"` — List descendants with `archive.entries(entry.path)`.
- `"symlink"` — Inspect `entry.target` for the stored path, even if the target is missing.

The reader never follows links. Opening a symlink raises
`io.UnsupportedOperation`. Opening a directory raises `IsADirectoryError`.
Listing a file or symlink raises `NotADirectoryError` on iteration.

### Read bytes

`archive.read(path, size=-1, *, offset=0)` behaves like seeking to a
nonnegative offset and calling `read(size)`. A negative size or `None`
reads through EOF. A read that crosses EOF returns the remaining bytes.
At or past EOF it returns `b""`.

For repeated reads, use `with archive.open(path) as stream:`. The stream
supports `read`, `readinto`, `readline`, iteration, `seek` and `tell`.
For an exact read, `stream.read_range(offset, length)` leaves the cursor
in place and raises `ValueError` if the range exceeds the file. Each exact
read must fit `Limits.max_read_bytes`. Ordinary reads can span multiple
bounded requests.

### Verify and close

A scoped scan skips unrelated pages. Exhaust `archive.entries()` to
validate the full namespace. Reads check the frames they use.
`archive.verify()` checks the manifest, frames, tar records, sparse maps
and pointers without fetching external objects. It retains the manifest
while scanning the data.

Closing the archive leaves existing streams and scans usable. Close a scan
early with `scan.close()` or `await scan.aclose()`. Entries are detached
and support `dataclasses.asdict()`, deep copies and pickling.

## Add members

| Where the data comes from | Writer call |
| --- | --- |
| Bytes in memory | `writer.add("notes.txt", data)` |
| A local file or directory tree | `writer.add_path(source, arcname="reports")` |
| A buffer or binary stream with explicit metadata | `writer.add(Entry("log", size), body)` |
| A sparse file | `writer.add(Entry("disk", size), body, ranges=runs)` |
| A directory, symlink or empty file | `writer.add(entry)` |
| A file assembled from extents | `writer.add_extents(entry, extents)` |

Each member name must be unique. `add(path, data)` and `add_path` create
missing parents with mode `0o755`, zero ownership and Unix epoch timestamps.
When you pass an `Entry`, add its parents in any order before finalization.

### Import a file or directory

`add_path(path, arcname=None)` defaults to the source's basename. Pass a
relative `arcname` to rename it or `arcname=""` to place a directory's
contents at the archive root.

```python
from pathlib import Path
from tempfile import TemporaryDirectory

import zstar

with TemporaryDirectory() as tmp:
    source = Path(tmp)
    report = source / "today.txt"
    report.write_bytes(b"ready")

    with zstar.open("reports.tar.zst", "w") as writer:
        writer.add_path(report)
        writer.add_path(source, arcname="backup/reports")

with zstar.open("reports.tar.zst") as archive:
    assert archive.read("today.txt") == b"ready"
    assert archive.read("backup/reports/today.txt") == b"ready"
```

Keep the source unchanged during the import. The writer streams files in
sorted directory order and preserves empty directories, symlinks, permissions,
numeric ownership and modification times. It never follows symlinks. Special
files such as FIFOs and sockets raise `ValueError`. A directory import skips
the local output archive and its staging file. Adding the output itself
explicitly raises `ValueError`.

### Supply metadata and content

`Entry` describes one archive member. Each `Extent` describes one span of
a file's bytes. It can select data from a local frame or an external object,
or supply zeros for a hole.

```python
import io

import zstar
from zstar import Entry

output = io.BytesIO()
with zstar.open(output, "w") as writer:
    writer.add(Entry.directory("logs", mode=0o750))
    entry = Entry("logs/today", 5, optional_attributes={"x-tags": ("daily", 7)})
    writer.add(entry, io.BytesIO(b"hello"))
    writer.add(Entry.symlink("latest", "logs/today"))
    writer.add(Entry("hole", 8), b"abc", ranges=[(2, 5)])

with zstar.open(output) as archive:
    archive.verify()
    log = archive.get("logs/today")
    assert log is not None and log.optional_attributes["x-tags"] == ("daily", 7)
    link = archive.get("latest")
    assert link is not None and link.kind == "symlink" and link.target == "logs/today"
    assert archive.read("hole") == b"\x00\x00abc\x00\x00\x00"
```

- **Metadata.** `Entry(path, size=0)` describes a file. Use
  `Entry.directory(path)` or `Entry.symlink(path, target)` for other
  kinds. Default modes are `0o644`, `0o755` and `0o777` respectively. Set
  `mode`, `uid`, `gid` and `mtime_ns` by keyword. Times are signed nanoseconds
  since the Unix epoch.
- **Attributes.** `optional_attributes` takes `x-` keys with integer, boolean,
  string, bytes, tuple or string-keyed mapping values. Entries keep an immutable
  snapshot.
- **Streams.** Supply exactly `size` bytes. The writer checks for EOF unless
  you pass `check_eof=False` to leave a suffix unread. Buffer lengths must match.
- **Sparse files.** `size` is the logical length. Supply only the concatenated
  bytes of ordered, disjoint `(start, end)` ranges. Each range is nonempty
  and excludes `end`. Gaps read as zeros. After merging adjacent ranges,
  each run except the last must have a length divisible by 512. Use `b""`
  and `ranges=[]` for an all-hole file.

### External references

`add_extents(entry, extents)` joins the extents in order. Include at least
one external extent. You can mix in holes and ranges from local payload
frames already written to the archive. Leave `entry.size` at zero to infer
it or set it to the sum of the extent lengths.

Pass `offset` and `length` by keyword to `Extent`, `Extent.external` and
`Extent.local`. They count **decoded bytes**. For a local extent, also
name `frame_offset` and `frame_size`, which locate the encoded frame.
The locator in `Extent.external` and the length in `Extent.zero(length)`
can be positional.

Pass a resolver function that takes a locator and returns the complete
object. Here the resolver returns an open
[binary file](#binary-streams). Zstar restores its cursor and leaves
it open for you to close.

```python
import io

import zstar
from zstar import Entry, Extent

record = io.BytesIO(b"item-1234")


def resolve(locator: str) -> io.BytesIO:
    if locator != "record:7:v1":
        raise FileNotFoundError(locator)
    return record


data = io.BytesIO()
with zstar.open(data, "w") as writer:
    writer.add_extents(Entry("label"), [Extent.external("record:7:v1", offset=5, length=4)])

with record, zstar.open(data, resolver=resolve) as archive:
    assert archive.read("label") == b"1234"
```

The resolver can return any [input accepted by the reader](#storage).
Each locator must always resolve to the same decoded length and bytes,
including after reopening the archive. Assign a new locator to changed
content. Raise an exception if the referenced version is unavailable.
For remote objects, return a versioned S3 URL or an immutable HTTP URL.
The SDK checks each open source. Your resolver maintains the binding
across opens.

For a local file, return a path to let Zstar open and close it.
`resolver=` also accepts an object with `open(locator)`. With `aopen`,
either form may be async. If you pass another Zstar reader as the resolver,
each locator names a member in that archive. Zstar opens that member once
and closes it when the outer stream or positional read ends.

Without a resolver, a read that needs external bytes raises `ZstarError`
with kind `ErrorKind.UNSUPPORTED_FEATURE`. Streaming reads reuse each
resolved object until the member closes. Each `stream.read_range` or
`archive.read` call opens its own sources. See [External sources](https://github.com/brian14708/zstar/blob/main/docs/src/content/docs/external-sources.mdx)
for an example with bytes and guidance on validating locators.

## Async I/O

```python
import asyncio
import io

import zstar


async def main():
    output = io.BytesIO()
    async with zstar.aopen(output, "w") as writer:
        await writer.add("logs/one", b"event\n")

    async with zstar.aopen(output) as archive:
        assert [e.path async for e in archive] == ["logs", "logs/one"]
        async with archive.open("logs/one") as stream:
            stream.seek(1)
            assert await stream.read(2) == b"ve"


asyncio.run(main())
```

`aopen` takes the same arguments as `open`. Await reads, lookups, verification,
writer operations and closes. Use `async for` for entries and lines. Seeking
and telling the cursor position are synchronous.

Use `async with` or await `aopen(...)` once and close the handle yourself.
Keep handles on their opening loop. Coroutine callbacks run there, and
blocking callbacks run on a worker pool. Open operations also work with
`asyncio.create_task` and `TaskGroup.create_task`.

## Finish or abort a write

| Action | Effect |
| --- | --- |
| `writer.finish()` | Write the index and footer and flush the output. A staged replacement stays private. |
| `writer.close()` or successful context exit | Finish and publish once. |
| `writer.abort()` or exceptional context exit | Discard the stage or abort the upload. Bytes already sent to a borrowed stream remain there. |

The writer serializes operations. A preflight error is retryable. For example,
add a missing directory and retry `finish()`. A failure after writing starts,
including a partial tree import, makes the writer unusable.

Async cancellation waits for active work and cleanup. A replacement or
multipart completion already in progress can still take effect.

## Storage

Archive readers and external resolvers share the same input types,
`zstar.types.Input` and `zstar.types.AsyncInput`. Pass a path, URL,
buffer, [binary stream](#binary-streams) or [range source](#custom-range-sources).
Zstar borrows open streams and range sources, even if they have a
`close()` method. Caller-provided filesystems, resolvers and bodies stay open.

To delegate cleanup, pass a context manager that provides the input, such
as `contextlib.closing(file)` for `close()` or `contextlib.aclosing(source)`
for `aclose()` with `aopen`. Zstar exits the context when the last handle
releases the source. A resolver should return a fresh context manager
for each call.

| Storage | Behavior |
| --- | --- |
| Local path or `file://` | Read by file offset. Writes stage in the same directory and replace atomically. Reopen after a detected change. |
| Buffer | Raw archive data. Immutable `bytes` share storage. Other buffers are copied. Use `io.BytesIO()` for output. |
| `memory://` | Read a snapshot or replace a literal key, including glob characters. |
| HTTP or HTTPS | Read-only. HEAD must return a length and strong ETag. Range requests must reach the same final URL after redirects. They use `If-Match` and identity encoding and require HTTP 206 with the exact range, length and ETag. |
| `s3://bucket/key` | Reads pin a non-null version ID. Writes require a versioned bucket and an unqualified key. |

Install the packages for the backends you use.

```sh
python -m pip install 'zstar-py[fsspec]'  # fsspec and memory://
python -m pip install 'fsspec[http]'      # HTTP and HTTPS
python -m pip install s3fs                # S3
```

Pass HTTP `headers` or s3fs `client_kwargs` in `storage_options`. Select an
S3 version with `?versionId=...` or `storage_options={"version_id": ...}`.
Inspect `version_id` on the reader or published writer. S3 multipart uploads
default to 8 MiB parts. Set `part_size` in `storage_options` to a value
between 5 MiB and 5 GiB that keeps the upload within 10,000 parts.

### Binary streams

An archive input needs `read(size)`, `seek(offset, whence)` and `tell()`.
Keep it immutable and give the SDK exclusive cursor access. The SDK restores
its position. A body needs only `read(size)`. Outputs need `write(data) -> int`
and may provide `flush()`. Short reads and writes are supported. A raw stream
returning `None` raises `BlockingIOError`.

When a borrowed output supports seeking and truncation, the writer rewinds
and truncates it just before the first write. Use a fresh destination for
forward-only streams. Aborting cannot undo bytes already written to a stream.

```python
import io

import zstar

body = io.BytesIO(b"helloworld")
output = io.BytesIO()
with zstar.open(output, "w") as writer:
    writer.add(zstar.Entry("first", 5), body, check_eof=False)
    writer.add(zstar.Entry("second", 5), body)

with zstar.open(output) as archive, archive.open("second") as stream:
    data = bytearray(5)
    assert stream.readinto(data) == 5
    assert data == b"world"
```

Objects implementing both the stream and buffer protocols, such as
`mmap.mmap`, act as streams. Pass `memoryview(obj)` for a buffer snapshot.
With `aopen` you can use an `asyncio.StreamReader` body or an
`asyncio.StreamWriter` output. Each write awaits `drain()`.

For type annotations, `zstar.types.Readable` and `zstar.types.Writable` use
`io.Reader[bytes]` and `io.Writer[bytes]` on Python 3.14 and later. Earlier
versions use equivalent protocols. `zstar.types.Seekable` describes a
borrowed archive input.

### Custom range sources

For storage with native range reads, pass an object with an integer
`size` and a `read_range(offset, length)` method. It must return exactly
`length` bytes or raise an exception. The size and bytes must stay fixed
for the lifetime of the source.
You can use the same object as an archive input or return it from a resolver.

```python
import io

import zstar


class Ranges:
    def __init__(self, data: bytes):
        self.data = data
        self.size = len(data)

    def read_range(self, offset: int, length: int) -> bytes:
        return self.data[offset : offset + length]


output = io.BytesIO()
with zstar.open(output, "w") as writer:
    writer.add("note", b"hello")

with zstar.open(Ranges(output.getvalue())) as archive:
    assert archive.read("note") == b"hello"
```

Use `zstar.types.Source` for type annotations. For an async
`read_range` method, use `zstar.types.AsyncSource` and `aopen`.
The optional `max_range_bytes` attribute caps footer prefetch and rejects
oversized frame, page or external reads before I/O. `Limits.max_read_bytes`
bounds logical range reads separately.

### Publication callbacks

Use `zstar.destination` to control how a writer publishes an archive.

```python
import zstar

pending = bytearray()
objects = {}


def publish():
    objects["archive"] = bytes(pending)
    return "v1"


dest = zstar.destination(pending.extend, publish=publish, abort=pending.clear)
with zstar.open(dest, "w") as writer:
    writer.add("note", b"hello")
    writer.finish()
    assert "archive" not in objects

assert writer.version_id == "v1"
with zstar.open(objects["archive"]) as archive:
    assert archive.read("note") == b"hello"
```

A destination callback returns a byte count or `None` for the entire chunk.
Hooks include `flush`, `publish`, `abort` and `close`. The last runs after
publication or abort. Callbacks cannot mutate their active writer.
`aopen` accepts sync and async callbacks.

## Copy members

| Goal | One member | Entire archive |
| --- | --- | --- |
| Store logical bytes locally and preserve representable holes | `materialize_entry(reader, path)` | `materialize_archive(reader)` |
| Keep holes and external selections and assign locators to local frames | `reference_entry(reader, path, locate)` | `reference_archive(reader, locate)` |

Both preserve extension fields on members, pages, page descriptors and the
manifest directory. Whole-archive copies scan metadata once, including for
empty archives. `materialize_archive` releases managed external sources
after each member. Use `copy_archive_extensions(reader)` to copy just the
archive-level fields.

`locate(extent)` returns an immutable locator for the **entire decoded frame**,
including bytes outside the selected member. An async writer can await the
locator. This example uses the decoded frame's digest as its ID.
This example needs `backports.zstd` on Python 3.11–3.13.

```python
import hashlib
import io

import zstar

try:
    from compression import zstd
except ImportError:
    from backports import zstd

original = io.BytesIO()
with zstar.open(original, "w") as writer:
    writer.add("file", b"example")

encoded = original.getvalue()
frames = {}


def locate(extent):
    start, length = extent.frame_offset, extent.frame_size
    decoded = zstd.decompress(encoded[start : start + length])
    name = "sha256:" + hashlib.sha256(decoded).hexdigest()
    frames[name] = decoded
    return name


references = io.BytesIO()
with zstar.open(encoded) as source, zstar.open(references, "w") as writer:
    writer.reference_archive(source, locate)

result = io.BytesIO()
with (
    zstar.open(references, resolver=frames.__getitem__) as source,
    zstar.open(result, "w") as writer,
):
    writer.materialize_archive(source)

with zstar.open(result) as archive:
    assert archive.read("file") == b"example"
```

## fsspec

The wheel registers the `zstar` protocol. Pass the archive as `fo` and use
`mode="w"` to replace it. Each filesystem owns one snapshot or write session.

```python
import fsspec

url = "memory://examples/archive.tar.zst"
with fsspec.filesystem("zstar", fo=url, mode="w") as fs:
    fs.pipe_file("docs/readme.txt", b"hello")
    with fs.open("notes/today", "wb") as member:
        member.write(b"notes")
    assert fs.find("") == ["docs/readme.txt", "notes/today"]

with fsspec.open(f"zstar://docs/readme.txt::{url}", "rb") as member:
    assert member.read() == b"hello"
```

For chained writes, enter the filesystem context so it can publish the
archive. A one-shot `fsspec.open(..., "wb")` only closes the member and is
rejected.

```python
import fsspec

url = "zstar://docs/readme.txt::memory://examples/replacement.tar.zst"
fs, path = fsspec.core.url_to_fs(url, zstar={"mode": "w"})
with fs, fs.open(path, "wb") as member:
    member.write(b"new contents")

with fsspec.open(url, "rb") as member:
    assert member.read() == b"new contents"
```

- `info`, `exists`, `isfile` and `isdir` use indexed lookups. `ls` and `find`
  scan a subtree. A full scan of `""` caches the index for later listings.
- Use `fsspec.filesystem("zstar", fo=url, resolver=resolve)` to read
  [external content](#external-references). Check `fs.info(path).get("external", False)` to
  identify files with external extents. Their `ukey` and `checksum` stay
  stable within the filesystem session without resolving any objects.
- `fs.info(path)["type"] == "link"` identifies a symlink. Use `fs.readlink(path)`
  to get its target. Recursive `get` and `cat` skip symlinks.
- `cat_file` uses Python slice bounds. `get_file(path, outfile=stream)` writes
  at the stream's current position and leaves it open.
- `get` preserves empty directories. When you download a list of members to
  one directory, `get` uses their basenames. If two downloads would write
  to the same destination, it raises `ValueError` before writing. Pass a list
  of distinct local paths to choose the names yourself.
- Use `mkdir`, `makedirs`, `pipe`, `pipe_file`, `put_file`, recursive `put` or
  `open(..., "wb")`. Missing parents are created. Duplicates raise
  `FileExistsError`. Close each writable member before opening another or
  exiting the filesystem. Its seekable buffer spills to disk above 8 MiB.
- Recursive `put` skips the local archive and its staging file. Explicitly
  uploading either file raises `ValueError`.
- `with fs.transaction:` hides a batch until successful exit. Exceptions
  discard it. A partial commit failure aborts the entire replacement.
  The outer filesystem context publishes the archive.
- For async use, set `asynchronous=True`, enter with `async with` and await
  methods such as `_info`, `_ls` and `_pipe_file`. Open members with
  `async with fs.open_async(path)`. Cancelling a bulk `_pipe` waits for
  the active write and aborts the archive session.

## Options and errors

Pass `options=zstar.ReaderOptions(...)` or `options=zstar.WriterOptions(...)`
to `open` or `aopen`. Both accept `limits=zstar.Limits(...)`. Use keyword
arguments for these settings.

- Readers default to 128 KiB of footer prefetch, a 64 MiB metadata cache
  and 4,096 distinct external locators per cursor or positional read.
  A locator counts from the first open attempt. A snapshot shares up to
  four verified frames of up to 1 MiB each. Set
  `max_cached_frame_bytes=0` to disable sharing.
- Writers default to 1 MiB frames, a 64 KiB page target, Zstandard level 3
  and unlimited staging. Frame and read limits each default to 64 MiB.

Set `compression_level` to an integer from −5 through 9 when creating the
writer. The same options work with `zstar.aopen`.

```python
import zstar

options = zstar.WriterOptions(compression_level=6)
with zstar.open("example.tar.zst", "w", options=options) as writer:
    writer.add("message.txt", b"hello")
```

Filesystem and argument errors use standard Python exceptions. For archive
errors, inspect `zstar.ZstarError.kind`, such as `zstar.ErrorKind.INTEGRITY_FAILURE`
or `zstar.ErrorKind.RESOURCE_LIMIT`. Callback errors retain their cause.

## Development

From the repository root, enter `nix develop .#python` or the full
`nix develop` shell. Run `just lint-python` for lint and type checks and
`just test-wheel` to test the installed wheel. S3 tests use a local Moto server.

The default interpreter comes from the shell. To test free-threaded Python,
install any missing interpreters explicitly and select one by version.

```sh
uv python install --no-bin 3.14t 3.15t
just python=3.15t test-wheel
```

From a clean checkout, run `just package` to build the source distribution and
standard wheel in `dist/python/`. Use `just package 3.14t 3.15t` to include both
free-threaded wheels.
