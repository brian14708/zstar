# Zstar Rust SDK

Read and write [indexed `.tar.zst` archives](https://github.com/brian14708/zstar/blob/main/spec/draft.md)
with Rust 1.95 or newer.

## Installation

Add [`zstar`](https://crates.io/crates/zstar) to your Cargo project.

```sh
cargo add zstar
```

Blocking I/O works by default. Add `--features async` to enable `zstar::aio`.

## Create and read an archive

```rust
use zstar::{Archive, Writer};

fn main() -> zstar::Result<()> {
    let mut writer = Writer::new(Vec::new())?;
    writer.add_bytes("hello.txt", b"hello world")?;
    writer.finish()?;

    let archive = Archive::from_bytes(writer.into_inner())?;
    let file = archive.by_name("hello.txt")?;
    let mut buf = [0; 5];
    file.read_exact_at(&mut buf, 6)?;
    assert_eq!(&buf, b"world");
    assert_eq!(file.position(), 0);
    Ok(())
}
```

## Read an archive

On Unix and Windows, use `Archive::from_path("example.tar.zst")?` to open
a local file. See the [local file example](https://github.com/brian14708/zstar/blob/main/crates/zstar/examples/local_file.rs)
for listing and streaming. On any platform, use `Archive::from_bytes` for
memory or [adapt a seekable reader](#blocking-and-async-io) with `SeekSource`.

| Operation | Result |
| --- | --- |
| `archive.get(path)?` | A member handle or `None`. Inspect `member.metadata()` or call `member.open()?` to reuse the lookup. |
| `archive.by_name(path)?` | A regular file reader with its own cursor. Directories and symlinks have metadata only. |
| `archive.entries_under("docs", Some(1))` | Direct children of `docs`. Use `None` for all descendants or `""` for the root. |
| `archive.entries()` | All members in UTF-8 path order. Check each result and exhaust the iterator to validate the complete namespace. |
| `archive.verify()?` | A full check of the manifest, data frames, tar records, sparse maps, local offsets and external pointers. External objects stay unopened. |

A lookup checks the selected page and the path's ancestors. A scoped scan
can skip unrelated pages. Reading file bytes verifies the frames it uses.
Full verification retains the manifest while scanning the data in order.

`file.read_exact_at(&mut buf, offset)` fills the buffer without moving the
cursor. The read must fit within the file and `Limits::max_read_bytes`
(64 MiB by default). For larger reads, stream with `std::io::Read`.
`Seek` accepts positions from zero through EOF.

## Write an archive

The blocking writer accepts any `std::io::Write`. The async writer provides
the same methods for `futures::io::AsyncWrite + Unpin`. Each path can appear
once. Unless you use `add_bytes_with_parents`, add parent directories
explicitly in any order before `finish()`.

| Method | Input |
| --- | --- |
| `add_bytes` | A path and a byte slice. The file mode defaults to `0o644`. |
| `add_bytes_with_parents` | A path and a byte slice. Creates missing parent directories with mode `0o755`. |
| `add` | A `WriteEntry::file` and a reader supplying the declared size. |
| `add_metadata` | A `WriteEntry::directory` or `WriteEntry::symlink`. |
| `add_sparse` | A `WriteEntry::file` with its logical size, ordered disjoint ranges and a reader supplying their bytes in order. Gaps read as zeros. |
| `add_extents` | A `WriteEntry::file` and a `Vec<Extent>` with at least one external extent. |

`Entry`, `WriteEntry` and `Extent` are non-exhaustive. Read `Entry` from a
member's `metadata()` and use `..` when destructuring these types. Create
new members with the `WriteEntry` constructors and select ranges with
`Extent::local`, `Extent::external` or `Extent::zero`.

Use the builder methods to change permissions, ownership and the modification
time in nanoseconds since the Unix epoch.

```rust
use zstar::WriteEntry;

let entry = WriteEntry::file("report", 3)
    .with_mode(0o640)
    .with_uid(1000)
    .with_gid(100)
    .with_mtime_ns(1_700_000_000_000_000_000);
assert_eq!(entry.mode, 0o640);
```

`add_sparse` merges adjacent ranges. Each resulting data run except
the last must have a length divisible by 512 bytes. Use an empty slice of
ranges for an all-hole file.

`add` and `add_sparse` leave extra input unread. A preflight error
leaves the writer usable. For example, you can add a missing parent and
retry `finish()`. Discard partial output after an interrupted write or
I/O failure.

Call `finish()?` to write the index and footer and flush the output before
publishing. Dropping the writer or calling `into_inner()` skips this step.

## Optional attributes

Attach `x-` fields to a `WriteEntry`. Values can be
integers, booleans, UTF-8 text, bytes, arrays or maps with unique text keys.
Include a fallback arm when matching the non-exhaustive `ExtensionValue` enum.

```rust
use zstar::{Archive, ExtensionFields, ExtensionValue, WriteEntry, Writer};

fn main() -> zstar::Result<()> {
    let revision = ExtensionValue::Unsigned(7);
    let fields = ExtensionFields::try_new([("x-revision".into(), revision)])?;
    let entry = WriteEntry::file("report", 3).with_attributes(fields);

    let mut writer = Writer::new(Vec::new())?;
    writer.add(entry, &b"abc"[..])?;
    writer.finish()?;

    let archive = Archive::from_bytes(writer.into_inner())?;
    let report = archive.get("report")?.expect("report was written");
    let attrs = &report.metadata().optional_attributes;
    let revision = match attrs.get("x-revision") {
        Some(ExtensionValue::Unsigned(n)) => Some(*n),
        _ => None,
    };
    assert_eq!(revision, Some(7));
    archive.verify()
}
```

## Blocking and async I/O

| I/O | Import | Custom source |
| --- | --- | --- |
| Blocking | `use zstar::{Archive, Writer};` | `zstar::Source` |
| Async | `use zstar::aio::{Archive, Writer};` | `zstar::aio::Source` |

The [async API](https://docs.rs/zstar/latest/zstar/aio/) uses the `futures`
I/O traits. Await I/O operations and consume `entries()` as a stream.
Both APIs share metadata, options and errors from the crate root.

Use `Archive::new(source)?` or `aio::Archive::new(source).await?` for
default options. Archive inputs and resolver results use the same
`Source` trait in each API.

| Input | Source |
| --- | --- |
| In-memory bytes | `zstar::Bytes` re-exports `bytes::Bytes`. It implements both traits and returns shared slices. |
| Local file on Unix or Windows | `FileSource::open(path)?` or `FileSource::new(file)?` for blocking positional reads with change detection. |
| `std::io::Read + Seek + Send` | `zstar::SeekSource::new(reader)?` |
| `AsyncRead + AsyncSeek + Unpin + Send` | `zstar::aio::SeekSource::new(reader).await?` |

`SeekSource` measures the whole stream and serializes access to its cursor.
Keep the stream immutable. Each completed read restores the original
position. Cancelling an async read can leave the cursor moved, so the next
request always seeks to its own offset. Both file and seek adapters limit
each range to 64 MiB by default. Use `with_max_range_bytes` to change it.
Call `into_inner()` on either adapter to recover the original handle.
On Windows, positional reads on `FileSource` may move the file cursor.

### Custom range sources

Both `Source` traits require two methods.

- `size(&self) -> u64` returns the fixed size in bytes. Determine it when
  opening the source. This method is synchronous in both APIs.
- `read_range(&self, range: Range<u64>)` returns exactly the requested
  bytes as `zstar::Result<zstar::Bytes>`. The end offset is exclusive.
  In the async API, implement this method with `async fn`.

Keep the source bound to one version for its lifetime. If the object
changes, fail the read even if its size stays the same. Override
`max_range_bytes()` to limit individual requests. If your adapter detects
a change, `check_valid()` can report it to readers using cached data
without performing I/O. Both methods are optional.

Rust drops an owned source when its last owner releases it. Archive inputs
and resolver results can both be references or `Arc`s. Neither trait
requires a `close()` method.

## External content

Use `add_extents` to write a pointer without fetching its contents.
`Extent::external(locator, offset, length)` selects bytes from a decoded
object. You can mix external ranges with holes and ranges from payload
frames already written to the archive. Set the file size to zero to infer
it, or supply the sum of the extent lengths.

This example creates a four-byte file named `label`. Verification checks
the pointer. Reading the file calls `resolve` to fetch the selected bytes.

```rust
use zstar::{Archive, Bytes, Error, ErrorKind, Extent, WriteEntry, Writer};

fn resolve(locator: &str) -> zstar::Result<Bytes> {
    match locator {
        "record:7:v1" => Ok(Bytes::from_static(b"item-1234")),
        _ => Err(Error::new(ErrorKind::NotFound, "unknown record")),
    }
}

fn main() -> zstar::Result<()> {
    let mut writer = Writer::new(Vec::new())?;
    let extent = Extent::external("record:7:v1", 5, 4);
    writer.add_extents(WriteEntry::file("label", 0), vec![extent])?;
    writer.finish()?;

    let data = Bytes::from(writer.into_inner());
    let archive = Archive::with_resolver(data, resolve)?;
    archive.verify()?;
    let mut label = [0; 4];
    archive.by_name("label")?.read_exact_at(&mut label, 0)?;
    assert_eq!(&label, b"1234");
    Ok(())
}
```

On Unix and Windows, open a local archive with
`Archive::with_resolver(zstar::FileSource::open(path)?, resolve)?`.
Pass a function, closure or type implementing `ExternalResolver`.
For `aio::Archive`, pass an `async fn` or implement `aio::ExternalResolver`.
Use `Archive::open(source, options, resolver)` to set reader options too.

Authorize each locator. Every successful resolution must return the same
decoded length and bytes, even after the archive is reopened. Assign a
new locator to changed content and return an error if the referenced
version is unavailable.

The entire extent must fit the object even for a one-byte read. Without a
resolver, reads that need external bytes return `ErrorKind::UnsupportedFeature`.
See [External sources](https://github.com/brian14708/zstar/blob/main/docs/src/content/docs/external-sources.mdx)
for guidance on object versions and access control.

Each `read_exact_at` call opens its own external sources. Streaming
reads share sources across a reader and its clones. Set
`ReaderOptions::max_external_sources` to limit distinct locators in
either scope (4,096 by default). A locator counts from its first open
attempt. Retrying that locator uses the same slot.

## Copy members

- `materialize_entry` stores logical bytes locally and preserves holes when
  the sparse layout allows it.
- `reference_entry` keeps holes and external references. For each local
  extent, supply an immutable locator for the **entire decoded frame**. On async
  writers, `reference_entry_async` awaits locators in file order. A failed
  or cancelled locator leaves the writer usable.

Both methods preserve extension fields on the member, page, page descriptor
and manifest directory. Use `copy_archive_extensions` to copy only the
archive-level fields, including when the source has no entries.

## Options and errors

Use `Archive::with_options` and `Writer::with_options` to configure limits
and buffering. Archive clones share a 64 MiB metadata cache and up to four
verified frames by default. Set `ReaderOptions::max_cached_frame_bytes`
to change the decoded capacity limit per shared frame (1 MiB by default).
Zero disables sharing. A cursor can still retain its current frame.

Set the Zstandard compression level when creating a blocking or async
writer. The default is 3 and the supported range is −5 through 9.

```rust
use zstar::{Writer, WriterOptions};

fn main() -> zstar::Result<()> {
    let options = WriterOptions { compression_level: 6, ..Default::default() };
    let mut writer = Writer::with_options(Vec::new(), options)?;
    writer.add_bytes("message.txt", b"hello")?;
    writer.finish()
}
```

Match `error.kind()` against [`zstar::ErrorKind`](https://docs.rs/zstar/latest/zstar/enum.ErrorKind.html)
to distinguish invalid requests, missing members, checksum failures and
resource limits.
