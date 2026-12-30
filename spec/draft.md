# Zstar format specification

**Working draft, wire version 1**

## 1. Introduction

Zstar is an indexed `.tar.zst` format. Zstandard data frames carry a tar
stream. Skippable frames carry a paged CBOR manifest and a footer.

## 2. Conventions and conformance

MUST, MUST NOT, SHOULD, and MAY have the meanings defined by BCP 14. Offsets
are zero-based, ranges are half-open, and sizes are in bytes. Integers are
uint64 unless specified otherwise. All lengths, offset calculations, rounding,
and sums MUST fit their stated ranges without overflow.

Writers MUST emit archives that satisfy the wire rules. Readers MUST perform
the checks required for each operation they support and describe validation
only for the scope they checked. External content support is optional.

## 3. Wire format

```text
[Zstandard data frames encoding one tar stream]
[entry-page wrappers in path order, if any]
[manifest directory wrapper]
[44-byte footer]
```

The regions are contiguous from byte zero to EOF. Only the skippable frames
shown above are allowed. Ordinary Zstandard decoders produce a tar stream
that follows the [tar profile](#tar-profile). Use
`application/zstd` or `application/octet-stream`.

### 3.1. Zstandard frames

Each data frame and metadata wrapper payload MUST be one independent Zstandard
frame with a valid content checksum. Use no dictionary. The dictionary ID MUST
be absent or zero. If present, the content size MUST match the decoded length.
[RFC 8878 §3.1.1][zstd-frames]

Data frames MUST decode to at least one byte. Tar headers, payloads, and
padding MAY cross frame boundaries. The decoded tar stream ends with exactly
two 512-byte zero records.

### 3.2. Footer and metadata wrappers

All footer integers are unsigned and little-endian.

| Offset | Bytes | Value |
| --- | --- | --- |
| 0 | 4 | Skippable magic `0x184D2A5F` |
| 4 | 4 | Payload length `36` |
| 8 | 8 | Encoded length of the metadata region, including wrappers |
| 16 | 8 | Sum of decoded lengths of the entry pages and directory |
| 24 | 8 | Encoded directory length, including its wrapper |
| 32 | 8 | Decoded directory length |
| 40 | 4 | ASCII `Z*01` (bytes `5A 2A 30 31`) |

Let `F` be the archive length minus 44. Subtract the encoded metadata and
directory lengths from `F` to get their starts `T` and `Q`, respectively.
Require `0 < T ≤ Q < F`, `F − Q > 8`, a supported signature, and positive
decoded lengths.

Each page and the directory are wrapped in an RFC 8878 skippable frame with
magic `0x184D2A5E`. Its payload contains one independent Zstandard frame that
MUST decode to exactly one CBOR value of the length recorded in the directory
or footer. [RFC 8878 §3.1.2][zstd-skippable]

### 3.3. Manifest

The [CDDL schema](#appendix-a-manifest-schema) defines the manifest. The
terminal signature in the footer is the format-version marker. Use definite
lengths and UTF-8 text keys. Readers MUST accept all permitted key orders and
integer and length widths. Reject duplicate keys by decoded bytes, tags,
floats, trailing bytes, and simple values other than booleans. Negative
integers MUST fit int64. [RFC 8949 §3][cbor-encoding]

Readers MAY ignore `x-` extensions after validating their values under the
same CBOR rules.

#### 3.3.1. Directory and page references

- Page separators (`last_path`) MUST be valid paths in strictly increasing
  UTF-8 byte order.
- Page ranges are relative to `T` and MUST cover `[T, Q)` contiguously.
  The offset of the first page is zero. Each following page's offset is the
  sum of the preceding pages' encoded lengths. With no entries, `pages` is
  empty and `T = Q`.
- Encoded lengths include the wrapper. The decoded page and directory
  lengths MUST sum to the footer's total.

#### 3.3.2. Entry pages

Within a page, paths MUST increase strictly in UTF-8 byte order, start after
the preceding separator if any, and end at the page's `last_path`.

Entries use the tuple shapes and types in the CDDL schema. Modification time
is nanoseconds since the Unix epoch. Concatenate extents in order to obtain
file contents. File size is the sum of their lengths. Empty files have no
extents.

The symlink `linkname` MUST contain no NUL. Preserve the target verbatim,
including absolute paths and any path components.

#### 3.3.3. Paths

Paths contain 1–4096 [UTF-8][utf8] bytes. Split them on `/` into components of
1–255 bytes. NUL bytes and `.` or `..` components are forbidden. Compare
paths by UTF-8 bytes without normalization. Paths MUST be unique, and each
proper ancestor MUST be an explicit directory. The root is implicit.

<a id="extents"></a>

#### 3.3.4. Extents

An extent has a source string of 1–4096 UTF-8 bytes and a positive length
in bytes. Its offset is relative to the decoded source. An omitted offset
means zero. A present offset MUST be positive. The sum of offset and
length MUST fit uint64.

| Source | Supplies |
| --- | --- |
| Exact string `zero:` | `length` zero bytes. The offset MUST be omitted. |
| Reserved prefix `urn:zstar:self:` | A slice of a frame in this archive. |
| Any other string | A range from an external resolver. |

Files MAY mix source types and repeat or overlap selections. The resolver
defines external locator syntax and receives each locator verbatim.
Compare external locators by UTF-8 bytes without normalization or URL decoding.

Within a resolver's namespace, each external locator MUST identify one
immutable sequence of decoded bytes. This binding holds across independent
reads, streams, and archive reopens. Writers MUST use a different locator
when the decoded content changes, even if the length stays the same.

##### 3.3.4.1. Archive-local URNs

An archive-local source has the form
`urn:zstar:self:<frame-size>@<frame-offset>`. Both fields are ASCII decimal
uint64 values without leading zeros. The encoded size is positive and the
offset is relative to the start of the archive. The range MUST identify one
complete data frame ending at or before `T`. The extent MUST fit the decoded
frame.

Recognize the prefix case-insensitively in ASCII. Reject any spelling other
than lowercase and any malformed local URN. The wire version defines local
syntax. The `zstar` namespace is provisional.

<a id="tar-profile"></a>

### 3.4. Tar profile

Tar members and manifest entries MUST correspond one-to-one. Their order
MAY differ. Use ustar headers for regular files (`0` or NUL), symlinks (`2`),
and directories (`5`). Each MAY have one nonempty local PAX header (`x`)
immediately before it. All other types and global PAX headers are forbidden.
[POSIX ustar][ustar]

- Numeric fields use octal digits, with optional leading ASCII spaces and
  trailing spaces or NUL bytes. Empty or space-only fields represent zero.
  Values MUST fit their fields. Signs and GNU base-256 encoding are forbidden.
- Owner and group names are empty, device numbers are zero, and the link
  field is empty except on symlinks. Header and payload padding MUST be zero.
- Name, prefix, and link fields are UTF-8 with zero padding after any NUL
  terminator. Local PAX headers follow the same checksum and field rules.
  Their size is the payload length, and their other fields do not affect the
  member. [POSIX PAX header block][pax-block]

PAX records use [POSIX syntax][pax-header] and MUST fill the payload exactly
before padding. The permitted keys are `path`, `linkpath`, `size`, `uid`,
`gid`, `mtime`, and the four sparse keys below on a sparse member. Duplicate
keys are invalid.

PAX `path` and `linkpath` override the corresponding ustar fields.
`linkpath` applies only to symlinks. `size`, `uid`, and `gid` are ASCII
decimal uint64 values. `mtime` is seconds since the Unix epoch in the form
`[-]<digits>[.<digits>]`. Each digit sequence is nonempty and ASCII. The
value MUST convert exactly to int64 nanoseconds. Ustar times are whole
seconds. Overridden ustar fields MUST remain syntactically valid.

Apply PAX overrides before locating payloads or comparing with the manifest.
The effective path, type, mode, uid, gid, mtime, and symlink target MUST match
the entry. Append `/` to the manifest path for an effective tar directory
path. The effective tar size excludes padding and is zero for directories
and symlinks.

For files with only archive-backed extents, including empty files, the tar
payload is the logical file. For any file with no external extents, the
archive-backed slices MUST cover the stored data bytes in order without
gaps or overlaps. A slice's tar position is its offset within the decoded
frame plus the decoded lengths of all preceding frames.

<a id="sparse-file-members"></a>

#### 3.4.1. Sparse file members

A file with sparse extents and no external extents MUST use
[GNU PAX sparse 1.0]. The four required PAX keys are `GNU.sparse.major` and
`GNU.sparse.minor` (decimal `1` and `0`), `GNU.sparse.name` (the effective
path), and `GNU.sparse.realsize` (the decimal logical size). Omit the PAX
`path` key. Both the logical size and the effective tar size MUST fit int64.
Each contiguous logical range of archive-backed extents except the last MUST
have a total length divisible by 512.

The sparse map MUST describe the archive-backed portions of the logical file
in order, without overlap. A trailing hole, including an all-hole file,
requires a final zero-length entry at the logical size. That entry is also
allowed for files ending in data. Every nonempty map entry except the last
nonempty entry MUST have a length divisible by 512.

<a id="external-file-members"></a>

#### 3.4.2. External file members

A file with an external extent MUST store a UTF-8 pointer as its tar payload.
The effective tar size is the pointer's byte length. Write
`version zstar-external-v1`, then `size <logical-size>`, then one
`extent <source-token> <length>[@<offset>]` line per manifest extent.
Use single ASCII spaces and terminate every line with LF. Sizes and present
offsets are positive ASCII decimal uint64 values without leading zeros.
Reject extra fields, blank lines, and trailing bytes. The logical size,
sources, lengths, offsets, and order MUST match the manifest.

Escape ASCII spaces, percent signs, ASCII control bytes (0x00–0x1F), and
DEL (0x7F) in source tokens as uppercase `%HH`. Leave other UTF-8 bytes
unchanged. Decode exactly once and reject noncanonical escaping.

Indexed reads use the manifest. A pointer's local extents MAY select any
decoded bytes of a data frame, including tar headers, padding, and other
members' bytes. Such extents require the original archive.

<a id="validation-and-failures"></a>

## 4. Validation and operations

Each open source handle MUST expose a fixed length and immutable bytes
for its lifetime. If it can no longer serve those bytes, it MUST fail
affected reads. Use one archive snapshot per operation. On a detected
change, invalidate affected state or fail. Reuse page validation only
for the same snapshot, reference, and path interval.

| Operation | Required checks |
| --- | --- |
| Open | Footer, directory wrapper and CBOR, and page ranges and lengths. |
| Lookup or listing | Every page used, including its wrapper, checksum, CBOR, entries, and path interval. |
| Complete metadata scan | All wrappers and pages, global order, and the full namespace. |
| Read file bytes | Entry checks and the [file read rules](#file-reads). |
| Full archive verification | Complete metadata scan, every data frame, and the [tar profile](#tar-profile), including pointer text and local extent positions. |

Archive verification checks the references recorded in the archive.
Checking the availability or contents of external objects is a separate
operation.

Entry-page validation checks each extent's source, range, and archive-local
encoded bounds. For sparse tar members, it also checks the logical size and
run alignment limits in [Sparse file members](#sparse-file-members).

Lookup and listing MUST validate that each selected entry's proper ancestors
are directories. Proving that local ranges start at data frame boundaries
and agree with the tar stream requires scanning from byte zero.

For exact lookup, use the first page whose separator is at least the
requested path. A missing page or entry means the path is absent from the
validated view. Return symlinks with their stored targets. Listing yields
entries in path order and MAY fail after yielding valid entries.

<a id="file-reads"></a>

### 4.1. File reads

Only regular files can be read. For an exact range require `offset ≤ size`
and `length ≤ size − offset`. Streaming and partial-read APIs can return
fewer bytes at EOF. A zero-length request still checks the entry and
fetches no content. Read only intersecting extents, in order:

- For sparse extents, return zeros.
- For archive-backed extents, decode and check the complete frame and its
  checksum. Check the full extent's decoded bounds before returning bytes.
- For external extents, the resolver MUST expose the complete decoded
  length. Check that the full extent fits before reading. Each request
  MUST return exactly the requested range or fail. Readers without
  external support MUST report an unsupported feature when a read requires it.

Within a resolver's namespace, readers MAY use the locator as the snapshot
identity and reuse or reopen handles, including for concurrent reads.
The resolver MUST fail if the referenced content is unavailable or it
cannot guarantee the binding defined in [Extents](#extents).

### 4.2. Failure classes

Distinguish absent or unrecognized format, malformed structure, unsupported
version or feature, checksum mismatch, missing entry or required content,
transport failure, and invalid request. For independent defects, report any
applicable failure.

### 4.3. Archive rewriting

Preserve supplied metadata. Preserve optional metadata and external
selections or report losses. Retained locators MUST still identify the
same decoded objects in the output archive. Regenerate pointers from the
output manifest and update local URNs and decoded offsets for the output
archive.

## 5. Security considerations

Zstandard checksums detect accidental corruption. Applications define and
perform any further content verification. Resolvers MUST apply their own
access and trust policy.

## 6. Normative references

- [POSIX tar and PAX][posix-pax]
- [GNU PAX sparse 1.0]
- [BCP 14 (RFC 2119)](https://www.rfc-editor.org/rfc/rfc2119) and [RFC 8174](https://www.rfc-editor.org/rfc/rfc8174)
- [RFC 3629 (UTF-8)](https://www.rfc-editor.org/rfc/rfc3629)
- [RFC 8610 (CDDL)](https://www.rfc-editor.org/rfc/rfc8610)
- [RFC 8878 (Zstandard)][rfc8878]
- [RFC 8949 (CBOR)][rfc8949]

[GNU PAX sparse 1.0]: https://www.gnu.org/software/tar/manual/html_node/PAX-1.html
[utf8]: https://www.rfc-editor.org/rfc/rfc3629
[posix-pax]: https://pubs.opengroup.org/onlinepubs/9799919799/utilities/pax.html
[rfc8878]: https://www.rfc-editor.org/rfc/rfc8878
[rfc8949]: https://www.rfc-editor.org/rfc/rfc8949
[zstd-frames]: https://www.rfc-editor.org/rfc/rfc8878#section-3.1.1
[zstd-skippable]: https://www.rfc-editor.org/rfc/rfc8878#section-3.1.2
[cbor-encoding]: https://www.rfc-editor.org/rfc/rfc8949#section-3
[ustar]: https://pubs.opengroup.org/onlinepubs/9799919799/utilities/pax.html#tag_20_94_13_06
[pax-block]: https://pubs.opengroup.org/onlinepubs/9799919799/utilities/pax.html#tag_20_94_13_02
[pax-header]: https://pubs.opengroup.org/onlinepubs/9799919799/utilities/pax.html#tag_20_94_13_03

<a id="manifest-schema"></a>

## Appendix A. Manifest schema

The CDDL specifies the value shapes. The manifest rules in Section 3.3 also apply.

```cddl
manifest-directory = {
  "pages": [* page-descriptor],
  * extension-key => extension-value
}
page-descriptor = [
  last-path: archive-path,
  encoded-length: 9..4294967303,
  decoded-length: positive-uint,
  ? attributes: extension-attributes
]
entry-page = {
  "entries": [+ entry],
  * extension-key => extension-value
}
entry = file-entry / directory-entry / symlink-entry
entry-fields = (
  mode: 0..4095,
  uid: uint,
  gid: uint,
  mtime-ns: -9223372036854775808..9223372036854775807
)
file-entry = [archive-path, 0, entry-fields, [* extent], ? extension-attributes]
directory-entry = [archive-path, 5, entry-fields, [], ? extension-attributes]
symlink-entry = [archive-path, 2, entry-fields, [], symlink-attributes]
archive-path = tstr .size (1..4096)
symlink-attributes = {
  "linkname": tstr .size (1..4096),
  * extension-key => extension-value
}
extension-attributes = { + extension-key => extension-value }
extension-key = tstr .regexp "x-[\\s\\S]*"
extension-value = uint / (-9223372036854775808..-1) / bool / tstr / bstr
                / [* extension-value] / { * tstr => extension-value }
extent = ["zero:", length: positive-uint]
       / [source: range-source, length: positive-uint, ? offset: positive-uint]
range-source = (tstr .size (1..4096)) .ne "zero:"
positive-uint = 1..18446744073709551615
```
