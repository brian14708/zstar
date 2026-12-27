---
title: Zstar
description: Read files and byte ranges from indexed tar.zst archives.
template: splash
hero:
  tagline: Read files and byte ranges without unpacking the archive.
  actions:
    - text: Rust SDK
      link: sdks/rust/
      icon: right-arrow
    - text: Python SDK
      link: sdks/python/
      icon: right-arrow
    - text: Go SDK
      link: sdks/go/
      icon: right-arrow
    - text: Format
      link: reference/spec/core/
      variant: secondary
      icon: right-arrow
---

## How it works

Zstar splits a tar stream into independent Zstandard frames and appends
a path index to the `.tar.zst` file. Even if the file you want comes last,
you can read it without scanning the archive from the beginning.

The first example in each SDK guide stores `hello world` in
`docs/readme.txt`. Here's how Zstar reads five bytes at offset 6.

1. **Open the index.** The 44-byte footer points to the index directory,
   which lists the last path on each page.
2. **Find the file.** The reader jumps to the page for `docs/readme.txt`.
   The file's entry maps byte ranges to frames and offsets within them.
3. **Read the range.** In this example, all five bytes fit in one data
   frame. The reader decompresses that frame, verifies its checksum and
   returns `world`.

## Read with GNU tar

Zstandard decoders skip the index and footer, leaving a regular tar stream.
With GNU tar and Zstandard installed, you can list the archive or print
the full contents of `docs/readme.txt`.

```sh
tar --zstd -tf example.tar.zst
tar --zstd -xOf example.tar.zst docs/readme.txt
```

If a file references data outside the archive, tar extracts a text pointer.
A Zstar reader uses your resolver to fetch the referenced bytes.
