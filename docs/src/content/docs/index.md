---
title: Zstar
description: An indexed tar.zst format for reading files and byte ranges.
template: splash
hero:
  tagline: Compressed archives. Direct access.
  actions:
    - text: Read the format
      link: reference/spec/core/
      icon: right-arrow
---

Zstar specifies an indexed `.tar.zst` archive format for reading individual
files and byte ranges. The core format uses self-contained archives with a
paged index. [Zstar format](reference/spec/core/)

## Implementation status

The [Rust](sdks/rust/), [Python](sdks/python/), and [Go](sdks/go/) SDKs are
buildable scaffolds for a fresh implementation from the specifications.
Archive operations and public APIs have not been implemented.
