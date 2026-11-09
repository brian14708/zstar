---
title: Zstar
description: A core specification for indexed tar.zst archives, with optional extensions.
template: splash
hero:
  tagline: Compressed archives. Direct access.
  actions:
    - text: Read the format
      link: reference/spec/
      icon: right-arrow
---

Zstar specifies an indexed `.tar.zst` archive format for reading individual
files and byte ranges. The [core specification](reference/spec/core/) defines
self-contained archives. Optional [external content](reference/spec/external-content/)
adds references to objects identified by SHA-256. The separate
[catalog proposal](reference/spec/catalog/) organizes archives into collections.

## Implementation status

The [Rust](sdks/rust/), [Python](sdks/python/), and [Go](sdks/go/) SDKs are
buildable scaffolds for a fresh implementation from the specifications.
Archive operations and public APIs have not been implemented.
