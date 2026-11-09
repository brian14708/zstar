# Zstar

**Compressed archives. Direct access.**

Zstar specifies an indexed `.tar.zst` archive format for reading individual
files and byte ranges without decompressing the entire archive. The
[core specification](spec/draft/core.md) defines self-contained archives with
independent Zstandard frames and deterministic CBOR metadata. Optional
[external content](spec/draft/external-content.md) adds references to objects
identified by SHA-256. The [catalog proposal](spec/draft/catalog.md) organizes
archives into collections.

## Implementation status

This repository contains boilerplate for a fresh implementation from the
[draft specifications](spec/draft/README.md). Archive operations and public
SDK APIs have not been implemented.

| Component | Scaffold |
| --- | --- |
| Rust SDK | [crates/zstar](crates/zstar/README.md) |
| CLI | [crates/zstar-cli](crates/zstar-cli/README.md) |
| Python SDK | [python](python/README.md) |
| Go SDK | [go](go/README.md) |

## Development

Enter the development shell with `nix develop`, then run:

```sh
just          # Lint, build, and check the scaffolds
just docs     # Build the specification portal
just package  # Build Rust source packages and Python distributions
```

Rust packages are written to `target/package/`; Python distributions are written
to `dist/python/`. See [docs/README.md](docs/README.md) for the documentation workflow.
