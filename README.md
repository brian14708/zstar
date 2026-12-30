# Zstar

Zstar indexes `.tar.zst` archives so you can read a file or byte range
by decompressing only the frames that contain it. Zstandard decoders
skip the index and produce a regular tar stream.

[Quickstart](https://brian14708.github.io/zstar/quickstart/) · [Documentation](https://brian14708.github.io/zstar/) · [Format specification](spec/draft.md)

## SDKs

| Guide | Package | Interface |
| --- | --- | --- |
| [Rust](crates/zstar/README.md) | [`zstar`](https://crates.io/crates/zstar) | Blocking I/O and optional async I/O with `futures` |
| [Python](python/README.md) | [`zstar-py`](https://pypi.org/project/zstar-py/) | Sync and async I/O with optional `fsspec` support |
| [Go](go/README.md) | [`github.com/brian14708/zstar/go`](https://pkg.go.dev/github.com/brian14708/zstar/go) | Pure Go with `io.ReaderAt`, `io.Writer` and `io/fs` |

See [External sources](https://brian14708.github.io/zstar/external-sources/)
for examples of referencing existing objects and reading them in all three SDKs.

## Development

Run `nix develop` from the repository root to load the pinned development tools.
Use `just --list` to see all commands, including per-SDK checks.

```sh
just                # Run lint and check
just fmt            # Format Rust, Go, Python, Nix and the justfile
just lint           # Check tools, workflows, SDKs and documentation
just check          # Test the workspace and the installed wheel
just lint-rust      # Check Rust formatting, Clippy and rustdoc
just lint-docs      # Check documentation dependencies and types
just test-go        # Run Go tests with the race detector
just test-wheel     # Test the installed Python SDK
just bench          # Benchmark all SDKs
just bench --quick  # Run a shorter benchmark suite
just docs           # Type-check and build the documentation site
just package        # Build Rust and Python distributions
```

The full shell includes GNU tar and Zstandard for the quickstart. For a
smaller environment, use `nix develop .#python` for the
[Python SDK](python/README.md#development) or `nix develop .#docs` for the
[documentation site](docs/README.md).

Run `just package` from a clean checkout. Cargo verifies both crates in
`target/package/`. The Python build replaces the contents of `dist/python/`
and builds every wheel from the same source archive using the version of
Maturin locked in `uv.lock`.
