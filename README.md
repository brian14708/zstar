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

Run these commands from the repository root in `nix develop`.

```sh
just                # Run lint and check
just lint           # Check formatting, lint and types
just check          # Test the workspace and the installed wheel
just bench          # Benchmark all SDKs
just bench --quick  # Run a shorter benchmark suite
just docs           # Build the documentation site
just package        # Build Rust and Python distributions
```

See the [documentation guide](docs/README.md) for local previews. Packages go to
`target/package/` for Rust and `dist/python/` for Python.
