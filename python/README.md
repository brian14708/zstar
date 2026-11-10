# Zstar Python SDK

This package is a buildable scaffold for a fresh implementation from the
[format specification](../spec/draft.md). It retains the `zstar` package, `py.typed`
marker, and an empty PyO3 extension built with Maturin. It currently exports
no archive API.

From the repository root:

```sh
uv sync --locked --package zstar-py --group dev --no-editable
uv run --no-sync python -I -c 'import zstar; import zstar._native'
```
