set shell := ["bash", "-euo", "pipefail", "-c"]

python := `command -v python3`

default: lint check

lint: prepare-python
    cargo fmt --all -- --check
    cargo clippy --locked --workspace --all-targets --all-features -- -D warnings
    cargo doc --locked --workspace --no-deps --all-features
    ruff check .
    ruff format --check .
    golangci-lint fmt --diff
    golangci-lint run ./...
    go vet ./...
    env -u PYTHONPATH uv run --no-sync python -I -m pyrefly check --min-severity=warn --config python/pyproject.toml --search-path python/src python/src/zstar
    env -u PYTHONPATH uv run --no-sync python -I -m pyrefly check --python-platform win32 --min-severity=warn --config python/pyproject.toml --search-path python/src python/src/zstar

check: prepare-python
    cargo test --locked --workspace --all-features
    cargo test --locked -p zstar --no-default-features
    go test -race ./...
    env -u PYTHONPATH uv run --no-sync python -I -c 'import zstar; import zstar._native'

# Benchmark local archive reads.
bench:
    cargo bench --locked -p zstar --features async --bench archive

# Build Rust source packages and the Python wheel for the current platform.
package:
    cargo package --locked -p zstar -p zstar-cli
    uv build --clear --wheel --package zstar-py --out-dir dist/python

[private]
prepare-python:
    uv sync --locked --package zstar-py --group dev --no-editable --python "{{ python }}"

# Build the format specification and SDK guides.
docs:
    pnpm install --frozen-lockfile
    pnpm --filter zstar-docs run build
