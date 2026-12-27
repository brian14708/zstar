set shell := ["bash", "-euo", "pipefail", "-c"]

# Use the selected interpreter's packages and build configuration, even in
# a Nix shell configured for a different Python version or threading model.
unexport PYTHONPATH
unexport _PYTHON_SYSCONFIGDATA_NAME
unexport _PYTHON_HOST_PLATFORM

python := `command -v python3`
pyrefly := "uv run --no-sync python -I -m pyrefly check --min-severity=warn --config python/pyproject.toml"

# Lint and test the workspace.
default: lint check

# Check formatting, lint and types across all SDKs.
lint: (install-wheel "--group backends --group dev")
    cargo fmt --all -- --check
    cargo clippy --locked --workspace --all-targets --all-features -- -D warnings
    cargo doc --locked --workspace --no-deps --all-features
    go mod tidy -diff
    golangci-lint fmt --diff
    golangci-lint run ./...
    go vet ./...
    ruff check .
    ruff format --check .
    {{ pyrefly }} --search-path python/src python/src/zstar
    {{ pyrefly }} --python-platform win32 --search-path python/src python/src/zstar
    {{ pyrefly }} python/tests/typing_sdk.py

# Test the workspace and the installed wheel.
check: test-wheel
    cargo test --locked --workspace --all-features
    cargo test --locked -p zstar --no-default-features
    go test -race -count=1 ./...

# Benchmark all SDKs. Use --quick for a smoke run.
[arg("quick", long, value="--quick", help="Shorten each benchmark suite")]
bench quick="": (install-wheel "--extra fsspec")
    cargo bench --locked -p zstar --features async --bench archive -- {{ quick }}
    go test -run '^$' -bench . -benchmem {{ if quick != "" { "-benchtime=100ms" } else { "" } }} ./go
    uv run --no-sync python -I python/bench/archive.py --fsspec {{ quick }}

# Build Rust and Python distributions. Include free-threaded wheels with just package 3.14t 3.15t.
[positional-arguments]
package *free_threaded:
    cargo package --locked -p zstar -p zstar-cli
    uv build --clear --package zstar-py --out-dir dist/python --python "{{ python }}"
    for version; do \
        uv build --wheel --package zstar-py --out-dir dist/python --python "$version" \
            -C maturin.build-args=--no-default-features; \
    done

# Build the format specification and SDK guides.
docs:
    pnpm install --frozen-lockfile
    pnpm --filter zstar-docs run build

# The CPython CI matrix repeats only the wheel tests for each interpreter.
[private]
test-wheel: (install-wheel "--group backends --group test --group s3-test")
    uv run --no-sync python -I -m pytest -q python/tests

# Keep tools installed by the other recipes when switching tasks.
[private]
install-wheel groups:
    uv sync --locked --inexact --package zstar-py --no-default-groups {{ groups }} --no-editable --python "{{ python }}"
