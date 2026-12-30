set lazy
set shell := ["bash", "-euo", "pipefail", "-c"]

# Keep the host's import paths out of the wheel build and tests.
unexport PYTHONPATH

python := `command -v python3`
pyrefly := "uv run --no-sync python -I -m pyrefly check --min-severity=warn --config python/pyproject.toml"
# Isolated PEP 517 builds otherwise resolve their own backend outside uv.lock.
uv_build := "uv export --locked --only-group release | uv build --build-constraints - --require-hashes"

# Lint and test the workspace.
default: lint check

# Format the workspace.
fmt:
    just --fmt
    nixfmt flake.nix
    cargo fmt --all
    golangci-lint fmt
    ruff format .

# Check the development tools, SDKs and documentation.
lint: lint-tools lint-rust lint-go lint-python lint-docs

# Check build configuration and GitHub Actions workflows.
lint-tools:
    just --fmt --check
    nixfmt --check flake.nix
    deadnix --fail flake.nix
    statix check flake.nix
    actionlint .github/workflows/*.yml

# Check Rust formatting, Clippy with and without optional features, and rustdoc.
lint-rust:
    cargo fmt --all -- --check
    cargo clippy --locked --workspace --all-targets --all-features -- -D warnings
    cargo clippy --locked -p zstar --all-targets --no-default-features -- -D warnings
    cargo doc --locked --workspace --no-deps --all-features

# Check the Go module, formatting and lints.
lint-go:
    go mod tidy -diff
    go mod verify
    golangci-lint config verify
    golangci-lint fmt --diff
    golangci-lint run ./...
    go vet ./...

# Check Python formatting, lints and types, including the installed package.
lint-python: (install-wheel "--group backends --group dev")
    ruff check .
    ruff format --check .
    {{ pyrefly }} --search-path python/src python/src/zstar
    {{ pyrefly }} --python-platform win32 --search-path python/src python/src/zstar
    {{ pyrefly }} python/tests/typing_sdk.py python/bench/archive.py
    # Python 3.14 replaces the SDK's fallback protocols with io.Reader and io.Writer.
    {{ pyrefly }} --python-version 3.14 --search-path python/src python/src/zstar
    {{ pyrefly }} --python-version 3.14 python/tests/typing_sdk.py python/bench/archive.py

# Check documentation dependencies and types without building the site.
lint-docs: install-docs
    pnpm --filter zstar-docs run check

# Test the workspace and the installed wheel.
check: test-rust test-go test-wheel

# Test Rust with and without optional features.
test-rust:
    cargo test --locked --workspace --all-features
    cargo test --locked -p zstar --no-default-features

# Test Go with the race detector.
test-go:
    go test -mod=readonly -race -count=1 ./...

# Test the installed Python wheel. Select a different interpreter with python=3.14t.
test-wheel: (install-wheel "--group wheel-test")
    uv run --no-sync python -I -m pytest -q python/tests

# Benchmark all SDKs. Use --quick for a smoke run.
[arg("quick", long, value="--quick", help="Shorten each benchmark suite")]
bench quick="": (install-wheel "--extra fsspec")
    cargo bench --locked -p zstar --features async --bench archive -- {{ quick }}
    go test -run '^$' -bench . -benchmem {{ if quick != "" { "-benchtime=100ms" } else { "" } }} ./go
    uv run --no-sync python -I python/bench/archive.py --fsspec {{ quick }}

# Build Rust and Python distributions. Include free-threaded wheels with just package 3.14t 3.15t.
[positional-arguments]
package *free_threaded: package-rust package-sdist
    {{ uv_build }} --wheel dist/python/*.tar.gz --out-dir dist/python --python "{{ python }}"
    for version; do \
        {{ uv_build }} --wheel dist/python/*.tar.gz --out-dir dist/python --python "$version" \
            -C maturin.build-args=--no-default-features; \
    done

# Package and verify both Rust crates.
package-rust:
    cargo package --locked -p zstar -p zstar-cli

# Replace dist/python with the source archive for this checkout or a release tag.
package-sdist source=".":
    {{ uv_build }} --directory {{ quote(source) }} --clear --sdist --package zstar-py --out-dir dist/python --python "{{ python }}"

# Type-check and build the format specification and SDK guides.
docs: install-docs
    pnpm --filter zstar-docs run build

[private]
install-docs:
    pnpm install --frozen-lockfile
    pnpm peers check

# Keep tools installed by the other recipes when switching tasks.
[private]
install-wheel groups:
    uv sync --locked --inexact --package zstar-py --no-default-groups {{ groups }} --no-editable --python "{{ python }}"
