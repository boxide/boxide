# List available recipes.
default:
    @just --list

# Check Rust workspace (fmt, clippy, doc, tests).
rust-check:
    cargo fmt --all -- --check
    cargo clippy --workspace --tests --examples -- -D warnings
    RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps
    cargo test --workspace

# Check Markdown links and JS examples.
docs-check:
    pnpm check:docs
    pnpm smoke:examples

# Format Rust workspace.
rust-fmt:
    cargo fmt --all

# Build the native napi-rs addon in debug mode.
napi-debug:
    cargo build -p boxide-napi

# Lint and validate Protobuf schemas with Buf.
proto-lint:
    cd proto && buf lint

# Generate Protobuf SDKs with Buf.
proto-gen:
    cd proto && buf generate --template buf.gen.yaml
