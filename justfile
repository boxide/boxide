# List available recipes.
default:
    @just --list

# Check Rust workspace (fmt, clippy, tests).
rust-check:
    cargo fmt --all -- --check
    cargo clippy --workspace --tests -- -D warnings
    cargo test --workspace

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
