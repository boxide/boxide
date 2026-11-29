# Repository Guidelines

`boxide` is the Rust + pnpm monorepo for the **RBEP v1** (Remote Boxide Exec Protocol) schemas, native cross-platform host filesystem engine (`boxide-fs`), and Node.js/Bun `napi-rs` bindings (`boxide-js`).

## Repository Layout

- `proto/rbep/v1/`: Canonical Protobuf schemas (`session.proto`, `exec.proto`, `fs.proto`), linted and generated with Buf (`proto/buf.yaml`, `proto/buf.gen.yaml`).
- `crates/boxide-proto/`: Generated Rust wire types (`prost` + `protoc-bin-vendored`).
- `crates/boxide-fs/`: Core Rust filesystem engine (root confinement, mount-aware case-sensitivity probing, RBEP §7 capabilities, and `HostFs` backends).
- `crates/boxide-napi/`: `napi-rs` `cdylib` exposing `boxide-fs` to JavaScript/TypeScript runtimes.
- `js/packages/boxide-js/`: npm package (`boxide-js`) wrapping the platform-specific `napi-rs` binaries via `optionalDependencies`.
- `docs/`: Protocol and design documentation.

## Style & Verification

- Rust uses edition 2024 with 2-space indentation (`rustfmt.toml`).
- Keep `boxide` vendor-neutral: never reference downstream products, private hostnames, or internal paths in code, docs, or tests.
- Run before committing:

```sh
just rust-check
```
