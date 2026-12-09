# boxide

Rust + pnpm monorepo for **RBEP v1** (Remote Boxide Exec Protocol): full-duplex framed session multiplexing (`boxide-rbep`), cross-platform PTY/pipe execution (`boxide-exec`), native cross-platform host filesystem & Linux FUSE3 client (`boxide-fs`), Node.js / Bun `napi-rs` bindings (`boxide-napi`), and the TypeScript SDK (`boxide-js`).

## Repository Layout

```text
boxide/
├── proto/
│   ├── buf.yaml                       # Buf lint & breaking-change config
│   ├── buf.gen.yaml                   # TypeScript codegen template
│   └── rbep/v1/                       # RBEP v1 Protobuf schemas (session, exec, fs, fs_event)
├── crates/
│   ├── boxide-proto/                  # Generated Rust wire types (`prost`)
│   ├── boxide-rbep/                   # Full-duplex RBEP v1 session multiplexer (odd/even streams, Credit flow control)
│   │   └── examples/executor-server.rs # Minimal native Rust PTY + HostFs server example
│   ├── boxide-exec/                   # Cross-platform PTY & pipe process host (replay, detach, VT100 screen)
│   ├── boxide-fs/                     # Cross-platform HostFs server, watcher, cache stack, and Linux FUSE3 client
│   └── boxide-napi/                   # Native N-API addon (`cdylib`) exposing `NativeHostFs`
├── js/
│   ├── examples/executor-server.mjs   # Minimal Node.js RBEP v1 ExecutorServer example
│   └── packages/
│       ├── protocol-rbep/             # `@boxide/protocol-rbep` — runtime-agnostic RBEP v1 protocol & wire types
│       ├── remote-exec/               # `@boxide/remote-exec` — host process & PTY execution runtime
│       ├── remote-fs/                 # `@boxide/remote-fs` — host filesystem server & native addon types
│       └── boxide-js/                 # `boxide-js` — umbrella package (`ExecutorServer`, `MirrorHost`)
└── docs/
    └── fs-architecture.md             # `boxide-fs` module layout, API facade, and caching design
```

## Quickstart (Reference Examples)

### Native Rust Executor Server (full native PTY + `HostFs`)

```sh
cargo run -p boxide-rbep --example executor-server -- \
  --root /tmp/boxide-dir \
  --listen 127.0.0.1:17788
```

### Node.js Executor Server

```sh
pnpm build
node js/examples/executor-server.mjs --root /tmp/boxide-dir --port 17788
```

## Performance & Caching Notes

- **FUSE3 client (`boxide-fs::client`)**: combines kernel attribute/dentry caches with user-space `MetadataCache`, `NegativeCache`, `DirCache`, `SmallFileCache`, adaptive `Prefetcher` (clamped to `FsMounted.max_io_bytes`), and `WriteBehind`.
- **Server-side watcher (`fs.watch`) & concurrency**: production Rust servers should serve file streams through `HostFs::serve_stream`, which dispatches `FsRequest` concurrently and runs `HostFsWatcher` to push unsolicited `FsEventBatch` invalidations. With `fs.watch` active, FUSE3 clients raise `SmallFileCache` TTL from 5 s to 300 s and serve repeated small-file reads from local memory with zero remote `open`/`release` RTTs.
- The minimal `examples/executor-server.rs` intentionally omits `HostFsWatcher` (and strips `fs.watch` from `FsMounted`) for readability.

## Development & Verification

```sh
# Rust
cargo fmt --all -- --check
cargo clippy --workspace --tests --examples -- -D warnings
cargo test --workspace

# TypeScript
pnpm build
pnpm test:js
pnpm lint

# Protobuf
just proto-lint
just proto-gen
```

## License

Apache-2.0 — see [LICENSE](LICENSE).
