# boxide Documentation

`boxide` implements **RBEP v1** (Remote Boxide Exec Protocol) in Rust and TypeScript: a framed, credit-flow-controlled session multiplexer carrying concurrent process/PTY execution and lazy cross-platform filesystem access (including a Linux FUSE3 mount client).

## Guides & References

| Document | Audience | What It Covers |
| :--- | :--- | :--- |
| [Getting Started](getting-started.md) | New users | Installing `boxide`, running TypeScript and Rust client/server pairs, and cross-language interop |
| [TypeScript API Reference](api/typescript.md) | JS / TS users | Complete API surface for `boxide`, `@boxide/protocol-rbep`, `@boxide/remote-exec`, and `@boxide/remote-fs` |
| [Rust API Reference](api/rust.md) | Rust users | Complete API surface for `boxide-fs`, `boxide-rbep`, `boxide-exec`, `boxide-proto`, and `boxide-napi` |
| [RBEP v1 Protocol Reference](protocol-rbep.md) | Protocol / SDK authors | Wire framing, handshake, capabilities (§7), extensions, flow control, exec/PTY (§5), and file streams (§6) |
| [`boxide-fs` Architecture](fs-architecture.md) | Contributors / systems engineers | Module layout, OS backends, layered FUSE3 caches, `fs.watch` invalidation, and `RootPolicy` / `PathPolicy` |

## Working Examples

### TypeScript / Node.js (`js/examples/`)

| Example | What It Demonstrates |
| :--- | :--- |
| [`executor-server.mjs`](../js/examples/executor-server.mjs) | `ExecutorServer` over TCP or Unix socket using `createRootResolver`, optional path policy, and graceful shutdown |
| [`client-exec-pty.mjs`](../js/examples/client-exec-pty.mjs) | `ClientSession` running piped commands (`exec()`) with Web Streams I/O and interactive PTY sessions (`pty()`) |
| [`client-remote-fs.mjs`](../js/examples/client-remote-fs.mjs) | High-level `openRemoteFs()` / `RemoteFs` (`node:fs/promises`-style `mkdir`, `writeFile`, `readFile`, `readdir`, `stat`, `rename`, `rm`) |
| [`mirror-host.mjs`](../js/examples/mirror-host.mjs) | Bidirectional RBEP session where a client exposes a local directory and allowlisted commands back to the server via `MirrorHost` |
| [`extensions-hook.mjs`](../js/examples/extensions-hook.mjs) | Handshake `extensions` negotiation, `ExecHostOptions.onStart` server hook, and reading `proc.extensions` before `proc.exited` |

### Rust (`crates/boxide-rbep/examples/`)

| Example | What It Demonstrates |
| :--- | :--- |
| [`executor-server.rs`](../crates/boxide-rbep/examples/executor-server.rs) | Production-style Rust RBEP v1 server combining `boxide-rbep`, `boxide-exec`, and `HostFs::serve` (concurrent dispatch + `fs.watch`) |
| [`client-exec-fs.rs`](../crates/boxide-rbep/examples/client-exec-fs.rs) | Rust RBEP v1 client connecting over TCP to run a remote command and read/write files via `FsClient` |
| [`bench.rs`](../crates/boxide-rbep/examples/bench.rs) | End-to-end throughput & latency benchmark (including live Linux `/dev/fuse` when available) |

## Crates & Packages

- **Protobuf schemas:** [`proto/rbep/v1/`](../proto/rbep/v1/) (`session.proto`, `exec.proto`, `fs.proto`, `fs_event.proto`)
- **Rust crates:** [`boxide-fs`](../crates/boxide-fs/README.md) · [`boxide-rbep`](../crates/boxide-rbep/README.md) · [`boxide-exec`](../crates/boxide-exec/README.md) · [`boxide-proto`](../crates/boxide-proto/README.md) · [`boxide-napi`](../crates/boxide-napi/README.md)
- **TypeScript packages:** [`boxide`](../js/packages/boxide/README.md) · [`@boxide/protocol-rbep`](../js/packages/protocol-rbep/README.md) · [`@boxide/remote-exec`](../js/packages/remote-exec/README.md) · [`@boxide/remote-fs`](../js/packages/remote-fs/README.md)
