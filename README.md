# boxide

**High-performance lazy filesystem with FUSE3 over any network transport**, plus multiplexed PTY/process execution — built in Rust for **Linux, macOS, and Windows**, with TypeScript and `napi-rs` bindings (**RBEP v1**).

- **Cross-platform (Linux, macOS, Windows).** Native host filesystem servers (`HostFs`), root/path confinement, and PTY/pipe process hosting run on all three operating systems, paired with a Linux FUSE3 client mount.
- **Lazy filesystem over any network transport.** Mount a host directory into Linux over TCP, Unix sockets, vsock, SSH, gRPC, or RBEP v1 — no upfront copy, no virtiofs/NFS/SSHFS dependency.
- **Multiplexed PTY & process host on the same connection.** Run concurrent exec/PTY and filesystem streams over one credit-flow-controlled session, with bounded output replay, VT100 screen redraw, multi-seat resize arbitration, detach/reattach, and capacity pools.

> [!NOTE]
> `boxide` is experimental (0.1.x). Wire schemas and APIs may change between minor releases.

## Table of Contents

- [How it works](#how-it-works)
- [Documentation & API Reference](#documentation--api-reference)
- [Filesystem optimizations](#filesystem-optimizations)
- [Benchmarks](#benchmarks)
- [Platform support](#platform-support)
- [Crates and packages](#crates-and-packages)
- [Quickstart & Working Examples](#quickstart--working-examples)
- [Development](#development)
- [License](#license)

## How it works

```mermaid
flowchart LR
  App["Workload / Sandbox"] --> Fuse["Linux FUSE3 + Cache Stack (boxide-fs::client)"]
  Fuse --> Client["RBEP v1 Session (boxide-rbep / @boxide/protocol-rbep)"]
  Client <-->|"Any transport (TCP / Unix / vsock / SSH)"| Host["RBEP v1 Session"]
  Host --> Exec["PTY & Pipe Host (boxide-exec / @boxide/remote-exec)"]
  Host --> Fs["HostFs + Watcher (boxide-fs::server / @boxide/remote-fs + boxide-napi)"]
```

## Documentation & API Reference

- **[Documentation Hub](docs/README.md)** — Index of guides, protocol docs, and runnable examples.
- **[Getting Started](docs/getting-started.md)** — TypeScript and Rust client/server walkthroughs + cross-language interop.
- **[TypeScript API Reference](docs/api/typescript.md)** — `ClientSession`, `exec`/`pty`, `openRemoteFs`/`RemoteFs`, `ExecutorServer`, `MirrorHost`, and `extensions`.
- **[Rust API Reference](docs/api/rust.md)** — `boxide-rbep`, `boxide-exec`, `boxide-fs` (`HostFs::serve`, `FsClient`, `MountOptions`, Linux FUSE3), `boxide-proto`, and `boxide-napi`.
- **[RBEP v1 Protocol Reference](docs/protocol-rbep.md)** — Wire framing, handshake, capabilities (§7), extensions, and credit flow control.
- **[`boxide-fs` Architecture](docs/fs-architecture.md)** — Module layout, OS backends, cache stack, and `fs.watch` invalidation.

## Filesystem optimizations

- **Lazy on-demand access:** Mounts immediately without copying the tree; files and metadata are fetched on demand over any byte or message transport.
- **Compound RPCs & `PrefetchTree`:** Warms directory subtrees and small files in batched round trips instead of chatty `lookup`/`open`/`read`/`release` sequences.
- **Layered cache stack:** Combines kernel attr/dentry caches with user-space `MetadataCache` (singleflight + sequence fencing), `NegativeCache`, `DirCache`, and `SmallFileCache`.
- **Push-based invalidation (`fs.watch`):** Cross-platform `HostFsWatcher` (with `SelfEchoFilter` and debounce) pushes `FsEventBatch` invalidations, extending `SmallFileCache` TTL from 5 s to 300 s so repeated small-file reads hit local memory with zero remote RTTs.
- **Streaming I/O pipelines:** 2-stage adaptive sequential `Prefetcher` for reads and per-handle `WriteBehind` with flush barriers for writes.
- **Hybrid `/tmp` overlay:** On Linux FUSE3 mounts, Unix domain sockets, named pipes, and `.so`/`.node` shared libraries stay on local tmpfs instead of crossing FUSE RPCs.
- **Native OS backends:** `openat2` + `F_OFD_*` on Linux, `openat` + `O_NOFOLLOW` + dir-FD LRU on macOS/BSD, and `FILE_SHARE_DELETE` + `POSIX_SEMANTICS` + NTFS FileId on Windows — behind `RootPolicy` confinement and hardlink-aware, fail-closed `PathPolicy` rules.
- **Composable & transport-agnostic:** Tower-style `FsBackend` / `FsLayer` middleware and symmetric `FsTransport` (`ChannelTransport`, `StreamTransport`) decouple the engine from any single network stack.

See [`docs/fs-architecture.md`](docs/fs-architecture.md) for the full `boxide-fs` module layout and caching design.

## Benchmarks

Measured on GitHub Actions `ubuntu-latest` with live `/dev/fuse` via `cargo run --release -p boxide-rbep --example bench`:

| Benchmark | Result |
| :--- | ---: |
| `rbep_exec_rtt_median` (RBEP exec round trip) | ~0.95 ms |
| `hostfs_lookup_200_avg` (`HostFs` lookup) | ~2.3 µs |
| `hostfs_read_200x4k` (`HostFs` 200 × 4 KiB reads) | ~1.1 ms |
| `hostfs_seq_read_16m` (`HostFs` 16 MiB sequential read) | ~12.1 GB/s |
| `hostfs_seq_write_8m` (`HostFs` 8 MiB sequential write) | ~7.2 GB/s |
| `fuse3_readdir_200` (FUSE3 200-entry dir, cold → warm) | ~1.3 ms → ~0.05 ms |
| `fuse3_stat_200_warm_avg` (FUSE3 warm `stat`) | ~1.5 µs |
| `fuse3_read_200x4k` (FUSE3 200 × 4 KiB reads, cold → warm) | ~37 ms → ~18 ms |
| `fuse3_seq_read_16m` (FUSE3 16 MiB sequential read, cold → warm) | ~1.1 GB/s → ~1.8 GB/s |

## Platform support

| Component | Linux | macOS | Windows |
| :--- | :---: | :---: | :---: |
| `HostFs` server, `PathPolicy`, `RootPolicy`, `fs.watch` | Native (`openat2`) | Native (`openat`) | Native (Win32 / NTFS) |
| `boxide-fs` RPC client & cache stack | Yes | Yes | Yes |
| `boxide-fs` FUSE3 mount (`boxide-fs::client`) | Yes (`/dev/fuse`) | — | — |
| `boxide-exec` PTY & pipe host | Yes | Yes | Yes |
| `boxide-rbep` & TypeScript / `napi-rs` SDK | Yes | Yes | Yes |

## Crates and packages

### Rust (`crates/`)

| Crate | Path | Role |
| :--- | :--- | :--- |
| `boxide-fs` | [`crates/boxide-fs/`](crates/boxide-fs/) | Lazy remote FS engine: `HostFs`, policies, watcher, RPC client, caches, and Linux FUSE3 mount |
| `boxide-rbep` | [`crates/boxide-rbep/`](crates/boxide-rbep/) | Full-duplex framed RBEP v1 session multiplexer with `Credit` flow control |
| `boxide-exec` | [`crates/boxide-exec/`](crates/boxide-exec/) | Cross-platform PTY & pipe process host (replay, detach, VT100 screen, capacity pools) |
| `boxide-proto` | [`crates/boxide-proto/`](crates/boxide-proto/) | Generated `prost` wire types for `rbep.v1` |
| `boxide-napi` | [`crates/boxide-napi/`](crates/boxide-napi/) | `napi-rs` native addon exposing `NativeHostFs` to Node.js / Bun |

### TypeScript (`js/packages/`)

| Package | Path | Role |
| :--- | :--- | :--- |
| `boxide` | [`js/packages/boxide/`](js/packages/boxide/) | Umbrella SDK (`@boxide/*` + `ExecutorServer` + `MirrorHost`) |
| `@boxide/remote-fs` | [`js/packages/remote-fs/`](js/packages/remote-fs/) | Host filesystem server (`FsHost`), `node:fs/promises`-style client (`openRemoteFs` / `RemoteFs`), and optional `boxide-napi` loader |
| `@boxide/remote-exec` | [`js/packages/remote-exec/`](js/packages/remote-exec/) | Host process & PTY execution runtime (`ExecHost`) |
| `@boxide/protocol-rbep` | [`js/packages/protocol-rbep/`](js/packages/protocol-rbep/) | Runtime-agnostic RBEP v1 framing, sessions (`ClientSession`, `ServerSession`), and Protobuf types |

## Quickstart & Working Examples

### TypeScript / Node.js examples (`js/examples/`)

```sh
pnpm install && pnpm build

# Self-contained end-to-end examples:
node js/examples/client-exec-pty.mjs      # ClientSession.exec() & pty()
node js/examples/client-remote-fs.mjs     # openRemoteFs() / RemoteFs CRUD
node js/examples/mirror-host.mjs          # Bidirectional MirrorHost reverse streams
node js/examples/extensions-hook.mjs      # extensions negotiation & ExecHost onStart

# Standalone TCP / Unix socket server:
node js/examples/executor-server.mjs --root /tmp/boxide-dir --port 17788
```

### Rust server & client examples (`crates/boxide-rbep/examples/`)

```sh
# Terminal 1: Rust executor server (HostFs::serve + fs.watch + boxide-exec)
cargo run -p boxide-rbep --example executor-server -- \
  --root /tmp/boxide-dir \
  --listen 127.0.0.1:17788

# Terminal 2: Rust client running remote exec + FsClient operations
cargo run -p boxide-rbep --example client-exec-fs -- \
  --connect 127.0.0.1:17788 \
  --root /tmp/boxide-dir
```

### Benchmark (including Linux FUSE3 when `/dev/fuse` is available)

```sh
cargo run --release -p boxide-rbep --example bench
```

## Development

```sh
# Rust
cargo fmt --all -- --check
cargo clippy --workspace --tests --examples -- -D warnings
cargo test --workspace

# TypeScript
pnpm build && pnpm test:js && pnpm lint
node scripts/check-version-lockstep.mjs

# Protobuf
just proto-lint && just proto-gen
```

## License

Apache-2.0 — see [LICENSE](LICENSE).
