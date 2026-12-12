# `boxide-fs` Architecture

`boxide-fs` is the cross-platform filesystem engine for RBEP v1: a host-side filesystem server (`server/`), composable middleware traits (`FsBackend` / `FsLayer`), symmetric framed transports (`FsTransport`), a multiplexed async RPC client (`client::FsClient`), a layered cache stack, and a Linux FUSE3 mount adapter (`client::fuse`).

---

## 1. Design Principles

1. **Private internals, curated public facade:** `#![warn(unreachable_pub)]` is enforced at crate root. Submodules (`server/`, `client/`, `wire`) expose only stable domain types; internal caches, lock tables, inode ledgers, and OS syscall shims remain `pub(crate)`.
2. **Builders over constructor explosion:** `HostFs::builder(root)`, `PathPolicy::builder()`, `MountOptions::new(target)`, and `CacheConfig::default()` keep optional knobs discoverable and non-breaking.
3. **Unified typed errors:** `boxide_fs::Error` + `#[non_exhaustive] ErrorKind` + `boxide_fs::Result<T>` unify OS errors, confinement failures, and RBEP wire `FsError` (`errno` round-trips).
4. **Transport agnosticism:** Both `HostFs::serve` and `FsClient::connect` operate over `FsTransport<Out, In>` (`ChannelTransport` for in-memory testing/embedding, `StreamTransport` for RBEP/TCP/vsock/gRPC streams).
5. **Fail-closed security:** `RootPolicy` canonicalizes allowed roots against symlinks and rejects absolute/rooted/UNC escapes; `PathPolicy` tracks all hardlink aliases per inode (`InodePaths`) and fails closed if path tracking cannot resolve an inode.

---

## 2. Module Layout

```text
crates/boxide-fs/src/
├── lib.rs                      # #![warn(unreachable_pub)] + curated flat facade
├── error.rs                    # Unified Error + ErrorKind + Result<T> + wire FsError conversion
├── wire.rs                     # Single source of truth: ROOT_INO, DEFAULT_MAX_IO_BYTES, errno, linux_flags, FileName
├── service.rs                  # Tower-style FsBackend, FsLayer, FsBackendExt traits
├── transport.rs                # FsTransport, ChannelTransport, StreamTransport
├── capabilities.rs             # FsCapabilities + rbep_cap constants (re-exported at root)
├── case_sensitivity.rs         # Non-destructive probe_case_sensitivity (re-exported at root)
├── root_policy.rs              # RootPolicy + RootPolicyError confinement (re-exported at root)
├── lock_table.rs               # Shared pub(crate) POSIX advisory byte-range lock table
├── sync.rs                     # Shared pub(crate) mutex poison-recovery helper
├── server/                     # Host-side RBEP v1 filesystem server
│   ├── mod.rs                  # HostFs facade & accessors
│   ├── builder.rs              # HostFsBuilder
│   ├── session.rs              # HostFs::serve (FsMounted handshake, concurrent dispatch, watch wiring)
│   ├── dispatch.rs             # FsRequest -> FsResponse dispatch
│   ├── prefetch.rs             # Batched PrefetchTree BFS
│   ├── single_file.rs          # Single-file mount isolation
│   ├── policy/                 # PathPolicy, PathPolicyBuilder, glob matcher, multi-link InodePaths
│   ├── watch/                  # Cross-platform notify watcher, SelfEchoFilter, debounce, WatchHandle
│   └── backend/
│       ├── mod.rs              # PlatformFs alias & shared helpers
│       ├── linux.rs            # LinuxFs (openat2 + RESOLVE_IN_ROOT + F_OFD_* locks)
│       ├── unix.rs             # UnixFs (openat + O_NOFOLLOW + dir-FD LRU + hybrid locks)
│       ├── posix_table.rs      # (dev, ino) inode table & Forget refcounting
│       ├── windows.rs          # WindowsFs (FILE_SHARE_DELETE + POSIX_SEMANTICS + NTFS FileId)
│       └── windows_ffi.rs      # Win32 FFI bindings
└── client/                     # Multiplexed RPC client, caches, and Linux FUSE3 adapter
    ├── mod.rs                  # Public client facade (FsClient, MountOptions, CacheConfig, exec_epoch, FUSE3)
    ├── config.rs               # MountOptions + CacheConfig builders
    ├── exec_epoch.rs           # Scoped exec-epoch invalidation log
    ├── rpc/
    │   ├── mod.rs              # FsClient RPC methods & reconnect constructors
    │   └── driver.rs           # Multiplexed demuxer loop + exponential-backoff reconnect
    ├── cache/                  # Platform-neutral caches (compile & test on Linux/macOS/Windows)
    │   ├── meta.rs             # MetadataCache (singleflight + sequence fencing)
    │   ├── negative.rs         # NegativeCache (ENOENT caching)
    │   ├── small_file.rs       # SmallFileCache (5 s default TTL -> 300 s with active fs.watch)
    │   ├── dir.rs              # DirCache + PrefetchGate
    │   ├── inode_ledger.rs     # Kernel nlookup refcounting & invalidation tracking
    │   ├── prefetch.rs         # 2-stage adaptive sequential read Prefetcher
    │   └── write_behind.rs     # Per-handle async WriteBehind pipeline with flush barriers
    └── fuse/                   # #[cfg(target_os = "linux")] Linux FUSE3 adapter
        ├── mod.rs              # BoxideFs async operations
        ├── attr.rs             # FsAttr <-> fuser::FileAttr conversion
        ├── bridge.rs           # impl fuser::Filesystem
        ├── events.rs           # FsEventBatch -> kernel/user-space cache invalidation
        ├── prefetch.rs         # Eager background PrefetchTree warming on mount
        ├── mount/              # MountGuard, spawn_mount, target prep, detach
        └── hybrid_tmp/         # Local tmpfs overlay for Unix sockets, FIFOs, and .so/.node libs
```

---

## 3. Caching & Push Invalidation Flow

```mermaid
flowchart TB
  Kernel["Linux Kernel VFS / FUSE3"] --> Bridge["FuserBridge (client::fuse::bridge)"]
  Bridge --> BoxideFs["BoxideFs Async Handlers"]
  BoxideFs --> Caches["MetadataCache / NegativeCache / DirCache / SmallFileCache"]
  BoxideFs --> Pipelines["Sequential Prefetcher & WriteBehind"]
  BoxideFs --> Hybrid["Hybrid /tmp Overlay (sockets, FIFOs, .so/.node)"]
  Caches --> Rpc["FsClient (multiplexed RPC + reconnect)"]
  Pipelines --> Rpc
  Rpc <-->|"FsTransport (RBEP v1 / TCP / vsock / gRPC)"| Serve["HostFs::serve"]
  Serve --> Policy["RootPolicy + PathPolicy (InodePaths)"]
  Policy --> Backend["PlatformFs (LinuxFs / UnixFs / WindowsFs)"]
  Watcher["HostFsWatcher + SelfEchoFilter"] -.->|"FsEventBatch (id = 0)"| Rpc
  Rpc -.->|"FsEventBatch invalidation"| Caches
```

### Key Performance Mechanisms

- **Compound RPCs & `PrefetchTree`:** Reduces round trips by combining create+write (`FsCreateAndWrite`) and warming directory subtrees + small files in batched requests (`FsPrefetchTree`).
- **Push-based invalidation (`fs.watch`):** When `HostFs::serve` attaches `HostFsWatcher` on a writable directory mount, debounced `FsEventBatch` frames invalidate stale entries in both user-space caches and the Linux kernel, allowing `SmallFileCache` and attr/entry TTLs to extend up to `300 s` (`CacheConfig::DEFAULT_WATCHED_TTL`).
- **Self-echo suppression:** `SelfEchoFilter` prevents mutations performed through `HostFs` itself from triggering redundant invalidation storms back to the same client.
- **Hybrid `/tmp` overlay:** Keeps latency-sensitive and FUSE-incompatible artifacts (Unix domain sockets, named pipes, ELF `.so` / `.node` shared libraries, plus optional `hybrid_tmp_local_prefixes`) on local tmpfs while sharing regular files with the host.

---

## 4. Public API Summary

See [`docs/api/rust.md`](api/rust.md) for the complete symbol table, builder methods, and `MountOptions` / `CacheConfig` reference, and [`crates/boxide-rbep/examples/executor-server.rs`](../crates/boxide-rbep/examples/executor-server.rs) for wiring `HostFs::serve` onto an RBEP v1 stream.
