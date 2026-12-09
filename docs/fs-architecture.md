# `boxide-fs` Architecture, Naming & Public API Specification

**Status**: Proposed specification (backed by primary-source survey of `apache/opendal`, `cberner/fuser`, `cloud-hypervisor/fuse-backend-rs`, `bytecodealliance/cap-std`, `rustfs/rustfs`, and a full audit of `crates/boxide-fs`)
**Scope**: Module layout, Rust visibility/naming conventions, deduplication targets, and the exact public API surface of `boxide-fs` (designed to extract cleanly into `boxide/f3` with zero breaking changes).

---

## 1. Primary-Source Survey: How Production Rust FS Crates Are Structured

| Crate | Module Style | Visibility & Facade Pattern | Key Structural & Naming Patterns |
| --- | --- | --- | --- |
| **`apache/opendal`** (`core/core`, `core/services/fs`) | `mod.rs` for core dirs; flat leaf files inside `services/fs/src/` (`lib.rs`, `config.rs`, `backend.rs`, `core.rs`, `reader.rs`, `writer.rs`, `lister.rs`, `deleter.rs`) | `#![deny(missing_docs)]`; **private** `mod types; pub use types::*;` flat at root; SPI/extension layer explicitly quarantined in `pub mod raw;`; every impl module in `services/fs` is private | `FsConfig` (`#[non_exhaustive]`, `Default`, `Serialize`/`Deserialize`) + `FsBuilder` (noun setters without `set_`) + cheap-`Clone` `FsBackend(Arc<FsCore>)`; `Error` + `#[non_exhaustive] ErrorKind` + `pub type Result<T, E = Error>`; `Copy` `Capability` with `.with_*` builders; top-to-bottom readability |
| **`cberner/fuser`** (`src/`) | Flat top-level files + `mod.rs` for `ll/` and `mnt/` | `#![warn(unreachable_pub)]`; **all** internal modules private (`mod channel; mod ll; mod mnt; mod reply; mod request; mod session;`) + flat `pub use` facade at `lib.rs` | Strict separation of wire ABI (`ll/`), mount lifecycle (`mnt/` + `Session` / `BackgroundSession` / `SessionUnmounter`), request dispatch (`request.rs`), and callback trait (`Filesystem`) |
| **`cloud-hypervisor/fuse-backend-rs`** (`crates/fuse-backend-passthrough`) | Strictly `mod.rs` in subdirs (`abi/mod.rs`, `api/mod.rs`, `os/{linux,macos}/mod.rs`) | Leaf crate keeps all submodules private (`mod config; mod inode_store; mod os; mod sync_io;`) and `pub use`s only `Config`, `CachePolicy`, `PassthroughFs`; OS syscall shims are `pub(crate) use` | Splits `lib.rs` (struct + maps + lifecycle) from `inode_store.rs` (inode table), `sync_io.rs` (`impl FileSystem` handlers), and `os/{linux,macos}/` (isolated syscalls so callers need zero `#[cfg]`) |
| **`bytecodealliance/cap-std`** (`cap-std`, `cap-primitives`) | Strictly `mod.rs`; flat one-op-per-file in `cap-primitives/src/fs/` | Capability handles (`Dir`, `File`) at public layer; OS backends (`rustix::fs::*` / `windows::fs::*`) behind `pub(crate) use` + uniform `*_impl` internal interface | Capability enforcement by construction (`File` has no ambient `open`); explicit ambient escapes; `#[cfg(racy_asserts)]` invariant checks |
| **`rustfs/rustfs`** (`filemeta`, `storage-api`, `ecstore`) | `mod.rs` for major subsystems; `foo.rs` + `foo/` in nested mods (noted hybrid friction) | Small domain crates: private `mod`s + flat `pub use` at `lib.rs`. Large engine crates (`ecstore`): private `mod`s + explicit `pub mod api;` facade | Layered errors: `thiserror::Error` + `Result<T>` per crate, plus `Copy` `StorageErrorCode` for wire/cross-crate classification with `conversion_roundtrip_tests.rs` |

### Five Concrete Rules Adopted for `boxide-fs`

1. **Enforce `#![warn(unreachable_pub)]`** (from `fuser`) so internal helpers inside `pub(crate)` modules can never silently accumulate dead `pub` modifiers.
2. **One module style everywhere**: use `mod.rs` for multi-file subsystems (`server/`, `client/`, `client/cache/`, `client/fuse/`) and flat `.rs` files for leaves — never mix `host_fs.rs + host_fs/` with `client/mod.rs`.
3. **Private submodules + curated facade** (universal across all 5 repos):
   - Crate root (`lib.rs`) re-exports only the small, stable public API.
   - Internal caches, ledgers, syscall backends, and protocol helpers are strictly `pub(crate)`.
   - Never use `#[allow(clippy::module_inception)]` (eliminate `client::client`).
4. **Builder/Config over constructor explosion** (from `opendal`): replace `HostFs`'s 6 conflicting constructors with a single `HostFsBuilder` / `HostFs::builder(root)` + `HostFs::open_mount(mount)` returning one unified `Result<HostFs, Error>`.
5. **Typed errors + shared wire constants** (from `opendal` + `rustfs`): replace ad-hoc string-matching (`is_absent_remote_mount`) and 5-way error mixing (`HostFsError`, `std::io::Error`, `v1::FsError`, `i32`, `anyhow::Error`) with a unified `Error` + `#[non_exhaustive] ErrorKind` (convertible to/from `v1::FsError` and Linux wire `errno`).

---

## 2. Current `boxide-fs` Audit Findings (What Needs Cleanup)

From auditing all 22 files (16,649 LOC) in `crates/boxide-fs/src/`:

1. **Oversized files**:
   - `client/fuse.rs` (**3,164 LOC**) mixes 10 concerns: `SmallFileCache`, `InodeLedger`, `PrefetchGate`, `DirCache`, `LocalLockTable`, `spawn_metadata_prefetch`, internal reply DTOs, `BoxideFs` async ops, `FuserBridge` (`impl fuser::Filesystem`), `MountGuard`/`spawn_mount`, and 386 lines of tests.
   - `host_fs.rs` (**1,413 LOC**) mixes 6 concerns: wire `errno`/`linux_flags`, `FileName`, OS-to-Linux errno mapping, `AdvisoryLockTable`, `HostFs` lifecycle/streaming, and RPC dispatch + `PrefetchTree` BFS.
2. **Accidental `pub` leakage**:
   - `capabilities`, `case_sensitivity`, `confinement`, `host_fs::policy` are exposed as `pub mod` even though their types are already re-exported at the crate root (duplicate import paths).
   - `client/mod.rs` exposes 5 internal cache/pipeline modules as `pub mod` (`meta_cache`, `neg_cache`, `prefetch`, `write_behind`, `exec_epoch`).
   - `host_fs/watch.rs` and `client/hybrid_tmp.rs` are `pub(crate)` modules containing ~30 items marked `pub`.
3. **Code duplication**:
   - **POSIX advisory byte-range lock table**: `host_fs::AdvisoryLockTable` (~157 LOC) and `client/fuse::LocalLockTable` (~162 LOC) implement the exact same interval-overlap and range-splitting algorithm.
   - **Wire constants**: `ROOT_INO` defined in both `host_fs.rs` and `hybrid_tmp.rs`; `EIO`/`EPROTO` redefined in `client/client.rs`; `S_IF*` bits local to `hybrid_tmp.rs`.
   - **Filename validation & `io::Error` -> Linux errno**: duplicated between `host_fs.rs` and `hybrid_tmp.rs`.
   - **Mutex poison recovery**: `.unwrap_or_else(|e| e.into_inner())` repeated **115 times** across 7 files, while 4 other files use `.expect("poisoned")`.
   - **Policy readdir filtering**: duplicated verbatim between `Readdirplus` and `PrefetchTree` in `host_fs.rs`.
4. **Naming & constructor inconsistencies**:
   - 6 overlapping `HostFs` constructors mixing `read_only: bool` (`new`, `with_confinement` -> `HostFsError`) with `writable: bool` (`open`, `open_with_policy` -> `v1::FsError`).
   - Duplicate/non-idiomatic accessors: `root()` vs `root_path()`, `read_only()` vs `writable()` (neither uses `is_*`), `case_insensitive()` (opposite polarity to `FsCapabilities::case_sensitive`), `MetadataCache::get_attr()` (non-idiomatic `get_` prefix).
   - Backend struct names: `linux::PassthroughFs` vs `unix::UnixFs` vs `windows::WindowsFs`.
   - Module inception: `boxide_fs::client::client::FsRpcClient`.

---

## 3. Target Module Tree

```text
crates/boxide-fs/src/
├── lib.rs                    # #![warn(unreachable_pub)] + curated flat facade
├── error.rs                  # Unified Error + ErrorKind + Result<T> + wire FsError conversion
├── wire.rs                   # Single source of truth: ROOT_INO, DEFAULT_MAX_IO_BYTES, errno, linux_flags, FileName
├── lock_table.rs             # Shared pub(crate) POSIX advisory byte-range lock table (replaces both duplicates)
├── sync.rs                   # Shared pub(crate) mutex lock helper (replaces 115x unwrap_or_else)
├── capabilities.rs           # FsCapabilities + rbep_cap (private mod, re-exported at root)
├── case_sensitivity.rs       # probe_case_sensitivity (private mod, re-exported at root)
├── confinement.rs            # RootConfinement + ConfinementError (private mod, re-exported at root)
├── server/                   # Host-side RBEP v1 filesystem server
│   ├── mod.rs                # HostFs, HostFsBuilder, serve_stream, FsWatchControl
│   ├── dispatch.rs           # FsRequest -> FsResponse dispatch, single-file mount isolation, PrefetchTree BFS
│   ├── policy.rs             # PathPolicy + InodePaths
│   ├── watch.rs              # Cross-platform notify watcher + SelfEchoFilter + debounce
│   ├── backend/
│   │   ├── mod.rs            # PlatformFs alias + shared Unix/errno helpers
│   │   ├── linux.rs          # LinuxFs (openat2 + F_OFD_*)
│   │   ├── unix.rs           # UnixFs (openat + O_NOFOLLOW + dir-FD LRU + hybrid locks)
│   │   └── windows.rs        # WindowsFs (FILE_SHARE_DELETE + POSIX_SEMANTICS + NTFS FileId)
│   └── tests.rs
└── client/                   # FUSE3 client, RPC session, and platform-neutral caching stack
    ├── mod.rs                # Curated public client facade (no client::client)
    ├── rpc.rs                # FsRpcClient + SessionConnector reconnect loop
    ├── exec_epoch.rs         # Scoped exec-epoch marker & cursor
    ├── cache/                # Pure pub(crate) caches & ledgers (compile & test on macOS/Linux/Windows)
    │   ├── mod.rs
    │   ├── meta.rs           # MetadataCache (attr(), lookup(), singleflight, seq fencing)
    │   ├── negative.rs       # NegativeCache
    │   ├── small_file.rs     # SmallFileCache (extracted from fuse.rs)
    │   ├── dir.rs            # DirCache + PrefetchGate (extracted from fuse.rs)
    │   ├── inode_ledger.rs   # InodeLedger (nlookup refcounting + kernel invalidation)
    │   ├── prefetch.rs       # Prefetcher (2-stage adaptive sequential window)
    │   └── write_behind.rs   # WriteBehind (per-handle async pipeline + flush barrier)
    ├── fuse/                 # #[cfg(target_os = "linux")] Linux FUSE3 adapter
    │   ├── mod.rs            # BoxideFs async handlers + spawn_metadata_prefetch
    │   ├── bridge.rs         # impl fuser::Filesystem for FuserBridge
    │   ├── mount.rs          # MountGuard, spawn_mount, mount_with_stream, target::prepare, detach
    │   ├── hybrid_tmp.rs     # Hybrid /tmp local tmpfs + remote overlay
    │   └── tests.rs          # Live /dev/fuse integration tests
    └── tests.rs              # Cross-platform client + cache unit tests
```

---

## 4. Exact Public API Surface (Before vs. After)

### Crate Root (`boxide_fs::*`)

| Symbol | Status | Notes |
| --- | --- | --- |
| `HostFs`, `HostFsBuilder`, `PathPolicy` | `pub use` at root | Keep `HostFs::new(root, read_only)` & `with_confinement(...)` for backward compat with existing callers; add `HostFs::builder(root)` and unify `open_mount` |
| `Error`, `ErrorKind`, `Result` (plus `HostFsError` type alias if needed) | `pub use` at root | Unified error type with `.kind()`, `.wire_errno()`, `From<v1::FsError>` |
| `RootConfinement`, `ConfinementError` | `pub use` at root | Unchanged (`boxide-napi` compatible) |
| `FsCapabilities`, `rbep_cap`, `probe_case_sensitivity` | `pub use` at root | Unchanged (`boxide-napi` compatible) |
| `ROOT_INO`, `DEFAULT_MAX_IO_BYTES` | `pub use` at root | Re-exported from `wire` |
| `pub mod wire` | `pub mod` | Exposes `errno` and `linux_flags` in one place |
| `pub mod server` | `pub mod` | Exposes `HostFs`, `HostFsBuilder`, `PathPolicy` |
| `pub mod client` | `pub mod` | Exposes `FsRpcClient`, `SessionConnector`, `ConnectedSession`, `SessionResponseStream`, `DEFAULT_RECONNECT_WINDOW`, `MountConfig`, `FS_TTL_ENV`, `parse_ttl_secs`, `EXEC_EPOCH_PATH`, `init_exec_epoch`, `record_exec_epoch`, `bump_exec_epoch`, and on Linux: `BoxideFs`, `MountGuard`, `spawn_mount`, `mount_with_stream`, `detach` |

### Accessor & Naming Normalization (Rust API Guidelines)

| Before | After | Reason |
| --- | --- | --- |
| `boxide_fs::client::client::FsRpcClient` | `boxide_fs::client::FsRpcClient` | Eliminates `module_inception` |
| `HostFs::root()` + `HostFs::root_path()` | `HostFs::root()` | Remove duplicate accessor |
| `HostFs::read_only()` + `HostFs::writable()` | `HostFs::is_read_only()` (keep `is_writable()` only if needed) | Standard Rust `is_*` boolean naming |
| `HostFs::case_insensitive()` | `HostFs::is_case_sensitive()` | Matches `FsCapabilities::case_sensitive` polarity & `is_*` convention |
| `HostFs::handle_request(&req)` vs `HostFs::handle(req)` | `HostFs::handle_sync(&req)` / `HostFs::handle(req)` (or keep `handle_request` for sync) | Clear sync/async distinction |
| `MetadataCache::get_attr(...)` | `MetadataCache::attr(...)` | Drop non-idiomatic `get_` prefix |
| `linux::PassthroughFs` / `unix::UnixFs` / `windows::WindowsFs` | `linux::LinuxFs` / `unix::UnixFs` / `windows::WindowsFs` | Uniform backend naming |
| `client::is_absent_remote_mount(&anyhow::Error)` | `err.kind() == ErrorKind::NotFound` | Typed error check instead of string matching |

### Strictly `pub(crate)` (Hidden from External Callers)

- `capabilities`, `case_sensitivity`, `confinement` modules (their types are flat-exported at crate root; no duplicate paths)
- `lock_table`, `sync`, `wire::FileName`
- `server::{backend, dispatch, watch}`
- `client::cache::*` (`MetadataCache`, `NegativeCache`, `SmallFileCache`, `DirCache`, `InodeLedger`, `Prefetcher`, `WriteBehind`)
- `client::fuse::{bridge, hybrid_tmp, mount}` (only `BoxideFs`, `MountGuard`, `spawn_mount`, `mount_with_stream`, `detach` are re-exported from `client`)

---

## 5. Verification Plan When Executing This Refactor

1. Preserve 100% compatibility with `crates/boxide-napi/src/lib.rs` (`use boxide_fs::{FsCapabilities, RootConfinement, probe_case_sensitivity};`).
2. Add `#![warn(unreachable_pub)]` to `crates/boxide-fs/src/lib.rs` and verify `cargo clippy --workspace --tests -- -D warnings` produces **0 warnings** on **macOS**, **Linux** (including live `/dev/fuse` tests), and **Windows**.
3. Keep all 71+ macOS tests, 76+ Linux tests (including live FUSE3), and Windows tests passing with zero behavioral regressions.
