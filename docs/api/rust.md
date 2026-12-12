# Rust API Reference

The `boxide` Cargo workspace contains five crates layered strictly downward (`boxide-proto` at the base):

| Crate | Purpose |
| :--- | :--- |
| [`boxide-rbep`](#1-boxide-rbep--session-multiplexer) | Transport-agnostic RBEP v1 session multiplexer over `AsyncRead + AsyncWrite` |
| [`boxide-exec`](#2-boxide-exec--pty--pipe-process-host) | Cross-platform PTY & pipe process host with replay, VT100 redraw, detach/reattach, and capacity pools |
| [`boxide-fs`](#3-boxide-fs--host-fs-rpc-client--linux-fuse3) | Cross-platform `HostFs` server, `RootPolicy`/`PathPolicy`, `FsClient`, layered caches, and Linux FUSE3 mount |
| [`boxide-proto`](#4-boxide-proto--wire-types) | Generated `prost` wire types for `rbep.v1` |
| [`boxide-napi`](#5-boxide-napi--nodejs--bun-addon) | `napi-rs` `cdylib` exposing `boxide-fs` to `@boxide/remote-fs` |

Run `cargo doc --workspace --no-deps --open` locally to browse full generated rustdoc with cross-links.

---

## 1. `boxide-rbep` — Session Multiplexer

Top-level facade (`boxide_rbep::*`):

| Symbol | Role |
| :--- | :--- |
| `Session` | Connected full-duplex session handle |
| `Hello` | Client handshake builder (`Hello::new()`, `.with_token()`, `.with_capabilities()`, `.with_extensions()`, `.with_implementation()`, `.with_max_frame_bytes()`) |
| `ServerConfig` | Server handshake builder (`ServerConfig::new()`, `.with_token()`, `.with_capabilities()`, `.with_extensions()`, `.with_implementation()`, `.with_max_frame_bytes()`, `.with_incoming_stream_buffer()`) |
| `Stream` | Bidirectional stream (`sender: StreamSender`, `receiver: StreamReceiver`, `into_split()`) |
| `StreamSender` | Credit-aware frame sender (`send(body)`, `send_with_extensions(body, ext)`, `close(code, msg)`) |
| `StreamReceiver` | Auto-crediting frame receiver (`recv().await`) |
| `IncomingStream`, `IncomingStreams` | Remote-opened stream descriptor (`id`, `open: rbep::stream_open::Kind`, `stream: Stream`) and `futures_util::Stream` adapter |
| `SessionError` | `#[non_exhaustive]` error enum for transport, decode, refusal, protocol, and terminal shutdown failures |
| `DEFAULT_CAPABILITIES`, `DEFAULT_INCOMING_STREAM_BUFFER` | Standard capability list and incoming queue depth |

### Key `Session` Methods

- `Session::connect(io, hello).await -> Result<Session, SessionError>`
- `Session::accept(io, config).await -> Result<Session, SessionError>`
- `session.open_exec(ExecStart)` / `session.open_attach(ExecAttach)` / `session.open_fs(FsMount)` / `session.open(StreamOpen)` -> `Result<Stream, SessionError>`
- `session.accept_stream().await -> Result<IncomingStream, SessionError>`
- `session.incoming_streams() -> IncomingStreams` (or `session.reject_incoming_streams()` for client-only peers)
- `session.welcome()` / `session.capabilities()` / `session.extensions()`
- `session.ended().await` and `session.close(StatusCode, reason)`

---

## 2. `boxide-exec` — PTY & Pipe Process Host

Top-level facade (`boxide_exec::*`):

| Symbol | Role |
| :--- | :--- |
| `Host`, `RETENTION` | Process registry (`Host::default()`, `spawn`, `spawn_with_capacity`, `get`, `list`, `end_run`, `shutdown`) |
| `Spec` | Launch configuration (`Spec::new(argv)`, `.cwd()`, `.env()`, `.envs()`, `.clear_env()`, `.tty(rows, cols)`, `.no_stdin()`, `.run_id()`, `.search_path_if_missing()`) |
| `Proc` | Managed process handle (`id`, `pid`, `title`, `last_activity_ms`, `program_status`, `subscribe`, `join`, `send`, `send_input`, `wait`, `exit`) |
| `Subscription`, `Live`, `Subscriber` | Replayed `past` events + live broadcast stream (`RecvError`, `TryRecvError`) |
| `Client` | Interactive seat handle arbitrating PTY window size across attached clients |
| `Capacity`, `OnFull` | Named concurrency pools (`Capacity::reject(name, max)`, `Capacity::wait(name, max)`) |
| `ProgramStatus`, `ProgramState`, `BlockedKind` | OSC 7501 structured terminal program status tracking |
| `Input`, `Output`, `Event`, `Exit`, `TermFallback`, `FALLBACK_TERM` | Process I/O, exit representation, and terminfo fallback |
| `signals` | `pub mod signals` for POSIX signal name parsing and shell exit-code mapping |
| `Error` | `#[non_exhaustive]` validation, admission, and spawn error enum |

### Notes on Process Lifetime & Security

- Processes belong to the `Host`, not to an individual RBEP stream. Subscribers can detach and reattach with replay or VT100 screen redraw until post-exit `RETENTION` expires.
- `OSC7577_TOKEN` is scrubbed from inherited/spawned environments automatically.

---

## 3. `boxide-fs` — Host FS, RPC Client & Linux FUSE3

`boxide-fs` keeps internal caches and OS syscall backends strictly `pub(crate)` behind four clean public surfaces:

### Crate Root (`boxide_fs::*`)

- **Composable service traits:** `FsBackend`, `FsLayer<B>`, `FsBackendExt::layer` (Tower-style middleware for wrapping `HostFs`).
- **Transports:** `FsTransport<Out, In>`, `ChannelTransport` (`ChannelTransport::pair(buf)`, `ClientTransport`, `ServerTransport`), `StreamTransport` (adapts any outbound `mpsc::Sender` + inbound fallible `futures_util::Stream`, such as an RBEP `Stream` or gRPC stream).
- **Confinement & Capabilities:** `RootPolicy`, `RootPolicyError`, `FsCapabilities`, `rbep_cap`, `probe_case_sensitivity`.
- **Errors:** Unified `Error`, `#[non_exhaustive] ErrorKind`, `Result<T>`, and `HostFsError` alias.

### Server Module (`boxide_fs::server::*`)

- **`HostFs::builder(root)` -> `HostFsBuilder`**:
  - `.writable(bool)` — Enable mutations (default read-only)
  - `.root_policy(RootPolicy)` — Confine root resolution within allowed directories
  - `.policy(PathPolicy)` — Enforce exclude and read-only path rules (hardlink-aware, fail-closed)
  - `.lock_mode(v1::FsLockMode)` — `Local` or `Remote` POSIX advisory byte-range locks
  - `.build() -> Result<HostFs>`
- **`HostFs::open_mount(mount: &v1::FsMount) -> Result<HostFs>`** — Opens directly from a wire `FsMount`.
- **`HostFs::serve(mount_req, transport, open_fs).await -> Result<()>`** — **Recommended production driver.** Emits the initial `id = 0` `FsMounted` frame, starts the cross-platform `HostFsWatcher` on writable directory mounts (advertising `fs.watch` and honoring `FsWatchControl`), and dispatches incoming `FsRequest`s concurrently onto Tokio tasks.
- **`PathPolicy::builder()` -> `PathPolicyBuilder`**:
  - `.exclude(patterns)` — Hides matching paths from lookup, `readdirplus`, and `PrefetchTree`
  - `.read_only(patterns)` — Rejects mutations with `EROFS`
  - `.build() -> Result<PathPolicy>`
- **`WatchHandle`** — Handle for host-side filesystem change notifications.

### Client & Linux FUSE3 Module (`boxide_fs::client::*`)

- **`FsClient`** (alias `FsRpcClient`):
  - `FsClient::connect(transport).await -> Result<(v1::FsMounted, Arc<FsClient>)>` — Reads `FsMounted` handshake and starts the demuxer loop.
  - `FsClient::from_transport(transport)` / `FsClient::from_stream(tx, rx)` — Wraps an already-mounted stream.
  - `FsClient::with_connector(tx, rx, connector, reconnect_window)` — Transparent exponential-backoff reconnection across transient disconnects (`DEFAULT_RECONNECT_WINDOW = 120s`).
  - Typed async RPCs: `lookup`, `getattr`, `setattr`, `readdirplus`, `open`, `read`, `write`, `create`, `create_and_write`, `release`, `flush`, `fsync`, `mkdir`, `unlink`, `rmdir`, `rename`, `symlink`, `readlink`, `link`, `statfs`, `get_lock`, `set_lock`, `prefetch_tree`, `forget`, `watch_control`, `recv_events`, `cancel`.
- **`MountOptions` & `CacheConfig`**:
  - `MountOptions::new(target)` with chainable `.executor()`, `.source()`, `.writable()`, `.lock_mode()`, `.owner(uid, gid)`, `.allow_other()`, `.cache(CacheConfig)`, `.hybrid_tmp(bool)`, `.hybrid_tmp_dir(path)`, `.hybrid_tmp_local_prefixes(...)`, `.exec_epoch_path(path)`, `.fs_name(name)`, `.case_insensitive(bool)`, `.watch_supported(bool)`.
  - `CacheConfig::default()` with `.attr_ttl()`, `.entry_ttl()`, `.negative_ttl()`, `.small_file_cache()`, `.write_behind()`, `.prefetch()`, `.max_io_bytes()`.
  - **Linux FUSE3 (`#[cfg(target_os = "linux")]`):** `MountOptions::mount_fuse(transport).await -> anyhow::Result<MountGuard>`, `spawn_mount(client, mounted, opts)`, `BoxideFs`, `detach(target)`.
- **Exec-epoch helpers:** `EXEC_EPOCH_PATH`, `init_exec_epoch`, `record_exec_epoch`, `bump_exec_epoch`, `FS_TTL_ENV` (`BOXIDE_FS_TTL`), `parse_ttl_secs`, `is_absent_remote_mount`.

### Wire Module (`boxide_fs::wire::*`)

Single source of truth for `ROOT_INO` (`1`), `DEFAULT_MAX_IO_BYTES`, `errno::*` (Linux wire errno constants), and `linux_flags::*` (`O_RDONLY`, `O_WRONLY`, `O_RDWR`, `O_CREAT`, `O_EXCL`, `O_TRUNC`, `O_APPEND`).

---

## 4. `boxide-proto` — Wire Types

- `boxide_proto::RBEP_PROTOCOL_VERSION: (u32, u32)` = `(1, 0)`
- `boxide_proto::rbep::v1::*` — All `prost`-generated messages and enums (`Frame`, `Hello`, `Welcome`, `StreamOpen`, `ExecStart`, `ExecInput`, `ExecOutput`, `FsMount`, `FsMounted`, `FsRequest`, `FsResponse`, `FsEventBatch`, …).

---

## 5. `boxide-napi` — Node.js / Bun Addon

Internal `cdylib` crate compiled into prebuilt `@boxide/remote-fs-<target>` binaries via `@napi-rs/cli`:

- `fsCapabilities(dir?: string): JsFsCapabilities`
- `isPathCaseSensitive(dir: string): boolean`
- `resolveRoot(allowedRoots: string[], requested: string): string`
- `NativeHostFs.open(options: NativeHostFsOptions)` — `mountedReply()`, `handleRequest(bytes)`, `handleRequestAsync(bytes)`, `startWatch()`, `nextWatchEvent()`, `applyWatchControl(enabled, debounceMs)`, `close()`.
