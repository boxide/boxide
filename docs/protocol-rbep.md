# RBEP v1 Protocol Reference

**RBEP v1** (Remote Boxide Exec Protocol, wire version `1.0`) is a transport-agnostic, multiplexed, credit-flow-controlled binary protocol carrying remote process/PTY execution and inode-based filesystem access over a single full-duplex connection.

Canonical Protobuf definitions live in [`proto/rbep/v1/`](../proto/rbep/v1/):

- [`session.proto`](../proto/rbep/v1/session.proto) — `Frame`, handshake (`Hello`/`Welcome`), `StreamOpen`, `Credit`, `StreamClose`, `Ping`/`Pong`, `StatusCode`, and optional gRPC `RbepService`.
- [`exec.proto`](../proto/rbep/v1/exec.proto) — `ExecStart`, `ExecAttach`, `ExecInput`, `ExecOutput` (`Started`, `stdout`, `stderr`, `Exited`, `Gap`, `signal_unsupported`).
- [`fs.proto`](../proto/rbep/v1/fs.proto) — `FsMount`, `FsMounted`, `FsRequest`, `FsResponse`, `FsAttr`, compound ops, and `FsPrefetchTree`.
- [`fs_event.proto`](../proto/rbep/v1/fs_event.proto) — `FsEventBatch`, `FsEvent`, `FsEventKind`, and `FsWatchControl`.

---

## §3. Handshake, Authentication & Extensions

Every session starts on **stream 0** with a two-frame handshake:

1. **Client → Server: `Hello`**
   - `versions`: Supported `(major, minor)` pairs, most preferred first (`1.0`).
   - `implementation`: `{ name, version }` for diagnostics.
   - `capabilities`: Requested capability strings (see [§7 Capabilities](#7-capabilities)).
   - `extensions`: Reverse-DNS extension keys the client understands (e.g. `com.example.trace`).
   - `token`: Opaque bytes verified by the server (`checkToken` / `ServerConfig::with_token`). Guards against misrouted connections on shared relays (§3.1).
   - `max_frame_bytes`: Largest encoded `Frame` the client accepts (`0` means the 1 MiB minimum).
2. **Server → Client: `Welcome`**
   - Picks a compatible `version` or terminates the session with `StatusCode.UNSUPPORTED`.
   - Validates `token` or terminates with `StatusCode.PERMISSION`.
   - Grants `capabilities` = intersection of requested and supported capabilities.
   - Grants `extensions` = intersection of client and server extension keys.
   - Reports `max_frame_bytes`, `term_grace_ms`, `hold_ms`, and `hold_buffer_bytes`.

### Extensions (`Frame.extensions`, `ExecStart.extensions`, `FsMount.extensions`)

Any `Frame`, `ExecStart`, or `FsMount` may carry an opaque `map<string, bytes> extensions` keyed by reverse-DNS identifiers. Peers only send negotiated keys and must ignore unknown keys.

---

## §4. Transport Framing, Streams, Flow Control & Liveness

### Wire Framing

- **Byte stream bindings (TCP, Unix socket, vsock, SSH, stdio):** Each `Frame` is prefixed with a **4-byte big-endian `uint32`** byte length followed by the Protobuf-encoded `Frame`.
- **WebSocket binding:** One or more length-prefixed `Frame`s per binary WebSocket message.
- **gRPC binding:** Bidirectional `RbepService.Session` stream carrying raw `Frame` messages without length prefixes.
- **Minimum frame limit:** `MIN_FRAME_BYTES = 1 MiB (1,048,576 bytes)`. Peers must reject oversized frames before allocating or acquiring flow-control credits.

### Stream Multiplexing & Directionality

- **Stream `0`** is reserved for session control (`Hello`, `Welcome`, session-level `Credit`, `Ping`, `Pong`, terminal `StreamClose`).
- **Odd stream IDs (`1, 3, 5, …`)** are opened by the **client** via `StreamOpen`.
- **Even stream IDs (`2, 4, 6, …`)** are opened by the **server** (reverse streams, used by `MirrorHost`).
- A stream ends when either peer sends `StreamClose { code, message }` for that stream ID, or when stream `0` closes.

### Credit Flow Control

RBEP uses byte-based receiver credits at two levels:

- **Per-stream credit:** Initial window = `1 × peer_max_frame_bytes` (`initialStreamCredit`).
- **Session-level credit:** Initial window = `2 × peer_max_frame_bytes` (`initialSessionCredit`).

Credited bytes are: `ExecInput.stdin` bytes, `ExecOutput.stdout`/`stderr` bytes, and the encoded Protobuf byte length of `FsRequest` and `FsResponse` messages. Control frames (`Hello`, `Welcome`, `StreamOpen`, `Credit`, `StreamClose`, `Ping`, `Pong`, `ExecStarted`, `ExecExited`, `WindowSize`, signals) consume `0` credit. Receivers replenish credits via `Credit { bytes }` frames on the stream and on stream `0` as data is consumed. Senders clamp incoming grants against overflow and preserve per-stream FIFO ordering.

### Liveness

After `Welcome`, peers exchange `Ping { seq }` / `Pong { seq }` on stream `0` every `15 s` (`PING_INTERVAL_MS` / `PING_INTERVAL`) and close the session after `3` missed pongs (`MISSED_PONGS`).

---

## §5. Exec & PTY Streams

Opening a stream with `StreamOpen.exec(ExecStart)`:

- **`argv`**: Command and arguments (`argv[0]` is the executable).
- **`cwd`**, **`env`**, **`clear_env`**: Working directory and environment handling.
- **`tty`**: Optional `WindowSize { rows, cols }`. When present (requires `exec.pty`), allocates a PTY and combines output onto `ExecOutput.stdout`. When omitted, runs piped with separate `stdout`/`stderr`.
- **`no_stdin`**: Closes stdin immediately when piped.

### Lifecycle

1. Server sends `ExecOutput.started(ExecStarted { pid, process })`.
2. Client may send `ExecInput`: `stdin` bytes, `stdin_eof`, `resize(WindowSize)`, or `signal` (POSIX name without `SIG` prefix, e.g. `"INT"`, `"TERM"`, `"KILL"`).
3. Server streams `ExecOutput`: `stdout`, `stderr`, optional `signal_unsupported`, optional negotiated `Frame.extensions`, and finally `ExecExited` (`code` or `signal`), followed by `StreamClose(OK)`.
4. **Termination without `exec.signals.posix`:** On hosts without full POSIX signal delivery (e.g. Windows), `TERM` waits up to `Welcome.term_grace_ms` before forcibly ending the process tree.
5. **Hold / Attach (`exec.hold`):** When supported (e.g. `boxide-exec`), `ExecStarted.process` carries a handle that a later `StreamOpen.attach(ExecAttach { process, offset })` can reattach to; evicted bytes are signaled with `ExecGap { from, to }`.

---

## §6. File Streams

Opening a stream with `StreamOpen.fs(FsMount)`:

- Client sends `FsMount { root, read_only, lock_mode, resume }`.
- Server replies with an `id = 0` `FsResponse.mounted(FsMounted)` (or `FsResponse.error(FsError)` + `StreamClose`).
- Every subsequent `FsRequest` carries a client-assigned non-zero `id`, matched by `FsResponse.id`. Requests execute concurrently and responses may arrive out of order.
- Unsolicited server-pushed `FsEventBatch` frames (`fs.watch`) arrive as `FsResponse { id: 0, body: events(...) }`.

### Wire Conventions (§6.2)

- **Root inode:** Always `ROOT_INO = 1`.
- **Names & symlink targets:** Raw `bytes` (arbitrary non-NUL bytes on POSIX; WTF-8 on Windows).
- **Errors:** Linux `errno` integers (`ENOENT = 2`, `EACCES = 13`, `EEXIST = 17`, `ENOTDIR = 20`, `EISDIR = 21`, `EINVAL = 22`, `EROFS = 30`, `ENOTEMPTY = 39`, etc.).
- **Open flags:** Linux `open(2)` bitmask (`O_RDONLY = 0`, `O_WRONLY = 1`, `O_RDWR = 2`, `O_CREAT = 0o100`, `O_EXCL = 0o200`, `O_TRUNC = 0o1000`, `O_APPEND = 0o2000`).
- **Permissions:** `FsAttr.perm` carries the `0o7777` mode mask.
- **Mount resume (§6.1):** When `fs.resume` is negotiated, `FsMounted.resume` holds an opaque token valid for `resume_ms` after disconnect; re-sending it in `FsMount.resume` restores open handles and inode mappings.

---

## §7. Capabilities

Capabilities are negotiated at session handshake (`Hello.capabilities` ∩ server capabilities → `Welcome.capabilities`) and refined per file mount in `FsMounted.capabilities`.

### Exec Capabilities

| Capability | Meaning |
| :--- | :--- |
| `exec` | Server can execute piped commands via `ExecStart` |
| `exec.pty` | Server can allocate interactive PTYs (`ExecStart.tty` + `ExecInput.resize`) |
| `exec.pgroup` | Processes start in their own process group so signals reach child trees |
| `exec.signals.posix` | Full POSIX signal delivery by name (`INT`, `TERM`, `HUP`, `KILL`, …) |
| `exec.hold` | Processes outlive dropped streams and support `ExecAttach` replay |

### Filesystem Capabilities

| Capability | Meaning |
| :--- | :--- |
| `fs` | Server supports read-only RBEP file mounts (`FsMount`) |
| `fs.write` | Server supports mutating file operations (`FsCreate`, `FsWrite`, `FsMkdir`, `FsUnlink`, `FsRename`, …) |
| `fs.case-sensitive` | Backing host mount is case-sensitive |
| `fs.symlink` | Server supports `FsSymlink` and `FsReadLink` |
| `fs.link` | Server supports hard links (`FsLink`) |
| `fs.rename-replace-open` | `FsRename` atomically replaces an open target file (POSIX / Windows `POSIX_SEMANTICS`) |
| `fs.locks` | Server supports remote advisory byte-range locks (`FsGetLock` / `FsSetLock`) |
| `fs.ownership` | Server allows `chown` (`FsSetAttr.uid` / `gid`) |
| `fs.mode-bits` | Server preserves POSIX permission bits (`FsSetAttr.mode`) |
| `fs.compound` | Server supports compound RPCs (`FsCreateAndWrite`) |
| `fs.prefetch-tree` | Server supports batched subtree/small-file warming (`FsPrefetchTree`) |
| `fs.watch` | Server pushes debounced `FsEventBatch` change notifications (`id = 0`) and honors `FsWatchControl` |
| `fs.resume` | Server retains dropped mount state for `resume_ms` so clients can resume via `FsMount.resume` |

> **Security invariant:** A server must never advertise a capability (such as `fs.watch` or `exec.pty`) unless the corresponding runtime handler is actually wired and active.
