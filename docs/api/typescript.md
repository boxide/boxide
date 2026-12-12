# TypeScript API Reference

`boxide` ships four workspace packages. Most applications only need to install the umbrella package **`boxide`**, which re-exports everything from `@boxide/protocol-rbep`, `@boxide/remote-exec`, and `@boxide/remote-fs` alongside `ExecutorServer` and `MirrorHost`.

```sh
pnpm add boxide
```

| Package | When to Import Directly |
| :--- | :--- |
| `boxide` | Default choice: full client + server + mirror SDK |
| `@boxide/protocol-rbep` | Runtime-agnostic environments (browser, edge, worker) needing `ClientSession`, `ServerSession`, framing, and Protobuf types with zero Node.js `fs`/`child_process` dependencies |
| `@boxide/remote-exec` | Building a custom server that only executes processes/PTYs (`ExecHost`) |
| `@boxide/remote-fs` | Building a custom server or filesystem-only client (`FsHost`, `openRemoteFs`, `RemoteFs`, native addon loader) |

---

## 1. Client Session & Exec / PTY (`@boxide/protocol-rbep` / `boxide`)

### `new ClientSession(options: ClientSessionOptions)`

Client side of an RBEP v1 session over any byte or message transport. Opens odd stream IDs (`1, 3, 5, …`) and can optionally accept reverse even stream IDs (`2, 4, 6, …`) from the server via `onStreamOpen`.

| Option | Type | Required | Description |
| :--- | :--- | :---: | :--- |
| `capabilities` | `string[]` | Yes | Capabilities to request in `Hello` (e.g. `['exec', 'exec.pty', 'exec.pgroup', 'exec.signals.posix', 'fs', 'fs.write']`) |
| `token` | `Uint8Array` | Yes | Session authentication token sent in `Hello.token` |
| `implementation` | `{ name: string; version: string }` | Yes | Client metadata sent in `Hello.implementation` |
| `write` | `(bytes: Uint8Array) => void` | Yes | Sends encoded frame bytes onto the underlying transport |
| `end` | `() => void` | Yes | Half-closes or closes the underlying transport when the session finishes |
| `extensions` | `string[]` | No | Reverse-DNS extension keys this client understands |
| `maxFrameBytes` | `number` | No | Max frame size this client accepts (clamped to `>= MIN_FRAME_BYTES`, 1 MiB) |
| `onStreamOpen` | `(open: StreamOpen, context: StreamContext) => StreamHandler` | No | Accepts reverse streams opened by the server (pass `createMirrorHandler(...)` for mirroring) |
| `onClose` | `(reason: { code: StatusCode; message: string }) => void` | No | Invoked once when the session ends |

**Feeding incoming transport data:**

- `session.data(chunk: Uint8Array)`: Feed arbitrary chunks from a stream transport (TCP, Unix socket, stdio). Buffers partial frames internally.
- `session.message(bytes: Uint8Array)`: Feed a complete binary message from a message transport (WebSocket).
- `session.transportEnded()`: Notify the session that the underlying transport closed or errored.

**Lifecycle & properties:**

- `session.connect(): Promise<Welcome>` — Sends `Hello` on stream `0` and resolves with `Welcome`. Idempotent if called repeatedly.
- `session.welcome: Welcome | undefined` — Negotiated `Welcome` message after connect.
- `session.extensions: ReadonlySet<string>` — Extension keys granted during handshake (`Hello.extensions ∩ Server.extensions`).
- `session.close(code = StatusCode.OK, message = '')` — Gracefully closes the session.

**Opening streams:**

- `session.exec(argv: string[], options?: ExecOptions): ExecProcess` — High-level piped process with Web Streams I/O and credit backpressure.
- `session.pty(argv?: string[], options?: PtyOptions): PtySession` — High-level interactive PTY session with `resize()`.
- `session.openExec(start, handlers): ExecStreamHandle` — Low-level callback-based exec stream.
- `session.openFs(mount, handlers?): FsStreamHandle` — Low-level inode-based file stream (prefer `openRemoteFs()` for path-based I/O).

### `ExecOptions` & `ExecProcess`

```ts
interface ExecOptions {
  clearEnv?: boolean;
  cwd?: string;
  env?: Record<string, string>;
  extensions?: Record<string, Uint8Array>;
  noStdin?: boolean;
}
```

| Member | Type | Description |
| :--- | :--- | :--- |
| `id` | `number` | Stream ID on the session |
| `started` | `Promise<ExecStartedInfo>` | Resolves with `{ pid: bigint, process: string }` once spawned |
| `stdout` | `ReadableStream<Uint8Array>` | Pull-based stdout stream (drives RBEP credit replenishment) |
| `stderr` | `ReadableStream<Uint8Array>` | Pull-based stderr stream |
| `stdin` | `WritableStream<Uint8Array>` | Writable stdin stream |
| `write(data)` | `(Uint8Array \| string) => Promise<void>` | Convenience helper to write stdin bytes |
| `eof()` | `() => Promise<void>` | Half-closes remote stdin (`stdin_eof`) |
| `signal(name)` | `(string) => Promise<void>` | Sends POSIX signal name without `SIG` prefix (e.g. `'INT'`, `'TERM'`, `'KILL'`) |
| `kill()` | `() => Promise<void>` | Sends `'KILL'` |
| `extensions` | `Promise<Record<string, Uint8Array>>` | Resolves with negotiated `Frame.extensions` delivered before `exited` (or `{}`) |
| `exited` | `Promise<ExecExitStatus>` | Resolves with `{ code: number }` or `{ signal: string }` |
| `close(code?, message?)` | `void` | Aborts the stream immediately |

> **Backpressure note:** Always drain or cancel `proc.stdout` and `proc.stderr` (or `pty.output`). Because `ReadableStream` pulls replenish RBEP stream credits, an unread stream with large output will pause the remote process once its credit window fills.

### `PtyOptions` & `PtySession`

```ts
interface PtyOptions {
  clearEnv?: boolean;
  cols?: number;
  cwd?: string;
  env?: Record<string, string>;
  extensions?: Record<string, Uint8Array>;
  rows?: number;
}
```

`PtySession` provides `id`, `started`, `output: ReadableStream<Uint8Array>`, `input: WritableStream<Uint8Array>`, `write(data)`, `resize(rows, cols)`, `signal(name)`, `kill()`, `extensions`, `exited`, and `close()`.

---

## 2. High-Level Remote Filesystem Client (`@boxide/remote-fs` / `boxide`)

### `openRemoteFs(session, root, options?): Promise<RemoteFs>`

Opens an RBEP file stream on `session` (accepts `ClientSession` or `ServerSession`) rooted at `root` (string or `Uint8Array`) and returns a `node:fs/promises`-style client.

```ts
interface OpenRemoteFsOptions {
  /** Lock mode requested for the mount (defaults to FsLockMode.LOCAL). */
  lockMode?: FsLockMode;
  /** Opens the mount read-only when true (defaults to false). */
  readOnly?: boolean;
}
```

### `RemoteFs` Methods

All paths are resolved relative to the mount root; leading `/` is treated as mount-root relative, and `..` escaping above root throws `RemoteFsError('EACCES', Errno.EACCES, ...)`.

| Method | Signature | Notes |
| :--- | :--- | :--- |
| `stat` | `stat(path: string): Promise<RemoteStats>` | Follows symlinks (up to 40 hops) |
| `lstat` | `lstat(path: string): Promise<RemoteStats>` | Does not follow final symlink |
| `exists` | `exists(path: string): Promise<boolean>` | Returns `false` on `ENOENT`/`ENOTDIR`, rethrows other errors |
| `readFile` | `readFile(path, encoding \| { encoding?, maxBytes? }): Promise<string \| Uint8Array>` | Returns `Uint8Array` by default, or decoded `string` when `encoding` is passed |
| `writeFile` | `writeFile(path, data: Uint8Array \| string, options?: { mode?: number }): Promise<void>` | Creates or truncates atomically; default mode `0o644` |
| `readdir` | `readdir(path?, options?: { withFileTypes?: boolean; maxEntries?: number }): Promise<string[] \| RemoteDirent[]>` | Defaults to mount root `''` |
| `readlink` | `readlink(path: string): Promise<string>` | Reads symlink target |
| `mkdir` | `mkdir(path: string, options?: { mode?: number; recursive?: boolean }): Promise<void>` | Default mode `0o755` |
| `unlink` | `unlink(path: string): Promise<void>` | Removes a file or symlink |
| `rmdir` | `rmdir(path: string): Promise<void>` | Removes an empty directory |
| `rm` | `rm(path: string, options?: { force?: boolean; recursive?: boolean }): Promise<void>` | Removes files or directory trees |
| `rename` | `rename(oldPath: string, newPath: string): Promise<void>` | Renames or moves within the mount |
| `close` | `close(): void` | Closes the underlying RBEP file stream |

**Helper types & errors:**

- `RemoteStats`: `size`, `mode`, `ino: bigint`, `mtimeMs`, `atimeMs`, `ctimeMs`, `kind: FsFileType`, `isFile()`, `isDirectory()`, `isSymbolicLink()`.
- `RemoteDirent`: `name`, `ino: bigint`, `kind: FsFileType`, `isFile()`, `isDirectory()`, `isSymbolicLink()`.
- `RemoteFsError extends Error`: carries `code: string` (e.g. `'ENOENT'`, `'EACCES'`, `'EROFS'`) and `errno: number` (Linux errno from `Errno`).

---

## 3. Host Servers (`boxide`, `@boxide/remote-exec`, `@boxide/remote-fs`)

### `new ExecutorServer(options: ExecutorServerOptions)`

Ready-to-use host server combining `ExecHost` and `FsHost`. One `ExecutorServer` serves many concurrent sessions; resumable mounts (`fs.resume`) outlive individual sessions.

```ts
interface ExecutorServerOptions {
  checkToken: (token: Uint8Array) => boolean;
  exec: ExecHostOptions;
  extensions?: string[];
  fs: FsHostOptions;
  implementation: { name: string; version: string };
  maxFrameBytes?: number;
}
```

- `executor.capabilities: string[]` — Capabilities advertised by this server.
- `executor.extensions: string[]` — Extension keys supported by this server.
- `executor.session(transport: { write: (bytes: Uint8Array) => void; end: () => void }): ServerSession` — Binds a new transport connection to a `ServerSession`.

### `ExecHostOptions` (`@boxide/remote-exec`)

| Option | Type | Description |
| :--- | :--- | :--- |
| `termGraceMs` | `number` | Milliseconds to wait after `TERM` before killing the process tree on hosts without `exec.signals.posix` |
| `loadPty` | `() => Promise<PtyModule>` | Optional lazy `node-pty` loader; omit to disable `exec.pty` |
| `onStart` | `(start: ExecStart, context: StreamContext) => Promise<Record<string, Uint8Array> \| void> \| Record<string, Uint8Array> \| void` | Optional hook invoked when negotiated `extensions` exist. Runs concurrently with command execution; negotiated returned keys are sent on a `Frame` before `ExecExited`. Errors and timeouts are swallowed so exit status is unaffected |
| `extensionDeadlineMs` | `number` | Max wait for `onStart` after process exit before sending `ExecExited` without extensions (default `1000` ms) |

### `FsHostOptions` & Security Helpers (`@boxide/remote-fs`)

| Option | Type | Description |
| :--- | :--- | :--- |
| `resolveRoot` | `(root: Uint8Array, readOnly: boolean) => string` | Maps a requested mount root to a host directory or throws `Refusal`. Use `createRootResolver(allowedRoots)` rather than hand-rolling path checks |
| `resumeMs` | `number` | How long a dropped mount stays resumable (`0` disables `fs.resume`) |
| `native` | `boolean \| NativeBoxideAddon` | Defaults to `true` (auto-loads `boxide-napi` `NativeHostFs` for native OS confinement, `PathPolicy`, and `fs.watch`, falling back cleanly to pure-JS `FsHost` if unavailable). Pass `false` to force pure-JS |
| `exclude` | `string[]` | Glob/path patterns hidden from lookup, directory listing, and prefetch (enforced by native addon) |
| `readOnlyPaths` | `string[]` | Glob/path patterns where mutations fail with `EROFS` (enforced by native addon) |

**Standalone utilities exported from `@boxide/remote-fs`:**

- `createRootResolver(allowedRoots: string[])` — Canonicalizes allowed roots with `realpathSync` so symlinks cannot escape confinement.
- `fsCapabilities(dir?: string)` / `isPathCaseSensitive(dir, dirStat)` — Probes host mount capabilities.
- `loadNativeAddon()` / `loadNativeAddonSync()` / `tryLoadNativeAddonSync()` — Explicit loader for the optional `boxide-napi` native addon.
- `Errno`, `errnoCode(errno)`, `errnoOf(error)`, `FsFailure` — Linux wire errno conversion helpers.

---

## 4. Bidirectional Mirroring (`MirrorHost` / `createMirrorHandler`)

A single RBEP session is bidirectional: the server can open **reverse streams** (even IDs `2, 4, 6, …`) back to the client using `serverSession.exec()`, `serverSession.pty()`, or `openRemoteFs(serverSession, ...)`.

Pass `onStreamOpen: createMirrorHandler(options)` to `ClientSession` to expose a confined slice of the client machine back to the server:

```ts
import { ClientSession, createMirrorHandler } from 'boxide';

const client = new ClientSession({
  capabilities: ['exec', 'fs', 'fs.write'],
  end,
  implementation: { name: 'my-client', version: '1.0.0' },
  onStreamOpen: createMirrorHandler({
    exec: {
      allowedCommands: ['git', 'node'],
      cwd: '/Users/user/workspace',
    },
    fs: {
      allowedRoots: ['/Users/user/workspace'],
      exclude: ['.git/config', '**/.env*'],
      readOnly: false,
      readOnlyPaths: ['readonly/**'],
    },
  }),
  token,
  write,
});
```

### Hardened Security Invariants on `MirrorHost`

1. **Strict command allowlist:** `argv[0]` must be a bare command name in `allowedCommands` — any path separator (`/`, `\`), leading `.`, or Windows drive colon is rejected with `StatusCode.PERMISSION`.
2. **Environment scrubbing:** Loader/runtime injection variables (`PATH`, `LD_PRELOAD`, `LD_LIBRARY_PATH`, `DYLD_INSERT_LIBRARIES`, `DYLD_LIBRARY_PATH`, `DYLD_FRAMEWORK_PATH`, `NODE_OPTIONS`, `BASH_ENV`, `ENV`, `IFS`, `ZDOTDIR`, `GIT_EXEC_PATH`, `GIT_SSH_COMMAND`) are stripped case-insensitively from remote `ExecStart.env`.
3. **Confined `cwd` & roots:** Remote `cwd` is verified against `allowedCwds` (defaults to `fs.allowedRoots` + `exec.cwd`), and reverse mounts are confined via `createRootResolver(allowedRoots)`.
4. **Read-only enforcement:** Setting `fs.readOnly: true` strips `fs.write` and `fs.watch` from advertised capabilities and refuses writable `FsMount` requests with `StatusCode.PERMISSION`.

---

## 5. Low-Level Wire & Framing Exports (`@boxide/protocol-rbep`)

For custom transports or protocol tooling:

- `FrameDecoder`, `encodeFrames`, `encodeFrameBatches`, `frameLimit`, `MIN_FRAME_BYTES`, `WireError`
- `SessionCore`, `ServerSession`, `Refusal`, `SessionClosed`
- `PROTOCOL_MAJOR`, `PROTOCOL_MINOR`, `PING_INTERVAL_MS`, `MISSED_PONGS`, `creditedBytes`, `initialStreamCredit`, `initialSessionCredit`
- All Buf-generated Protobuf schemas and types (`FrameSchema`, `HelloSchema`, `WelcomeSchema`, `ExecStartSchema`, `FsMountSchema`, `FsRequestSchema`, `FsResponseSchema`, `StatusCode`, `FsFileType`, `FsLockMode`, `FsEventKind`, …)
