# Getting Started with boxide

This guide walks through installing `boxide`, running a working server and client in **TypeScript** or **Rust**, and connecting a Node.js client to a Rust server over the same RBEP v1 wire protocol.

---

## 1. Choose Your Entry Point

- **Building in TypeScript / Node.js / Bun?** Install the umbrella `boxide` package — it re-exports `@boxide/protocol-rbep`, `@boxide/remote-exec`, and `@boxide/remote-fs`, plus `ExecutorServer` and `MirrorHost`.
- **Building in Rust?** Pick the crates you need:
  - `boxide-rbep` for RBEP v1 sessions over any `AsyncRead + AsyncWrite`
  - `boxide-exec` for host-side PTY and pipe process hosting
  - `boxide-fs` for `HostFs`, `RootPolicy` / `PathPolicy`, `FsClient`, and Linux FUSE3 mounting
  - `boxide-proto` for generated `prost` wire types (`rbep.v1`)

---

## 2. TypeScript Quickstart

### Install

```sh
pnpm add boxide
```

If you are working inside this repository, build the workspace packages first:

```sh
pnpm install && pnpm build
```

### Minimal Server + Client (Exec + RemoteFs)

`ExecutorServer` serves both process execution and filesystem streams over any byte transport (TCP, Unix socket, stdio, or WebSocket). On the client side, `ClientSession` gives you `exec()`, `pty()`, and `openRemoteFs()`.

```ts
import net from 'node:net';
import {
  ClientSession,
  createRootResolver,
  ExecutorServer,
  openRemoteFs,
} from 'boxide';

const TOKEN = new TextEncoder().encode('dev-token');
const ROOT = '/tmp/boxide-quickstart';

// 1. Start an RBEP v1 server over TCP
const executor = new ExecutorServer({
  checkToken: (got) => Buffer.from(got).equals(Buffer.from(TOKEN)),
  exec: { termGraceMs: 3000 },
  fs: {
    resolveRoot: createRootResolver([ROOT]),
    resumeMs: 10_000,
  },
  implementation: { name: 'quickstart-server', version: '0.1.0' },
});

const tcpServer = net.createServer((socket) => {
  const session = executor.session({
    end: () => socket.end(),
    write: (bytes) => {
      if (!socket.destroyed) socket.write(bytes);
    },
  });
  socket.on('data', (chunk) => session.data(chunk));
  socket.on('end', () => session.transportEnded());
  socket.on('error', () => session.transportEnded());
});

await new Promise<void>((resolve) => tcpServer.listen(17788, '127.0.0.1', resolve));

// 2. Connect a ClientSession over TCP
const socket = net.createConnection({ host: '127.0.0.1', port: 17788 });
const client = new ClientSession({
  capabilities: ['exec', 'exec.pgroup', 'exec.signals.posix', 'fs', 'fs.write'],
  end: () => socket.end(),
  implementation: { name: 'quickstart-client', version: '0.1.0' },
  token: TOKEN,
  write: (bytes) => {
    if (!socket.destroyed) socket.write(bytes);
  },
});
socket.on('data', (chunk) => client.data(chunk));
socket.on('end', () => client.transportEnded());
socket.on('error', () => client.transportEnded());

await client.connect();

// 3. Read and write files with node:fs/promises-style RemoteFs
const rfs = await openRemoteFs(client, ROOT);
await rfs.writeFile('hello.txt', 'hello from boxide\n');
console.log('readFile:', await rfs.readFile('hello.txt', 'utf8'));
rfs.close();

// 4. Execute a command and stream stdout
const proc = client.exec(['node', '-e', 'console.log("remote exec ok")'], { cwd: ROOT });
const stdout = await new Response(proc.stdout).text();
const status = await proc.exited;
console.log('stdout:', stdout.trim(), 'status:', status);

client.close();
tcpServer.close();
```

### Transport Feeding Rule: `data()` vs `message()`

- Use **`session.data(chunk)`** for stream-oriented transports (TCP `net.Socket`, Unix sockets, `stdin`/pipes) where a chunk may split or coalesce length-prefixed frames.
- Use **`session.message(bytes)`** for message-oriented transports (WebSocket binary messages) where each message contains one or more complete length-prefixed frames.

### Run the Repository's Ready-Made JS Examples

```sh
pnpm build

# Self-contained examples (each spins up its own local server or in-memory pair):
node js/examples/client-exec-pty.mjs
node js/examples/client-remote-fs.mjs
node js/examples/mirror-host.mjs
node js/examples/extensions-hook.mjs

# Standalone TCP / Unix socket server:
node js/examples/executor-server.mjs --root /tmp/boxide-dir --port 17788
```

---

## 3. Rust Quickstart

### Add Dependencies

```toml
[dependencies]
boxide-rbep = "0.1"
boxide-exec = "0.1"
boxide-fs = "0.1"
boxide-proto = "0.1"
tokio = { version = "1", features = ["full"] }
```

### Run the Built-In Rust Server and Client Examples

In terminal 1, start the Rust executor server (uses `HostFs::serve` with concurrent dispatch and `fs.watch`):

```sh
cargo run -p boxide-rbep --example executor-server -- \
  --root /tmp/boxide-dir \
  --listen 127.0.0.1:17788
```

In terminal 2, connect with the Rust client example to run a remote command and inspect/write files via `FsClient`:

```sh
cargo run -p boxide-rbep --example client-exec-fs -- \
  --connect 127.0.0.1:17788 \
  --root /tmp/boxide-dir
```

### Cross-Language Interop (Node.js Client ↔ Rust Server)

Because both SDKs speak **RBEP v1** over length-prefixed Protobuf frames, any client works with any server:

1. Start the Rust server:
   ```sh
   cargo run -p boxide-rbep --example executor-server -- --root /tmp/boxide-dir --listen 127.0.0.1:17788
   ```
2. Point any JS example at it with `--connect`:
   ```sh
   node js/examples/client-remote-fs.mjs --connect 127.0.0.1:17788 --root /tmp/boxide-dir
   node js/examples/client-exec-pty.mjs --connect 127.0.0.1:17788 --root /tmp/boxide-dir
   ```

The reverse works identically: start `node js/examples/executor-server.mjs --root /tmp/boxide-dir --port 17788` and run `cargo run -p boxide-rbep --example client-exec-fs -- --connect 127.0.0.1:17788 --root /tmp/boxide-dir`.

---

## 4. Next Steps

- Browse every TypeScript class, option, and error type in [TypeScript API Reference](api/typescript.md).
- Browse every Rust crate, builder, and FUSE3 mount knob in [Rust API Reference](api/rust.md).
- Review wire framing, capabilities, and extensions in [RBEP v1 Protocol Reference](protocol-rbep.md).
