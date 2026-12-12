# boxide

Umbrella TypeScript SDK for **RBEP v1** (Remote Boxide Exec Protocol), combining `@boxide/protocol-rbep`, `@boxide/remote-exec`, and `@boxide/remote-fs` with `ExecutorServer` and `MirrorHost`.

## Install

```sh
pnpm add boxide
```

## Key Exports

| Export | Source | Role |
| :--- | :--- | :--- |
| `ExecutorServer` | `boxide` | Ready-to-use host server combining `ExecHost` + `FsHost` over any byte/message transport |
| `MirrorHost`, `createMirrorHandler` | `boxide` | Confined reverse-stream host for exposing local dirs and allowlisted commands back to a server |
| `ClientSession`, `ServerSession` | `@boxide/protocol-rbep` | Multiplexed RBEP v1 sessions with `exec()`, `pty()`, `openFs()`, and `extensions` negotiation |
| `openRemoteFs`, `RemoteFs`, `RemoteFsError` | `@boxide/remote-fs` | `node:fs/promises`-style client (`readFile`, `writeFile`, `readdir`, `stat`, `mkdir`, `rename`, `rm`) |
| `FsHost`, `createRootResolver`, `loadNativeAddon` | `@boxide/remote-fs` | Host filesystem server with optional `boxide-napi` native acceleration and `fs.watch` |
| `ExecHost`, `execCapabilities`, `signalToExitCode` | `@boxide/remote-exec` | Host process and optional `node-pty` execution runtime with `onStart` extension hook |

## Quick Usage

### 1. Start a Host Server (`ExecutorServer`)

```ts
import net from 'node:net';
import { createRootResolver, ExecutorServer } from 'boxide';

const TOKEN = new TextEncoder().encode('dev-token');

const executor = new ExecutorServer({
  checkToken: (got) => Buffer.from(got).equals(Buffer.from(TOKEN)),
  exec: { termGraceMs: 3000 },
  fs: {
    exclude: ['.ssh', '**/.env*'],
    readOnlyPaths: ['readonly/**'],
    resolveRoot: createRootResolver(['/workspace']),
    resumeMs: 10_000,
  },
  implementation: { name: 'my-server', version: '1.0.0' },
});

net.createServer((socket) => {
  const session = executor.session({
    end: () => socket.end(),
    write: (bytes) => { if (!socket.destroyed) socket.write(bytes); },
  });
  socket.on('data', (chunk) => session.data(chunk));
  socket.on('end', () => session.transportEnded());
  socket.on('error', () => session.transportEnded());
}).listen(17788, '127.0.0.1');
```

### 2. Connect a Client (`exec` + `openRemoteFs`)

```ts
import net from 'node:net';
import { ClientSession, openRemoteFs } from 'boxide';

const socket = net.createConnection({ host: '127.0.0.1', port: 17788 });
const client = new ClientSession({
  capabilities: ['exec', 'exec.pgroup', 'exec.signals.posix', 'fs', 'fs.write'],
  end: () => socket.end(),
  implementation: { name: 'my-client', version: '1.0.0' },
  token: new TextEncoder().encode('dev-token'),
  write: (bytes) => { if (!socket.destroyed) socket.write(bytes); },
});
socket.on('data', (chunk) => client.data(chunk));
socket.on('end', () => client.transportEnded());
socket.on('error', () => client.transportEnded());

await client.connect();

const rfs = await openRemoteFs(client, '/workspace');
await rfs.writeFile('hello.txt', 'hello from boxide\n');
console.log(await rfs.readFile('hello.txt', 'utf8'));
rfs.close();

const proc = client.exec(['node', '-e', 'console.log("ok")'], { cwd: '/workspace' });
console.log(await new Response(proc.stdout).text(), await proc.exited);

client.close();
```

### 3. Bidirectional Reverse Mirror (`MirrorHost`)

```ts
import { ClientSession, createMirrorHandler } from 'boxide';

const client = new ClientSession({
  capabilities: ['exec', 'fs', 'fs.write'],
  end,
  implementation: { name: 'mirror-client', version: '1.0.0' },
  onStreamOpen: createMirrorHandler({
    exec: { allowedCommands: ['node', 'git'], cwd: '/Users/user/project' },
    fs: { allowedRoots: ['/Users/user/project'], readOnly: false },
  }),
  token,
  write,
});
```

## Documentation & Examples

- [Getting Started](../../../docs/getting-started.md)
- [Full TypeScript API Reference](../../../docs/api/typescript.md)
- [RBEP v1 Protocol Reference](../../../docs/protocol-rbep.md)
- [Working Examples (`js/examples/`)](../../examples/)

## License

Apache-2.0
