# @boxide/remote-fs

**RBEP v1** host filesystem server (`FsHost`), high-level `node:fs/promises`-style client (`openRemoteFs` / `RemoteFs`), root confinement (`createRootResolver`), and optional cross-platform `boxide-napi` native addon loader.

## Install

```sh
pnpm add @boxide/remote-fs
```

## Key Exports

| Export | Role |
| :--- | :--- |
| `openRemoteFs(session, root, options?)` | Opens a `RemoteFs` client over any `ClientSession` or `ServerSession` |
| `RemoteFs`, `RemoteStats`, `RemoteDirent`, `RemoteFsError` | Path-based remote FS client (`stat`, `lstat`, `exists`, `readFile`, `writeFile`, `readdir`, `readlink`, `mkdir`, `unlink`, `rmdir`, `rm`, `rename`, `close`) |
| `FsHost`, `FsHostOptions` | Server-side RBEP v1 file stream handler (auto-loads native `boxide-napi` with pure-JS fallback) |
| `createRootResolver(allowedRoots)` | Canonical realpath root resolver preventing symlink escapes |
| `fsCapabilities`, `isPathCaseSensitive` | Host mount capability and case-sensitivity probing |
| `loadNativeAddon`, `loadNativeAddonSync`, `tryLoadNativeAddonSync` | Explicit loaders for the optional `boxide-napi` native addon |
| `Errno`, `errnoCode`, `errnoOf`, `FsFailure` | Linux wire errno constants and error conversion helpers |

## Usage

### Client (`openRemoteFs` / `RemoteFs`)

```ts
import { openRemoteFs, RemoteFsError } from '@boxide/remote-fs';

const rfs = await openRemoteFs(clientSession, '/workspace', { readOnly: false });

await rfs.mkdir('notes', { recursive: true });
await rfs.writeFile('notes/hello.txt', 'hello world\n');

const text = await rfs.readFile('notes/hello.txt', 'utf8');
const entries = await rfs.readdir('notes', { withFileTypes: true });
const stat = await rfs.stat('notes/hello.txt');

try {
  await rfs.readFile('notes/missing.txt', 'utf8');
} catch (err) {
  if (err instanceof RemoteFsError && err.code === 'ENOENT') {
    console.log('file does not exist');
  }
}

await rfs.rm('notes', { recursive: true, force: true });
rfs.close();
```

### Server (`FsHost` + `createRootResolver`)

```ts
import { createRootResolver, FsHost } from '@boxide/remote-fs';

const fsHost = new FsHost({
  exclude: ['.ssh', '**/.env*'],
  native: true, // auto-loads boxide-napi when installed; falls back to pure JS
  readOnlyPaths: ['readonly/**'],
  resolveRoot: createRootResolver(['/workspace']),
  resumeMs: 10_000,
});
```

## Documentation

- [TypeScript API Reference](../../../docs/api/typescript.md)
- [Working Example (`js/examples/client-remote-fs.mjs`)](../../examples/client-remote-fs.mjs)

## License

Apache-2.0
