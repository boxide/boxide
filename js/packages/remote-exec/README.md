# @boxide/remote-exec

**RBEP v1** host process and PTY execution runtime for Node.js and Bun.

## Install

```sh
pnpm add @boxide/remote-exec
```

## Key Exports

| Export | Role |
| :--- | :--- |
| `ExecHost`, `ExecHostOptions` | Handles incoming `ExecStart` streams with piped stdio or optional `node-pty` PTYs and concurrent `onStart` extension hooks |
| `execCapabilities(pty: boolean)` | Returns the RBEP §7 exec capabilities supported on the current OS (`exec`, optional `exec.pty`, and POSIX `exec.pgroup` / `exec.signals.posix`) |
| `Pty`, `PtyModule` | Minimal structural interface expected from a lazy `node-pty` loader |
| `signalToExitCode(signal)` | Maps POSIX signal names to standard shell exit codes (`128 + signum`) |

## Usage

```ts
import { ServerSession } from '@boxide/protocol-rbep';
import { execCapabilities, ExecHost } from '@boxide/remote-exec';

const execHost = new ExecHost({
  extensionDeadlineMs: 1000,
  // Optional: enable `exec.pty` lazily only when `node-pty` is installed.
  loadPty: async () => (await import('node-pty')) as never,
  onStart: async (start, ctx) => {
    if (!ctx.extensions.has('com.example.cwd')) return;
    return {
      'com.example.cwd': new TextEncoder().encode(start.cwd || process.cwd()),
    };
  },
  termGraceMs: 3000,
});

const server = new ServerSession({
  capabilities: execCapabilities(true),
  checkToken: () => true,
  end: () => {},
  extensions: ['com.example.cwd'],
  implementation: { name: 'exec-only-server', version: '1.0.0' },
  open: (open, ctx) => {
    if (open.kind.case === 'exec') return execHost.open(open.kind.value, ctx);
    throw new Error('unsupported');
  },
  write: () => {},
});
```

## Documentation

- [TypeScript API Reference](../../../docs/api/typescript.md)
- [Working Examples (`js/examples/extensions-hook.mjs`)](../../examples/extensions-hook.mjs)

## License

Apache-2.0
