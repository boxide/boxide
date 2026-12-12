# @boxide/protocol-rbep

Runtime-agnostic **RBEP v1** (Remote Boxide Exec Protocol) wire framing, credit-flow-controlled session state machines, Web Streams process/PTY handles, and Buf-generated Protobuf types. Zero Node.js `fs`/`child_process` dependencies — safe for browsers, edge workers, Node.js, and Bun.

## Install

```sh
pnpm add @boxide/protocol-rbep
```

## Key Exports

| Export | Role |
| :--- | :--- |
| `ClientSession`, `ClientSessionOptions` | Client session (`connect()`, `exec()`, `pty()`, `openExec()`, `openFs()`, `extensions`, `onStreamOpen`) |
| `ServerSession`, `ServerOptions` | Server session (`open` handler + reverse `exec()`, `pty()`, `openExec()`, `openFs()`, `capabilities`, `extensions`) |
| `ExecProcess`, `PtySession`, `ExecOptions`, `PtyOptions` | High-level Web Streams (`ReadableStream` / `WritableStream`) handles with pull-based RBEP credit backpressure |
| `FrameDecoder`, `encodeFrames`, `encodeFrameBatches`, `MIN_FRAME_BYTES`, `WireError` | Big-endian `u32` length-prefixed framing helpers |
| `Refusal`, `SessionClosed`, `StreamContext`, `StreamHandler` | Stream refusal, teardown, and handler contracts |
| `FrameSchema`, `HelloSchema`, `WelcomeSchema`, `ExecStartSchema`, `FsMountSchema`, `StatusCode`, … | Buf-generated Protobuf schemas and types for `rbep.v1` |

## Usage

### Stream vs Message Transports

- Feed TCP / Unix socket / stdio chunks via **`session.data(chunk)`**.
- Feed complete WebSocket binary messages via **`session.message(bytes)`**.
- Always call **`session.transportEnded()`** when the underlying socket closes or errors.

```ts
import { ClientSession } from '@boxide/protocol-rbep';

const ws = new WebSocket('wss://example.com/rbep');
ws.binaryType = 'arraybuffer';

const client = new ClientSession({
  capabilities: ['exec', 'exec.pty', 'fs', 'fs.write'],
  end: () => ws.close(),
  extensions: ['com.example.meta'],
  implementation: { name: 'web-client', version: '1.0.0' },
  token: new TextEncoder().encode('session-token'),
  write: (bytes) => ws.send(bytes),
});

ws.addEventListener('message', (ev) => client.message(new Uint8Array(ev.data)));
ws.addEventListener('close', () => client.transportEnded());
ws.addEventListener('error', () => client.transportEnded());

ws.addEventListener('open', async () => {
  const welcome = await client.connect();
  console.log('granted:', welcome.capabilities, welcome.extensions);

  const proc = client.exec(['echo', 'hello']);
  const out = await new Response(proc.stdout).text();
  console.log(out.trim(), await proc.exited);
});
```

## Documentation

- [TypeScript API Reference](../../../docs/api/typescript.md)
- [RBEP v1 Protocol Reference](../../../docs/protocol-rbep.md)

## License

Apache-2.0
