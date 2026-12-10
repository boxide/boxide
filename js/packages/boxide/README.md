# boxide

Umbrella TypeScript SDK for **RBEP v1** (Remote Boxide Exec Protocol), combining `@boxide/protocol-rbep`, `@boxide/remote-exec`, and `@boxide/remote-fs` with `ExecutorServer` and `MirrorHost`.

## Install

```sh
pnpm add boxide
```

## Exports

- Re-exports `@boxide/protocol-rbep`, `@boxide/remote-exec`, and `@boxide/remote-fs`.
- `ExecutorServer` — ready-to-use RBEP v1 host server wiring exec/PTY and filesystem streams over any byte transport.
- `MirrorHost` / `createMirrorHandler` — confined reverse-stream host for mirrored remote execution and filesystem access.

See the [boxide repository](https://github.com/boxide/boxide) for full documentation and examples.

## License

Apache-2.0
