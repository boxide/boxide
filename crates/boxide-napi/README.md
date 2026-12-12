# `boxide-napi`

Node.js / Bun `napi-rs` native addon exposing `boxide-fs` (`HostFs`, `RootPolicy`, `PathPolicy`, `FsCapabilities`, and cross-platform `fs.watch`) to `@boxide/remote-fs`.

This crate is built as a `cdylib` (`publish = false`) and distributed as platform-specific prebuilt npm binaries loaded automatically by `@boxide/remote-fs` (`js/packages/remote-fs/src/native.ts`).

## Exported N-API Surface

| JS Export | Role |
| :--- | :--- |
| `fsCapabilities(dir?: string)` | Probes host OS and mount capabilities (`JsFsCapabilities` + RBEP §7 capability strings) |
| `isPathCaseSensitive(dir: string)` | Non-destructively probes whether the mount backing `dir` is case-sensitive |
| `resolveRoot(allowedRoots: string[], requested: string)` | Canonicalizes and confines `requested` within `allowedRoots` via `RootPolicy` |
| `NativeHostFs.open(options)` | Opens a native `HostFs` with optional `exclude`, `readOnlyPaths`, `readOnly`, and `lockMode` |
| `NativeHostFs::{mountedReply, handleRequest, handleRequestAsync, startWatch, nextWatchEvent, applyWatchControl, close}` | Executes Protobuf-encoded `FsRequest`s and streams debounced `FsEventBatch` frames |

## Local Development

```sh
# Build the native addon in debug mode
just napi-debug

# Run Rust contract tests
cargo test -p boxide-napi
```

> Exported function signatures, option fields, and return shapes must stay 1-for-1 in sync with `js/packages/remote-fs/src/native.ts`.
