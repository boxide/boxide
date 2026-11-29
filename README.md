# boxide

Cross-platform Rust + `napi-rs` workspace for **RBEP v1** (Remote Boxide Exec Protocol) and the native host filesystem engine (`HostFs`).

## Workspace Layout

```text
boxide/
├── proto/rbep/v1/          # Canonical RBEP v1 Protobuf schemas (session, exec, fs)
└── crates/
    ├── boxide-proto/       # Generated Rust wire types (`prost` + vendored `protoc`)
    ├── boxide-fs/          # Core Rust filesystem engine: RootConfinement, case-sensitivity
    │                       #   probe, RBEP §7 FsCapabilities, and HostFs backend scaffold
    └── boxide-napi/        # napi-rs cdylib addon (`boxide-js`) for Node.js / Bun TypeScript
```

## Why a Native Rust + `napi-rs` Engine

Maintaining a pure-TypeScript filesystem server requires re-implementing subtle OS semantics across Linux, macOS, and Windows—inode pinning, symlink-escape confinement, `openat2(RESOLVE_IN_ROOT)` vs `openat` + `O_NOFOLLOW`, Win32 `FILE_SHARE_DELETE` / `POSIX_SEMANTICS` atomic rename-over-open, and POSIX/OFD advisory byte-range locks.

`boxide` collapses that into a single Rust engine (`boxide-fs`) shared by both native Rust hosts and JavaScript/TypeScript runtimes:

1. **Single source of truth for OS backends**: `boxide-fs` owns the Linux (`openat2` + `O_PATH` + `F_OFD_*`), macOS/BSD (`openat` + `O_NOFOLLOW`), and Windows (`FILE_SHARE_DELETE` + `POSIX_SEMANTICS` + `FileId`) implementations.
2. **Native N-API bridge**: `boxide-napi` compiles `boxide-fs` into prebuilt platform `.node` binaries distributed via npm `optionalDependencies` (`boxide-js-darwin-arm64`, `boxide-js-linux-x64-gnu`, `boxide-js-win32-x64-msvc`, etc.)—the same zero-toolchain install model used by `oxlint` and `esbuild`.
3. **Wire-level alignment**: `boxide-proto` compiles `proto/rbep/v1/*.proto` directly so `HostFs` speaks `rbep.v1.FsRequest` / `FsResponse` natively without glue translation layers.

### Exported TypeScript API (Prototype)

```ts
import { fsCapabilities, isPathCaseSensitive, resolveRoot } from 'boxide-js';

const caps = fsCapabilities('/path/to/workspace');
// { caseSensitive, symlink, hardLink, renameReplaceOpen, locks, ownership, compound, prefetchTree, rbepCapabilities }

const sensitive = isPathCaseSensitive('/path/to/workspace');
const safePath = resolveRoot(['/path/to/workspace'], '/path/to/workspace/src/index.ts');
```

## Building & Testing

```sh
cargo check --workspace
cargo test --workspace
```

`boxide-proto` uses `protoc-bin-vendored` automatically when `PROTOC` is not set in the environment, so no system `protoc` installation is required.
