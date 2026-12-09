# Repository Guidelines

`boxide` is a Rust + pnpm monorepo implementing **RBEP v1** (Remote Boxide Exec Protocol): canonical Protobuf schemas, a framed flow-controlled session multiplexer, a cross-platform process/PTY host, a native cross-platform host & Linux FUSE3 filesystem engine, and Node.js / Bun TypeScript & `napi-rs` bindings.

Keep `boxide` strictly vendor-neutral: never reference downstream products, personal names, private hostnames, or internal paths in code, docs, comments, fixtures, or tests.

## Repository Layout

Dependencies point downward; lower layers never depend on layers above them.

### Schemas & Documentation

- `proto/rbep/v1/`: Canonical RBEP v1 Protobuf schemas (`session.proto`, `exec.proto`, `fs.proto`, `fs_event.proto`), linted and generated with Buf (`proto/buf.yaml`, `proto/buf.gen.yaml`).
- `docs/`: Protocol and architecture documentation, including [`docs/fs-architecture.md`](docs/fs-architecture.md) (the module layout, visibility, and public API specification for `boxide-fs`).

### Rust Workspace (`crates/`)

- `crates/boxide-proto/` (`boxide-proto`): Generated Rust wire types (`prost` + `protoc-bin-vendored`). Do not edit generated output by hand; modify `proto/rbep/v1/` instead.
- `crates/boxide-rbep/` (`boxide-rbep`): Framed, credit-flow-controlled RBEP v1 session multiplexer over async byte streams (`session.rs`).
- `crates/boxide-exec/` (`boxide-exec`): Cross-platform PTY and pipe process host with replay, screen tracking, signal handling, detach, and capacity limits.
- `crates/boxide-fs/` (`boxide-fs`): Cross-platform host filesystem server (`server/`: `HostFs`, `PathPolicy`, `watch`, OS backends), root confinement, mount-aware case-sensitivity probing, RBEP §7 capabilities, and RPC/FUSE3 client (`client/`: `FsRpcClient`, caches, Linux FUSE3 mount).
- `crates/boxide-napi/` (`boxide-napi`): `napi-rs` `cdylib` native addon exposing `boxide-fs` capabilities, confinement, and host filesystem RPC handling to Node.js / Bun.

### JavaScript / TypeScript Workspace (`js/packages/`)

- `js/packages/protocol-rbep/` (`@boxide/protocol-rbep`): Runtime-agnostic RBEP v1 wire framing, session state machines, and Buf-generated TypeScript Protobuf types.
- `js/packages/remote-exec/` (`@boxide/remote-exec`): RBEP v1 host process and PTY execution runtime (`MirrorHost`, local exec host).
- `js/packages/remote-fs/` (`@boxide/remote-fs`): RBEP v1 host filesystem server and optional native `napi-rs` addon loader (`src/native.ts`).
- `js/packages/boxide-js/` (`boxide-js`): Umbrella TypeScript SDK combining `@boxide/protocol-rbep`, `@boxide/remote-exec`, and `@boxide/remote-fs`.

### Examples

- `crates/boxide-rbep/examples/executor-server.rs`: Reference Rust RBEP v1 executor server combining `boxide-rbep`, `boxide-exec`, and `boxide-fs`.
- `js/examples/executor-server.mjs`: Reference Node.js RBEP v1 executor server using `boxide-js`.

## Rust Engineering Discipline

- **Edition & Formatting**: Rust 2024 edition (MSRV 1.91), 2-space indentation (`rustfmt.toml`).
- **Visibility & Facade**:
  - Enforce `#![warn(unreachable_pub)]` in library crates so internal helpers never accumulate dead `pub` modifiers.
  - Follow the `boxide-fs` module convention in [`docs/fs-architecture.md`](docs/fs-architecture.md): private submodules + curated flat `pub use` facade at `lib.rs`, `mod.rs` for multi-file subsystems (`server/`, `client/`), flat `.rs` files for leaves, and no `module_inception`.
  - Keep public APIs small, documented, and idiomatic (`is_*` for boolean accessors, builders/configs over constructor explosion, no `get_` prefixes).
- **Error Handling**:
  - Use `thiserror` with typed error variants / `ErrorKind` in library crates whose callers inspect errors; use `anyhow` with `.context()` in binaries and examples.
  - Do not silently discard errors with `let _ =` unless the failure is genuinely irrelevant; explain why in a comment when it is.
- **Untrusted Wire Input**:
  - **Never panic** on peer-supplied frames, lengths, credits, paths, or Protobuf fields. Reject malformed or out-of-range inputs with typed protocol/wire errors instead of `.unwrap()`, `.expect()`, or unchecked arithmetic.
- **Bounded Concurrency & Queues**:
  - Bound all channels, read/write buffers, in-flight requests, and concurrent tasks driven by remote peers. Never spawn unbounded background work or allocate unbounded memory from wire input.
- **Lock Ordering**:
  - Never hold global or shared locks (`Mutex` / `RwLock`) across `.await` points, network I/O, or blocking filesystem/process I/O. Clone handles or snapshot state under the lock, drop the guard, then perform I/O.
  - Document lock hierarchy whenever two or more locks can be acquired together.
- **Paths & Platform Code**:
  - Prefer `Path`, `PathBuf`, component joins, and OS handle APIs over string concatenation. Isolate OS-specific syscalls behind `pub(crate)` platform modules.
  - Use `TODO:`, `REVIEW:`, and `NOTICE:` comment markers for intentional deferrals, review concerns, and platform quirks/workarounds.

## Security & Protocol Invariants

Treat the following invariants as hard requirements. Any change touching these areas must preserve them and include regression tests:

1. **`PathPolicy` & Inode Tracking (`boxide-fs`)**:
   - `PathPolicy` MUST **fail closed** whenever inode path tracking is absent or cannot resolve a path.
   - `InodePaths` MUST track **all** hardlink/alias paths for an inode (multi-link support), updating them atomically on link/unlink/rename so a denied path cannot be bypassed via an alternate link.
   - Policy matching MUST respect the underlying mount's case-sensitivity (case-insensitive matching on case-insensitive filesystems).
2. **Root Confinement (`boxide-fs`)**:
   - `HostFs::resolve_relative` MUST reject absolute paths (including platform-specific rooted/drive/UNC forms) and never escape the confined root via `..` or symlinks.
3. **RBEP Session Flow Control & Framing (`boxide-rbep` & `@boxide/protocol-rbep`)**:
   - `Credit` grants MUST be validated and clamped before calling `Semaphore::add_permits` (preventing overflow/DoS panics on malicious wire credit frames).
   - Oversized frames MUST be rejected **before** calling `acquire_many` on credit semaphores.
   - Session-level credit MUST be refunded when a stream closes concurrently while sends or queued frames are in flight.
   - Per-stream **FIFO ordering** MUST be preserved across flow-control waits and concurrent writers.
4. **Remote Execution Hardening (`@boxide/remote-exec` & `boxide-exec`)**:
   - `MirrorHost` MUST reject path-qualified `argv[0]` values (preventing arbitrary binary execution outside the allowed command surface).
   - `MirrorHost` MUST strip dangerous environment variables (`PATH`, `LD_PRELOAD`, `LD_LIBRARY_PATH`, `DYLD_INSERT_LIBRARIES`, `DYLD_LIBRARY_PATH`, `NODE_OPTIONS`, and similar loader/runtime injection vars).
   - `MirrorHost` MUST confine `cwd` within the permitted root.
   - Reverse-stream capabilities advertised by `MirrorHost` MUST be scoped to its own active local capabilities.
5. **JS ↔ Rust N-API Contract (`js/packages/remote-fs/src/native.ts` ↔ `crates/boxide-napi/src/lib.rs`)**:
   - Exported function signatures, option fields, and return shapes MUST match 1-for-1 across TypeScript and Rust.
   - Never advertise RBEP capabilities (such as `fs.watch`) unless the corresponding handler and runtime support are actually active and wired end-to-end.

## Testing Practices

- Keep focused unit tests next to the code they cover (`#[cfg(test)]`) and add narrow regression tests for every bug fix or security invariant.
- For bug fixes, reproduce the failure with a test first before changing production code.
- Test through stable public behavior; do not add extra exports or mock wrappers solely for tests.
- When documenting a non-obvious regression test, use a short root-cause header:

```rust
// ROOT CAUSE:
//
// If <condition>, <unexpected behavior> happened because <reason>.
//
// Before the fix, <old behavior>.
// The fix keeps <new invariant or behavior>.
```

## Agent Skills

Repository skills live in `.agents/skills/`:

- Use `use-buf` and `use-buf-plugins` when modifying `proto/` or Buf configuration.
- Use `create-pr` when preparing or updating PRs, or auditing revisions for caller-visible wire, Rust, or TypeScript API changes.

## Verification

Run the relevant checks before committing (and all of them for cross-stack changes):

```sh
# Rust formatting, lints (including examples & tests), and tests
cargo fmt --all -- --check
cargo clippy --workspace --tests --examples -- -D warnings
cargo test --workspace

# TypeScript build, tests, and lint
pnpm build && pnpm test:js && pnpm lint
```

When modifying `proto/rbep/v1/` or Buf configuration, also run:

```sh
just proto-lint
just proto-gen
```

## Private Data & Commits

- Never commit private data (personal names, emails, usernames, hostnames, IP addresses, local filesystem paths, tokens, or recorded user content). Use reserved placeholders (`example.com`, `/home/user`, `/Users/user`, `192.0.2.0/24`) in tests and docs.
- Use Conventional Commits: `<type>(<scope>): <message>` (e.g., `fix(rbep): clamp incoming credit before add_permits`, `docs: update fs architecture`).
