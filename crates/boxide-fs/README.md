# `boxide-fs`

Cross-platform host filesystem server, root confinement, capability probing, and Linux FUSE3 client for RBEP v1 file streams.

## Module Layout

- `server` — Host-side RBEP v1 filesystem server (`HostFs`, `HostFsBuilder`, `PathPolicy`) with platform-native backends for Linux (`openat2` + `F_OFD_*`), macOS/BSD (`openat` + `O_NOFOLLOW`), and Windows (`FILE_SHARE_DELETE` + `POSIX_SEMANTICS`), plus debounced host filesystem watching.
- `client` — Platform-neutral multiplexed async RPC client (`FsRpcClient`) with transparent session reconnection, metadata/directory/write-behind/prefetch caches, `MountConfig`, and the Linux FUSE3 mount adapter (`BoxideFs`, `MountGuard`, `spawn_mount`, `mount_with_stream`).
- `wire` — Linux wire errno constants, open/lock flags, filename validation, and protocol constants (`ROOT_INO`, `DEFAULT_MAX_IO_BYTES`).
- Crate root — `RootConfinement`, `FsCapabilities`, `rbep_cap`, `probe_case_sensitivity`, `Error`, `ErrorKind`, and `Result`.

## Quick Example

```rust
use boxide_fs::{RootConfinement, server::HostFs};

fn open_workspace(root: &std::path::Path) -> boxide_fs::Result<HostFs> {
  let confinement = RootConfinement::new([root])?;
  HostFs::builder(root)
    .confinement(confinement)
    .read_only(false)
    .build()
}
```
