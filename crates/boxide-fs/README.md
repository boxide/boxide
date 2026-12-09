# `boxide-fs`

Cross-platform host filesystem server, composable service/layer traits, symmetric framed transports, root confinement, capability probing, and Linux FUSE3 client for RBEP v1 file streams.

## Module Layout

- Crate root — `FsBackend`, `FsLayer`, `FsBackendExt`, `FsTransport`, `ChannelTransport`, `StreamTransport`, `RootPolicy`, `RootPolicyError`, `FsCapabilities`, `rbep_cap`, `probe_case_sensitivity`, `Error`, `ErrorKind`, and `Result`.
- `server` — Host-side RBEP v1 filesystem server (`HostFs`, `HostFsBuilder`, `PathPolicy`, `PathPolicyBuilder`) with platform-native backends for Linux (`openat2` + `F_OFD_*`), macOS/BSD (`openat` + `O_NOFOLLOW`), and Windows (`FILE_SHARE_DELETE` + `POSIX_SEMANTICS`), plus debounced host filesystem watching.
- `client` — Platform-neutral multiplexed async RPC client (`FsClient`) with transparent session reconnection, metadata/directory/write-behind/prefetch caches, layered `MountOptions` + `CacheConfig`, and the Linux FUSE3 mount adapter (`BoxideFs`, `MountGuard`, `spawn_mount`, `MountOptions::mount_fuse`).
- `wire` — Linux wire errno constants, open/lock flags, filename validation, and protocol constants (`ROOT_INO`, `DEFAULT_MAX_IO_BYTES`).

## Quick Example

```rust
use std::time::Duration;
use boxide_fs::client::{CacheConfig, FsClient, MountOptions};
use boxide_fs::server::{HostFs, PathPolicy};
use boxide_fs::{ChannelTransport, RootPolicy};
use boxide_proto::rbep::v1;

async fn demo(root: &std::path::Path) -> boxide_fs::Result<()> {
  let root_policy = RootPolicy::new([root])?;
  let policy = PathPolicy::builder()
    .exclude([".ssh", "**/.env.production"])
    .read_only(["readonly"])
    .build()?;
  let host_fs = HostFs::builder(root)
    .root_policy(root_policy)
    .policy(policy)
    .writable(true)
    .build()?;

  let (client_transport, server_transport) = ChannelTransport::pair(64);
  let mount_req = v1::FsMount {
    root: root.to_string_lossy().into_owned().into_bytes(),
    ..Default::default()
  };
  tokio::spawn(HostFs::serve(mount_req, server_transport, move |_| Ok(host_fs)));

  let (_mounted, client) = FsClient::connect(client_transport).await?;
  let _root_attr = client.getattr(boxide_fs::wire::ROOT_INO, None).await;

  let _mount_opts = MountOptions::new("/mnt/workspace")
    .writable(true)
    .owner(1000, 1000)
    .cache(CacheConfig::default().attr_ttl(Duration::from_secs(30)));
  Ok(())
}
```
