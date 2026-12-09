//! Async FUSE3 filesystem client and caching stack for RBEP v1 file streams.
//!
//! Platform-neutral components (`rpc`, `exec_epoch`, and `cache/*`) build and
//! test on every OS. The Linux FUSE3 adapter lives in `fuse`
//! (`#[cfg(target_os = "linux")]`).

#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
mod cache;
mod exec_epoch;
#[cfg(target_os = "linux")]
mod fuse;
mod rpc;
#[cfg(test)]
mod tests;

pub use exec_epoch::EXEC_EPOCH_PATH;
#[cfg(target_os = "linux")]
pub use fuse::{BoxideFs, MountGuard, mount_with_stream, spawn_mount};
pub use rpc::{ConnectedSession, DEFAULT_RECONNECT_WINDOW, FsRpcClient, SessionConnector, SessionResponseStream};

use std::time::Duration;

use boxide_proto::rbep::v1::FsLockMode;

/// Optional environment variable overriding the FUSE3 metadata cache TTL
/// (`attr_ttl`, `entry_ttl`, and negative-lookup cache TTL) in seconds.
pub const FS_TTL_ENV: &str = "BOXIDE_FS_TTL";

/// Parses a positive integer seconds value from `BOXIDE_FS_TTL`.
pub fn parse_ttl_secs(raw: Option<&str>) -> Option<Duration> {
  let secs: u64 = raw?.trim().parse().ok()?;
  (secs > 0).then(|| Duration::from_secs(secs))
}

/// Configuration for mounting a host directory or regular file via RBEP v1.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MountConfig {
  /// Mount target path on this machine.
  pub target: String,
  /// Logical host/executor identifier used for scoped `exec_epoch` invalidation.
  pub executor: String,
  /// Directory or regular file path on the host.
  pub source: String,
  /// Whether the mount permits writes.
  pub writable: bool,
  /// POSIX file lock enforcement mode (`Local` or `Remote`).
  pub lock_mode: FsLockMode,
  /// Owner UID reported for mounted files and applied to newly created mount dirs.
  pub uid: u32,
  /// Owner GID reported for mounted files and applied to newly created mount dirs.
  pub gid: u32,
  /// Kernel attribute cache TTL.
  pub attr_ttl: Duration,
  /// Kernel directory entry cache TTL.
  pub entry_ttl: Duration,
  /// Whether the remote host filesystem is case-insensitive (set from `FsMounted`).
  pub case_insensitive: bool,
  /// Whether the remote host pushes `FsEventBatch` invalidations (`fs.watch`).
  pub watch_supported: bool,
  /// Skip eager background `PrefetchTree` warming on mount (for broad roots).
  pub lazy: bool,
  /// Keep guest-local Unix domain sockets and private prefixes on local tmpfs
  /// while forwarding ordinary files to the host (hybrid `/tmp`).
  pub hybrid_tmp: bool,
  /// Optional override for the local backing directory of a hybrid `/tmp` mount.
  pub hybrid_tmp_dir: Option<std::path::PathBuf>,
  /// Maximum single read/write payload size advertised by `FsMounted.max_io_bytes`
  /// (`0` uses the prefetcher default).
  pub max_io_bytes: u32,
}

impl MountConfig {
  /// Default kernel attribute cache TTL for writable mounts.
  pub const DEFAULT_ATTR_TTL: Duration = Duration::from_secs(15);
  /// Default kernel directory entry cache TTL for writable mounts.
  pub const DEFAULT_ENTRY_TTL: Duration = Duration::from_secs(15);
  /// Default kernel attribute and entry cache TTL for writable mounts backed
  /// by active host-side `FsEventBatch` push invalidation (`fs.watch`).
  pub const DEFAULT_WATCHED_TTL: Duration = Duration::from_secs(300);
  /// Default kernel attribute and entry cache TTL for read-only mounts.
  pub const DEFAULT_READONLY_TTL: Duration = Duration::from_secs(300);

  /// Creates a `MountConfig` with default attribute/entry TTLs (15s writable,
  /// 300s read-only) and local kernel VFS locking.
  pub fn new(target: impl Into<String>, executor: impl Into<String>, source: impl Into<String>, writable: bool, uid: u32, gid: u32) -> Self {
    let (attr_ttl, entry_ttl) = if writable {
      (Self::DEFAULT_ATTR_TTL, Self::DEFAULT_ENTRY_TTL)
    } else {
      (Self::DEFAULT_READONLY_TTL, Self::DEFAULT_READONLY_TTL)
    };
    Self {
      target: target.into(),
      executor: executor.into(),
      source: source.into(),
      writable,
      lock_mode: FsLockMode::Local,
      uid,
      gid,
      attr_ttl,
      entry_ttl,
      case_insensitive: false,
      watch_supported: false,
      lazy: false,
      hybrid_tmp: false,
      hybrid_tmp_dir: None,
      max_io_bytes: 0,
    }
  }
}

/// Creates [`EXEC_EPOCH_PATH`] as world-writable (`0o666`).
pub fn init_exec_epoch() {
  exec_epoch::init_exec_epoch_at(std::path::Path::new(EXEC_EPOCH_PATH));
}

/// Records a completed routed command `(executor, cwd)` in [`EXEC_EPOCH_PATH`].
pub fn record_exec_epoch(executor: &str, cwd: &str) {
  exec_epoch::record_exec_epoch_at(std::path::Path::new(EXEC_EPOCH_PATH), executor, cwd);
}

/// Appends an unscoped invalidation marker to [`EXEC_EPOCH_PATH`].
pub fn bump_exec_epoch() {
  exec_epoch::record_exec_epoch_at(std::path::Path::new(EXEC_EPOCH_PATH), "", "");
}

/// Detaches the FUSE mount at `target` so the kernel stops forwarding requests
/// and the serving session exits cleanly.
#[cfg(target_os = "linux")]
pub fn detach(target: &str) -> anyhow::Result<()> {
  fuse::detach(target)
}

/// Non-Linux stub for [`detach`].
#[cfg(not(target_os = "linux"))]
pub fn detach(target: &str) -> anyhow::Result<()> {
  anyhow::bail!("FUSE mount detach is only supported on Linux (target: {target})")
}

/// True when `err` came from the remote host reporting `ENOENT` for a mount source path.
pub fn is_absent_remote_mount(err: &anyhow::Error) -> bool {
  if err.chain().any(|cause| cause.downcast_ref::<crate::Error>().is_some_and(|e| e.kind() == crate::ErrorKind::NotFound)) {
    return true;
  }
  if err.chain().any(|cause| {
    cause
      .downcast_ref::<std::io::Error>()
      .is_some_and(|e| e.kind() == std::io::ErrorKind::NotFound || e.raw_os_error() == Some(crate::wire::errno::ENOENT))
  }) {
    return true;
  }
  let msg = format!("{err:#}");
  msg.contains("FsMount failed with errno 2") || msg.contains("FsMount failed (errno 2)")
}
