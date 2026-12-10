//! Async FUSE3 filesystem client and caching stack for RBEP v1 file streams.
//!
//! Platform-neutral components (`config`, `rpc`, `exec_epoch`, and `cache/*`)
//! build and test on every OS. The Linux FUSE3 adapter lives in `fuse`
//! (`#[cfg(target_os = "linux")]`).

#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
mod cache;
mod config;
mod exec_epoch;
#[cfg(target_os = "linux")]
mod fuse;
mod rpc;

pub use config::{CacheConfig, MountOptions};
pub use exec_epoch::{EXEC_EPOCH_PATH, init_exec_epoch_at, record_exec_epoch_at};
#[cfg(target_os = "linux")]
pub use fuse::{BoxideFs, MountGuard, spawn_mount};
pub use rpc::{ConnectedSession, DEFAULT_RECONNECT_WINDOW, FsClient, FsRpcClient, SessionConnector, SessionResponseStream};

use std::time::Duration;

/// Optional environment variable overriding the FUSE3 metadata cache TTL
/// (`attr_ttl`, `entry_ttl`, and negative-lookup cache TTL) in seconds.
pub const FS_TTL_ENV: &str = "BOXIDE_FS_TTL";

/// Parses a positive integer seconds value from `BOXIDE_FS_TTL`.
pub fn parse_ttl_secs(raw: Option<&str>) -> Option<Duration> {
  let secs: u64 = raw?.trim().parse().ok()?;
  (secs > 0).then(|| Duration::from_secs(secs))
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

#[cfg(test)]
mod tests {
  use super::*;
  use crate::wire::errno::{EACCES, ENOENT};

  #[test]
  fn fs_ttl_env_parses_positive_seconds_only() {
    assert_eq!(parse_ttl_secs(None), None);
    assert_eq!(parse_ttl_secs(Some("")), None);
    assert_eq!(parse_ttl_secs(Some("0")), None);
    assert_eq!(parse_ttl_secs(Some("abc")), None);
    assert_eq!(parse_ttl_secs(Some("15")), Some(Duration::from_secs(15)));
    assert_eq!(parse_ttl_secs(Some(" 30 ")), Some(Duration::from_secs(30)));
  }

  #[test]
  fn is_absent_remote_mount_detects_typed_not_found_and_legacy_messages() {
    let typed_enoent: anyhow::Error = crate::Error::backend(ENOENT, "missing mount source").into();
    assert!(is_absent_remote_mount(&typed_enoent));
    assert!(is_absent_remote_mount(&typed_enoent.context("while mounting workspace")));

    let typed_eacces: anyhow::Error = crate::Error::backend(EACCES, "permission denied").into();
    assert!(!is_absent_remote_mount(&typed_eacces));

    let io_not_found: anyhow::Error = std::io::Error::from(std::io::ErrorKind::NotFound).into();
    assert!(is_absent_remote_mount(&io_not_found));

    let legacy = anyhow::anyhow!("FsMount failed with errno 2");
    assert!(is_absent_remote_mount(&legacy));
  }
}
