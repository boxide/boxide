//! Compile-time trait contracts (`Send + Sync`) and public API ergonomics tests.

use std::time::Duration;

use boxide_fs::client::{FsRpcClient, MountConfig};
use boxide_fs::server::{HostFs, HostFsBuilder, PathPolicy};
use boxide_fs::{ConfinementError, Error, ErrorKind, FsCapabilities, RootConfinement, rbep_cap};
use boxide_proto::rbep::v1::FsLockMode;

fn assert_send_sync<T: Send + Sync>() {}

#[test]
fn public_types_are_send_and_sync() {
  assert_send_sync::<HostFs>();
  assert_send_sync::<HostFsBuilder>();
  assert_send_sync::<PathPolicy>();
  assert_send_sync::<RootConfinement>();
  assert_send_sync::<FsCapabilities>();
  assert_send_sync::<MountConfig>();
  assert_send_sync::<FsRpcClient>();
  assert_send_sync::<Error>();
  assert_send_sync::<ErrorKind>();
  assert_send_sync::<ConfinementError>();
}

#[test]
fn mount_config_default_and_chainable_setters() {
  let cfg = MountConfig::default()
    .with_writable(false)
    .with_lock_mode(FsLockMode::Remote)
    .with_owner(1000, 1000)
    .with_attr_ttl(Duration::from_secs(60))
    .with_entry_ttl(Duration::from_secs(30))
    .with_case_insensitive(true)
    .with_watch_supported(true)
    .with_lazy(true)
    .with_hybrid_tmp(true)
    .with_hybrid_tmp_dir("/tmp/custom-backing")
    .with_max_io_bytes(131_072);

  assert!(!cfg.writable);
  assert_eq!(cfg.lock_mode, FsLockMode::Remote);
  assert_eq!((cfg.uid, cfg.gid), (1000, 1000));
  assert_eq!(cfg.attr_ttl, Duration::from_secs(60));
  assert_eq!(cfg.entry_ttl, Duration::from_secs(30));
  assert!(cfg.case_insensitive);
  assert!(cfg.watch_supported);
  assert!(cfg.lazy);
  assert!(cfg.hybrid_tmp);
  assert_eq!(cfg.hybrid_tmp_dir.as_deref(), Some(std::path::Path::new("/tmp/custom-backing")));
  assert_eq!(cfg.max_io_bytes, 131_072);
}

#[test]
fn fs_capabilities_default_and_chainable_setters() {
  let caps = FsCapabilities::default()
    .with_case_sensitive(true)
    .with_symlink(true)
    .with_compound(true)
    .with_watch(true);

  let strings = caps.to_rbep_strings();
  assert!(strings.contains(&rbep_cap::CASE_SENSITIVE.to_owned()));
  assert!(strings.contains(&rbep_cap::SYMLINK.to_owned()));
  assert!(strings.contains(&rbep_cap::COMPOUND.to_owned()));
  assert!(strings.contains(&rbep_cap::WATCH.to_owned()));
  assert!(!strings.contains(&rbep_cap::OWNERSHIP.to_owned()));
}
