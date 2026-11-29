//! Host filesystem server (`HostFs`) scaffold for RBEP v1 file streams.
//!
//! Platform backends to migrate from `needy`:
//! - Linux: `openat2(RESOLVE_IN_ROOT | RESOLVE_NO_MAGICLINKS)` with `O_PATH`
//!   inode pinning and `F_OFD_*` per-handle locks.
//! - macOS / BSD: `openat` + `O_NOFOLLOW` + `(dev, ino)` inode table with
//!   `Forget` refcounting and hybrid in-process + `fcntl` locks.
//! - Windows: Win32 `FILE_SHARE_DELETE`, `POSIX_SEMANTICS` unlink/rename,
//!   NTFS `FileId` inode mapping, and in-process advisory locks.

use std::path::{Path, PathBuf};

use boxide_proto::rbep::v1;
use thiserror::Error;

use crate::capabilities::FsCapabilities;
use crate::confinement::{ConfinementError, RootConfinement};

/// Root inode number in FUSE / RBEP `FsService`.
pub const ROOT_INO: u64 = 1;

/// Default maximum I/O payload size advertised in `FsMounted.max_io_bytes`
/// (1 MiB, matching the RBEP minimum frame budget).
pub const DEFAULT_MAX_IO_BYTES: u32 = 1024 * 1024;

/// Errors returned by `HostFs` initialization or path resolution.
#[derive(Debug, Error)]
pub enum HostFsError {
  #[error(transparent)]
  Confinement(#[from] ConfinementError),

  #[error("failed to probe filesystem capabilities for {path:?}: {source}")]
  CapabilityProbe {
    path: PathBuf,
    #[source]
    source: std::io::Error,
  },
}

/// Host-side RBEP v1 filesystem instance rooted at a single confined directory.
#[derive(Debug, Clone)]
pub struct HostFs {
  root: PathBuf,
  confinement: RootConfinement,
  read_only: bool,
  capabilities: FsCapabilities,
}

impl HostFs {
  /// Create a `HostFs` confined solely to `root`.
  pub fn new(root: impl AsRef<Path>, read_only: bool) -> Result<Self, HostFsError> {
    let confinement = RootConfinement::new([root.as_ref()])?;
    Self::with_confinement(confinement, root, read_only)
  }

  /// Create a `HostFs` whose `root` is validated against an existing
  /// `RootConfinement` policy (for multi-root servers).
  pub fn with_confinement(
    confinement: RootConfinement,
    root: impl AsRef<Path>,
    read_only: bool,
  ) -> Result<Self, HostFsError> {
    let canonical_root = confinement.resolve(root.as_ref())?;
    let capabilities = FsCapabilities::probe(Some(&canonical_root)).map_err(|source| {
      HostFsError::CapabilityProbe {
        path: canonical_root.clone(),
        source,
      }
    })?;

    // TODO(boxide-fs): migrate platform backends from needy/crates/core-executor/src/fs/{linux,unix,windows}.rs
    // to initialize the per-OS inode table, open-file handle table, and lock manager here.
    Ok(Self {
      root: canonical_root,
      confinement,
      read_only,
      capabilities,
    })
  }

  /// Canonical root directory served by this `HostFs`.
  pub fn root(&self) -> &Path {
    &self.root
  }

  /// Whether this mount rejects mutating operations.
  pub fn read_only(&self) -> bool {
    self.read_only
  }

  /// Probed capabilities for this mount.
  pub fn capabilities(&self) -> &FsCapabilities {
    &self.capabilities
  }

  /// Resolve a path relative to this `HostFs` root while enforcing confinement.
  pub fn resolve_relative(&self, rel: impl AsRef<Path>) -> Result<PathBuf, ConfinementError> {
    let candidate = self.root.join(rel.as_ref());
    self.confinement.resolve(&candidate)
  }

  /// Build the initial `rbep.v1.FsMounted` reply advertising this mount's
  /// capabilities and root inode.
  pub fn mounted_reply(&self, lock_mode: v1::FsLockMode) -> v1::FsMounted {
    // TODO(boxide-fs): migrate platform backends from needy/crates/core-executor/src/fs/{linux,unix,windows}.rs
    // to populate live root `FsAttr` metadata (mtime, perm, nlink, uid, gid, blksize).
    v1::FsMounted {
      root: Some(v1::FsAttr {
        ino: ROOT_INO,
        kind: v1::FsFileType::Directory as i32,
        perm: 0o755,
        nlink: 2,
        blksize: 4096,
        valid_ms: 1000,
        ..Default::default()
      }),
      generation: 1,
      lock_mode: lock_mode as i32,
      read_only: self.read_only,
      capabilities: self.capabilities.to_rbep_strings(),
      max_io_bytes: DEFAULT_MAX_IO_BYTES,
      resume: Vec::new(),
      resume_ms: 0,
      resumed: false,
    }
  }

  /// Dispatch a single `rbep.v1.FsRequest` and return its `rbep.v1.FsResponse`.
  ///
  /// Currently returns `ENOSYS` for all filesystem RPCs until the platform
  /// backends are migrated.
  pub fn handle_request(&self, req: &v1::FsRequest) -> v1::FsResponse {
    // TODO(boxide-fs): migrate platform backends from needy/crates/core-executor/src/fs/{linux,unix,windows}.rs
    // and wire all `v1::fs_request::Body` variants (Lookup, GetAttr, SetAttr, ReadDirPlus,
    // Open, Read, Write, Flush, Fsync, Release, Create, CreateAndWrite, Mkdir, Unlink, Rmdir,
    // Rename, Symlink, ReadLink, Link, StatFs, Forget, GetLock, SetLock, PrefetchTree).
    const LINUX_ENOSYS: i32 = 38;
    v1::FsResponse {
      id: req.id,
      body: Some(v1::fs_response::Body::Error(v1::FsError {
        errno: LINUX_ENOSYS,
        message: "HostFs backend dispatch not yet migrated".into(),
      })),
    }
  }
}

#[cfg(test)]
mod tests {
  use std::fs;

  use super::*;
  use tempfile::TempDir;

  #[test]
  fn host_fs_builds_mounted_reply_and_enforces_confinement() {
    let dir = TempDir::new().unwrap();
    let sub = dir.path().join("src");
    fs::create_dir_all(&sub).unwrap();

    let host_fs = HostFs::new(dir.path(), false).unwrap();
    assert!(!host_fs.read_only());

    let mounted = host_fs.mounted_reply(v1::FsLockMode::Local);
    assert_eq!(mounted.root.as_ref().unwrap().ino, ROOT_INO);
    assert_eq!(mounted.max_io_bytes, DEFAULT_MAX_IO_BYTES);
    assert!(mounted.capabilities.contains(&"fs.compound".to_owned()));

    let resolved = host_fs.resolve_relative("src").unwrap();
    assert_eq!(resolved, fs::canonicalize(&sub).unwrap());

    let err = host_fs.resolve_relative("../outside").unwrap_err();
    assert!(matches!(err, ConfinementError::EscapesRoot { .. }));
  }

  #[test]
  fn host_fs_handle_request_returns_enosys_scaffold() {
    let dir = TempDir::new().unwrap();
    let host_fs = HostFs::new(dir.path(), true).unwrap();

    let resp = host_fs.handle_request(&v1::FsRequest {
      id: 42,
      body: Some(v1::fs_request::Body::Statfs(v1::FsStatFs { ino: ROOT_INO })),
    });
    assert_eq!(resp.id, 42);
    match resp.body {
      Some(v1::fs_response::Body::Error(err)) => assert_eq!(err.errno, 38),
      other => panic!("expected ENOSYS FsError, got {other:?}"),
    }
  }
}
