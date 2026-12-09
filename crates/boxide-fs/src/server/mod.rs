//! Cross-platform host filesystem server (`HostFs`) for RBEP v1 file streams.
//!
//! Serves typed `rbep.v1` (`FsRequest` / `FsResponse`) RPCs rooted at a
//! directory or a single regular file on the host. Platform backends:
//! - Linux (`LinuxFs`): `openat2(RESOLVE_IN_ROOT | RESOLVE_NO_MAGICLINKS)` with
//!   `O_PATH` directory LRU caching and `F_OFD_*` per-handle locks.
//! - macOS / BSD (`UnixFs`): `openat` + `O_NOFOLLOW` + `(dev, ino)` inode table
//!   with `Forget` refcounting and hybrid in-process + `fcntl` locks.
//! - Windows (`WindowsFs`): Win32 `FILE_SHARE_DELETE`, `POSIX_SEMANTICS`
//!   unlink/rename, NTFS `FileId` inode mapping, and in-process advisory locks.

mod backend;
mod builder;
mod dispatch;
mod policy;
mod session;
pub(crate) mod watch;

pub use builder::HostFsBuilder;
pub use policy::PathPolicy;

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use boxide_proto::rbep::v1;

use crate::capabilities::FsCapabilities;
use crate::confinement::{ConfinementError, RootConfinement};
use crate::sync::lock;
use crate::wire::{DEFAULT_MAX_IO_BYTES, ROOT_INO, errno, fs_err};

use backend::PlatformFs;

pub(super) struct HostFsInner {
  pub(super) backend: PlatformFs,
  pub(super) root_path: PathBuf,
  pub(super) confinement: Option<RootConfinement>,
  pub(super) capabilities: FsCapabilities,
  pub(super) file_root: Option<v1::FsAttr>,
  pub(super) writable: bool,
  pub(super) lock_mode: v1::FsLockMode,
  pub(super) generation: u64,
  pub(super) case_insensitive: bool,
  pub(super) policy: Option<PathPolicy>,
  pub(super) paths: Mutex<policy::InodePaths>,
  pub(super) self_echo: watch::SelfEchoFilter,
}

/// Host-side RBEP v1 filesystem server.
///
/// Cloneable handle backed by an `Arc`, safe to share across concurrent Tokio
/// tasks handling a multiplexed RBEP v1 file stream.
#[derive(Clone)]
pub struct HostFs {
  pub(super) inner: Arc<HostFsInner>,
}

impl HostFs {
  /// Start building a [`HostFs`] rooted at `root`.
  pub fn builder(root: impl Into<PathBuf>) -> HostFsBuilder {
    HostFsBuilder::new(root)
  }

  /// Create a `HostFs` confined solely to `root`.
  pub fn new(root: impl AsRef<Path>, read_only: bool) -> crate::Result<Self> {
    let confinement = RootConfinement::new([root.as_ref()])?;
    Self::with_confinement(confinement, root, read_only)
  }

  /// Create a `HostFs` whose `root` is validated against an existing
  /// `RootConfinement` policy (for multi-root servers).
  pub fn with_confinement(confinement: RootConfinement, root: impl AsRef<Path>, read_only: bool) -> crate::Result<Self> {
    Self::builder(root.as_ref()).confinement(confinement).read_only(read_only).build()
  }

  /// Open a directory or regular file for serving RBEP v1 file stream RPCs.
  pub fn open(root: impl AsRef<Path>, writable: bool, lock_mode: v1::FsLockMode) -> Result<Self, v1::FsError> {
    Self::open_with_policy(root, writable, lock_mode, None)
  }

  /// Open a mount from its wire [`v1::FsMount`] request.
  pub fn open_mount(mount: &v1::FsMount) -> Result<Self, v1::FsError> {
    Self::open_mount_with_policy(mount, None)
  }

  /// Open a mount from its wire [`v1::FsMount`] request with an optional [`PathPolicy`].
  pub fn open_mount_with_policy(mount: &v1::FsMount, policy: Option<PathPolicy>) -> Result<Self, v1::FsError> {
    let root_str = std::str::from_utf8(&mount.root).map_err(|_| fs_err(errno::EINVAL, "non-UTF-8 mount root"))?;
    let lock_mode = v1::FsLockMode::try_from(mount.lock_mode).unwrap_or(v1::FsLockMode::Local);
    Self::open_with_policy(root_str, !mount.read_only, lock_mode, policy)
  }

  /// Open a directory or regular file with an optional [`PathPolicy`].
  pub fn open_with_policy(
    root: impl AsRef<Path>,
    writable: bool,
    lock_mode: v1::FsLockMode,
    policy: Option<PathPolicy>,
  ) -> Result<Self, v1::FsError> {
    let mut builder = Self::builder(root.as_ref()).writable(writable).lock_mode(lock_mode);
    if let Some(policy) = policy {
      builder = builder.policy(policy);
    }
    builder.build().map_err(crate::Error::into_fs_error)
  }

  /// Canonical or configured root path served by this `HostFs`.
  pub fn root(&self) -> &Path {
    &self.inner.root_path
  }

  /// Whether this mount rejects mutating operations.
  pub fn is_read_only(&self) -> bool {
    !self.inner.writable
  }

  /// True when the backing workspace filesystem is case-sensitive.
  pub fn is_case_sensitive(&self) -> bool {
    !self.inner.case_insensitive
  }

  /// True when this mount is backed by a single regular file rather than a directory.
  pub fn is_file_root(&self) -> bool {
    self.inner.file_root.is_some()
  }

  /// Probed capabilities for this mount.
  pub fn capabilities(&self) -> &FsCapabilities {
    &self.inner.capabilities
  }

  /// Resolve a path relative to this `HostFs` root while enforcing confinement.
  pub fn resolve_relative(&self, rel: impl AsRef<Path>) -> Result<PathBuf, ConfinementError> {
    let rel = rel.as_ref();
    if rel.is_absolute() || rel.components().any(|c| matches!(c, std::path::Component::RootDir | std::path::Component::Prefix(_))) {
      return Err(ConfinementError::EscapesRoot {
        requested: rel.to_path_buf(),
        resolved: rel.to_path_buf(),
      });
    }
    let candidate = self.inner.root_path.join(rel);
    if let Some(confinement) = &self.inner.confinement {
      confinement.resolve(&candidate)
    } else {
      let confinement = RootConfinement::new([self.inner.root_path.as_path()])?;
      confinement.resolve(&candidate)
    }
  }

  pub(crate) fn is_watch_excluded(&self, rel_path: &str) -> bool {
    self.inner.policy.as_ref().is_some_and(|p| p.is_excluded(rel_path))
  }

  pub(crate) fn is_recent_self_echo(&self, rel_path: &str) -> bool {
    self.inner.self_echo.is_recent(&self.inner.root_path, rel_path, self.inner.case_insensitive)
  }

  /// Resolves a mount-relative POSIX path to `(ino, parent_ino, name)`.
  pub(crate) fn resolve_watch_inodes(&self, rel_path: &str) -> (u64, u64, String) {
    let trimmed = rel_path.trim_matches('/');
    let (parent_rel, name) = match trimmed.rsplit_once('/') {
      Some((p, n)) => (p, n.to_string()),
      None => ("", trimmed.to_string()),
    };
    let abs_path = if trimmed.is_empty() {
      self.inner.root_path.clone()
    } else {
      self.inner.root_path.join(trimmed)
    };
    let parent_abs = if parent_rel.is_empty() {
      self.inner.root_path.clone()
    } else {
      self.inner.root_path.join(parent_rel)
    };

    let mut ino = self.inner.backend.lookup_ino_by_host_path(&abs_path).unwrap_or(0);
    let mut parent_ino = if parent_rel.is_empty() {
      ROOT_INO
    } else {
      self.inner.backend.lookup_ino_by_host_path(&parent_abs).unwrap_or(0)
    };

    if ino == 0 || parent_ino == 0 {
      let paths = lock(&self.inner.paths);
      if ino == 0 {
        ino = paths.find_ino(trimmed, self.inner.case_insensitive).unwrap_or(0);
      }
      if parent_ino == 0 {
        parent_ino = paths.find_ino(parent_rel, self.inner.case_insensitive).unwrap_or(0);
      }
    }
    (ino, parent_ino, name)
  }

  /// Attributes of the mounted workspace root (`ino = 1`).
  pub fn root_attr(&self) -> v1::FsAttr {
    let mut attr = self.inner.file_root.unwrap_or_else(|| self.inner.backend.root_attr());
    attr.ino = ROOT_INO;
    attr
  }

  /// Negotiated lock mode for this mount.
  pub fn lock_mode(&self) -> v1::FsLockMode {
    self.inner.lock_mode
  }

  /// Generation number reported for entries created in this session.
  pub fn generation(&self) -> u64 {
    self.inner.generation
  }

  fn build_mounted_reply(&self, lock_mode: v1::FsLockMode, watch_override: Option<bool>) -> v1::FsMounted {
    let mut caps = self.inner.capabilities.clone();
    caps.case_sensitive = !self.inner.case_insensitive;
    if let Some(watch) = watch_override {
      caps.watch = watch;
    }
    v1::FsMounted {
      root: Some(self.root_attr()),
      generation: self.inner.generation,
      lock_mode: lock_mode as i32,
      read_only: !self.inner.writable,
      capabilities: caps.to_rbep_strings(),
      max_io_bytes: DEFAULT_MAX_IO_BYTES,
      resume: Vec::new(),
      resume_ms: 0,
      resumed: false,
    }
  }

  /// Build the initial `rbep.v1.FsMounted` reply advertising this mount's
  /// capabilities and live root attributes.
  pub fn mounted_reply(&self, lock_mode: v1::FsLockMode) -> v1::FsMounted {
    self.build_mounted_reply(lock_mode, None)
  }

  pub(super) fn mounted_reply_with_watch(&self, watch_supported: bool) -> v1::FsMounted {
    self.build_mounted_reply(self.inner.lock_mode, Some(watch_supported))
  }

  /// Synchronously dispatch a single `rbep.v1.FsRequest` and return its `rbep.v1.FsResponse`.
  pub fn handle_request(&self, req: &v1::FsRequest) -> v1::FsResponse {
    let id = req.id;
    let Some(body) = req.body.clone() else {
      return err_response(id, fs_err(errno::EINVAL, "empty fs request"));
    };
    match dispatch::dispatch_sync(&self.inner, body) {
      Ok(resp_body) => v1::FsResponse {
        id,
        body: Some(resp_body),
      },
      Err(e) => err_response(id, e),
    }
  }

  /// Handle a single `FsRequest`, offloading blocking filesystem syscalls
  /// to Tokio's blocking thread pool.
  pub async fn handle(&self, req: v1::FsRequest) -> v1::FsResponse {
    let id = req.id;
    let Some(body) = req.body else {
      return err_response(id, fs_err(errno::EINVAL, "empty fs request"));
    };

    if matches!(body, v1::fs_request::Body::WatchControl(_)) {
      return v1::FsResponse {
        id,
        body: Some(v1::fs_response::Body::Ok(v1::FsOk {})),
      };
    }

    let inner = Arc::clone(&self.inner);
    let result = tokio::task::spawn_blocking(move || dispatch::dispatch_sync(&inner, body)).await;
    match result {
      Ok(Ok(resp_body)) => v1::FsResponse {
        id,
        body: Some(resp_body),
      },
      Ok(Err(e)) => err_response(id, e),
      Err(join_err) => err_response(id, fs_err(errno::EIO, format!("fs worker failed: {join_err}"))),
    }
  }
}

pub(super) fn err_response(id: u64, err: v1::FsError) -> v1::FsResponse {
  v1::FsResponse {
    id,
    body: Some(v1::fs_response::Body::Error(err)),
  }
}

#[cfg(test)]
mod whitebox_tests {
  use super::*;
  use crate::wire::linux_flags;

  fn req(body: v1::fs_request::Body) -> v1::FsRequest {
    v1::FsRequest { id: 1, body: Some(body) }
  }

  #[tokio::test]
  async fn repro_f7_self_echo_does_not_swallow_external_host_write_within_200ms() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("fmt.rs");
    std::fs::write(&file, b"fn main(){}").unwrap();
    let fs = HostFs::open(dir.path(), true, v1::FsLockMode::Local).unwrap();

    let entry = match fs
      .handle(req(v1::fs_request::Body::Lookup(v1::FsLookup {
        parent: ROOT_INO,
        name: b"fmt.rs".to_vec(),
      })))
      .await
      .body
    {
      Some(v1::fs_response::Body::Entry(e)) => e,
      other => panic!("unexpected: {other:?}"),
    };
    let ino = entry.attr.unwrap().ino;
    let fh = match fs
      .handle(req(v1::fs_request::Body::Open(v1::FsOpen {
        ino,
        flags: linux_flags::O_RDWR,
        writeback: false,
      })))
      .await
      .body
    {
      Some(v1::fs_response::Body::Opened(o)) => o.fh,
      other => panic!("unexpected: {other:?}"),
    };
    match fs
      .handle(req(v1::fs_request::Body::Write(v1::FsWrite {
        ino,
        fh,
        offset: 0,
        data: b"fn main() { 1 }".to_vec(),
      })))
      .await
      .body
    {
      Some(v1::fs_response::Body::Written(w)) => assert_eq!(w.written, 15),
      other => panic!("expected Written for guest write, got {other:?}"),
    }

    // Immediately (<200ms) an external host formatter modifies the file to a different size/content.
    std::fs::write(&file, b"fn main() {\n    let formatted = 1;\n}\n").unwrap();

    // A state-aware self-echo filter must NOT suppress this external modification.
    assert!(!fs.is_recent_self_echo("fmt.rs"), "external host write within 200ms of guest write was wrongly swallowed as self-echo");
  }

  #[tokio::test]
  async fn repro_f15b_watch_resolve_survives_external_host_dir_rename() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(dir.path().join("dir_a")).unwrap();
    std::fs::write(dir.path().join("dir_a/file.txt"), b"v1").unwrap();
    let fs = HostFs::open(dir.path(), true, v1::FsLockMode::Local).unwrap();

    let dir_ino = match fs
      .handle(req(v1::fs_request::Body::Lookup(v1::FsLookup {
        parent: ROOT_INO,
        name: b"dir_a".to_vec(),
      })))
      .await
      .body
    {
      Some(v1::fs_response::Body::Entry(e)) => e.attr.unwrap().ino,
      other => panic!("unexpected: {other:?}"),
    };
    let file_ino = match fs
      .handle(req(v1::fs_request::Body::Lookup(v1::FsLookup {
        parent: dir_ino,
        name: b"file.txt".to_vec(),
      })))
      .await
      .body
    {
      Some(v1::fs_response::Body::Entry(e)) => e.attr.unwrap().ino,
      other => panic!("unexpected: {other:?}"),
    };

    std::fs::rename(dir.path().join("dir_a"), dir.path().join("dir_b")).unwrap();
    std::fs::write(dir.path().join("dir_b/file.txt"), b"v2-after-rename").unwrap();

    let (resolved_ino, resolved_parent, resolved_name) = fs.resolve_watch_inodes("dir_b/file.txt");
    assert_eq!(resolved_name, "file.txt");
    assert_eq!(resolved_ino, file_ino, "watch inode resolution must find live file_ino after external parent rename");
    assert_eq!(resolved_parent, dir_ino, "watch parent resolution must find live dir_ino after external rename");
  }

  #[tokio::test]
  async fn repro_f8_prefetch_tree_on_subdirectory_enforces_policy_and_records_full_rel_path() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(dir.path().join("sub")).unwrap();
    std::fs::write(dir.path().join("sub/secret.txt"), "top-secret").unwrap();
    std::fs::write(dir.path().join("sub/visible.txt"), "hello").unwrap();

    let policy = PathPolicy::new(dir.path(), vec!["sub/secret.txt".to_string()], Vec::new());
    let fs = HostFs::open_with_policy(dir.path(), true, v1::FsLockMode::Local, Some(policy)).unwrap();

    let sub_resp = fs
      .handle(req(v1::fs_request::Body::Lookup(v1::FsLookup {
        parent: ROOT_INO,
        name: b"sub".to_vec(),
      })))
      .await;
    let Some(v1::fs_response::Body::Entry(sub_entry)) = sub_resp.body else {
      panic!("expected Entry for sub, got {:?}", sub_resp.body);
    };
    let sub_ino = sub_entry.attr.unwrap().ino;

    let pf_resp = fs
      .handle(req(v1::fs_request::Body::PrefetchTree(v1::FsPrefetchTree {
        ino: sub_ino,
        max_depth: 2,
        max_dirs: 16,
        skip_names: Vec::new(),
      })))
      .await;
    let Some(v1::fs_response::Body::PrefetchTree(reply)) = pf_resp.body else {
      panic!("expected PrefetchTreeReply, got {:?}", pf_resp.body);
    };
    let names: Vec<String> = reply.dirs.iter().flat_map(|d| d.entries.iter().map(|e| String::from_utf8_lossy(&e.name).into_owned())).collect();
    assert!(!names.iter().any(|n| n == "secret.txt"), "excluded sub/secret.txt leaked via PrefetchTree(sub_ino): {names:?}");
    assert!(names.iter().any(|n| n == "visible.txt"));
    let (vis_ino, _, _) = fs.resolve_watch_inodes("sub/visible.txt");
    assert_ne!(vis_ino, 0, "PrefetchTree(sub_ino) must record full relative path sub/visible.txt");
  }
}
