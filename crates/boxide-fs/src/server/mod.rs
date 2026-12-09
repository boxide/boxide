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
mod dispatch;
mod policy;
pub(crate) mod watch;

#[cfg(test)]
mod tests;

pub use policy::PathPolicy;

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use boxide_proto::rbep::v1;
use futures_util::{Stream, StreamExt};
use tokio::sync::mpsc;
use tokio::task::JoinSet;

use crate::capabilities::FsCapabilities;
use crate::confinement::{ConfinementError, RootConfinement};
use crate::sync::lock;
use crate::wire::{DEFAULT_MAX_IO_BYTES, FileName, ROOT_INO, errno, fs_err};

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

/// Fluent builder for configuring and opening a [`HostFs`] mount.
pub struct HostFsBuilder {
  root: PathBuf,
  writable: bool,
  lock_mode: v1::FsLockMode,
  confinement: Option<RootConfinement>,
  policy: Option<PathPolicy>,
}

impl HostFsBuilder {
  /// Create a new builder targeting `root` (writable, `FsLockMode::Local` by default).
  pub fn new(root: impl Into<PathBuf>) -> Self {
    Self {
      root: root.into(),
      writable: true,
      lock_mode: v1::FsLockMode::Local,
      confinement: None,
      policy: None,
    }
  }

  /// Configure whether mutating operations are rejected with `EROFS`.
  pub fn read_only(mut self, read_only: bool) -> Self {
    self.writable = !read_only;
    self
  }

  /// Configure whether mutating operations are permitted.
  pub fn writable(mut self, writable: bool) -> Self {
    self.writable = writable;
    self
  }

  /// Configure the negotiated advisory lock mode for this mount.
  pub fn lock_mode(mut self, lock_mode: v1::FsLockMode) -> Self {
    self.lock_mode = lock_mode;
    self
  }

  /// Validate `root` against an existing [`RootConfinement`] policy.
  pub fn confinement(mut self, confinement: RootConfinement) -> Self {
    self.confinement = Some(confinement);
    self
  }

  /// Attach a [`PathPolicy`] enforcing path exclusions and read-only subtrees.
  pub fn policy(mut self, policy: PathPolicy) -> Self {
    self.policy = Some(policy);
    self
  }

  /// Open the backing filesystem and construct the [`HostFs`] server handle.
  pub fn build(self) -> crate::Result<HostFs> {
    let (root, probed_caps, confinement) = if let Some(confinement) = self.confinement {
      let canonical_root = confinement.resolve(&self.root)?;
      let capabilities = FsCapabilities::probe(Some(&canonical_root)).map_err(|source| crate::Error::CapabilityProbe {
        path: canonical_root.clone(),
        source,
      })?;
      (canonical_root, Some(capabilities), Some(confinement))
    } else {
      (self.root, None, None)
    };

    let metadata = std::fs::symlink_metadata(&root)?;
    let (backend, file_root) = if metadata.is_file() {
      let parent = root.parent().filter(|p| !p.as_os_str().is_empty()).unwrap_or_else(|| Path::new("."));
      let name = root.file_name().and_then(|s| s.to_str()).ok_or_else(|| fs_err(errno::EINVAL, "non-UTF-8 mount filename"))?;
      let backend = PlatformFs::open(parent)?;
      let attr = backend.lookup(ROOT_INO, FileName::parse(name)?)?;
      if attr.kind != v1::FsFileType::Regular as i32 {
        return Err(fs_err(errno::EINVAL, "mount source must be a regular file").into());
      }
      (backend, Some(attr))
    } else {
      (PlatformFs::open(&root)?, None)
    };

    let case_insensitive = backend.case_insensitive();
    let policy = self.policy.filter(|p| !p.is_empty()).map(|p| {
      if case_insensitive {
        p.with_case_insensitive(true)
      } else {
        p
      }
    });
    let mut paths = policy::InodePaths::default();
    if let Some(ref attr) = file_root {
      paths.record(attr.ino, String::new());
    }
    let effective_lock_mode = match self.lock_mode {
      v1::FsLockMode::Unspecified => v1::FsLockMode::Local,
      other => other,
    };

    let mut capabilities = probed_caps.unwrap_or_else(|| {
      FsCapabilities::probe(if metadata.is_dir() {
        Some(root.as_path())
      } else {
        None
      })
      .unwrap_or(FsCapabilities {
        case_sensitive: !case_insensitive,
        symlink: cfg!(unix),
        hard_link: cfg!(unix) || cfg!(windows),
        rename_replace_open: cfg!(unix) || cfg!(windows),
        locks: cfg!(unix) || cfg!(windows),
        ownership: false,
        compound: true,
        prefetch_tree: true,
        watch: cfg!(unix) || cfg!(windows),
      })
    });
    capabilities.case_sensitive = !case_insensitive;

    Ok(HostFs {
      inner: Arc::new(HostFsInner {
        backend,
        root_path: root,
        confinement,
        capabilities,
        file_root,
        writable: self.writable,
        lock_mode: effective_lock_mode,
        generation: 1,
        case_insensitive,
        policy,
        paths: Mutex::new(paths),
        self_echo: watch::SelfEchoFilter::default(),
      }),
    })
  }
}

/// Host-side RBEP v1 filesystem server.
///
/// Cloneable handle backed by an `Arc`, safe to share across concurrent Tokio
/// tasks handling a multiplexed RBEP v1 file stream.
#[derive(Clone)]
pub struct HostFs {
  inner: Arc<HostFsInner>,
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

  fn mounted_reply_with_watch(&self, watch_supported: bool) -> v1::FsMounted {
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

  /// Serve a multiplexed RBEP v1 file stream: opens the mount described by
  /// `mount_req`, emits the initial `id = 0` `FsMounted` frame, starts the
  /// host watcher (for writable directory mounts), and dispatches incoming
  /// `FsRequest`s concurrently onto Tokio tasks.
  pub async fn serve_stream<In, E, OpenFn>(mount_req: v1::FsMount, mut incoming: In, outbound: mpsc::Sender<v1::FsResponse>, open_fs: OpenFn)
  where
    In: Stream<Item = Result<v1::FsRequest, E>> + Unpin + Send + 'static,
    E: std::fmt::Display + Send + 'static,
    OpenFn: FnOnce(&v1::FsMount) -> Result<HostFs, v1::FsError> + Send,
  {
    let fs = match open_fs(&mount_req) {
      Ok(fs) => fs,
      Err(err) => {
        let _ = outbound.send(err_response(0, err)).await;
        return;
      }
    };

    let watch_ready = Arc::new(tokio::sync::Notify::new());
    let watcher = if !fs.is_read_only() && !fs.is_file_root() {
      watch::start_watch(fs.clone(), outbound.clone(), Arc::clone(&watch_ready)).await
    } else {
      None
    };
    let watch_supported = watcher.is_some();

    if outbound
      .send(v1::FsResponse {
        id: 0,
        body: Some(v1::fs_response::Body::Mounted(fs.mounted_reply_with_watch(watch_supported))),
      })
      .await
      .is_err()
    {
      return;
    }
    watch_ready.notify_one();

    let mut tasks = JoinSet::new();
    while let Some(item) = incoming.next().await {
      match item {
        Ok(req) => {
          if let Some(v1::fs_request::Body::WatchControl(ctrl)) = &req.body {
            if let Some(w) = &watcher {
              w.apply_control(ctrl);
            }
            let _ = outbound
              .send(v1::FsResponse {
                id: req.id,
                body: Some(v1::fs_response::Body::Ok(v1::FsOk {})),
              })
              .await;
            continue;
          }
          let fs = fs.clone();
          let tx = outbound.clone();
          tasks.spawn(async move {
            let resp = fs.handle(req).await;
            let _ = tx.send(resp).await;
          });
        }
        Err(err) => {
          tracing::debug!("fs session stream error: {err}");
          break;
        }
      }
      while tasks.try_join_next().is_some() {}
    }

    while tasks.join_next().await.is_some() {}
  }
}

fn err_response(id: u64, err: v1::FsError) -> v1::FsResponse {
  v1::FsResponse {
    id,
    body: Some(v1::fs_response::Body::Error(err)),
  }
}
