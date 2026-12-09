//! Fluent [`HostFsBuilder`] for configuring and opening a [`HostFs`] mount.

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use boxide_proto::rbep::v1;

use crate::capabilities::FsCapabilities;
use crate::confinement::RootConfinement;
use crate::wire::{FileName, ROOT_INO, errno, fs_err};

use super::backend::PlatformFs;
use super::{HostFs, HostFsInner, PathPolicy, policy, watch};

/// Fluent builder for configuring and opening a [`HostFs`] mount.
#[must_use = "call `.build()` to open the configured HostFs mount"]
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

  /// Create a builder pre-populated from a wire [`v1::FsMount`] request.
  pub fn from_mount(mount: &v1::FsMount) -> crate::Result<Self> {
    let root_str = std::str::from_utf8(&mount.root).map_err(|_| fs_err(errno::EINVAL, "non-UTF-8 mount root"))?;
    let lock_mode = v1::FsLockMode::try_from(mount.lock_mode).unwrap_or(v1::FsLockMode::Local);
    Ok(Self::new(root_str).read_only(mount.read_only).lock_mode(lock_mode))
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
    let policy = match self.policy.filter(|p| !p.is_empty()) {
      Some(p) => {
        let p = p.anchor_root(&root);
        Some(if case_insensitive {
          p.with_case_insensitive(true)?
        } else {
          p
        })
      }
      None => None,
    };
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
      .unwrap_or_else(|_| {
        FsCapabilities::default()
          .with_case_sensitive(!case_insensitive)
          .with_symlink(cfg!(unix))
          .with_hard_link(cfg!(unix) || cfg!(windows))
          .with_rename_replace_open(cfg!(unix) || cfg!(windows))
          .with_locks(cfg!(unix) || cfg!(windows))
          .with_compound(true)
          .with_prefetch_tree(true)
          .with_watch(cfg!(unix) || cfg!(windows))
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
