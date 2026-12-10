//! Routing policy, local domain types, and open-flag translation for hybrid
//! `/tmp` overlays.

use std::fs::OpenOptions;
use std::path::PathBuf;
use std::time::{SystemTime, UNIX_EPOCH};

use crate::wire::{FileName, linux_flags};

/// High bit marking open file handles owned by [`super::HybridTmpOverlay`].
/// Disjoint from `SmallFileCache`'s `1 << 63` handle bit and remote handles.
pub(crate) const HYBRID_LOCAL_FH_BIT: u64 = 1 << 62;

/// Default actor-local tmpfs directory backing hybrid `/tmp` entries.
#[cfg(test)]
pub(super) const DEFAULT_BACKING_DIR: &str = "/run/boxide/tmp-local";

/// File kind for a local overlay inode.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum LocalKind {
  Regular,
  Directory,
  Symlink,
  Socket,
  NamedPipe,
}

/// Platform-neutral attributes returned by [`super::HybridTmpOverlay`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct LocalAttr {
  pub(crate) ino: u64,
  pub(crate) size: u64,
  pub(crate) blocks: u64,
  pub(crate) atime_sec: i64,
  pub(crate) atime_nsec: u32,
  pub(crate) mtime_sec: i64,
  pub(crate) mtime_nsec: u32,
  pub(crate) ctime_sec: i64,
  pub(crate) ctime_nsec: u32,
  pub(crate) kind: LocalKind,
  pub(crate) perm: u16,
  pub(crate) nlink: u32,
  pub(crate) uid: u32,
  pub(crate) gid: u32,
  pub(crate) blksize: u32,
}

/// A local child directory entry merged into `readdirplus`.
#[derive(Debug, Clone)]
pub(crate) struct LocalDirEntry {
  pub(crate) ino: u64,
  pub(crate) name: String,
  pub(crate) attr: LocalAttr,
}

/// Outcome of [`super::HybridTmpOverlay::rename`], telling the FUSE layer whether
/// the rename completed locally, should proceed remotely, or requires a
/// cross-layer copy-and-unlink migration for a regular file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum RenameOutcome {
  /// Completed completely inside the local overlay.
  Local,
  /// Both source and destination live on the remote filesystem.
  Remote,
  /// Source is on the remote filesystem and destination belongs in the local overlay.
  RemoteToLocal,
  /// Source is a local backing regular file and destination is on the remote filesystem.
  LocalToRemote { src_path: PathBuf, perm: u16 },
}

/// True when `name` looks like a Linux ELF shared object or native addon
/// filename (`*.so`, `*.so.<version>` such as `libfoo.so.1.2`, or `*.node`
/// such as Bun/Node-API native addons).
fn is_shared_library(name: &str) -> bool {
  if name.ends_with(".so") && name.len() > 3 {
    return true;
  }
  if name.ends_with(".node") && name.len() > 5 {
    return true;
  }
  if let Some((stem, ver)) = name.rsplit_once(".so.") {
    return !stem.is_empty() && !ver.is_empty() && ver.bytes().all(|b| b.is_ascii_digit() || b == b'.');
  }
  false
}

/// True when a top-level entry under `/tmp` belongs exclusively to the actor
/// and should stay on local tmpfs rather than crossing `FsService`.
pub(crate) fn is_local_prefix(name: &str) -> bool {
  name == "cc-socks" || name == "boxide-paste" || name.starts_with("boxide-") || name.starts_with(".bun-") || is_shared_library(name)
}

pub(super) fn now_ts() -> (i64, u32) {
  match SystemTime::now().duration_since(UNIX_EPOCH) {
    Ok(d) => (d.as_secs() as i64, d.subsec_nanos()),
    Err(_) => (0, 0),
  }
}

pub(super) fn validate_name(name: &str) -> Result<(), i32> {
  FileName::parse(name).map(|_| ()).map_err(|e| e.errno)
}

pub(super) fn apply_open_flags(opts: &mut OpenOptions, flags: u32, create: bool) {
  match flags & linux_flags::O_ACCMODE {
    linux_flags::O_WRONLY => {
      // Promote O_WRONLY -> O_RDWR so partial-page read-modify-write under
      // FUSE_WRITEBACK_CACHE succeeds instead of failing with EBADF.
      opts.read(true).write(true);
    }
    linux_flags::O_RDWR => {
      opts.read(true).write(true);
    }
    _ => {
      if create {
        opts.read(true).write(true);
      } else {
        opts.read(true);
      }
    }
  }
  if create {
    if (flags & linux_flags::O_EXCL) != 0 {
      opts.create_new(true);
    } else {
      opts.create(true);
    }
  }
  if (flags & linux_flags::O_TRUNC) != 0 {
    opts.truncate(true);
  }
  // Do NOT set `opts.append(true)`: under FUSE_WRITEBACK_CACHE, the kernel
  // computes write offsets itself and `pwrite` at explicit offsets must honor
  // them rather than forcing every write to EOF.
}
