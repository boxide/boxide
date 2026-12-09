//! OS and mount filesystem capabilities matching RBEP v1 §7.

use std::io;
use std::path::Path;

use crate::case_sensitivity::probe_case_sensitivity;

/// RBEP §7 capability strings for file streams.
pub mod rbep_cap {
  pub const CASE_SENSITIVE: &str = "fs.case-sensitive";
  pub const SYMLINK: &str = "fs.symlink";
  pub const LINK: &str = "fs.link";
  pub const RENAME_REPLACE_OPEN: &str = "fs.rename-replace-open";
  pub const LOCKS: &str = "fs.locks";
  pub const OWNERSHIP: &str = "fs.ownership";
  pub const COMPOUND: &str = "fs.compound";
  pub const PREFETCH_TREE: &str = "fs.prefetch-tree";
  pub const WATCH: &str = "fs.watch";
}

/// Real OS and mount capabilities reported in `rbep.v1.FsMounted.capabilities`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct FsCapabilities {
  /// `fs.case-sensitive`: mount distinguishes filenames differing only in case.
  pub case_sensitive: bool,
  /// `fs.symlink`: server supports `FsSymlink` and `FsReadLink`.
  pub symlink: bool,
  /// `fs.link`: server supports hard links (`FsLink`).
  pub hard_link: bool,
  /// `fs.rename-replace-open`: server can atomically replace an open target
  /// file via `FsRename` (POSIX `rename`, Windows `POSIX_SEMANTICS`).
  pub rename_replace_open: bool,
  /// `fs.locks`: server supports remote advisory byte-range locks (`FsGetLock`
  /// / `FsSetLock`).
  pub locks: bool,
  /// `fs.ownership`: server allows `chown` (`FsSetAttr.uid` / `gid`).
  pub ownership: bool,
  /// `fs.compound`: server supports compound ops such as `FsCreateAndWrite`.
  pub compound: bool,
  /// `fs.prefetch-tree`: server supports batched `FsPrefetchTree`.
  pub prefetch_tree: bool,
  /// `fs.watch`: server pushes debounced `FsEventBatch` change notifications.
  pub watch: bool,
}

impl FsCapabilities {
  /// Probe real capabilities for the current host OS and an optional mount
  /// directory.
  ///
  /// When `dir` is `Some`, `case_sensitive` is probed non-destructively against
  /// that directory's mount. When `dir` is `None`, the host OS default is used.
  pub fn probe(dir: Option<&Path>) -> io::Result<Self> {
    let case_sensitive = match dir {
      Some(path) => probe_case_sensitivity(path)?,
      None => cfg!(target_os = "linux"),
    };

    // Unix hosts support symlinks, hard links, rename-over-open, and POSIX
    // byte-range locks natively. On Windows, hard links and POSIX-semantics
    // rename are supported on NTFS, while symlink creation requires Developer
    // Mode or SeCreateSymbolicLinkPrivilege.
    let is_unix = cfg!(unix);
    let is_windows = cfg!(windows);

    Ok(Self {
      case_sensitive,
      symlink: is_unix,
      hard_link: is_unix || is_windows,
      rename_replace_open: is_unix || is_windows,
      locks: is_unix || is_windows,
      // Unprivileged processes cannot arbitrarily chown files; only advertise
      // `fs.ownership` when running with privilege (deferred until backend
      // migration checks effective uid == 0 on Unix).
      ownership: false,
      compound: true,
      prefetch_tree: true,
      watch: is_unix || is_windows,
    })
  }

  /// Set whether the mount distinguishes filenames differing only in case.
  pub fn with_case_sensitive(mut self, case_sensitive: bool) -> Self {
    self.case_sensitive = case_sensitive;
    self
  }

  /// Set whether `FsSymlink` and `FsReadLink` are supported.
  pub fn with_symlink(mut self, symlink: bool) -> Self {
    self.symlink = symlink;
    self
  }

  /// Set whether hard links (`FsLink`) are supported.
  pub fn with_hard_link(mut self, hard_link: bool) -> Self {
    self.hard_link = hard_link;
    self
  }

  /// Set whether `FsRename` can atomically replace an open target file.
  pub fn with_rename_replace_open(mut self, rename_replace_open: bool) -> Self {
    self.rename_replace_open = rename_replace_open;
    self
  }

  /// Set whether remote advisory byte-range locks are supported.
  pub fn with_locks(mut self, locks: bool) -> Self {
    self.locks = locks;
    self
  }

  /// Set whether `chown` (`FsSetAttr.uid` / `gid`) is permitted.
  pub fn with_ownership(mut self, ownership: bool) -> Self {
    self.ownership = ownership;
    self
  }

  /// Set whether compound operations such as `FsCreateAndWrite` are supported.
  pub fn with_compound(mut self, compound: bool) -> Self {
    self.compound = compound;
    self
  }

  /// Set whether batched `FsPrefetchTree` is supported.
  pub fn with_prefetch_tree(mut self, prefetch_tree: bool) -> Self {
    self.prefetch_tree = prefetch_tree;
    self
  }

  /// Set whether host-pushed `FsEventBatch` change notifications are supported.
  pub fn with_watch(mut self, watch: bool) -> Self {
    self.watch = watch;
    self
  }

  /// Convert enabled capabilities into canonical RBEP §7 capability strings.
  pub fn to_rbep_strings(&self) -> Vec<String> {
    let mut caps = Vec::with_capacity(8);
    if self.case_sensitive {
      caps.push(rbep_cap::CASE_SENSITIVE.to_owned());
    }
    if self.symlink {
      caps.push(rbep_cap::SYMLINK.to_owned());
    }
    if self.hard_link {
      caps.push(rbep_cap::LINK.to_owned());
    }
    if self.rename_replace_open {
      caps.push(rbep_cap::RENAME_REPLACE_OPEN.to_owned());
    }
    if self.locks {
      caps.push(rbep_cap::LOCKS.to_owned());
    }
    if self.ownership {
      caps.push(rbep_cap::OWNERSHIP.to_owned());
    }
    if self.compound {
      caps.push(rbep_cap::COMPOUND.to_owned());
    }
    if self.prefetch_tree {
      caps.push(rbep_cap::PREFETCH_TREE.to_owned());
    }
    if self.watch {
      caps.push(rbep_cap::WATCH.to_owned());
    }
    caps
  }
}

#[cfg(test)]
mod tests {
  use super::*;
  use tempfile::TempDir;

  #[test]
  fn probe_reports_expected_rbep_strings() {
    let dir = TempDir::new().unwrap();
    let caps = FsCapabilities::probe(Some(dir.path())).unwrap();
    let strings = caps.to_rbep_strings();

    assert!(strings.contains(&rbep_cap::COMPOUND.to_owned()));
    assert!(strings.contains(&rbep_cap::PREFETCH_TREE.to_owned()));
    assert!(strings.contains(&rbep_cap::LOCKS.to_owned()));
    #[cfg(unix)]
    {
      assert!(caps.symlink);
      assert!(strings.contains(&rbep_cap::SYMLINK.to_owned()));
      assert!(strings.contains(&rbep_cap::RENAME_REPLACE_OPEN.to_owned()));
    }
  }
}
