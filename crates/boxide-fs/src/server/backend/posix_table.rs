//! Shared POSIX inode table, bounded directory-FD LRU cache, handle table, and
//! `libc` syscall/stat/lock translation helpers used by `UnixFs` and `LinuxFs`.

use std::collections::HashMap;
use std::ffi::{CStr, CString, OsStr};
use std::io;
use std::os::fd::{OwnedFd, RawFd};
use std::os::unix::ffi::OsStrExt;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use boxide_proto::rbep::v1;

use crate::sync::lock;
use crate::wire::{FileName, ROOT_INO, errno, fs_err, io_to_fs_err};

pub(super) type DevIno = (u64, u64);

pub(super) struct InodeData {
  pub(super) dev_ino: DevIno,
  pub(super) kind: v1::FsFileType,
  /// Last known `(parent_ino, name)` for reopening evicted directories,
  /// statting/opening closed regular files, and reading symlinks.
  pub(super) loc: Mutex<Option<(u64, CString)>>,
  pub(super) refcount: AtomicU64,
}

impl InodeData {
  /// Non-zero CAS increment: forbids `0 -> 1` resurrection of an evicted inode.
  pub(super) fn try_inc_ref(&self) -> bool {
    let mut cur = self.refcount.load(Ordering::Acquire);
    while cur > 0 {
      let Some(next) = cur.checked_add(1) else {
        return false;
      };
      match self.refcount.compare_exchange_weak(cur, next, Ordering::AcqRel, Ordering::Acquire) {
        Ok(_) => return true,
        Err(actual) => cur = actual,
      }
    }
    false
  }

  pub(super) fn dec_ref(&self, n: u64) -> u64 {
    let mut cur = self.refcount.load(Ordering::Acquire);
    loop {
      let next = cur.saturating_sub(n);
      match self.refcount.compare_exchange_weak(cur, next, Ordering::AcqRel, Ordering::Acquire) {
        Ok(prev) => return prev,
        Err(actual) => cur = actual,
      }
    }
  }
}

pub(super) struct InodeStore {
  pub(super) by_ino: HashMap<u64, Arc<InodeData>>,
  pub(super) by_key: HashMap<DevIno, u64>,
}

/// Bounded LRU cache of non-root directory file descriptors.
///
/// Cache hits and removals are O(1); eviction scans the cache only when
/// inserting above `cap`.
pub(super) struct DirFdCache {
  cap: usize,
  tick: u64,
  entries: HashMap<u64, (Arc<OwnedFd>, u64)>,
}

impl DirFdCache {
  pub(super) fn new(cap: usize) -> Self {
    Self {
      cap,
      tick: 0,
      entries: HashMap::new(),
    }
  }

  fn next_tick(&mut self) -> u64 {
    self.tick = self.tick.wrapping_add(1);
    self.tick
  }

  pub(super) fn get(&mut self, ino: u64) -> Option<Arc<OwnedFd>> {
    let tick = self.next_tick();
    let entry = self.entries.get_mut(&ino)?;
    entry.1 = tick;
    Some(Arc::clone(&entry.0))
  }

  pub(super) fn insert(&mut self, ino: u64, fd: Arc<OwnedFd>) {
    if ino == ROOT_INO || self.cap == 0 {
      return;
    }
    let tick = self.next_tick();
    self.entries.insert(ino, (fd, tick));
    while self.entries.len() > self.cap {
      if let Some(&lru_ino) = self.entries.iter().min_by_key(|&(_, &(_, t))| t).map(|(k, _)| k) {
        self.entries.remove(&lru_ino);
      } else {
        break;
      }
    }
  }

  pub(super) fn remove(&mut self, ino: u64) {
    self.entries.remove(&ino);
  }

  #[cfg(test)]
  pub(super) fn len(&self) -> usize {
    self.entries.len()
  }
}

pub(super) struct HandleData {
  pub(super) ino: u64,
  pub(super) writable: bool,
  pub(super) fd: OwnedFd,
}

/// Returns a directory-FD cache capacity that stays safely below the current
/// process's `RLIMIT_NOFILE` soft limit using `divisor` as the fraction of
/// `rlim_cur` allocated per session.
pub(super) fn effective_dir_fd_cache_cap(default_cap: usize, divisor: u64) -> usize {
  let mut lim = libc::rlimit {
    rlim_cur: 0,
    rlim_max: 0,
  };
  // SAFETY: `lim` is a valid out-pointer to `libc::rlimit`.
  let rc = unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut lim) };
  if rc == 0 && lim.rlim_cur != libc::RLIM_INFINITY && lim.rlim_cur > 0 {
    let budget = usize::try_from(lim.rlim_cur / divisor.max(1)).unwrap_or(default_cap);
    budget.clamp(16, default_cap)
  } else {
    default_cap
  }
}

pub(super) fn node_loc(node: &InodeData) -> Result<(u64, CString), v1::FsError> {
  lock(&node.loc).clone().ok_or_else(|| fs_err(errno::ENOENT, "inode has no parent path"))
}

pub(super) fn is_safe_inode(mode: libc::mode_t) -> bool {
  matches!(mode & libc::S_IFMT, libc::S_IFREG | libc::S_IFDIR | libc::S_IFLNK)
}

pub(super) fn mode_to_file_type(mode: libc::mode_t) -> v1::FsFileType {
  match mode & libc::S_IFMT {
    libc::S_IFREG => v1::FsFileType::Regular,
    libc::S_IFDIR => v1::FsFileType::Directory,
    libc::S_IFLNK => v1::FsFileType::Symlink,
    _ => v1::FsFileType::Unspecified,
  }
}

#[allow(clippy::unnecessary_cast)]
pub(super) fn stat_dev_ino(st: &libc::stat) -> DevIno {
  (st.st_dev as u64, st.st_ino as u64)
}

#[allow(clippy::unnecessary_cast)]
pub(super) fn stat_to_attr(ino: u64, st: &libc::stat) -> v1::FsAttr {
  v1::FsAttr {
    ino,
    size: st.st_size.max(0) as u64,
    blocks: st.st_blocks.max(0) as u64,
    atime_sec: st.st_atime as i64,
    atime_nsec: st.st_atime_nsec.max(0) as u32,
    mtime_sec: st.st_mtime as i64,
    mtime_nsec: st.st_mtime_nsec.max(0) as u32,
    ctime_sec: st.st_ctime as i64,
    ctime_nsec: st.st_ctime_nsec.max(0) as u32,
    kind: mode_to_file_type(st.st_mode) as i32,
    perm: (st.st_mode & 0o7777) as u32,
    nlink: st.st_nlink as u32,
    uid: st.st_uid,
    gid: st.st_gid,
    blksize: st.st_blksize.max(0) as u32,
    valid_ms: 1000,
  }
}

pub(super) fn fstat_fd(fd: RawFd) -> Result<libc::stat, v1::FsError> {
  let mut st: libc::stat = unsafe { std::mem::zeroed() };
  let rc = unsafe { libc::fstat(fd, &mut st) };
  if rc < 0 {
    return Err(io_to_fs_err(io::Error::last_os_error()));
  }
  Ok(st)
}

pub(super) fn fstatat_nofollow(dirfd: RawFd, name: &CStr) -> Result<libc::stat, v1::FsError> {
  let mut st: libc::stat = unsafe { std::mem::zeroed() };
  let rc = unsafe { libc::fstatat(dirfd, name.as_ptr(), &mut st, libc::AT_SYMLINK_NOFOLLOW) };
  if rc < 0 {
    return Err(io_to_fs_err(io::Error::last_os_error()));
  }
  Ok(st)
}

pub(super) fn pwrite_all(fd: RawFd, mut data: &[u8], mut offset: u64) -> Result<usize, v1::FsError> {
  let mut total = 0usize;
  while !data.is_empty() {
    let n = unsafe { libc::pwrite(fd, data.as_ptr().cast(), data.len(), offset as libc::off_t) };
    if n < 0 {
      let err = io::Error::last_os_error();
      if err.raw_os_error() == Some(libc::EINTR) {
        continue;
      }
      return Err(io_to_fs_err(err));
    }
    let n = n as usize;
    total += n;
    offset += n as u64;
    data = &data[n..];
  }
  Ok(total)
}

pub(super) fn range_to_flock(range: &v1::FsLockRange) -> Result<libc::flock, v1::FsError> {
  let kind = v1::FsLockType::try_from(range.kind).unwrap_or(v1::FsLockType::Unspecified);
  let l_type = match kind {
    v1::FsLockType::Read => libc::F_RDLCK,
    v1::FsLockType::Write => libc::F_WRLCK,
    v1::FsLockType::Unlock => libc::F_UNLCK,
    v1::FsLockType::Unspecified => return Err(fs_err(errno::EINVAL, "unspecified lock type")),
  };
  if range.end < range.start {
    return Err(fs_err(errno::EINVAL, "lock end before start"));
  }
  let l_len = if range.end == u64::MAX {
    0
  } else {
    range.end.saturating_sub(range.start).saturating_add(1).min(i64::MAX as u64) as libc::off_t
  };
  Ok(libc::flock {
    l_start: range.start.min(i64::MAX as u64) as libc::off_t,
    l_len,
    l_pid: 0,
    l_type: l_type as libc::c_short,
    l_whence: libc::SEEK_SET as libc::c_short,
  })
}

pub(super) fn flock_to_range(fl: &libc::flock, requested: &v1::FsLockRange) -> v1::FsLockRange {
  if fl.l_type == libc::F_UNLCK as libc::c_short {
    return v1::FsLockRange {
      start: requested.start,
      end: requested.end,
      kind: v1::FsLockType::Unlock as i32,
      pid: 0,
    };
  }
  let start = fl.l_start.max(0) as u64;
  let end = if fl.l_len == 0 {
    u64::MAX
  } else {
    start.saturating_add(fl.l_len.max(1) as u64 - 1)
  };
  let kind = if fl.l_type == libc::F_WRLCK as libc::c_short {
    v1::FsLockType::Write as i32
  } else {
    v1::FsLockType::Read as i32
  };
  v1::FsLockRange {
    start,
    end,
    kind,
    pid: fl.l_pid.max(0) as u32,
  }
}

pub(super) fn name_to_cstring(name: FileName<'_>) -> Result<CString, v1::FsError> {
  CString::new(name.as_str()).map_err(|_| fs_err(errno::EINVAL, "filename contains NUL"))
}

pub(super) fn path_to_cstring(path: &Path) -> Result<CString, v1::FsError> {
  CString::new(OsStr::as_bytes(path.as_os_str())).map_err(|_| fs_err(errno::EINVAL, "path contains NUL"))
}
