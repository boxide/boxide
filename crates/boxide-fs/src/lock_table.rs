//! Shared in-process POSIX advisory byte-range lock table.
//!
//! Used by non-Linux `HostFs` backends (`unix`, `windows`) and by the Linux
//! FUSE3 client when `lock_mode == FsLockMode::Local`.

use std::collections::HashMap;
use std::sync::Mutex;

use boxide_proto::rbep::v1;

use crate::sync::lock;
use crate::wire::{errno, fs_err};

/// In-process POSIX advisory byte-range lock table keyed by inode.
#[derive(Default)]
pub(crate) struct LockTable {
  locks: Mutex<HashMap<u64, Vec<HeldLock>>>,
}

#[derive(Debug, Clone, Copy)]
struct HeldLock {
  owner: u64,
  start: u64,
  end: u64,
  exclusive: bool,
  pid: u32,
}

impl LockTable {
  pub(crate) fn new() -> Self {
    Self::default()
  }

  /// Check if `range` conflicts with any lock held by a different `owner`.
  pub(crate) fn get_lock(&self, ino: u64, owner: u64, range: v1::FsLockRange) -> Result<v1::FsLockRange, v1::FsError> {
    let kind = v1::FsLockType::try_from(range.kind).unwrap_or(v1::FsLockType::Unspecified);
    let want_exclusive = match kind {
      v1::FsLockType::Read => false,
      v1::FsLockType::Write => true,
      v1::FsLockType::Unlock => {
        return Ok(v1::FsLockRange {
          start: range.start,
          end: range.end,
          kind: v1::FsLockType::Unlock as i32,
          pid: 0,
        });
      }
      v1::FsLockType::Unspecified => {
        return Err(fs_err(errno::EINVAL, "unspecified lock type"));
      }
    };
    if range.end < range.start {
      return Err(fs_err(errno::EINVAL, "lock end before start"));
    }

    let guard = lock(&self.locks);
    if let Some(entries) = guard.get(&ino) {
      for held in entries {
        if held.owner == owner {
          continue;
        }
        if ranges_overlap(held.start, held.end, range.start, range.end) && (held.exclusive || want_exclusive) {
          return Ok(v1::FsLockRange {
            start: held.start,
            end: held.end,
            kind: if held.exclusive {
              v1::FsLockType::Write as i32
            } else {
              v1::FsLockType::Read as i32
            },
            pid: held.pid,
          });
        }
      }
    }

    Ok(v1::FsLockRange {
      start: range.start,
      end: range.end,
      kind: v1::FsLockType::Unlock as i32,
      pid: 0,
    })
  }

  /// Acquire or release a byte-range lock for `(ino, owner)`.
  pub(crate) fn set_lock(&self, ino: u64, owner: u64, range: v1::FsLockRange) -> Result<(), v1::FsError> {
    let kind = v1::FsLockType::try_from(range.kind).unwrap_or(v1::FsLockType::Unspecified);
    if range.end < range.start {
      return Err(fs_err(errno::EINVAL, "lock end before start"));
    }

    let mut guard = lock(&self.locks);
    match kind {
      v1::FsLockType::Unspecified => Err(fs_err(errno::EINVAL, "unspecified lock type")),
      v1::FsLockType::Unlock => {
        if let Some(entries) = guard.get_mut(&ino) {
          subtract_owner_range(entries, owner, range.start, range.end);
          if entries.is_empty() {
            guard.remove(&ino);
          }
        }
        Ok(())
      }
      v1::FsLockType::Read | v1::FsLockType::Write => {
        let want_exclusive = kind == v1::FsLockType::Write;
        let entries = guard.entry(ino).or_default();
        for held in entries.iter() {
          if held.owner == owner {
            continue;
          }
          if ranges_overlap(held.start, held.end, range.start, range.end) && (held.exclusive || want_exclusive) {
            return Err(fs_err(errno::EAGAIN, "conflicting byte-range lock"));
          }
        }
        subtract_owner_range(entries, owner, range.start, range.end);
        entries.push(HeldLock {
          owner,
          start: range.start,
          end: range.end,
          exclusive: want_exclusive,
          pid: range.pid,
        });
        Ok(())
      }
    }
  }

  /// Release all locks held by `owner` on `ino`. Returns `true` if no locks
  /// remain on `ino` across all owners.
  pub(crate) fn release_owner(&self, ino: u64, owner: u64) -> bool {
    let mut guard = lock(&self.locks);
    if let Some(entries) = guard.get_mut(&ino) {
      entries.retain(|l| l.owner != owner);
      if entries.is_empty() {
        guard.remove(&ino);
        return true;
      }
      return false;
    }
    true
  }
}

fn ranges_overlap(a_start: u64, a_end: u64, b_start: u64, b_end: u64) -> bool {
  a_start <= b_end && b_start <= a_end
}

fn subtract_owner_range(entries: &mut Vec<HeldLock>, owner: u64, start: u64, end: u64) {
  let mut updated = Vec::with_capacity(entries.len());
  for entry in entries.drain(..) {
    if entry.owner != owner || !ranges_overlap(entry.start, entry.end, start, end) {
      updated.push(entry);
      continue;
    }
    if entry.start < start {
      updated.push(HeldLock {
        end: start - 1,
        ..entry
      });
    }
    if entry.end > end {
      updated.push(HeldLock {
        start: end + 1,
        ..entry
      });
    }
  }
  *entries = updated;
}
