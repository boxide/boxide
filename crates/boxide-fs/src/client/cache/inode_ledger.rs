//! Kernel vs. server inode reference-count ledger.
//!
//! Decouples Linux FUSE kernel `nlookup` refcounts from remote `HostFs`
//! refcounts so `MetadataCache`, singleflight coalescing, `PrefetchTree`,
//! `readdir`, and partial `readdirplus` can never under-count (premature
//! `ENOENT`) or over-count (permanent server leaks), and never forward
//! old-session `FORGET`s across transparent reconnects.

use std::collections::HashMap;
use std::sync::Mutex;

use boxide_proto::rbep::v1::FsForgetItem;

use crate::sync::lock;
use crate::wire::ROOT_INO;

/// High bit marking synthetic inodes owned by the hybrid `/tmp` local overlay.
/// Disjoint from remote `HostFs` inodes (allocated sequentially from 1) and
/// from `SmallFileCache`'s `1 << 63` handle bit.
pub(crate) const HYBRID_LOCAL_INO_BIT: u64 = 1 << 62;

#[inline]
fn is_untracked_ino(ino: u64) -> bool {
  ino <= ROOT_INO || (ino & HYBRID_LOCAL_INO_BIT) != 0
}

#[derive(Debug, Clone, Copy)]
struct InodeRefState {
  session_epoch: u64,
  kernel_nlookup: u64,
  server_refs: u64,
}

/// Per-mount ledger reconciling kernel `nlookup` refcounts with server refs.
pub(crate) struct InodeLedger {
  state: Mutex<HashMap<u64, InodeRefState>>,
}

impl InodeLedger {
  pub(crate) fn new() -> Self {
    Self {
      state: Mutex::new(HashMap::new()),
    }
  }

  /// Records `1` newly acquired server ref for `ino` in `session_epoch`.
  /// Returns any excess server refs (`> 1`) that should be shed immediately via
  /// `client.forget` so the actor holds at most 1 server ref per live inode.
  pub(crate) fn record_server_ref(&self, session_epoch: u64, ino: u64) -> u64 {
    if is_untracked_ino(ino) {
      return 0;
    }
    let mut map = lock(&self.state);
    let entry = map.entry(ino).or_insert(InodeRefState {
      session_epoch,
      kernel_nlookup: 0,
      server_refs: 0,
    });
    if entry.session_epoch != session_epoch {
      *entry = InodeRefState {
        session_epoch,
        kernel_nlookup: 0,
        server_refs: 1,
      };
      return 0;
    }
    entry.server_refs = entry.server_refs.saturating_add(1);
    if entry.server_refs > 1 {
      let excess = entry.server_refs - 1;
      entry.server_refs = 1;
      excess
    } else {
      0
    }
  }

  /// Records a batch of newly acquired server refs (e.g. from `PrefetchTree` or
  /// `readdirplus`) and returns any excess `FsForgetItem`s to shed.
  pub(crate) fn record_server_refs_batch(&self, session_epoch: u64, inos: impl IntoIterator<Item = u64>) -> Vec<FsForgetItem> {
    let mut map = lock(&self.state);
    let mut shed = Vec::new();
    for ino in inos {
      if is_untracked_ino(ino) {
        continue;
      }
      let entry = map.entry(ino).or_insert(InodeRefState {
        session_epoch,
        kernel_nlookup: 0,
        server_refs: 0,
      });
      if entry.session_epoch != session_epoch {
        *entry = InodeRefState {
          session_epoch,
          kernel_nlookup: 0,
          server_refs: 1,
        };
        continue;
      }
      entry.server_refs = entry.server_refs.saturating_add(1);
      if entry.server_refs > 1 {
        let excess = entry.server_refs - 1;
        entry.server_refs = 1;
        shed.push(FsForgetItem {
          ino,
          nlookup: excess,
        });
      }
    }
    shed
  }

  /// Returns `true` when `ino` is pinned on the server in `session_epoch`
  /// (safe to serve from `MetadataCache` without risking dead-inode resurrection).
  pub(crate) fn is_live(&self, session_epoch: u64, ino: u64) -> bool {
    if is_untracked_ino(ino) {
      return true;
    }
    let map = lock(&self.state);
    map.get(&ino).is_some_and(|e| e.session_epoch == session_epoch && e.server_refs > 0)
  }

  /// Increments `kernel_nlookup` when the actor hands an inode reference to
  /// the Linux FUSE kernel (`lookup`, `create`, `mkdir`, `symlink`, `link`,
  /// `readdirplus`).
  pub(crate) fn add_kernel_ref(&self, session_epoch: u64, ino: u64) {
    if is_untracked_ino(ino) {
      return;
    }
    let mut map = lock(&self.state);
    let entry = map.entry(ino).or_insert(InodeRefState {
      session_epoch,
      kernel_nlookup: 0,
      server_refs: 0,
    });
    if entry.session_epoch != session_epoch {
      *entry = InodeRefState {
        session_epoch,
        kernel_nlookup: 1,
        server_refs: 0,
      };
      return;
    }
    entry.kernel_nlookup = entry.kernel_nlookup.saturating_add(1);
  }

  /// Applies a kernel `FUSE_FORGET(ino, nlookup)`. Only when `kernel_nlookup`
  /// reaches 0 AND the entry belongs to `current_epoch` does it remove the
  /// entry and return `Some(server_refs)` to send to `HostFs::forget`.
  pub(crate) fn on_kernel_forget(&self, current_epoch: u64, ino: u64, nlookup: u64) -> Option<u64> {
    if is_untracked_ino(ino) {
      return None;
    }
    let mut map = lock(&self.state);
    let entry = map.get_mut(&ino)?;
    entry.kernel_nlookup = entry.kernel_nlookup.saturating_sub(nlookup);
    if entry.kernel_nlookup == 0 {
      let removed = map.remove(&ino)?;
      if removed.session_epoch == current_epoch && removed.server_refs > 0 {
        return Some(removed.server_refs);
      }
    }
    None
  }

  /// Snapshots all tracked inode numbers (for `OVERFLOW` / reconnect kernel
  /// `inval_inode` invalidation).
  pub(crate) fn snapshot_inodes(&self) -> Vec<u64> {
    let map = lock(&self.state);
    map.keys().copied().collect()
  }

  /// Clears all entries on session reconnect without emitting stale `FORGET`s.
  pub(crate) fn reset(&self) {
    lock(&self.state).clear();
  }
}
