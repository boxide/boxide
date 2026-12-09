//! Host-event invalidation consumer and session-epoch cache synchronization.

use std::collections::HashSet;
use std::ffi::OsStr;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use boxide_proto::rbep::v1::FsEventKind;
use fuser::{INodeNo, Notifier};

use super::BoxideFs;
use crate::client::cache::inode_ledger::InodeLedger;
use crate::client::cache::meta::MetadataCache;
use crate::sync::lock;
use crate::wire::ROOT_INO;

/// Collects all currently known remote inode numbers from both the ledger and
/// metadata cache so `OVERFLOW` / reconnect can explicitly invalidate their
/// kernel attributes and `FOPEN_KEEP_CACHE` pages on every Linux kernel.
pub(super) fn snapshot_known_inodes(ledger: &InodeLedger, meta_cache: &MetadataCache) -> Vec<u64> {
  let mut set: HashSet<u64> = ledger.snapshot_inodes().into_iter().collect();
  set.extend(meta_cache.snapshot_inodes());
  set.insert(ROOT_INO);
  set.into_iter().collect()
}

impl BoxideFs {
  /// Spawns the host-event consumer task that applies live [`FsEventBatch`]
  /// invalidations to both user-space caches and the Linux kernel FUSE cache
  /// via [`Notifier`].
  pub(super) fn spawn_event_consumer(&self, runtime: &tokio::runtime::Handle, notifier: Notifier) {
    let notifier = Arc::new(notifier);
    let _ = self.notifier.set(Arc::clone(&notifier));
    if !self.config.watch_supported {
      return;
    }
    let client = Arc::clone(&self.client);
    let meta_cache = Arc::clone(&self.meta_cache);
    let neg_cache = Arc::clone(&self.neg_cache);
    let dir_cache = Arc::clone(&self.dir_cache);
    let small_files = Arc::clone(&self.small_files);
    let prefetcher = Arc::clone(&self.prefetcher);
    let ledger = Arc::clone(&self.ledger);
    let readlink_cache = Arc::clone(&self.readlink_cache);
    let statfs_cache = Arc::clone(&self.statfs_cache);

    runtime.spawn(async move {
      let mut inc_epoch_logged = false;
      while let Ok(batch) = client.recv_events().await {
        let has_overflow = batch.events.iter().any(|ev| ev.kind == FsEventKind::Overflow as i32);
        let known_inodes = if has_overflow {
          snapshot_known_inodes(&ledger, &meta_cache)
        } else {
          Vec::new()
        };
        // Recover missing `ev.ino == 0` from `meta_cache` BEFORE `apply_event_batch`
        // evicts the lookup entry, so `small_files`, `prefetcher`, and the kernel
        // `Notifier` can still invalidate the file's data cache.
        let resolved_inos: Vec<u64> = if has_overflow {
          Vec::new()
        } else {
          batch
            .events
            .iter()
            .map(|ev| {
              if ev.ino != 0 {
                ev.ino
              } else if ev.parent_ino != 0 && !ev.name.is_empty() {
                let ev_name = String::from_utf8_lossy(&ev.name);
                meta_cache.lookup_cached_ino(ev.parent_ino, &ev_name).unwrap_or(0)
              } else {
                0
              }
            })
            .collect()
        };

        if meta_cache.apply_event_batch(&batch) {
          neg_cache.clear();
          dir_cache.clear_local().await;
          small_files.clear().await;
          prefetcher.clear().await;
          lock(&readlink_cache).clear();
          *lock(&statfs_cache) = None;
          let notifier = Arc::clone(&notifier);
          let res = tokio::task::spawn_blocking(move || {
            let inc_res = notifier.inc_epoch();
            // `FUSE_NOTIFY_INC_EPOCH` requires Linux 6.17+ (FUSE ABI 7.44) and
            // only invalidates dentries, NOT `FOPEN_KEEP_CACHE` file page caches.
            // Explicitly invalidate every tracked inode's attrs + page cache so
            // `OVERFLOW` is sound on all Linux kernels.
            for ino in known_inodes {
              let _ = notifier.inval_inode(INodeNo(ino), 0, 0);
            }
            inc_res
          })
          .await;
          if let Ok(Err(err)) = res
            && !inc_epoch_logged
          {
            inc_epoch_logged = true;
            tracing::debug!("FUSE_NOTIFY_INC_EPOCH unavailable on this kernel ({err}); using explicit inval_inode sweep");
          }
          continue;
        }
        let mut kernel_ops: Vec<(FsEventKind, u64, u64, String)> = Vec::with_capacity(batch.events.len());
        for (ev, &ino) in batch.events.iter().zip(resolved_inos.iter()) {
          let kind = FsEventKind::try_from(ev.kind).unwrap_or(FsEventKind::Unspecified);
          let ev_name = String::from_utf8_lossy(&ev.name);
          if ino != 0 {
            small_files.invalidate(ino).await;
            prefetcher.invalidate_inode(ino).await;
            lock(&readlink_cache).remove(&ino);
          }
          if ev.parent_ino != 0 && !ev_name.is_empty() {
            neg_cache.invalidate(ev.parent_ino, &ev_name);
          }
          let dir_changed = matches!(kind, FsEventKind::Create | FsEventKind::Remove | FsEventKind::Rename) || ino == 0;
          if dir_changed && ev.parent_ino != 0 {
            dir_cache.invalidate_dir(ev.parent_ino).await;
          }
          kernel_ops.push((kind, ino, ev.parent_ino, ev_name.into_owned()));
        }
        if !kernel_ops.is_empty() {
          let notifier = Arc::clone(&notifier);
          let _ = tokio::task::spawn_blocking(move || {
            let mut invalidated_parents = HashSet::new();
            for (kind, ino, parent_ino, name) in kernel_ops {
              if ino != 0 {
                // offset = 0, len = 0 invalidates both attributes and all
                // cached page-cache data for this inode.
                let _ = notifier.inval_inode(INodeNo(ino), 0, 0);
              }
              if parent_ino != 0 && !name.is_empty() {
                let name_os = OsStr::new(&name);
                if kind == FsEventKind::Remove && ino != 0 {
                  let _ = notifier.delete(INodeNo(parent_ino), INodeNo(ino), name_os);
                } else {
                  let _ = notifier.inval_entry(INodeNo(parent_ino), name_os);
                }
              }
              if (matches!(kind, FsEventKind::Create | FsEventKind::Remove | FsEventKind::Rename) || ino == 0)
                && parent_ino != 0
                && invalidated_parents.insert(parent_ino)
              {
                // Invalidate parent dir attributes + FOPEN_CACHE_DIR pages.
                let _ = notifier.inval_inode(INodeNo(parent_ino), 0, 0);
              }
            }
          })
          .await;
        }
      }
    });
  }

  pub(super) async fn sync_epoch(&self) {
    let epoch = self.client.session_epoch();
    let prev = self.last_epoch.load(Ordering::Acquire);
    if epoch != prev && self.last_epoch.compare_exchange(prev, epoch, Ordering::AcqRel, Ordering::Acquire).is_ok() {
      let known_inodes = snapshot_known_inodes(&self.ledger, &self.meta_cache);
      self.ledger.reset();
      self.neg_cache.clear();
      self.prefetcher.clear().await;
      self.dir_cache.clear_local().await;
      self.small_files.clear().await;
      self.meta_cache.clear();
      lock(&self.readlink_cache).clear();
      *lock(&self.statfs_cache) = None;
      if let Some(notifier) = self.notifier.get().cloned() {
        let _ = tokio::task::spawn_blocking(move || {
          let _ = notifier.inc_epoch();
          for ino in known_inodes {
            let _ = notifier.inval_inode(INodeNo(ino), 0, 0);
          }
        })
        .await;
      }
      return;
    }
    // When the executor pushes live `FsEventBatch` invalidations
    // (`watch_supported`), we do NOT need to speculatively clear caches on
    // every routed command exit — only real host writes invalidate affected
    // entries. Otherwise fall back to mount-scoped `ExecEpochCursor`.
    if self.config.writable && !self.config.watch_supported && self.exec_epoch.poll_should_invalidate() {
      self.neg_cache.clear();
      self.prefetcher.clear().await;
      self.small_files.clear().await;
      self.meta_cache.clear();
    }
  }
}
