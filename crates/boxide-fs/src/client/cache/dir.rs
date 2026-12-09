//! Directory listing cache (`DirCache`) and initial `PrefetchTree` gate (`PrefetchGate`).

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use boxide_proto::rbep::v1::{FsDirEntry, FsPrefetchDir};
use tokio::sync::{Mutex, Notify};

use crate::client::cache::inode_ledger::InodeLedger;
use crate::client::rpc::FsRpcClient;

/// Page size used when fetching `ReadDirPlus` batches from the executor.
const READDIRPLUS_BATCH_SIZE: u32 = 512;

/// Coordinates initial `PrefetchTree` completion so early `lookup`/`readdirplus`
/// calls briefly coalesce onto the single batched prefetch instead of racing
/// ahead with serial WAN RPCs.
pub(crate) struct PrefetchGate {
  pending: AtomicBool,
  notify: Notify,
}

impl PrefetchGate {
  pub(crate) fn new() -> Self {
    Self {
      pending: AtomicBool::new(false),
      notify: Notify::new(),
    }
  }

  pub(crate) fn begin(&self) {
    self.pending.store(true, Ordering::Release);
  }

  pub(crate) fn finish(&self) {
    self.pending.store(false, Ordering::Release);
    self.notify.notify_waiters();
  }

  pub(crate) async fn wait_briefly(&self) {
    if !self.pending.load(Ordering::Acquire) {
      return;
    }
    let notified = self.notify.notified();
    tokio::pin!(notified);
    notified.as_mut().enable();
    if !self.pending.load(Ordering::Acquire) {
      return;
    }
    let _ = tokio::time::timeout(Duration::from_secs(2), notified).await;
  }
}

struct DirCacheEntry {
  entries: Vec<FsDirEntry>,
  fetched_at: Instant,
}

struct DirNamesEntry {
  names: HashSet<String>,
  fetched_at: Instant,
}

#[derive(Default)]
struct DirCacheInner {
  entries: HashMap<u64, DirCacheEntry>,
  names: HashMap<u64, DirNamesEntry>,
  in_flight: HashMap<u64, Arc<Notify>>,
}

/// TTL cache for directory listings (`readdir` / `readdirplus`) with singleflight
/// coalescing and negative membership queries (`definitely_missing`).
pub(crate) struct DirCache {
  inner: Mutex<DirCacheInner>,
  /// Monotonic invalidation fence preventing in-flight `readdirplus` /
  /// `PrefetchTree` RPCs from re-inserting stale directory listings.
  inval_seq: AtomicU64,
}

impl DirCache {
  pub(crate) fn new() -> Self {
    Self {
      inner: Mutex::new(DirCacheInner::default()),
      inval_seq: AtomicU64::new(0),
    }
  }

  pub(crate) fn current_seq(&self) -> u64 {
    self.inval_seq.load(Ordering::Acquire)
  }

  fn normalize_name(name: &str, case_insensitive: bool) -> String {
    if case_insensitive {
      name.to_lowercase()
    } else {
      name.to_owned()
    }
  }

  pub(crate) async fn insert_prefetched_tree_fenced(&self, dirs: Vec<FsPrefetchDir>, case_insensitive: bool, start_seq: u64) {
    let mut inner = self.inner.lock().await;
    if self.inval_seq.load(Ordering::Acquire) != start_seq {
      return;
    }
    let now = Instant::now();
    for dir in dirs {
      let names: HashSet<String> =
        dir.entries.iter().map(|e| Self::normalize_name(&String::from_utf8_lossy(&e.name), case_insensitive)).collect();
      inner.names.insert(
        dir.ino,
        DirNamesEntry {
          names,
          fetched_at: now,
        },
      );
      inner.entries.insert(
        dir.ino,
        DirCacheEntry {
          entries: dir.entries,
          fetched_at: now,
        },
      );
    }
  }

  pub(crate) async fn definitely_missing(&self, parent: u64, name: &str, case_insensitive: bool, ttl: Duration) -> bool {
    let inner = self.inner.lock().await;
    let Some(entry) = inner.names.get(&parent) else {
      return false;
    };
    if entry.fetched_at.elapsed() >= ttl {
      return false;
    }
    let key = Self::normalize_name(name, case_insensitive);
    !entry.names.contains(&key)
  }

  pub(crate) async fn invalidate_dir(&self, parent: u64) {
    self.inval_seq.fetch_add(1, Ordering::AcqRel);
    let mut inner = self.inner.lock().await;
    inner.names.remove(&parent);
    inner.entries.remove(&parent);
  }

  pub(crate) async fn release_dir(&self, _parent: u64) {
    // Entries stay cached up to `ttl` (or until `invalidate_dir`/`clear_local`)
    // because server inode refs are managed by `InodeLedger`, not `DirCache`.
  }

  pub(crate) async fn clear_local(&self) {
    self.inval_seq.fetch_add(1, Ordering::AcqRel);
    let mut inner = self.inner.lock().await;
    inner.names.clear();
    inner.entries.clear();
  }

  pub(crate) async fn load_entries(
    &self,
    client: &FsRpcClient,
    ledger: &InodeLedger,
    parent: u64,
    case_insensitive: bool,
    ttl: Duration,
  ) -> Result<Vec<FsDirEntry>, i32> {
    loop {
      let wait_notify = {
        let mut inner = self.inner.lock().await;
        if let Some(existing) = inner.entries.get(&parent)
          && existing.fetched_at.elapsed() < ttl
        {
          return Ok(existing.entries.clone());
        }
        if let Some(notify) = inner.in_flight.get(&parent) {
          Some(Arc::clone(notify))
        } else {
          let notify = Arc::new(Notify::new());
          inner.in_flight.insert(parent, notify);
          None
        }
      };

      if let Some(notify) = wait_notify {
        notify.notified().await;
        continue;
      }

      let start_seq = self.inval_seq.load(Ordering::Acquire);
      let fetch_epoch = client.session_epoch();
      let fetch_result: Result<Vec<FsDirEntry>, i32> = async {
        let mut all_entries = Vec::new();
        let mut cursor = 0u64;
        loop {
          let reply = client.readdirplus(parent, cursor, READDIRPLUS_BATCH_SIZE).await?;
          let last_offset = reply.entries.last().map(|e| e.offset);
          all_entries.extend(reply.entries);
          if reply.eof {
            break;
          }
          match last_offset {
            Some(next) if next > cursor => cursor = next,
            _ => break,
          }
        }
        Ok(all_entries)
      }
      .await;

      let shed_items = match &fetch_result {
        Ok(all_entries) => ledger.record_server_refs_batch(fetch_epoch, all_entries.iter().map(|e| e.ino)),
        Err(_) => Vec::new(),
      };

      let notify = {
        let mut inner = self.inner.lock().await;
        let notify = inner.in_flight.remove(&parent);
        if let Ok(all_entries) = &fetch_result
          && self.inval_seq.load(Ordering::Acquire) == start_seq
        {
          let now = Instant::now();
          let names: HashSet<String> =
            all_entries.iter().map(|e| Self::normalize_name(&String::from_utf8_lossy(&e.name), case_insensitive)).collect();
          inner.names.insert(
            parent,
            DirNamesEntry {
              names,
              fetched_at: now,
            },
          );
          inner.entries.insert(
            parent,
            DirCacheEntry {
              entries: all_entries.clone(),
              fetched_at: now,
            },
          );
        }
        notify
      };

      if let Some(notify) = notify {
        notify.notify_waiters();
      }
      if !shed_items.is_empty() && client.session_epoch() == fetch_epoch {
        let _ = client.forget(shed_items).await;
      }
      return fetch_result;
    }
  }
}
