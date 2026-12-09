//! Bounded TTL cache of inlined read-only small files.
//!
//! Populated on read-through full reads and invalidated on any local write or
//! attribute mutation. Keeps already-open local read handles valid across
//! cache clears to prevent `EBADF` on active file descriptors.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use bytes::Bytes;
use tokio::sync::Mutex;

/// High bit marking a local-only read handle served from [`SmallFileCache`]
/// with zero remote `open`/`read`/`release` round trips.
const LOCAL_CACHE_FH_BIT: u64 = 1 << 63;

/// Maximum file size cached on read-through in [`SmallFileCache`].
pub(crate) const SMALL_FILE_CACHE_MAX_BYTES: usize = 256 * 1024;
/// Maximum number of inodes kept in [`SmallFileCache`].
const SMALL_FILE_CACHE_MAX_ENTRIES: usize = 2048;

struct SmallFileEntry {
  data: Bytes,
  fetched_at: Instant,
}

/// Bounded TTL cache of inlined read-only small files populated by
/// `PrefetchTree` and on-demand full reads, invalidated on any local write or
/// attribute mutation.
pub(crate) struct SmallFileCache {
  files: Mutex<HashMap<u64, SmallFileEntry>>,
  handles: Mutex<HashMap<u64, Bytes>>,
  next_fh: AtomicU64,
  /// Monotonic invalidation fence preventing in-flight reads/prefetches from
  /// re-populating stale bytes after a concurrent write or host event.
  inval_seq: AtomicU64,
}

impl SmallFileCache {
  pub(crate) fn new() -> Self {
    Self {
      files: Mutex::new(HashMap::new()),
      handles: Mutex::new(HashMap::new()),
      next_fh: AtomicU64::new(1),
      inval_seq: AtomicU64::new(0),
    }
  }

  pub(crate) fn current_seq(&self) -> u64 {
    self.inval_seq.load(Ordering::Acquire)
  }

  pub(crate) fn is_local_fh(fh: u64) -> bool {
    (fh & LOCAL_CACHE_FH_BIT) != 0
  }

  pub(crate) async fn insert_read_through_fenced(&self, ino: u64, data: Bytes, start_seq: u64) {
    if data.len() > SMALL_FILE_CACHE_MAX_BYTES {
      return;
    }
    let mut files = self.files.lock().await;
    if self.inval_seq.load(Ordering::Acquire) != start_seq {
      return;
    }
    if files.len() >= SMALL_FILE_CACHE_MAX_ENTRIES && !files.contains_key(&ino) {
      let cutoff = Instant::now();
      files.retain(|_, e| cutoff.duration_since(e.fetched_at) < Duration::from_secs(30));
      if files.len() >= SMALL_FILE_CACHE_MAX_ENTRIES
        && let Some(&evict) = files.keys().next()
      {
        files.remove(&evict);
      }
    }
    files.insert(
      ino,
      SmallFileEntry {
        data,
        fetched_at: Instant::now(),
      },
    );
  }

  pub(crate) async fn try_open_readonly(&self, ino: u64, ttl: Duration) -> Option<u64> {
    let data = {
      let mut files = self.files.lock().await;
      let entry = files.get(&ino)?;
      if entry.fetched_at.elapsed() >= ttl {
        files.remove(&ino);
        return None;
      }
      entry.data.clone()
    };
    let fh = LOCAL_CACHE_FH_BIT | self.next_fh.fetch_add(1, Ordering::Relaxed);
    self.handles.lock().await.insert(fh, data);
    Some(fh)
  }

  pub(crate) async fn read(&self, fh: u64, offset: u64, size: u32) -> Option<Bytes> {
    let handles = self.handles.lock().await;
    let data = handles.get(&fh)?;
    let start = usize::try_from(offset).unwrap_or(usize::MAX);
    if start >= data.len() {
      return Some(Bytes::new());
    }
    let end = start.saturating_add(size as usize).min(data.len());
    Some(data.slice(start..end))
  }

  pub(crate) async fn release(&self, fh: u64) {
    self.handles.lock().await.remove(&fh);
  }

  pub(crate) async fn invalidate(&self, ino: u64) {
    self.inval_seq.fetch_add(1, Ordering::AcqRel);
    self.files.lock().await.remove(&ino);
  }

  /// Clears cached file contents while keeping already-open local read handles
  /// intact until `release(fh)` (preventing `EBADF` on active FDs).
  pub(crate) async fn clear(&self) {
    self.inval_seq.fetch_add(1, Ordering::AcqRel);
    self.files.lock().await.clear();
  }

  /// Tears down both cached files and open handles on mount `destroy()`.
  pub(crate) async fn clear_all(&self) {
    self.inval_seq.fetch_add(1, Ordering::AcqRel);
    self.files.lock().await.clear();
    self.handles.lock().await.clear();
  }
}
