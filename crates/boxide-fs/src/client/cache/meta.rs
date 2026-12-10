//! Bounded TTL metadata cache (`lookup` + `getattr`) with async singleflight.

use std::collections::{HashMap, VecDeque};
use std::future::Future;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use boxide_proto::rbep::v1::{FsAttr, FsEntry, FsEventBatch, FsEventKind, FsPrefetchDir};
use tokio::sync::watch;

use crate::sync::lock;

/// Default maximum number of positive `(parent, name) -> FsEntry` entries kept.
pub(crate) const DEFAULT_LOOKUP_CAPACITY: usize = 8192;
/// Default maximum number of `ino -> FsAttr` entries kept.
pub(crate) const DEFAULT_ATTR_CAPACITY: usize = 8192;

/// Diagnostic counters for verifying cache hit rates and singleflight coalescing.
#[cfg_attr(not(test), allow(dead_code))]
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(crate) struct MetadataCacheStats {
  pub(crate) lookup_hits: u64,
  pub(crate) lookup_misses: u64,
  pub(crate) lookup_coalesced: u64,
  pub(crate) attr_hits: u64,
  pub(crate) attr_misses: u64,
  pub(crate) attr_coalesced: u64,
}

#[derive(Default)]
struct AtomicStats {
  lookup_hits: AtomicU64,
  lookup_misses: AtomicU64,
  lookup_coalesced: AtomicU64,
  attr_hits: AtomicU64,
  attr_misses: AtomicU64,
  attr_coalesced: AtomicU64,
}

impl AtomicStats {
  #[cfg_attr(not(test), allow(dead_code))]
  fn snapshot(&self) -> MetadataCacheStats {
    MetadataCacheStats {
      lookup_hits: self.lookup_hits.load(Ordering::Relaxed),
      lookup_misses: self.lookup_misses.load(Ordering::Relaxed),
      lookup_coalesced: self.lookup_coalesced.load(Ordering::Relaxed),
      attr_hits: self.attr_hits.load(Ordering::Relaxed),
      attr_misses: self.attr_misses.load(Ordering::Relaxed),
      attr_coalesced: self.attr_coalesced.load(Ordering::Relaxed),
    }
  }
}

struct CachedLookup {
  entry: FsEntry,
  fetched_at: Instant,
}

struct CachedAttr {
  attr: FsAttr,
  fetched_at: Instant,
}

type LookupKey = (u64, String);
type LookupResult = Result<FsEntry, i32>;
type AttrResult = Result<FsAttr, i32>;

struct CacheState {
  lookups: HashMap<LookupKey, CachedLookup>,
  lookup_order: VecDeque<(LookupKey, Instant)>,
  lookup_capacity: usize,

  attrs: HashMap<u64, CachedAttr>,
  attr_order: VecDeque<(u64, Instant)>,
  attr_capacity: usize,

  case_insensitive: bool,
  next_leader_id: u64,
  lookup_inflight: HashMap<LookupKey, (u64, watch::Sender<Option<LookupResult>>)>,
  attr_inflight: HashMap<u64, (u64, watch::Sender<Option<AttrResult>>)>,
}

impl CacheState {
  fn next_id(&mut self) -> u64 {
    self.next_leader_id = self.next_leader_id.wrapping_add(1);
    self.next_leader_id
  }

  fn normalize_name(&self, name: &str) -> String {
    if self.case_insensitive {
      name.to_lowercase()
    } else {
      name.to_string()
    }
  }

  fn insert_lookup(&mut self, parent: u64, name: &str, entry: FsEntry, now: Instant) {
    if let Some(attr) = entry.attr {
      self.insert_attr(attr, now);
    }
    if self.lookup_capacity == 0 {
      return;
    }
    let key = (parent, self.normalize_name(name));
    if !self.lookups.contains_key(&key) {
      while self.lookups.len() >= self.lookup_capacity {
        let Some((old_key, old_ts)) = self.lookup_order.pop_front() else {
          break;
        };
        if self.lookups.get(&old_key).is_some_and(|e| e.fetched_at == old_ts) {
          self.lookups.remove(&old_key);
        }
      }
    }
    self.lookups.insert(
      key.clone(),
      CachedLookup {
        entry,
        fetched_at: now,
      },
    );
    self.lookup_order.push_back((key, now));
    if self.lookup_order.len() > self.lookup_capacity.saturating_mul(2) {
      self.lookup_order.retain(|(k, ts)| self.lookups.get(k).is_some_and(|e| e.fetched_at == *ts));
    }
  }

  fn insert_attr(&mut self, attr: FsAttr, now: Instant) {
    if self.attr_capacity == 0 {
      return;
    }
    let ino = attr.ino;
    if !self.attrs.contains_key(&ino) {
      while self.attrs.len() >= self.attr_capacity {
        let Some((old_ino, old_ts)) = self.attr_order.pop_front() else {
          break;
        };
        if self.attrs.get(&old_ino).is_some_and(|e| e.fetched_at == old_ts) {
          self.attrs.remove(&old_ino);
        }
      }
    }
    self.attrs.insert(
      ino,
      CachedAttr {
        attr,
        fetched_at: now,
      },
    );
    self.attr_order.push_back((ino, now));
    if self.attr_order.len() > self.attr_capacity.saturating_mul(2) {
      self.attr_order.retain(|(k, ts)| self.attrs.get(k).is_some_and(|e| e.fetched_at == *ts));
    }
  }
}

struct LookupInflightGuard<'a> {
  state: &'a Mutex<CacheState>,
  key: Option<LookupKey>,
  leader_id: u64,
}

impl Drop for LookupInflightGuard<'_> {
  fn drop(&mut self) {
    if let Some(key) = self.key.take() {
      let mut guard = lock(self.state);
      if guard.lookup_inflight.get(&key).is_some_and(|(id, _)| *id == self.leader_id) {
        guard.lookup_inflight.remove(&key);
      }
    }
  }
}

struct AttrInflightGuard<'a> {
  state: &'a Mutex<CacheState>,
  ino: Option<u64>,
  leader_id: u64,
}

impl Drop for AttrInflightGuard<'_> {
  fn drop(&mut self) {
    if let Some(ino) = self.ino.take() {
      let mut guard = lock(self.state);
      if guard.attr_inflight.get(&ino).is_some_and(|(id, _)| *id == self.leader_id) {
        guard.attr_inflight.remove(&ino);
      }
    }
  }
}

/// Bounded TTL cache for `lookup` and `getattr` results with per-key async
/// singleflight coalescing.
pub(crate) struct MetadataCache {
  state: Mutex<CacheState>,
  stats: AtomicStats,
  event_seq: AtomicU64,
}

impl Default for MetadataCache {
  fn default() -> Self {
    Self::new(DEFAULT_LOOKUP_CAPACITY, DEFAULT_ATTR_CAPACITY, false)
  }
}

impl MetadataCache {
  /// Creates a metadata cache with the given capacities and case-sensitivity.
  pub(crate) fn new(lookup_capacity: usize, attr_capacity: usize, case_insensitive: bool) -> Self {
    Self {
      state: Mutex::new(CacheState {
        lookups: HashMap::new(),
        lookup_order: VecDeque::new(),
        lookup_capacity,
        attrs: HashMap::new(),
        attr_order: VecDeque::new(),
        attr_capacity,
        case_insensitive,
        next_leader_id: 0,
        lookup_inflight: HashMap::new(),
        attr_inflight: HashMap::new(),
      }),
      stats: AtomicStats::default(),
      event_seq: AtomicU64::new(0),
    }
  }

  /// Returns a snapshot of hit/miss/coalesce counters.
  #[cfg_attr(not(test), allow(dead_code))]
  pub(crate) fn stats(&self) -> MetadataCacheStats {
    self.stats.snapshot()
  }

  /// Looks up `(parent, name)` in the TTL cache, coalescing concurrent misses
  /// for the same key onto a single `fetch` invocation.
  pub(crate) async fn lookup_or_fetch<F, Fut>(&self, parent: u64, name: &str, ttl: Duration, fetch: F) -> LookupResult
  where
    F: FnOnce() -> Fut,
    Fut: Future<Output = LookupResult>,
  {
    let mut fetch_opt = Some(fetch);
    loop {
      let key;
      let leader_tx;
      let mut waiter_rx = None;

      {
        let mut state = lock(&self.state);
        key = (parent, state.normalize_name(name));
        if !ttl.is_zero()
          && let Some(cached) = state.lookups.get(&key)
        {
          if cached.fetched_at.elapsed() < ttl {
            let entry = cached.entry;
            self.stats.lookup_hits.fetch_add(1, Ordering::Relaxed);
            return Ok(entry);
          }
          state.lookups.remove(&key);
        }

        if let Some((_, existing_tx)) = state.lookup_inflight.get(&key) {
          waiter_rx = Some(existing_tx.subscribe());
          leader_tx = None;
        } else {
          let (tx, _rx) = watch::channel(None);
          let leader_id = state.next_id();
          state.lookup_inflight.insert(key.clone(), (leader_id, tx.clone()));
          leader_tx = Some((leader_id, tx));
        }
      }

      if let Some(mut rx) = waiter_rx {
        let result = loop {
          if let Some(res) = *rx.borrow() {
            break Some(res);
          }
          if rx.changed().await.is_err() {
            break None;
          }
        };
        if let Some(res) = result {
          self.stats.lookup_coalesced.fetch_add(1, Ordering::Relaxed);
          return res;
        }
        continue;
      }

      let (leader_id, tx) = leader_tx.expect("leader branch must hold watch sender");
      let mut guard = LookupInflightGuard {
        state: &self.state,
        key: Some(key.clone()),
        leader_id,
      };
      self.stats.lookup_misses.fetch_add(1, Ordering::Relaxed);
      let start_seq = self.event_seq.load(Ordering::Acquire);

      let fetch_fn = fetch_opt.take().expect("fetch closure invoked at most once");
      let res = fetch_fn().await;

      {
        let mut state = lock(&self.state);
        if state.lookup_inflight.get(&key).is_some_and(|(id, _)| *id == leader_id) {
          state.lookup_inflight.remove(&key);
        }
        guard.key = None;
        if let Ok(entry) = res
          && self.event_seq.load(Ordering::Acquire) == start_seq
        {
          state.insert_lookup(parent, name, entry, Instant::now());
        }
      }
      let _ = tx.send(Some(res));
      return res;
    }
  }

  /// Looks up `ino` in the attribute TTL cache, coalescing concurrent misses
  /// onto a single `fetch` invocation.
  pub(crate) async fn getattr_or_fetch<F, Fut>(&self, ino: u64, ttl: Duration, fetch: F) -> AttrResult
  where
    F: FnOnce() -> Fut,
    Fut: Future<Output = AttrResult>,
  {
    let mut fetch_opt = Some(fetch);
    loop {
      let leader_tx;
      let mut waiter_rx = None;

      {
        let mut state = lock(&self.state);
        if !ttl.is_zero()
          && let Some(cached) = state.attrs.get(&ino)
        {
          if cached.fetched_at.elapsed() < ttl {
            let attr = cached.attr;
            self.stats.attr_hits.fetch_add(1, Ordering::Relaxed);
            return Ok(attr);
          }
          state.attrs.remove(&ino);
        }

        if let Some((_, existing_tx)) = state.attr_inflight.get(&ino) {
          waiter_rx = Some(existing_tx.subscribe());
          leader_tx = None;
        } else {
          let (tx, _rx) = watch::channel(None);
          let leader_id = state.next_id();
          state.attr_inflight.insert(ino, (leader_id, tx.clone()));
          leader_tx = Some((leader_id, tx));
        }
      }

      if let Some(mut rx) = waiter_rx {
        let result = loop {
          if let Some(res) = *rx.borrow() {
            break Some(res);
          }
          if rx.changed().await.is_err() {
            break None;
          }
        };
        if let Some(res) = result {
          self.stats.attr_coalesced.fetch_add(1, Ordering::Relaxed);
          return res;
        }
        continue;
      }

      let (leader_id, tx) = leader_tx.expect("leader branch must hold watch sender");
      let mut guard = AttrInflightGuard {
        state: &self.state,
        ino: Some(ino),
        leader_id,
      };
      self.stats.attr_misses.fetch_add(1, Ordering::Relaxed);
      let start_seq = self.event_seq.load(Ordering::Acquire);

      let fetch_fn = fetch_opt.take().expect("fetch closure invoked at most once");
      let res = fetch_fn().await;

      {
        let mut state = lock(&self.state);
        if state.attr_inflight.get(&ino).is_some_and(|(id, _)| *id == leader_id) {
          state.attr_inflight.remove(&ino);
        }
        guard.ino = None;
        if let Ok(attr) = res
          && self.event_seq.load(Ordering::Acquire) == start_seq
        {
          state.insert_attr(attr, Instant::now());
        }
      }
      let _ = tx.send(Some(res));
      return res;
    }
  }

  /// Returns a cached `FsAttr` if present and younger than `ttl` without
  /// triggering a remote fetch.
  pub(crate) fn attr(&self, ino: u64, ttl: Duration) -> Option<FsAttr> {
    if ttl.is_zero() {
      return None;
    }
    let mut state = lock(&self.state);
    if let Some(cached) = state.attrs.get(&ino) {
      if cached.fetched_at.elapsed() < ttl {
        return Some(cached.attr);
      }
      state.attrs.remove(&ino);
    }
    None
  }

  /// Inserts or refreshes a single `FsAttr` entry.
  pub(crate) fn insert_attr(&self, attr: FsAttr) {
    let mut state = lock(&self.state);
    state.insert_attr(attr, Instant::now());
  }

  /// Inserts or refreshes a positive `(parent, name) -> FsEntry` entry (and
  /// its embedded `FsAttr`, if present).
  #[cfg_attr(not(test), allow(dead_code))]
  pub(crate) fn insert_lookup(&self, parent: u64, name: &str, entry: FsEntry) {
    let mut state = lock(&self.state);
    state.insert_lookup(parent, name, entry, Instant::now());
  }

  /// Current monotonic invalidation sequence fence.
  pub(crate) fn current_seq(&self) -> u64 {
    self.event_seq.load(Ordering::Acquire)
  }

  /// Looks up a cached inode number for `(parent, name)` without touching stats
  /// or TTL eviction.
  pub(crate) fn lookup_cached_ino(&self, parent: u64, name: &str) -> Option<u64> {
    let state = lock(&self.state);
    let key = (parent, state.normalize_name(name));
    state.lookups.get(&key).and_then(|c| c.entry.attr.map(|a| a.ino))
  }

  /// Snapshots all currently cached inode numbers.
  pub(crate) fn snapshot_inodes(&self) -> Vec<u64> {
    let state = lock(&self.state);
    state.attrs.keys().copied().collect()
  }

  /// Inserts entries from a `PrefetchTree` reply only if no invalidation
  /// occurred since `start_seq` was captured.
  pub(crate) fn insert_from_dirs_fenced(&self, dirs: &[FsPrefetchDir], start_seq: u64) {
    let mut state = lock(&self.state);
    if self.event_seq.load(Ordering::Acquire) != start_seq {
      return;
    }
    let now = Instant::now();
    for dir in dirs {
      for item in &dir.entries {
        if let Some(attr) = item.attr {
          let name = String::from_utf8_lossy(&item.name);
          state.insert_lookup(
            dir.ino,
            &name,
            FsEntry {
              attr: Some(attr),
              generation: item.generation,
            },
            now,
          );
        }
      }
    }
  }

  /// Invalidates cached attributes for a single inode.
  pub(crate) fn invalidate_inode(&self, ino: u64) {
    self.event_seq.fetch_add(1, Ordering::AcqRel);
    let mut state = lock(&self.state);
    state.attrs.remove(&ino);
    state.attr_inflight.remove(&ino);
  }

  /// Evicts `ino` from both `attrs` and `lookups`.
  pub(crate) fn evict_inode_everywhere(&self, ino: u64) {
    self.event_seq.fetch_add(1, Ordering::AcqRel);
    let mut state = lock(&self.state);
    state.attrs.remove(&ino);
    state.attr_inflight.remove(&ino);
    state.lookups.retain(|_, v| v.entry.attr.map(|a| a.ino) != Some(ino));
  }

  /// Invalidates a single `(parent, name)` lookup entry and its target inode's attribute entry.
  #[cfg_attr(not(test), allow(dead_code))]
  pub(crate) fn invalidate_entry(&self, parent: u64, name: &str) {
    self.event_seq.fetch_add(1, Ordering::AcqRel);
    let mut state = lock(&self.state);
    let key = (parent, state.normalize_name(name));
    state.lookup_inflight.remove(&key);
    if let Some(removed) = state.lookups.remove(&key)
      && let Some(attr) = removed.entry.attr
    {
      state.attrs.remove(&attr.ino);
      state.attr_inflight.remove(&attr.ino);
    }
  }

  /// Invalidates all cached lookup entries directly under `parent`.
  pub(crate) fn invalidate_parent(&self, parent: u64) {
    self.event_seq.fetch_add(1, Ordering::AcqRel);
    let mut state = lock(&self.state);
    state.lookups.retain(|(p, _), _| *p != parent);
    state.lookup_inflight.retain(|(p, _), _| *p != parent);
  }

  /// Clears all cached lookup and attribute entries.
  pub(crate) fn clear(&self) {
    self.event_seq.fetch_add(1, Ordering::AcqRel);
    let mut state = lock(&self.state);
    state.lookups.clear();
    state.lookup_order.clear();
    state.attrs.clear();
    state.attr_order.clear();
    state.lookup_inflight.clear();
    state.attr_inflight.clear();
  }

  /// Applies a server-pushed [`FsEventBatch`] with fine-grained invalidation.
  /// Returns `true` if the batch contained an `OVERFLOW` event requiring a full clear.
  pub(crate) fn apply_event_batch(&self, batch: &FsEventBatch) -> bool {
    self.event_seq.fetch_add(1, Ordering::AcqRel);
    let mut state = lock(&self.state);
    for ev in &batch.events {
      let kind = FsEventKind::try_from(ev.kind).unwrap_or(FsEventKind::Unspecified);
      let ev_name = String::from_utf8_lossy(&ev.name);
      match kind {
        FsEventKind::Overflow => {
          state.lookups.clear();
          state.lookup_order.clear();
          state.attrs.clear();
          state.attr_order.clear();
          state.lookup_inflight.clear();
          state.attr_inflight.clear();
          return true;
        }
        FsEventKind::Write | FsEventKind::Chmod => {
          if ev.ino != 0 {
            state.attrs.remove(&ev.ino);
            state.attr_inflight.remove(&ev.ino);
          }
          if ev.parent_ino != 0 && !ev_name.is_empty() {
            let key = (ev.parent_ino, state.normalize_name(&ev_name));
            state.lookup_inflight.remove(&key);
            if let Some(removed) = state.lookups.remove(&key)
              && let Some(attr) = removed.entry.attr
            {
              state.attrs.remove(&attr.ino);
              state.attr_inflight.remove(&attr.ino);
            }
          } else if ev.ino != 0 {
            state.lookups.retain(|_, v| v.entry.attr.map(|a| a.ino) != Some(ev.ino));
          }
        }
        FsEventKind::Create | FsEventKind::Remove | FsEventKind::Rename | FsEventKind::Unspecified => {
          if ev.ino != 0 {
            state.attrs.remove(&ev.ino);
            state.attr_inflight.remove(&ev.ino);
          }
          if ev.parent_ino != 0 {
            if !ev_name.is_empty() {
              let key = (ev.parent_ino, state.normalize_name(&ev_name));
              state.lookup_inflight.remove(&key);
              if let Some(removed) = state.lookups.remove(&key)
                && let Some(attr) = removed.entry.attr
              {
                state.attrs.remove(&attr.ino);
                state.attr_inflight.remove(&attr.ino);
              }
            } else {
              state.lookups.retain(|(p, _), _| *p != ev.parent_ino);
              state.lookup_inflight.retain(|(p, _), _| *p != ev.parent_ino);
            }
            state.attrs.remove(&ev.parent_ino);
            state.attr_inflight.remove(&ev.parent_ino);
          }
        }
      }
    }
    false
  }
}

#[cfg(test)]
mod tests {
  use super::*;
  use boxide_proto::rbep::v1::{FsAttr, FsEntry, FsEvent};
  use std::sync::Arc;
  use tokio::sync::Notify;

  #[test]
  fn order_deques_stay_bounded_on_repeated_overwrites() {
    let cache = MetadataCache::new(64, 64, false);
    for round in 0..2000u64 {
      let ino = (round % 10) + 2;
      cache.insert_lookup(
        1,
        &format!("f{ino}"),
        FsEntry {
          attr: Some(FsAttr {
            ino,
            size: round,
            ..Default::default()
          }),
          generation: 1,
        },
      );
      cache.insert_attr(FsAttr {
        ino,
        size: round,
        ..Default::default()
      });
    }
    let state = cache.state.lock().unwrap();
    assert!(state.lookup_order.len() <= 128, "lookup_order leaked unboundedly: len={}", state.lookup_order.len());
    assert!(state.attr_order.len() <= 128, "attr_order leaked unboundedly: len={}", state.attr_order.len());
  }

  #[tokio::test]
  async fn singleflight_waiter_after_invalidation_does_not_receive_stale_v1() {
    let cache = Arc::new(MetadataCache::new(64, 64, false));
    let ttl = Duration::from_secs(60);
    let leader_entered = Arc::new(Notify::new());
    let release_leader = Arc::new(Notify::new());

    let c1 = Arc::clone(&cache);
    let entered = Arc::clone(&leader_entered);
    let release = Arc::clone(&release_leader);
    let leader = tokio::spawn(async move {
      c1.lookup_or_fetch(1, "a", ttl, || async move {
        entered.notify_one();
        release.notified().await;
        Ok(FsEntry {
          attr: Some(FsAttr {
            ino: 10,
            size: 100,
            ..Default::default()
          }),
          generation: 1,
        })
      })
      .await
    });

    leader_entered.notified().await;

    cache.apply_event_batch(&FsEventBatch {
      seq: 1,
      events: vec![FsEvent {
        kind: FsEventKind::Write as i32,
        path: b"a".to_vec(),
        old_path: Vec::new(),
        ino: 10,
        parent_ino: 1,
        name: b"a".to_vec(),
      }],
    });

    let c2 = Arc::clone(&cache);
    let waiter = tokio::spawn(async move {
      c2.lookup_or_fetch(1, "a", ttl, || async move {
        Ok(FsEntry {
          attr: Some(FsAttr {
            ino: 10,
            size: 200,
            ..Default::default()
          }),
          generation: 1,
        })
      })
      .await
    });

    tokio::time::sleep(Duration::from_millis(20)).await;
    release_leader.notify_one();

    let _ = leader.await.unwrap();
    let waiter_res = waiter.await.unwrap().expect("waiter ok");
    assert_eq!(waiter_res.attr.unwrap().size, 200);
  }
}

#[cfg(test)]
mod client_meta_tests {
  use std::sync::Arc;
  use std::sync::atomic::{AtomicUsize, Ordering};
  use std::time::Duration;

  use boxide_proto::rbep::v1::{
    FsAttr, FsEntry, FsError, FsEvent, FsEventBatch, FsEventKind, FsRequest, FsResponse, fs_request, fs_response,
  };
  use tokio::sync::{Notify, mpsc};
  use tokio_stream::wrappers::ReceiverStream;

  use super::*;
  use crate::client::exec_epoch::{ExecEpochCursor, init_exec_epoch_at, record_exec_epoch_at};
  use crate::client::rpc::FsRpcClient;
  use crate::wire::errno::ENOENT;

  #[tokio::test]
  async fn metadata_cache_singleflight_coalesces_concurrent_lookups_and_getattrs() {
    let cache = Arc::new(MetadataCache::new(64, 64, false));
    let lookup_rpcs = Arc::new(AtomicUsize::new(0));
    let attr_rpcs = Arc::new(AtomicUsize::new(0));

    let mut lookup_tasks = Vec::new();
    for _ in 0..16 {
      let cache = Arc::clone(&cache);
      let rpcs = Arc::clone(&lookup_rpcs);
      lookup_tasks.push(tokio::spawn(async move {
        cache
          .lookup_or_fetch(1, "run-hook.cmd", Duration::from_secs(15), || async move {
            rpcs.fetch_add(1, Ordering::SeqCst);
            tokio::time::sleep(Duration::from_millis(40)).await;
            Ok(FsEntry {
              attr: Some(FsAttr {
                ino: 42,
                size: 128,
                ..Default::default()
              }),
              generation: 1,
            })
          })
          .await
      }));
    }

    for task in lookup_tasks {
      let entry = task.await.unwrap().unwrap();
      assert_eq!(entry.attr.unwrap().ino, 42);
    }
    assert_eq!(lookup_rpcs.load(Ordering::SeqCst), 1, "16 concurrent lookups must coalesce to 1 RPC");
    let stats = cache.stats();
    assert_eq!(stats.lookup_misses, 1);
    assert_eq!(stats.lookup_coalesced + stats.lookup_hits, 15);

    // `lookup` already populated `attr` for inode 42; test singleflight on a cold inode 99.
    let mut attr_tasks = Vec::new();
    for _ in 0..16 {
      let cache = Arc::clone(&cache);
      let rpcs = Arc::clone(&attr_rpcs);
      attr_tasks.push(tokio::spawn(async move {
        cache
          .getattr_or_fetch(99, Duration::from_secs(15), || async move {
            rpcs.fetch_add(1, Ordering::SeqCst);
            tokio::time::sleep(Duration::from_millis(40)).await;
            Ok(FsAttr {
              ino: 99,
              size: 512,
              ..Default::default()
            })
          })
          .await
      }));
    }
    for task in attr_tasks {
      let attr = task.await.unwrap().unwrap();
      assert_eq!(attr.size, 512);
    }
    assert_eq!(attr_rpcs.load(Ordering::SeqCst), 1, "16 concurrent getattrs must coalesce to 1 RPC");
  }

  #[tokio::test]
  async fn metadata_cache_leader_cancellation_does_not_hang_waiters() {
    let cache = Arc::new(MetadataCache::new(64, 64, false));
    let started = Arc::new(Notify::new());

    let leader_cache = Arc::clone(&cache);
    let leader_started = Arc::clone(&started);
    let leader = tokio::spawn(async move {
      leader_cache
        .lookup_or_fetch(1, "slow.txt", Duration::from_secs(15), || async move {
          leader_started.notify_one();
          tokio::time::sleep(Duration::from_secs(10)).await;
          Ok(FsEntry::default())
        })
        .await
    });

    started.notified().await;

    let waiter_cache = Arc::clone(&cache);
    let waiter = tokio::spawn(async move {
      waiter_cache
        .lookup_or_fetch(1, "slow.txt", Duration::from_secs(15), || async move {
          Ok(FsEntry {
            attr: Some(FsAttr {
              ino: 77,
              ..Default::default()
            }),
            generation: 2,
          })
        })
        .await
    });

    tokio::time::sleep(Duration::from_millis(20)).await;
    leader.abort();

    let entry =
      tokio::time::timeout(Duration::from_secs(2), waiter).await.expect("waiter must not hang when leader is cancelled").unwrap().unwrap();
    assert_eq!(entry.attr.unwrap().ino, 77);
  }

  #[tokio::test]
  async fn metadata_cache_case_insensitivity_and_targeted_invalidation() {
    let cache = MetadataCache::new(64, 64, true);
    cache.insert_lookup(
      1,
      "Hooks.JSON",
      FsEntry {
        attr: Some(FsAttr {
          ino: 10,
          ..Default::default()
        }),
        generation: 1,
      },
    );
    cache.insert_lookup(
      1,
      "keep.txt",
      FsEntry {
        attr: Some(FsAttr {
          ino: 11,
          ..Default::default()
        }),
        generation: 1,
      },
    );

    // Mixed-case hit returns cached entry with 0 fetch calls.
    let fetched = AtomicUsize::new(0);
    let entry = cache
      .lookup_or_fetch(1, "hooks.json", Duration::from_secs(15), || async {
        fetched.fetch_add(1, Ordering::SeqCst);
        Err(ENOENT)
      })
      .await
      .unwrap();
    assert_eq!(entry.attr.unwrap().ino, 10);
    assert_eq!(fetched.load(Ordering::SeqCst), 0);

    // Targeted invalidation evicts only `Hooks.JSON` (regardless of casing) and keeps `keep.txt`.
    cache.invalidate_entry(1, "hooks.json");
    assert!(cache.attr(10, Duration::from_secs(15)).is_none());
    assert!(cache.attr(11, Duration::from_secs(15)).is_some());
  }

  // End-to-end regression & RPC-reduction measurement for the PreToolUse deep
  // plugin path stat storm: simulates a 9-level `$CLAUDE_PLUGIN_ROOT` mounted
  // separately from the workspace over a high-RTT `FsRpcClient` link.
  #[tokio::test]
  async fn deep_plugin_path_survives_workspace_exec_without_wan_rpc_storm() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let log = tmp.path().join("fs-epoch");
    init_exec_epoch_at(&log);

    let workspace_cursor = ExecEpochCursor::new(&log, "local", "/Users/dev/project", true);
    let plugin_cursor = ExecEpochCursor::new(&log, "local", "/Users/dev/.config/boxide-remote-agent/claude", true);
    let plugin_cache = MetadataCache::new(256, 256, true);

    let (req_tx, mut req_rx) = mpsc::channel::<FsRequest>(32);
    let (resp_tx, resp_rx) = mpsc::channel::<crate::Result<FsResponse>>(32);
    let client = FsRpcClient::from_stream(req_tx, ReceiverStream::new(resp_rx));

    // Mock remote executor serving a 9-level plugin path with simulated 10ms WAN RTT.
    let rpc_count = Arc::new(AtomicUsize::new(0));
    let server_rpcs = Arc::clone(&rpc_count);
    let server = tokio::spawn(async move {
      while let Some(req) = req_rx.recv().await {
        server_rpcs.fetch_add(1, Ordering::SeqCst);
        tokio::time::sleep(Duration::from_millis(10)).await;
        let resp = match req.body {
          Some(fs_request::Body::Lookup(l)) => FsResponse {
            id: req.id,
            body: Some(fs_response::Body::Entry(FsEntry {
              attr: Some(FsAttr {
                ino: l.parent + 1,
                ..Default::default()
              }),
              generation: 1,
            })),
          },
          _ => FsResponse {
            id: req.id,
            body: Some(fs_response::Body::Error(FsError {
              errno: 38, // ENOSYS
              message: "unexpected".into(),
            })),
          },
        };
        if resp_tx.send(Ok(resp)).await.is_err() {
          break;
        }
      }
    });

    let components = [
      "plugins",
      "cache",
      "ryugi-dev",
      "adeck",
      "1.117.1",
      "hooks",
      "run-hook.cmd",
      "sub",
      "leaf",
    ];
    let ttl = Duration::from_secs(15);

    // Cold traversal of all 9 levels: 9 WAN RPCs.
    let mut parent = 1u64;
    for name in components {
      let entry = plugin_cache
        .lookup_or_fetch(parent, name, ttl, || {
          let client = Arc::clone(&client);
          async move { client.lookup(parent, name.to_string()).await }
        })
        .await
        .unwrap();
      parent = entry.attr.unwrap().ino;
    }
    assert_eq!(rpc_count.load(Ordering::SeqCst), 9);

    // Simulate 10 consecutive workspace commands/hooks (e.g., git + agent-event).
    // Under the old global `bump_exec_epoch()`, each iteration would clear the
    // plugin cache and force 90 extra WAN RPCs. With mount-scoped invalidation +
    // `MetadataCache`, the plugin mount sends 0 extra RPCs while the workspace
    // mount still invalidates immediately.
    let warm_start = std::time::Instant::now();
    for _ in 0..10 {
      record_exec_epoch_at(&log, "local", "/Users/dev/project");
      assert!(workspace_cursor.poll_should_invalidate());
      if plugin_cursor.poll_should_invalidate() {
        plugin_cache.clear();
      }
      let mut p = 1u64;
      for name in components {
        let entry = plugin_cache
          .lookup_or_fetch(p, name, ttl, || {
            let client = Arc::clone(&client);
            async move { client.lookup(p, name.to_string()).await }
          })
          .await
          .unwrap();
        p = entry.attr.unwrap().ino;
      }
    }
    let warm_elapsed = warm_start.elapsed();

    assert_eq!(rpc_count.load(Ordering::SeqCst), 9, "warm plugin traversals must issue 0 extra WAN RPCs");
    assert_eq!(plugin_cache.stats().lookup_hits, 90);
    // 90 uncached RPCs at 10ms each would take >= 900ms; warm cache hits must
    // stay well under 500ms even with Windows NTFS file-append overhead.
    assert!(warm_elapsed < Duration::from_millis(500), "10 warm 9-level traversals took {warm_elapsed:?}");

    drop(client);
    let _ = server.await;
  }

  #[tokio::test]
  async fn bidirectional_fs_event_batch_invalidates_only_changed_file_and_fences_stale_rpcs() {
    let (req_tx, mut req_rx) = mpsc::channel::<FsRequest>(16);
    let (resp_tx, resp_rx) = mpsc::channel::<crate::Result<FsResponse>>(16);
    let client = FsRpcClient::from_stream(req_tx, ReceiverStream::new(resp_rx));
    let cache = Arc::new(MetadataCache::new(64, 64, false));

    let ttl = Duration::from_secs(300);
    cache.insert_lookup(
      1,
      "run-hook.cmd",
      FsEntry {
        attr: Some(FsAttr {
          ino: 10,
          size: 100,
          ..Default::default()
        }),
        generation: 1,
      },
    );
    cache.insert_lookup(
      1,
      "main.rs",
      FsEntry {
        attr: Some(FsAttr {
          ino: 20,
          size: 200,
          ..Default::default()
        }),
        generation: 1,
      },
    );

    // Push a targeted Write event for `main.rs` (ino 20) over the bidirectional stream (id = 0).
    resp_tx
      .send(Ok(FsResponse {
        id: 0,
        body: Some(fs_response::Body::FsEvents(FsEventBatch {
          seq: 1,
          events: vec![FsEvent {
            kind: FsEventKind::Write as i32,
            path: "main.rs".into(),
            old_path: Vec::new(),
            ino: 20,
            parent_ino: 1,
            name: "main.rs".into(),
          }],
        })),
      }))
      .await
      .unwrap();

    let batch = tokio::time::timeout(Duration::from_secs(2), client.recv_events()).await.expect("received FsEventBatch").unwrap();
    assert_eq!(batch.seq, 1);
    assert_eq!(client.watch_seq(), 1);

    let overflow = cache.apply_event_batch(&batch);
    assert!(!overflow);
    assert!(cache.attr(20, ttl).is_none(), "modified file must be invalidated");
    assert!(cache.attr(10, ttl).is_some(), "unrelated plugin file must remain hot");

    // Sequence fencing: an in-flight getattr that started BEFORE an FsEventBatch
    // arrives must NOT populate the cache with stale attributes when it finishes.
    let cache_for_task = Arc::clone(&cache);
    let started = Arc::new(Notify::new());
    let started_tx = Arc::clone(&started);
    let inflight = tokio::spawn(async move {
      cache_for_task
        .getattr_or_fetch(50, ttl, || async move {
          started_tx.notify_one();
          tokio::time::sleep(Duration::from_millis(60)).await;
          Ok(FsAttr {
            ino: 50,
            size: 111,
            ..Default::default()
          })
        })
        .await
    });

    started.notified().await;
    cache.apply_event_batch(&FsEventBatch {
      seq: 2,
      events: vec![FsEvent {
        kind: FsEventKind::Write as i32,
        path: "fenced.rs".into(),
        old_path: Vec::new(),
        ino: 50,
        parent_ino: 1,
        name: "fenced.rs".into(),
      }],
    });

    let returned = inflight.await.unwrap().unwrap();
    assert_eq!(returned.size, 111);
    assert!(cache.attr(50, ttl).is_none(), "stale in-flight RPC must not be cached after a concurrent FsEventBatch fence");

    // Drain unused req_rx cleanly.
    drop(client);
    let _ = req_rx.try_recv();
  }
}
