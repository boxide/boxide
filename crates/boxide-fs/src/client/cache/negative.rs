//! Bounded FIFO-expiring negative dentry cache.
//!
//! Caches `ENOENT` lookup results keyed by `(parent_ino, name)` for a short TTL
//! so repeated misses (e.g., PATH/include/module searches) avoid WAN RTTs.

use std::collections::{HashMap, VecDeque};
use std::sync::Mutex;
use std::time::{Duration, Instant};

use crate::sync::lock;

/// Default maximum number of negative entries held simultaneously.
pub(crate) const DEFAULT_CAPACITY: usize = 4096;
/// Default time-to-live for cached `ENOENT` results.
pub(crate) const DEFAULT_TTL: Duration = Duration::from_secs(1);

/// Thread-safe bounded FIFO-expiring TTL cache for negative lookups.
pub(crate) struct NegativeCache {
  inner: Mutex<Inner>,
}

struct Inner {
  entries: HashMap<(u64, String), Instant>,
  order: VecDeque<((u64, String), Instant)>,
  capacity: usize,
  ttl: Duration,
  case_insensitive: bool,
}

impl Default for NegativeCache {
  fn default() -> Self {
    Self::new(DEFAULT_CAPACITY, DEFAULT_TTL)
  }
}

impl NegativeCache {
  /// Creates a new case-sensitive negative cache with the given capacity and TTL.
  pub(crate) fn new(capacity: usize, ttl: Duration) -> Self {
    Self::with_case_sensitivity(capacity, ttl, false)
  }

  /// Creates a new negative cache with the given capacity, TTL, and case-sensitivity mode.
  pub(crate) fn with_case_sensitivity(capacity: usize, ttl: Duration, case_insensitive: bool) -> Self {
    Self {
      inner: Mutex::new(Inner {
        entries: HashMap::new(),
        order: VecDeque::new(),
        capacity,
        ttl,
        case_insensitive,
      }),
    }
  }

  /// Returns `true` if `(parent, name)` has a live (unexpired) negative entry.
  pub(crate) fn contains(&self, parent: u64, name: &str) -> bool {
    let mut inner = lock(&self.inner);
    let now = Instant::now();
    let key = (parent, inner.normalize_name(name));
    match inner.entries.get(&key) {
      Some(&expires_at) if now < expires_at => true,
      Some(_) => {
        inner.entries.remove(&key);
        false
      }
      None => false,
    }
  }

  /// Inserts or refreshes a negative entry for `(parent, name)`.
  pub(crate) fn insert(&self, parent: u64, name: impl Into<String>) {
    let mut inner = lock(&self.inner);
    if inner.capacity == 0 || inner.ttl.is_zero() {
      return;
    }

    let now = Instant::now();
    inner.prune_expired(now);

    let name = name.into();
    let key_name = if inner.case_insensitive {
      name.to_lowercase()
    } else {
      name
    };
    let key = (parent, key_name);
    let expires_at = now + inner.ttl;

    if !inner.entries.contains_key(&key) {
      while inner.entries.len() >= inner.capacity {
        let Some((old_key, old_exp)) = inner.order.pop_front() else {
          break;
        };
        if inner.entries.get(&old_key) == Some(&old_exp) {
          inner.entries.remove(&old_key);
        }
      }
    }

    inner.entries.insert(key.clone(), expires_at);
    inner.order.push_back((key, expires_at));
    let inner = &mut *inner;
    if inner.order.len() > inner.capacity.saturating_mul(2) {
      let entries = &inner.entries;
      inner.order.retain(|(k, exp)| entries.get(k) == Some(exp));
    }
  }

  /// Removes a single entry (e.g. on `create`, `mkdir`, `symlink`, `link`, `rename`).
  pub(crate) fn invalidate(&self, parent: u64, name: &str) {
    let mut inner = lock(&self.inner);
    let key = (parent, inner.normalize_name(name));
    inner.entries.remove(&key);
  }

  /// Removes all cached negative entries under `parent`.
  #[cfg_attr(not(test), allow(dead_code))]
  pub(crate) fn invalidate_parent(&self, parent: u64) {
    let mut inner = lock(&self.inner);
    inner.entries.retain(|(p, _), _| *p != parent);
  }

  /// Removes all entries from the cache.
  pub(crate) fn clear(&self) {
    let mut inner = lock(&self.inner);
    inner.entries.clear();
    inner.order.clear();
  }

  /// Number of entries currently stored (including not-yet-pruned expired entries).
  #[cfg_attr(not(test), allow(dead_code))]
  pub(crate) fn len(&self) -> usize {
    let inner = lock(&self.inner);
    inner.entries.len()
  }

  /// Returns `true` if no entries are currently stored.
  #[cfg_attr(not(test), allow(dead_code))]
  pub(crate) fn is_empty(&self) -> bool {
    self.len() == 0
  }
}

impl Inner {
  fn normalize_name(&self, name: &str) -> String {
    if self.case_insensitive {
      name.to_lowercase()
    } else {
      name.to_string()
    }
  }

  fn prune_expired(&mut self, now: Instant) {
    while let Some((_, exp)) = self.order.front() {
      if now < *exp {
        break;
      }
      if let Some((old_key, old_exp)) = self.order.pop_front()
        && self.entries.get(&old_key) == Some(&old_exp)
      {
        self.entries.remove(&old_key);
      }
    }
  }
}

#[cfg(test)]
mod tests {
  use super::*;
  use std::time::Duration;

  #[test]
  fn neg_cache_expiry_and_invalidation() {
    let cache = NegativeCache::new(16, Duration::from_millis(40));
    cache.insert(1, "missing.txt");
    cache.insert(1, "other.txt");
    cache.insert(2, "sibling.txt");

    assert!(cache.contains(1, "missing.txt"));
    assert!(cache.contains(1, "other.txt"));
    assert!(cache.contains(2, "sibling.txt"));

    cache.invalidate(1, "missing.txt");
    assert!(!cache.contains(1, "missing.txt"));
    assert!(cache.contains(1, "other.txt"));

    cache.invalidate_parent(1);
    assert!(!cache.contains(1, "other.txt"));
    assert!(cache.contains(2, "sibling.txt"));

    std::thread::sleep(Duration::from_millis(60));
    assert!(!cache.contains(2, "sibling.txt"));
  }

  #[test]
  fn neg_cache_fifo_eviction() {
    let cache = NegativeCache::new(3, Duration::from_secs(60));
    cache.insert(1, "a");
    cache.insert(1, "b");
    cache.insert(1, "c");
    assert_eq!(cache.len(), 3);

    cache.insert(1, "d");
    assert_eq!(cache.len(), 3);
    assert!(!cache.contains(1, "a"));
    assert!(cache.contains(1, "b"));
    assert!(cache.contains(1, "c"));
    assert!(cache.contains(1, "d"));

    cache.clear();
    assert!(cache.is_empty());
  }

  // ROOT CAUSE:
  //
  // On case-insensitive executors (Windows NTFS, macOS APFS) where
  // `FsMounted.case_insensitive == true`, a negative lookup for `"FOO.TXT"`
  // followed by creating `"foo.txt"` invalidated only the exact key `"foo.txt"`.
  //
  // Before the fix, `"FOO.TXT"` remained in `NegativeCache` and an immediate
  // `open("FOO.TXT")` failed with stale `ENOENT` until the 1s TTL expired.
  // The fix folds keys to lowercase when `case_insensitive` is true while
  // keeping case-sensitive caches distinct.
  #[test]
  fn neg_cache_case_insensitivity_evicts_across_casing() {
    let insensitive = NegativeCache::with_case_sensitivity(16, Duration::from_secs(60), true);
    insensitive.insert(1, "FOO.TXT");
    assert!(insensitive.contains(1, "FOO.TXT"));
    assert!(insensitive.contains(1, "foo.txt"));
    assert!(insensitive.contains(1, "Foo.Txt"));

    insensitive.invalidate(1, "foo.txt");
    assert!(!insensitive.contains(1, "FOO.TXT"));
    assert!(!insensitive.contains(1, "foo.txt"));
    assert!(insensitive.is_empty());

    let sensitive = NegativeCache::with_case_sensitivity(16, Duration::from_secs(60), false);
    sensitive.insert(1, "FOO.TXT");
    assert!(sensitive.contains(1, "FOO.TXT"));
    assert!(!sensitive.contains(1, "foo.txt"));

    sensitive.invalidate(1, "foo.txt");
    assert!(sensitive.contains(1, "FOO.TXT"));
    sensitive.invalidate(1, "FOO.TXT");
    assert!(!sensitive.contains(1, "FOO.TXT"));
  }

  // ---------------------------------------------------------------------------
  // Prefetcher tests
  // ---------------------------------------------------------------------------
}
