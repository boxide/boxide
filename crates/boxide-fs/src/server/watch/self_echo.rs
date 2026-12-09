//! Metadata-fingerprinted self-echo suppression for host filesystem watchers.

use std::collections::HashMap;
use std::path::Path;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use crate::sync::lock;

/// Window during which OS watcher events matching a recent `HostFs` RPC
/// mutation are treated as self-echoes and suppressed.
const SELF_ECHO_WINDOW: Duration = Duration::from_millis(200);
/// Maximum entries kept in [`SelfEchoFilter`] before pruning expired records.
const MAX_SELF_ECHO_ENTRIES: usize = 512;

/// Metadata fingerprint of a host path right after `HostFs` mutated it.
///
/// Comparing against current `symlink_metadata` prevents suppressing a real
/// external host write (e.g. `rustfmt`, `prettier`, `git checkout`) that lands
/// on the same path within [`SELF_ECHO_WINDOW`] of a guest write.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct FileFingerprint {
  exists: bool,
  size: u64,
  mtime: Option<std::time::SystemTime>,
}

impl FileFingerprint {
  fn capture(abs_path: &Path) -> Self {
    match std::fs::symlink_metadata(abs_path) {
      Ok(meta) => Self {
        exists: true,
        size: meta.len(),
        mtime: meta.modified().ok(),
      },
      Err(_) => Self {
        exists: false,
        size: 0,
        mtime: None,
      },
    }
  }
}

/// Tracks recent mutations initiated through `HostFs` RPCs so the OS watcher
/// does not echo the guest's own writes back as remote invalidations, without
/// swallowing external host edits that change the file afterwards.
#[derive(Default)]
pub(crate) struct SelfEchoFilter {
  recent: Mutex<HashMap<String, (Instant, FileFingerprint)>>,
}

impl SelfEchoFilter {
  /// Records a completed mutation performed by `HostFs` at relative path
  /// `rel_path`, capturing the post-mutation host metadata fingerprint.
  pub(crate) fn record(&self, root: &Path, rel_path: &str, case_insensitive: bool) {
    let key = normalize_key(rel_path, case_insensitive);
    let abs = root.join(rel_path.trim_matches('/'));
    let fp = FileFingerprint::capture(&abs);
    let now = Instant::now();
    let mut guard = lock(&self.recent);
    if guard.len() >= MAX_SELF_ECHO_ENTRIES {
      guard.retain(|_, (ts, _)| now.duration_since(*ts) < SELF_ECHO_WINDOW);
    }
    guard.insert(key, (now, fp));
  }

  /// Returns `true` ONLY when `rel_path` was mutated by `HostFs` within
  /// [`SELF_ECHO_WINDOW`] AND the host file's current metadata still matches
  /// the post-mutation fingerprint.
  pub(crate) fn is_recent(&self, root: &Path, rel_path: &str, case_insensitive: bool) -> bool {
    let key = normalize_key(rel_path, case_insensitive);
    let now = Instant::now();
    let entry = {
      let mut guard = lock(&self.recent);
      match guard.get(&key).copied() {
        Some((ts, fp)) if now.duration_since(ts) < SELF_ECHO_WINDOW => Some(fp),
        Some(_) => {
          guard.remove(&key);
          None
        }
        None => None,
      }
    };
    let Some(recorded_fp) = entry else {
      return false;
    };
    let abs = root.join(rel_path.trim_matches('/'));
    let current_fp = FileFingerprint::capture(&abs);
    if current_fp == recorded_fp {
      true
    } else {
      let mut guard = lock(&self.recent);
      guard.remove(&key);
      false
    }
  }
}

fn normalize_key(rel_path: &str, case_insensitive: bool) -> String {
  let trimmed = rel_path.trim_matches('/');
  if case_insensitive {
    trimmed.to_lowercase()
  } else {
    trimmed.to_string()
  }
}
