//! Cross-platform host filesystem watcher pushing debounced [`v1::FsEventBatch`]
//! notifications over an active RBEP v1 file stream.

mod events;
mod self_echo;

pub(crate) use self_echo::SelfEchoFilter;

use std::collections::HashMap;
#[cfg(any(target_os = "linux", test))]
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use boxide_proto::rbep::v1;
use notify::{Event, RecommendedWatcher, RecursiveMode, Watcher};
use tokio::sync::mpsc;

use super::HostFs;
use events::ingest_notify_result;
#[cfg(any(target_os = "linux", test))]
use events::relative_posix_path;

/// Default debounce coalescing window before flushing an [`v1::FsEventBatch`].
pub(crate) const DEFAULT_DEBOUNCE_MS: u32 = 25;
/// Maximum distinct events in a single flushed batch before collapsing into
/// `FS_EVENT_KIND_OVERFLOW`.
pub(crate) const MAX_BATCH_EVENTS: usize = 256;
/// Bounded capacity for the raw OS watcher -> debounce task channel.
const MAX_RAW_EVENTS: usize = 1024;

/// Live control handle for a running host watcher attached to a session.
///
/// Dropping the handle aborts the background debounce task and stops the OS
/// filesystem watcher.
pub struct WatchHandle {
  enabled: Arc<AtomicBool>,
  debounce_ms: Arc<AtomicU64>,
  _watcher: RecommendedWatcher,
  task: tokio::task::JoinHandle<()>,
}

impl WatchHandle {
  /// Updates runtime watch parameters from a client [`v1::FsWatchControl`].
  pub fn apply_control(&self, ctrl: &v1::FsWatchControl) {
    self.enabled.store(ctrl.enabled, Ordering::Release);
    if ctrl.debounce_ms > 0 {
      self.debounce_ms.store(u64::from(ctrl.debounce_ms), Ordering::Release);
    }
  }
}

impl Drop for WatchHandle {
  fn drop(&mut self) {
    self.task.abort();
  }
}

/// Maximum subdirectories allowed before Linux `inotify` recursive watching
/// bails out cleanly and falls back to TTL + `ExecEpochCursor`.
#[cfg(target_os = "linux")]
const MAX_INOTIFY_WATCH_DIRS: usize = 1024;

/// Maximum wall-clock time spent counting directories during the Linux
/// `inotify` preflight check.
#[cfg(target_os = "linux")]
const MAX_INOTIFY_PREFLIGHT: Duration = Duration::from_millis(250);

/// Collects all non-symlink directories under `root` on the **same filesystem**
/// (`st_dev == root_dev`), bounded by `max_dirs` and `budget`.
#[cfg(any(target_os = "linux", test))]
fn collect_same_fs_watch_dirs(
  root: &Path,
  canon_root: &Path,
  fs: Option<&HostFs>,
  max_dirs: usize,
  budget: Duration,
) -> Option<Vec<std::path::PathBuf>> {
  #[cfg(unix)]
  let root_dev = {
    use std::os::unix::fs::MetadataExt;
    std::fs::symlink_metadata(root).ok()?.dev()
  };

  let deadline = std::time::Instant::now() + budget;
  let mut queue = std::collections::VecDeque::new();
  queue.push_back(root.to_path_buf());
  let mut dirs = Vec::new();

  while let Some(dir) = queue.pop_front() {
    if dirs.len() >= max_dirs || std::time::Instant::now() > deadline {
      return None;
    }
    dirs.push(dir.clone());

    let Ok(rd) = std::fs::read_dir(&dir) else {
      continue;
    };
    for entry in rd.flatten() {
      let path = entry.path();
      let Ok(meta) = std::fs::symlink_metadata(&path) else {
        continue;
      };
      if !meta.file_type().is_dir() || meta.file_type().is_symlink() {
        continue;
      }
      #[cfg(unix)]
      {
        use std::os::unix::fs::MetadataExt;
        if meta.dev() != root_dev {
          continue;
        }
      }
      if let Some(host_fs) = fs
        && let Some(rel) = relative_posix_path(&path, root, canon_root)
        && host_fs.is_watch_excluded(&rel)
      {
        continue;
      }
      queue.push_back(path);
      if dirs.len() + queue.len() > max_dirs {
        return None;
      }
    }
  }
  Some(dirs)
}

/// Starts a host filesystem watcher on `fs.root()` that pushes debounced
/// [`v1::FsEventBatch`] frames onto `outbound` (`id = 0`) once `ready` is
/// notified (guaranteeing `FsMounted` precedes any `FsEvents`).
pub(crate) async fn start_watch(fs: HostFs, outbound: mpsc::Sender<v1::FsResponse>, ready: Arc<tokio::sync::Notify>) -> Option<WatchHandle> {
  let root = fs.root().to_path_buf();
  let root_for_setup = root.clone();
  let fs_for_setup = fs.clone();

  let (raw_tx, mut raw_rx) = mpsc::channel::<notify::Result<Event>>(MAX_RAW_EVENTS);
  let raw_overflow = Arc::new(AtomicBool::new(false));
  let raw_overflow_cb = Arc::clone(&raw_overflow);

  let (canon_root, watcher) = tokio::task::spawn_blocking(move || {
    let canon_root = std::fs::canonicalize(&root_for_setup).unwrap_or_else(|_| root_for_setup.clone());
    let mut watcher = notify::recommended_watcher(move |res| {
      if raw_tx.try_send(res).is_err() {
        raw_overflow_cb.store(true, Ordering::Release);
      }
    })
    .ok()?;

    #[cfg(target_os = "linux")]
    {
      let Some(dirs) =
        collect_same_fs_watch_dirs(&root_for_setup, &canon_root, Some(&fs_for_setup), MAX_INOTIFY_WATCH_DIRS, MAX_INOTIFY_PREFLIGHT)
      else {
        tracing::debug!(
          "skipping inotify watch for {} (exceeds {} dir / {:?} budget)",
          root_for_setup.display(),
          MAX_INOTIFY_WATCH_DIRS,
          MAX_INOTIFY_PREFLIGHT
        );
        return None;
      };
      for dir in dirs {
        if let Err(err) = watcher.watch(&dir, RecursiveMode::NonRecursive) {
          tracing::debug!("host fs watcher unavailable for {}: {err}", dir.display());
          return None;
        }
      }
    }

    #[cfg(not(target_os = "linux"))]
    {
      let _ = fs_for_setup;
      if let Err(err) = watcher.watch(&root_for_setup, RecursiveMode::Recursive) {
        tracing::debug!("host fs watcher unavailable for {}: {err}", root_for_setup.display());
        return None;
      }
    }

    Some((canon_root, watcher))
  })
  .await
  .ok()??;

  let enabled = Arc::new(AtomicBool::new(true));
  let debounce_ms = Arc::new(AtomicU64::new(u64::from(DEFAULT_DEBOUNCE_MS)));
  let enabled_for_task = Arc::clone(&enabled);
  let debounce_for_task = Arc::clone(&debounce_ms);

  let task = tokio::spawn(async move {
    ready.notified().await;
    let mut seq = 0u64;
    let mut pending: HashMap<String, v1::FsEvent> = HashMap::new();
    let mut overflowed = false;

    loop {
      let first = match raw_rx.recv().await {
        Some(ev) => ev,
        None => break,
      };
      if raw_overflow.swap(false, Ordering::AcqRel) {
        overflowed = true;
      }
      if enabled_for_task.load(Ordering::Acquire) {
        ingest_notify_result(&fs, &root, &canon_root, first, &mut pending, &mut overflowed);
      }

      // Coalesce additional OS events arriving within the debounce window.
      let window = Duration::from_millis(debounce_for_task.load(Ordering::Acquire).max(1));
      let deadline = tokio::time::Instant::now() + window;
      loop {
        match tokio::time::timeout_at(deadline, raw_rx.recv()).await {
          Ok(Some(ev)) => {
            if raw_overflow.swap(false, Ordering::AcqRel) {
              overflowed = true;
            }
            if enabled_for_task.load(Ordering::Acquire) {
              ingest_notify_result(&fs, &root, &canon_root, ev, &mut pending, &mut overflowed);
            }
          }
          Ok(None) => return,
          Err(_) => break,
        }
      }

      if !enabled_for_task.load(Ordering::Acquire) {
        pending.clear();
        overflowed = false;
        continue;
      }

      let events = if overflowed {
        pending.clear();
        vec![v1::FsEvent {
          kind: v1::FsEventKind::Overflow as i32,
          path: Vec::new(),
          old_path: Vec::new(),
          ino: 0,
          parent_ino: 0,
          name: Vec::new(),
        }]
      } else if pending.is_empty() {
        continue;
      } else {
        pending.drain().map(|(_, ev)| ev).collect()
      };

      seq = seq.saturating_add(1);
      let resp = v1::FsResponse {
        id: 0,
        body: Some(v1::fs_response::Body::FsEvents(v1::FsEventBatch { seq, events })),
      };
      match outbound.try_send(resp) {
        Ok(()) => {
          overflowed = false;
        }
        Err(mpsc::error::TrySendError::Full(_)) => {
          overflowed = true;
        }
        Err(mpsc::error::TrySendError::Closed(_)) => break,
      }
    }
  });

  Some(WatchHandle {
    enabled,
    debounce_ms,
    _watcher: watcher,
    task,
  })
}

#[cfg(test)]
mod tests {
  use super::*;

  #[test]
  fn within_inotify_dir_budget_rejects_oversized_trees() {
    let dir = tempfile::tempdir().expect("tempdir");
    for i in 0..5 {
      std::fs::create_dir(dir.path().join(format!("d{i}"))).expect("mkdir");
    }
    let canon = std::fs::canonicalize(dir.path()).unwrap();
    assert!(collect_same_fs_watch_dirs(dir.path(), &canon, None, 6, Duration::from_secs(1)).is_some());
    assert!(collect_same_fs_watch_dirs(dir.path(), &canon, None, 4, Duration::from_secs(1)).is_none());
  }
}
