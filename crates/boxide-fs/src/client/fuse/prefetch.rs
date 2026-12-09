//! Background FUSE3 metadata prefetcher (`PrefetchTree` with shallow BFS fallback).

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use boxide_proto::rbep::v1::FsFileType;
use tokio::sync::Semaphore;

use crate::client::cache::dir::{DirCache, PrefetchGate};
use crate::client::cache::inode_ledger::InodeLedger;
use crate::client::cache::meta::MetadataCache;
use crate::client::cache::small_file::SmallFileCache;
use crate::client::rpc::FsRpcClient;
use crate::wire::ROOT_INO;

/// Maximum directory depth requested in a single batched `PrefetchTree` RPC.
const PREFETCH_TREE_MAX_DEPTH: u32 = 5;
/// Maximum directories requested in a single batched `PrefetchTree` RPC.
const PREFETCH_TREE_MAX_DIRS: u32 = 3500;
/// Fallback depth when the executor does not support `PrefetchTree`.
const PREFETCH_FALLBACK_MAX_DEPTH: usize = 2;
/// Maximum concurrent `ReadDirPlus` RPCs during fallback metadata prefetch.
const PREFETCH_CONCURRENCY: usize = 16;
/// Maximum number of directories warmed during fallback prefetch.
const PREFETCH_FALLBACK_MAX_DIRS: usize = 256;

/// Directory names skipped during background metadata prefetch to avoid
/// warming huge dependency trees. (`.git` top-level is allowed and its heavy
/// internal subtrees are filtered on the executor.)
const PREFETCH_SKIP_DIRS: &[&str] = &[
  "node_modules",
  "target",
  "dist",
  "build",
  ".next",
  ".cache",
  "__pycache__",
  ".venv",
  "vendor",
];

/// Spawns a bounded metadata prefetcher right after mount initialization.
#[allow(clippy::too_many_arguments)]
pub(super) fn spawn_metadata_prefetch(
  runtime: &tokio::runtime::Handle,
  client: Arc<FsRpcClient>,
  ledger: Arc<InodeLedger>,
  dir_cache: Arc<DirCache>,
  _small_files: Arc<SmallFileCache>,
  meta_cache: Arc<MetadataCache>,
  prefetch_gate: Arc<PrefetchGate>,
  case_insensitive: bool,
  ttl: Duration,
) {
  let cancel = client.cancel_token();
  prefetch_gate.begin();
  runtime.spawn(async move {
    if cancel.is_cancelled() {
      prefetch_gate.finish();
      return;
    }
    let meta_seq = meta_cache.current_seq();
    let dir_seq = dir_cache.current_seq();
    let fetch_epoch = client.session_epoch();
    let skip_names: Vec<String> = PREFETCH_SKIP_DIRS.iter().map(|&s| s.to_owned()).collect();
    match client.prefetch_tree(ROOT_INO, PREFETCH_TREE_MAX_DEPTH, PREFETCH_TREE_MAX_DIRS, skip_names).await {
      Ok(reply) => {
        if !cancel.is_cancelled() {
          let shed = ledger.record_server_refs_batch(fetch_epoch, reply.dirs.iter().flat_map(|d| d.entries.iter().map(|e| e.ino)));
          if !shed.is_empty() && client.session_epoch() == fetch_epoch {
            let _ = client.forget(shed).await;
          }
          meta_cache.insert_from_dirs_fenced(&reply.dirs, meta_seq);
          dir_cache.insert_prefetched_tree_fenced(reply.dirs, case_insensitive, dir_seq).await;
        }
        prefetch_gate.finish();
        return;
      }
      Err(code) => {
        prefetch_gate.finish();
        tracing::debug!("PrefetchTree unavailable (errno {code}); falling back to shallow per-dir prefetch");
      }
    }

    let sem = Arc::new(Semaphore::new(PREFETCH_CONCURRENCY));
    let fetched = Arc::new(AtomicUsize::new(0));
    let mut frontier: Vec<u64> = vec![ROOT_INO];

    for depth in 0..=PREFETCH_FALLBACK_MAX_DEPTH {
      if frontier.is_empty() || cancel.is_cancelled() || fetched.load(Ordering::Relaxed) >= PREFETCH_FALLBACK_MAX_DIRS {
        break;
      }
      let mut handles = Vec::with_capacity(frontier.len());
      for dir_ino in frontier.drain(..) {
        if cancel.is_cancelled() || fetched.fetch_add(1, Ordering::Relaxed) >= PREFETCH_FALLBACK_MAX_DIRS {
          break;
        }
        let sem = Arc::clone(&sem);
        let client = Arc::clone(&client);
        let ledger = Arc::clone(&ledger);
        let dir_cache = Arc::clone(&dir_cache);
        let cancel = cancel.clone();
        handles.push(tokio::spawn(async move {
          let Ok(_permit) = sem.acquire_owned().await else {
            return Vec::new();
          };
          if cancel.is_cancelled() {
            return Vec::new();
          }
          let Ok(entries) = dir_cache.load_entries(&client, &ledger, dir_ino, case_insensitive, ttl).await else {
            return Vec::new();
          };
          if depth >= PREFETCH_FALLBACK_MAX_DEPTH {
            return Vec::new();
          }
          entries
            .into_iter()
            .filter_map(|e| {
              let kind = e.attr.as_ref().and_then(|a| FsFileType::try_from(a.kind).ok())?;
              let entry_name = String::from_utf8_lossy(&e.name);
              if kind == FsFileType::Directory && e.ino > ROOT_INO && !PREFETCH_SKIP_DIRS.contains(&entry_name.as_ref()) {
                Some(e.ino)
              } else {
                None
              }
            })
            .collect::<Vec<u64>>()
        }));
      }

      let mut next_frontier = Vec::new();
      for handle in handles {
        if let Ok(children) = handle.await {
          next_frontier.extend(children);
        }
      }
      frontier = next_frontier;
    }
  });
}
