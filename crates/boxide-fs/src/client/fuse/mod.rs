//! Linux FUSE3 [`fuser::Filesystem`] implementation backed by [`FsRpcClient`].
//!
//! Uses `fuser` 0.19 as the kernel ABI and [`Notifier`] layer while dispatching
//! every filesystem request asynchronously onto the Tokio runtime so the
//! `/dev/fuse` reader loop never blocks on network RPCs.

mod bridge;
pub(crate) mod hybrid_tmp;
mod mount;
#[cfg(test)]
mod tests;

pub(crate) use mount::detach;
pub use mount::{MountGuard, mount_with_stream, spawn_mount};

use std::collections::{HashMap, HashSet};
use std::ffi::{OsStr, OsString};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use boxide_proto::rbep::v1::{
  FsAttr, FsCreate, FsEventKind, FsFileType, FsForgetItem, FsGetLock, FsLockMode, FsLockRange, FsRename, FsSetAttr, FsSetLock,
};
use bytes::Bytes;
use fuser::{Errno, FileAttr, FileType, FopenFlags, INodeNo, Notifier, OpenAccMode, OpenFlags, RenameFlags, TimeOrNow};
use tokio::sync::{Notify, Semaphore};

use self::bridge::{posix_lock_type_to_proto, proto_lock_type_to_posix};
use self::hybrid_tmp::{DEFAULT_BACKING_DIR, HybridTmpOverlay, LocalAttr, LocalKind, RenameOutcome};
use crate::client::MountConfig;
use crate::client::cache::dir::{DirCache, PrefetchGate};
use crate::client::cache::inode_ledger::InodeLedger;
use crate::client::cache::meta::{DEFAULT_ATTR_CAPACITY, DEFAULT_LOOKUP_CAPACITY, MetadataCache};
use crate::client::cache::negative::{DEFAULT_CAPACITY, NegativeCache};
use crate::client::cache::prefetch::Prefetcher;
use crate::client::cache::small_file::{SMALL_FILE_CACHE_MAX_BYTES, SmallFileCache};
use crate::client::cache::write_behind::WriteBehind;
use crate::client::exec_epoch::{EXEC_EPOCH_PATH, ExecEpochCursor};
use crate::client::rpc::FsRpcClient;
use crate::lock_table::LockTable;
use crate::sync::lock;
use crate::wire::{ROOT_INO, errno, linux_flags, mode_bits};

/// Result type for internal async filesystem operations (raw Linux errno).
type FsResult<T> = std::result::Result<T, i32>;

/// Maximum write size advertised in `FUSE_INIT` (1 MiB).
const MAX_WRITE_BYTES: u32 = 1024 * 1024;
/// Maximum concurrent background FUSE requests (readahead, async writes).
const MAX_BACKGROUND_REQUESTS: u16 = 64;
/// Congestion threshold (75% of `MAX_BACKGROUND_REQUESTS`).
const CONGESTION_THRESHOLD: u16 = 48;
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

fn to_fuser_errno(code: i32) -> Errno {
  if code > 0 {
    Errno::from_i32(code)
  } else {
    Errno::EIO
  }
}

fn system_time_from_unix(sec: i64, nsec: u32) -> SystemTime {
  if sec >= 0 {
    UNIX_EPOCH.checked_add(Duration::new(sec as u64, nsec)).unwrap_or(UNIX_EPOCH)
  } else {
    UNIX_EPOCH
      .checked_sub(Duration::new(sec.unsigned_abs(), 0))
      .and_then(|t| t.checked_add(Duration::from_nanos(u64::from(nsec))))
      .unwrap_or(UNIX_EPOCH)
  }
}

fn system_time_to_unix(time: SystemTime) -> (i64, u32) {
  match time.duration_since(UNIX_EPOCH) {
    Ok(d) => (d.as_secs().min(i64::MAX as u64) as i64, d.subsec_nanos()),
    Err(e) => {
      let d = e.duration();
      let secs = d.as_secs().min(i64::MAX as u64) as i64;
      let nanos = d.subsec_nanos();
      if nanos == 0 {
        (-secs, 0)
      } else {
        (-secs - 1, 1_000_000_000 - nanos)
      }
    }
  }
}

fn time_or_now_to_unix(t: TimeOrNow) -> (i64, u32) {
  match t {
    TimeOrNow::SpecificTime(st) => system_time_to_unix(st),
    TimeOrNow::Now => system_time_to_unix(SystemTime::now()),
  }
}

/// Spawns a bounded metadata prefetcher right after mount initialization.
#[allow(clippy::too_many_arguments)]
fn spawn_metadata_prefetch(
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
  let cancel = client.cancelled();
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

#[derive(Debug, Clone, Copy)]
struct LockInfo {
  start: u64,
  end: u64,
  typ: i32,
  pid: u32,
}

#[derive(Debug, Clone, Copy)]
struct StatFsInfo {
  blocks: u64,
  bfree: u64,
  bavail: u64,
  files: u64,
  ffree: u64,
  bsize: u32,
  namelen: u32,
  frsize: u32,
}

#[derive(Debug, Clone, Copy)]
struct EntryReply {
  ttl: Duration,
  attr: FileAttr,
  generation: u64,
  session_epoch: u64,
}

#[derive(Debug, Clone, Copy)]
struct OpenReply {
  fh: u64,
  flags: FopenFlags,
}

#[derive(Debug, Clone, Copy)]
struct CreateReply {
  ttl: Duration,
  attr: FileAttr,
  generation: u64,
  fh: u64,
  flags: FopenFlags,
  session_epoch: u64,
}

struct DirItem {
  ino: u64,
  generation: u64,
  offset: u64,
  name: OsString,
  attr: FileAttr,
  session_epoch: u64,
}

/// Maximum cached symlink targets per mount.
const READLINK_CACHE_MAX_ENTRIES: usize = 8192;

/// Async FUSE3 filesystem state backed by an [`FsRpcClient`] session.
pub struct BoxideFs {
  client: Arc<FsRpcClient>,
  config: MountConfig,
  last_epoch: AtomicU64,
  exec_epoch: ExecEpochCursor,
  neg_cache: Arc<NegativeCache>,
  prefetcher: Arc<Prefetcher<FsRpcClient>>,
  write_behind: WriteBehind<FsRpcClient>,
  dir_cache: Arc<DirCache>,
  small_files: Arc<SmallFileCache>,
  meta_cache: Arc<MetadataCache>,
  ledger: Arc<InodeLedger>,
  notifier: std::sync::OnceLock<Arc<Notifier>>,
  readlink_cache: Arc<std::sync::Mutex<HashMap<u64, (Instant, Bytes)>>>,
  statfs_cache: Arc<std::sync::Mutex<Option<(Instant, StatFsInfo)>>>,
  prefetch_gate: Arc<PrefetchGate>,
  local_locks: LockTable,
  local_locks_notify: Notify,
  hybrid_tmp: Option<HybridTmpOverlay>,
  file_root: bool,
}

impl BoxideFs {
  /// Constructs a [`BoxideFs`] instance from an already-mounted [`FsRpcClient`].
  pub fn new(client: Arc<FsRpcClient>, config: MountConfig) -> Self {
    let last_epoch = AtomicU64::new(client.session_epoch());
    let exec_epoch =
      ExecEpochCursor::with_source(EXEC_EPOCH_PATH, &config.executor, &config.target, Some(&config.source), config.case_insensitive);
    let prefetcher = Arc::new(Prefetcher::with_max_request_size(Arc::clone(&client), config.max_io_bytes as usize));
    let write_behind = WriteBehind::new(Arc::clone(&client));
    let neg_cache = Arc::new(NegativeCache::with_case_sensitivity(DEFAULT_CAPACITY, config.entry_ttl, config.case_insensitive));
    let meta_cache = Arc::new(MetadataCache::new(DEFAULT_LOOKUP_CAPACITY, DEFAULT_ATTR_CAPACITY, config.case_insensitive));
    let hybrid_tmp = config.hybrid_tmp.then(|| {
      let backing_dir = config.hybrid_tmp_dir.clone().unwrap_or_else(|| PathBuf::from(DEFAULT_BACKING_DIR));
      HybridTmpOverlay::new(backing_dir, config.uid, config.gid)
    });
    Self {
      client,
      config,
      last_epoch,
      exec_epoch,
      neg_cache,
      prefetcher,
      write_behind,
      dir_cache: Arc::new(DirCache::new()),
      small_files: Arc::new(SmallFileCache::new()),
      meta_cache,
      ledger: Arc::new(InodeLedger::new()),
      notifier: std::sync::OnceLock::new(),
      readlink_cache: Arc::new(std::sync::Mutex::new(HashMap::new())),
      statfs_cache: Arc::new(std::sync::Mutex::new(None)),
      prefetch_gate: Arc::new(PrefetchGate::new()),
      local_locks: LockTable::new(),
      local_locks_notify: Notify::new(),
      hybrid_tmp,
      file_root: false,
    }
  }

  fn unlock_local_owner(&self, inode: u64, owner: u64) {
    self.local_locks.release_owner(inode, owner);
    self.local_locks_notify.notify_waiters();
  }

  /// Records a server-side inode reference in [`InodeLedger`] and sheds any
  /// excess reference immediately so the actor holds at most 1 server ref per
  /// live inode.
  async fn record_server_ref_and_shed(&self, epoch: u64, ino: u64) {
    let excess = self.ledger.record_server_ref(epoch, ino);
    if excess > 0 {
      let _ = self
        .client
        .forget(vec![FsForgetItem {
          ino,
          nlookup: excess,
        }])
        .await;
    }
  }

  /// Collects all currently known remote inode numbers from both the ledger and
  /// metadata cache so `OVERFLOW` / reconnect can explicitly invalidate their
  /// kernel attributes and `FOPEN_KEEP_CACHE` pages on every Linux kernel.
  fn snapshot_known_inodes(ledger: &InodeLedger, meta_cache: &MetadataCache) -> Vec<u64> {
    let mut set: HashSet<u64> = ledger.snapshot_inodes().into_iter().collect();
    set.extend(meta_cache.snapshot_inodes());
    set.insert(ROOT_INO);
    set.into_iter().collect()
  }

  /// Spawns the host-event consumer task that applies live [`FsEventBatch`]
  /// invalidations to both user-space caches and the Linux kernel FUSE cache
  /// via [`Notifier`].
  fn spawn_event_consumer(&self, runtime: &tokio::runtime::Handle, notifier: Notifier) {
    let notifier = Arc::new(notifier);
    let _ = self.notifier.set(Arc::clone(&notifier));
    if !self.config.watch_supported {
      return;
    }
    let Some(mut events_rx) = self.client.take_events_rx() else {
      return;
    };
    let cancel = self.client.cancelled();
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
      loop {
        let batch = tokio::select! {
          b = events_rx.recv() => match b {
            Some(batch) => batch,
            None => break,
          },
          () = cancel.cancelled() => break,
        };
        let has_overflow = batch.events.iter().any(|ev| ev.kind == FsEventKind::Overflow as i32);
        let known_inodes = if has_overflow {
          Self::snapshot_known_inodes(&ledger, &meta_cache)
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

  async fn sync_epoch(&self) {
    let epoch = self.client.session_epoch();
    let prev = self.last_epoch.load(Ordering::Acquire);
    if epoch != prev && self.last_epoch.compare_exchange(prev, epoch, Ordering::AcqRel, Ordering::Acquire).is_ok() {
      let known_inodes = Self::snapshot_known_inodes(&self.ledger, &self.meta_cache);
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

  fn to_file_attr(&self, attr: &FsAttr) -> FileAttr {
    let kind = match FsFileType::try_from(attr.kind).unwrap_or(FsFileType::Regular) {
      FsFileType::Directory => FileType::Directory,
      FsFileType::Symlink => FileType::Symlink,
      FsFileType::Regular | FsFileType::Unspecified => FileType::RegularFile,
    };
    let atime = system_time_from_unix(attr.atime_sec, attr.atime_nsec);
    let mtime = system_time_from_unix(attr.mtime_sec, attr.mtime_nsec);
    let ctime = system_time_from_unix(attr.ctime_sec, attr.ctime_nsec);
    FileAttr {
      ino: INodeNo(attr.ino),
      size: attr.size,
      blocks: attr.blocks,
      atime,
      mtime,
      ctime,
      crtime: ctime,
      kind,
      perm: (attr.perm & 0o7777) as u16,
      nlink: attr.nlink,
      uid: self.config.uid,
      gid: self.config.gid,
      rdev: 0,
      blksize: if attr.blksize != 0 {
        attr.blksize
      } else {
        4096
      },
      flags: 0,
    }
  }

  fn local_to_file_attr(&self, attr: &LocalAttr) -> FileAttr {
    let kind = match attr.kind {
      LocalKind::Regular => FileType::RegularFile,
      LocalKind::Directory => FileType::Directory,
      LocalKind::Symlink => FileType::Symlink,
      LocalKind::Socket => FileType::Socket,
      LocalKind::NamedPipe => FileType::NamedPipe,
    };
    let atime = system_time_from_unix(attr.atime_sec, attr.atime_nsec);
    let mtime = system_time_from_unix(attr.mtime_sec, attr.mtime_nsec);
    let ctime = system_time_from_unix(attr.ctime_sec, attr.ctime_nsec);
    FileAttr {
      ino: INodeNo(attr.ino),
      size: attr.size,
      blocks: attr.blocks,
      atime,
      mtime,
      ctime,
      crtime: ctime,
      kind,
      perm: attr.perm,
      nlink: attr.nlink,
      uid: attr.uid,
      gid: attr.gid,
      rdev: 0,
      blksize: attr.blksize,
      flags: 0,
    }
  }

  async fn invalidate_dir(&self, parent: u64) {
    self.dir_cache.invalidate_dir(parent).await;
    self.meta_cache.invalidate_parent(parent);
  }

  async fn load_dir_items(&self, parent: u64, offset: u64) -> FsResult<Vec<DirItem>> {
    if HybridTmpOverlay::is_local_ino(parent)
      && let Some(hybrid) = &self.hybrid_tmp
    {
      let items = hybrid
        .local_children(parent)
        .into_iter()
        .enumerate()
        .filter_map(|(idx, child)| {
          let entry_offset = (idx + 1) as u64;
          if entry_offset <= offset {
            return None;
          }
          let attr = self.local_to_file_attr(&child.attr);
          Some(DirItem {
            ino: child.ino,
            generation: 0,
            offset: entry_offset,
            name: OsString::from(child.name),
            attr,
            session_epoch: 0,
          })
        })
        .collect();
      return Ok(items);
    }

    self.prefetch_gate.wait_briefly().await;
    self.sync_epoch().await;
    let session_epoch = self.client.session_epoch();
    let entries =
      self.dir_cache.load_entries(&self.client, &self.ledger, parent, self.config.case_insensitive, self.config.entry_ttl).await?;
    let local_children = self.hybrid_tmp.as_ref().map(|h| h.local_children(parent)).unwrap_or_default();
    let local_names: HashSet<&str> = local_children.iter().map(|c| c.name.as_str()).collect();
    let max_remote_offset = entries.iter().map(|e| e.offset).max().unwrap_or(0);

    use std::os::unix::ffi::OsStringExt as _;
    let mut items: Vec<DirItem> = entries
      .into_iter()
      .filter(|e| e.offset > offset && !local_names.contains(String::from_utf8_lossy(&e.name).as_ref()))
      .filter_map(|e| {
        let raw_attr = e.attr?;
        let attr = self.to_file_attr(&raw_attr);
        Some(DirItem {
          ino: e.ino,
          generation: e.generation,
          offset: e.offset,
          name: OsString::from_vec(e.name),
          attr,
          session_epoch,
        })
      })
      .collect();

    for (idx, child) in local_children.into_iter().enumerate() {
      let entry_offset = max_remote_offset.saturating_add((idx + 1) as u64);
      if entry_offset <= offset {
        continue;
      }
      let attr = self.local_to_file_attr(&child.attr);
      items.push(DirItem {
        ino: child.ino,
        generation: 0,
        offset: entry_offset,
        name: OsString::from(child.name),
        attr,
        session_epoch: 0,
      });
    }

    Ok(items)
  }

  async fn migrate_rename_remote_to_local(
    &self,
    hybrid: &HybridTmpOverlay,
    parent: u64,
    name: &str,
    new_parent: u64,
    new_name: &str,
    noreplace: bool,
  ) -> FsResult<()> {
    let entry = self.client.lookup(parent, name.to_string()).await?;
    let attr = entry.attr.ok_or(errno::EIO)?;
    let res: FsResult<()> = async {
      if FsFileType::try_from(attr.kind) != Ok(FsFileType::Regular) {
        return Err(errno::EXDEV);
      }
      let opened = self.client.open(attr.ino, linux_flags::O_RDONLY, false).await?;
      let mut data = Vec::with_capacity(usize::try_from(attr.size).unwrap_or(0).min(4 * 1024 * 1024));
      let mut offset = 0u64;
      let read_res: FsResult<()> = loop {
        match self.client.read(attr.ino, opened.fh, offset, 256 * 1024).await {
          Ok(chunk) if chunk.data.is_empty() => break Ok(()),
          Ok(chunk) => {
            offset = offset.saturating_add(chunk.data.len() as u64);
            data.extend_from_slice(&chunk.data);
            if chunk.eof {
              break Ok(());
            }
          }
          Err(e) => break Err(e),
        }
      };
      let _ = self.client.release(attr.ino, opened.fh, 0).await;
      read_res?;
      let perm = (attr.perm & 0o7777) as u16;
      hybrid.import_regular(new_parent, new_name, perm, &data, noreplace)?;
      self.client.unlink(parent, name.to_string()).await?;
      Ok(())
    }
    .await;
    // Release the server ref acquired by the internal `client.lookup` above.
    let _ = self
      .client
      .forget(vec![FsForgetItem {
        ino: attr.ino,
        nlookup: 1,
      }])
      .await;
    res
  }

  #[allow(clippy::too_many_arguments)]
  async fn migrate_rename_local_to_remote(
    &self,
    hybrid: &HybridTmpOverlay,
    parent: u64,
    name: &str,
    src_path: &Path,
    perm: u16,
    new_parent: u64,
    new_name: &str,
    noreplace: bool,
  ) -> FsResult<()> {
    let data = tokio::fs::read(src_path).await.map_err(|e| e.raw_os_error().unwrap_or(errno::EIO))?;
    let mut create_flags = linux_flags::O_WRONLY | linux_flags::O_CREAT | linux_flags::O_TRUNC;
    if noreplace {
      create_flags |= linux_flags::O_EXCL;
    }
    let created = self
      .client
      .create(FsCreate {
        parent: new_parent,
        name: new_name.as_bytes().to_vec(),
        mode: u32::from(perm & 0o7777),
        flags: create_flags,
        writeback: self.config.writable,
      })
      .await?;
    let dst_ino = created.attr.as_ref().map(|a| a.ino).ok_or(errno::EIO)?;
    let mut offset = 0u64;
    let mut write_err = None;
    for chunk in data.chunks(256 * 1024) {
      if let Err(e) = self.client.write(dst_ino, created.fh, offset, chunk.to_vec()).await {
        write_err = Some(e);
        break;
      }
      offset = offset.saturating_add(chunk.len() as u64);
    }
    let _ = self.client.release(dst_ino, created.fh, 0).await;
    // Release the server ref acquired by the internal `client.create` above;
    // the kernel never received an `EntryReply` for `dst_ino` from `rename`.
    let _ = self
      .client
      .forget(vec![FsForgetItem {
        ino: dst_ino,
        nlookup: 1,
      }])
      .await;
    if let Some(e) = write_err {
      let _ = self.client.unlink(new_parent, new_name.to_string()).await;
      return Err(e);
    }
    hybrid.unlink(parent, name)?;
    Ok(())
  }

  async fn do_lookup(&self, parent: u64, name: &OsStr) -> FsResult<EntryReply> {
    self.sync_epoch().await;
    self.prefetch_gate.wait_briefly().await;
    let name = os_str_to_string(name)?;
    if let Some(hybrid) = &self.hybrid_tmp {
      match hybrid.lookup(parent, &name) {
        Ok(Some(attr)) => {
          return Ok(EntryReply {
            ttl: self.config.entry_ttl,
            attr: self.local_to_file_attr(&attr),
            generation: 0,
            session_epoch: 0,
          });
        }
        Err(code) => return Err(code),
        Ok(None) => {}
      }
    }
    if self.neg_cache.contains(parent, &name)
      || self.dir_cache.definitely_missing(parent, &name, self.config.case_insensitive, self.config.entry_ttl).await
    {
      return Err(errno::ENOENT);
    }

    let lookup_name = name.clone();
    let fetch_epoch = self.client.session_epoch();
    let res = self
      .meta_cache
      .lookup_or_fetch(parent, &name, self.config.entry_ttl, || async move {
        let entry = self.client.lookup(parent, lookup_name).await?;
        if let Some(attr) = entry.attr.as_ref() {
          self.record_server_ref_and_shed(fetch_epoch, attr.ino).await;
        }
        Ok(entry)
      })
      .await;
    match res {
      Ok(entry) => {
        let attr = entry.attr.ok_or(errno::EIO)?;
        let current_epoch = self.client.session_epoch();
        // Guard against resurrecting an inode that was already forgotten on the
        // server (e.g. kernel evicted it while `meta_cache` still had an entry).
        if !self.ledger.is_live(current_epoch, attr.ino) {
          self.meta_cache.evict_inode_everywhere(attr.ino);
          let fresh = self.client.lookup(parent, name).await?;
          let fresh_attr = fresh.attr.ok_or(errno::EIO)?;
          let fresh_epoch = self.client.session_epoch();
          self.record_server_ref_and_shed(fresh_epoch, fresh_attr.ino).await;
          return Ok(EntryReply {
            ttl: self.config.entry_ttl,
            attr: self.to_file_attr(&fresh_attr),
            generation: fresh.generation,
            session_epoch: fresh_epoch,
          });
        }
        Ok(EntryReply {
          ttl: self.config.entry_ttl,
          attr: self.to_file_attr(&attr),
          generation: entry.generation,
          session_epoch: current_epoch,
        })
      }
      Err(code) => {
        if code == errno::ENOENT {
          self.neg_cache.insert(parent, name);
        }
        Err(code)
      }
    }
  }

  async fn do_getattr(&self, inode: u64, fh: Option<u64>) -> FsResult<(Duration, FileAttr)> {
    if HybridTmpOverlay::is_local_ino(inode)
      && let Some(hybrid) = &self.hybrid_tmp
    {
      let attr = hybrid.getattr(inode)?;
      return Ok((self.config.attr_ttl, self.local_to_file_attr(&attr)));
    }
    self.sync_epoch().await;
    let remote_fh = fh.filter(|&h| !SmallFileCache::is_local_fh(h) && !HybridTmpOverlay::is_local_fh(h));
    let flushed = if let Some(fh) = remote_fh {
      if self.write_behind.has_written(fh).await {
        self.write_behind.flush(fh).await?;
        true
      } else {
        false
      }
    } else {
      self.write_behind.flush_inode(inode).await
    };
    let attr = if flushed {
      let attr = self.client.getattr(inode, remote_fh).await?;
      self.meta_cache.insert_attr(attr);
      attr
    } else {
      self.meta_cache.getattr_or_fetch(inode, self.config.attr_ttl, || async move { self.client.getattr(inode, remote_fh).await }).await?
    };
    Ok((self.config.attr_ttl, self.to_file_attr(&attr)))
  }

  async fn do_setattr(
    &self,
    inode: u64,
    fh: Option<u64>,
    mode: Option<u32>,
    size: Option<u64>,
    atime: Option<TimeOrNow>,
    mtime: Option<TimeOrNow>,
  ) -> FsResult<(Duration, FileAttr)> {
    let atime = atime.map(time_or_now_to_unix);
    let mtime = mtime.map(time_or_now_to_unix);
    if HybridTmpOverlay::is_local_ino(inode)
      && let Some(hybrid) = &self.hybrid_tmp
    {
      let attr = hybrid.setattr(inode, mode, size, atime, mtime)?;
      return Ok((self.config.attr_ttl, self.local_to_file_attr(&attr)));
    }
    let remote_fh = fh.filter(|&h| !SmallFileCache::is_local_fh(h) && !HybridTmpOverlay::is_local_fh(h));
    self.meta_cache.invalidate_inode(inode);
    if size.is_some() {
      if let Some(fh) = remote_fh {
        self.write_behind.flush(fh).await?;
      } else {
        self.write_behind.flush_inode(inode).await;
      }
      self.prefetcher.invalidate_inode(inode).await;
      self.small_files.invalidate(inode).await;
    }

    let req = FsSetAttr {
      ino: inode,
      fh: remote_fh,
      mode,
      size,
      atime_sec: atime.map(|(s, _)| s),
      atime_nsec: atime.map(|(_, ns)| ns),
      mtime_sec: mtime.map(|(s, _)| s),
      mtime_nsec: mtime.map(|(_, ns)| ns),
      uid: None,
      gid: None,
    };
    let attr = self.client.setattr(req).await?;
    self.meta_cache.insert_attr(attr);
    Ok((self.config.attr_ttl, self.to_file_attr(&attr)))
  }

  async fn do_open(&self, inode: u64, flags: OpenFlags) -> FsResult<OpenReply> {
    if HybridTmpOverlay::is_local_ino(inode)
      && let Some(hybrid) = &self.hybrid_tmp
    {
      let fh = hybrid.open(inode, flags.0 as u32)?;
      return Ok(OpenReply {
        fh,
        flags: FopenFlags::empty(),
      });
    }
    self.sync_epoch().await;
    let is_readonly = flags.acc_mode() == OpenAccMode::O_RDONLY && (flags.0 & libc::O_TRUNC) == 0;
    let noflush = if is_readonly && self.config.lock_mode != FsLockMode::Remote {
      FopenFlags::FOPEN_NOFLUSH
    } else {
      FopenFlags::empty()
    };
    // In `FsLockMode::Remote`, every open must allocate a real server `fh` so
    // POSIX `fcntl` locks on read-only handles can be forwarded to the host.
    if is_readonly && self.config.lock_mode != FsLockMode::Remote {
      let small_file_ttl = if self.config.writable && !self.config.watch_supported {
        Duration::from_secs(5).min(self.config.attr_ttl)
      } else {
        self.config.attr_ttl
      };
      if let Some(local_fh) = self.small_files.try_open_readonly(inode, small_file_ttl).await {
        let keep = if !self.file_root && (!self.config.writable || self.config.watch_supported) {
          FopenFlags::FOPEN_KEEP_CACHE
        } else {
          FopenFlags::empty()
        };
        return Ok(OpenReply {
          fh: local_fh,
          flags: keep | noflush,
        });
      }
    } else {
      self.small_files.invalidate(inode).await;
      self.meta_cache.invalidate_inode(inode);
      if (flags.0 & libc::O_TRUNC) != 0 {
        self.prefetcher.invalidate_inode(inode).await;
      }
    }

    let opened = self.client.open(inode, flags.0 as u32, self.config.writable && !self.file_root).await?;
    // NOTICE: `ReplyOpen` carries FUSE kernel `FOPEN_*` flags, NOT POSIX `O_*`
    // open(2) flags. Never forward `opened.open_flags` verbatim.
    let open_flags = if self.file_root {
      FopenFlags::FOPEN_DIRECT_IO
    } else if !self.config.writable || self.config.watch_supported {
      FopenFlags::FOPEN_KEEP_CACHE | noflush
    } else {
      noflush
    };
    Ok(OpenReply {
      fh: opened.fh,
      flags: open_flags,
    })
  }

  async fn do_read(&self, inode: u64, fh: u64, offset: u64, size: u32) -> FsResult<Bytes> {
    if HybridTmpOverlay::is_local_fh(fh)
      && let Some(hybrid) = &self.hybrid_tmp
    {
      let data = hybrid.read(fh, offset, size)?;
      return Ok(Bytes::from(data));
    }
    if SmallFileCache::is_local_fh(fh) {
      let data = self.small_files.read(fh, offset, size).await.ok_or(errno::EBADF)?;
      return Ok(data);
    }
    self.sync_epoch().await;
    let flushed = self.write_behind.flush_inode(inode).await;
    let file_seq = self.small_files.current_seq();
    let data = self.prefetcher.read(inode, fh, offset, size).await?;
    if !self.file_root
      && offset == 0
      && data.len() <= SMALL_FILE_CACHE_MAX_BYTES
      && (data.len() < size as usize || self.meta_cache.attr(inode, self.config.attr_ttl).is_some_and(|a| a.size as usize == data.len()))
      && !flushed
      && !self.write_behind.has_written(fh).await
    {
      self.small_files.insert_read_through_fenced(inode, data.clone(), file_seq).await;
    }
    Ok(data)
  }

  async fn do_write(&self, inode: u64, fh: u64, offset: u64, data: Vec<u8>) -> FsResult<u32> {
    if HybridTmpOverlay::is_local_fh(fh)
      && let Some(hybrid) = &self.hybrid_tmp
    {
      return hybrid.write(fh, offset, &data);
    }
    self.prefetcher.invalidate_inode(inode).await;
    self.small_files.invalidate(inode).await;
    self.meta_cache.invalidate_inode(inode);
    self.write_behind.write(inode, fh, offset, data).await
  }

  async fn do_flush(&self, inode: u64, fh: u64, lock_owner: u64) -> FsResult<()> {
    if HybridTmpOverlay::is_local_fh(fh) || SmallFileCache::is_local_fh(fh) {
      if self.config.lock_mode != FsLockMode::Remote {
        self.unlock_local_owner(inode, lock_owner);
      }
      return Ok(());
    }
    let had_writes = self.write_behind.has_written(fh).await;
    self.write_behind.flush(fh).await?;
    if had_writes {
      self.meta_cache.invalidate_inode(inode);
    }
    if self.config.lock_mode != FsLockMode::Remote {
      self.unlock_local_owner(inode, lock_owner);
    }
    if self.config.lock_mode == FsLockMode::Remote {
      self.client.flush(inode, fh, lock_owner).await?;
    }
    Ok(())
  }

  async fn do_fsync(&self, inode: u64, fh: u64, datasync: bool) -> FsResult<()> {
    if HybridTmpOverlay::is_local_fh(fh) || SmallFileCache::is_local_fh(fh) {
      return Ok(());
    }
    let had_writes = self.write_behind.has_written(fh).await;
    self.write_behind.flush(fh).await?;
    if had_writes {
      self.meta_cache.invalidate_inode(inode);
    }
    self.client.fsync(inode, fh, datasync).await
  }

  async fn do_release(&self, inode: u64, fh: u64, lock_owner: u64) -> FsResult<()> {
    if HybridTmpOverlay::is_local_fh(fh)
      && let Some(hybrid) = &self.hybrid_tmp
    {
      hybrid.release(fh);
      if self.config.lock_mode != FsLockMode::Remote {
        self.unlock_local_owner(inode, lock_owner);
      }
      return Ok(());
    }
    if SmallFileCache::is_local_fh(fh) {
      self.small_files.release(fh).await;
      if self.config.lock_mode != FsLockMode::Remote {
        self.unlock_local_owner(inode, lock_owner);
      }
      return Ok(());
    }
    let had_writes = self.write_behind.has_written(fh).await;
    let wb_res = self.write_behind.release(fh).await;
    if had_writes {
      self.meta_cache.invalidate_inode(inode);
    }
    self.prefetcher.release_handle(fh).await;
    if self.config.lock_mode != FsLockMode::Remote {
      self.unlock_local_owner(inode, lock_owner);
      let client = Arc::clone(&self.client);
      tokio::spawn(async move {
        let _ = client.release(inode, fh, lock_owner).await;
      });
      return wb_res;
    }
    let rel_res = self.client.release(inode, fh, lock_owner).await;
    wb_res?;
    rel_res
  }

  async fn do_mknod(&self, parent: u64, name: &OsStr, mode: u32) -> FsResult<EntryReply> {
    let Some(hybrid) = &self.hybrid_tmp else {
      return Err(errno::ENOSYS);
    };
    let name = os_str_to_string(name)?;
    let ftype = mode & mode_bits::S_IFMT;
    if ftype != mode_bits::S_IFSOCK && ftype != mode_bits::S_IFIFO && !hybrid.should_route_local(parent, &name) {
      return Err(errno::ENOSYS);
    }
    self.neg_cache.invalidate(parent, &name);
    let attr = hybrid.mknod(parent, &name, mode)?;
    Ok(EntryReply {
      ttl: self.config.entry_ttl,
      attr: self.local_to_file_attr(&attr),
      generation: 0,
      session_epoch: 0,
    })
  }

  async fn do_create(&self, parent: u64, name: &OsStr, mode: u32, flags: i32) -> FsResult<CreateReply> {
    let name = os_str_to_string(name)?;
    if let Some(hybrid) = &self.hybrid_tmp
      && hybrid.should_route_local(parent, &name)
    {
      self.neg_cache.invalidate(parent, &name);
      let (attr, fh) = hybrid.create(parent, &name, mode, flags as u32)?;
      return Ok(CreateReply {
        ttl: self.config.entry_ttl,
        attr: self.local_to_file_attr(&attr),
        generation: 0,
        fh,
        flags: FopenFlags::empty(),
        session_epoch: 0,
      });
    }
    self.neg_cache.invalidate(parent, &name);
    self.invalidate_dir(parent).await;
    let epoch = self.client.session_epoch();
    let created = self
      .client
      .create(FsCreate {
        parent,
        name: name.into_bytes(),
        mode,
        flags: flags as u32,
        writeback: self.config.writable,
      })
      .await?;
    let attr = created.attr.ok_or(errno::EIO)?;
    self.record_server_ref_and_shed(epoch, attr.ino).await;
    // NOTICE: `ReplyCreate` expects FUSE `FOPEN_*` flags, not POSIX `O_*` flags.
    Ok(CreateReply {
      ttl: self.config.entry_ttl,
      attr: self.to_file_attr(&attr),
      generation: created.generation,
      fh: created.fh,
      flags: FopenFlags::empty(),
      session_epoch: epoch,
    })
  }

  async fn do_mkdir(&self, parent: u64, name: &OsStr, mode: u32) -> FsResult<EntryReply> {
    let name = os_str_to_string(name)?;
    if let Some(hybrid) = &self.hybrid_tmp
      && hybrid.should_route_local(parent, &name)
    {
      self.neg_cache.invalidate(parent, &name);
      let attr = hybrid.mkdir(parent, &name, mode)?;
      return Ok(EntryReply {
        ttl: self.config.entry_ttl,
        attr: self.local_to_file_attr(&attr),
        generation: 0,
        session_epoch: 0,
      });
    }
    self.neg_cache.invalidate(parent, &name);
    self.invalidate_dir(parent).await;
    let epoch = self.client.session_epoch();
    let entry = self.client.mkdir(parent, name, mode).await?;
    let attr = entry.attr.ok_or(errno::EIO)?;
    self.record_server_ref_and_shed(epoch, attr.ino).await;
    Ok(EntryReply {
      ttl: self.config.entry_ttl,
      attr: self.to_file_attr(&attr),
      generation: entry.generation,
      session_epoch: epoch,
    })
  }

  async fn do_unlink(&self, parent: u64, name: &OsStr) -> FsResult<()> {
    let name = os_str_to_string(name)?;
    self.neg_cache.invalidate(parent, &name);
    if let Some(hybrid) = &self.hybrid_tmp
      && hybrid.unlink(parent, &name)?
    {
      return Ok(());
    }
    self.invalidate_dir(parent).await;
    self.client.unlink(parent, name).await
  }

  async fn do_rmdir(&self, parent: u64, name: &OsStr) -> FsResult<()> {
    let name = os_str_to_string(name)?;
    self.neg_cache.invalidate(parent, &name);
    if let Some(hybrid) = &self.hybrid_tmp
      && hybrid.rmdir(parent, &name)?
    {
      return Ok(());
    }
    self.invalidate_dir(parent).await;
    self.client.rmdir(parent, name).await
  }

  async fn do_rename(&self, parent: u64, name: &OsStr, new_parent: u64, new_name: &OsStr, flags: RenameFlags) -> FsResult<()> {
    let name = os_str_to_string(name)?;
    let new_name = os_str_to_string(new_name)?;
    self.neg_cache.invalidate(parent, &name);
    self.neg_cache.invalidate(new_parent, &new_name);
    let noreplace = flags.contains(RenameFlags::RENAME_NOREPLACE);
    let exchange = flags.contains(RenameFlags::RENAME_EXCHANGE);
    if let Some(hybrid) = &self.hybrid_tmp {
      match hybrid.rename(parent, &name, new_parent, &new_name)? {
        RenameOutcome::Local => return Ok(()),
        RenameOutcome::Remote => {}
        RenameOutcome::RemoteToLocal => {
          if exchange {
            return Err(errno::EXDEV);
          }
          self.invalidate_dir(parent).await;
          if new_parent != parent {
            self.invalidate_dir(new_parent).await;
          }
          return self.migrate_rename_remote_to_local(hybrid, parent, &name, new_parent, &new_name, noreplace).await;
        }
        RenameOutcome::LocalToRemote { src_path, perm } => {
          if exchange {
            return Err(errno::EXDEV);
          }
          self.invalidate_dir(parent).await;
          if new_parent != parent {
            self.invalidate_dir(new_parent).await;
          }
          return self.migrate_rename_local_to_remote(hybrid, parent, &name, &src_path, perm, new_parent, &new_name, noreplace).await;
        }
      }
    }
    self.invalidate_dir(parent).await;
    if new_parent != parent {
      self.invalidate_dir(new_parent).await;
    }
    self
      .client
      .rename(FsRename {
        parent,
        name: name.into_bytes(),
        new_parent,
        new_name: new_name.into_bytes(),
        flags: flags.bits(),
      })
      .await
  }

  async fn do_symlink(&self, parent: u64, name: &OsStr, link: &OsStr) -> FsResult<EntryReply> {
    let name = os_str_to_string(name)?;
    let link_target = os_str_to_string(link)?;
    if let Some(hybrid) = &self.hybrid_tmp
      && hybrid.should_route_local(parent, &name)
    {
      self.neg_cache.invalidate(parent, &name);
      let attr = hybrid.symlink(parent, &name, &link_target)?;
      return Ok(EntryReply {
        ttl: self.config.entry_ttl,
        attr: self.local_to_file_attr(&attr),
        generation: 0,
        session_epoch: 0,
      });
    }
    self.neg_cache.invalidate(parent, &name);
    self.invalidate_dir(parent).await;
    let epoch = self.client.session_epoch();
    let entry = self.client.symlink(parent, name, link_target).await?;
    let attr = entry.attr.ok_or(errno::EIO)?;
    self.record_server_ref_and_shed(epoch, attr.ino).await;
    Ok(EntryReply {
      ttl: self.config.entry_ttl,
      attr: self.to_file_attr(&attr),
      generation: entry.generation,
      session_epoch: epoch,
    })
  }

  async fn do_readlink(&self, inode: u64) -> FsResult<Bytes> {
    if HybridTmpOverlay::is_local_ino(inode)
      && let Some(hybrid) = &self.hybrid_tmp
    {
      let data = hybrid.readlink(inode)?;
      return Ok(Bytes::from(data));
    }
    self.sync_epoch().await;
    let now = Instant::now();
    if let Some((expires, data)) = lock(&self.readlink_cache).get(&inode).cloned()
      && now < expires
    {
      return Ok(data);
    }
    let target = self.client.readlink(inode).await?;
    let data = Bytes::from(target);
    {
      let mut cache = lock(&self.readlink_cache);
      if cache.len() >= READLINK_CACHE_MAX_ENTRIES && !cache.contains_key(&inode) {
        cache.clear();
      }
      cache.insert(inode, (now + self.config.entry_ttl, data.clone()));
    }
    Ok(data)
  }

  async fn do_link(&self, inode: u64, new_parent: u64, new_name: &OsStr) -> FsResult<EntryReply> {
    let new_name = os_str_to_string(new_name)?;
    self.neg_cache.invalidate(new_parent, &new_name);
    self.invalidate_dir(new_parent).await;
    let epoch = self.client.session_epoch();
    let entry = self.client.link(inode, new_parent, new_name).await?;
    let attr = entry.attr.ok_or(errno::EIO)?;
    self.record_server_ref_and_shed(epoch, attr.ino).await;
    Ok(EntryReply {
      ttl: self.config.entry_ttl,
      attr: self.to_file_attr(&attr),
      generation: entry.generation,
      session_epoch: epoch,
    })
  }

  async fn do_statfs(&self, inode: u64) -> FsResult<StatFsInfo> {
    self.sync_epoch().await;
    let now = Instant::now();
    if let Some((expires, cached)) = *lock(&self.statfs_cache)
      && now < expires
    {
      return Ok(cached);
    }
    let st = self.client.statfs(inode).await?;
    let info = StatFsInfo {
      blocks: st.blocks,
      bfree: st.bfree,
      bavail: st.bavail,
      files: st.files,
      ffree: st.ffree,
      bsize: st.bsize,
      namelen: st.namelen,
      frsize: st.frsize,
    };
    *lock(&self.statfs_cache) = Some((now + self.config.attr_ttl, info));
    Ok(info)
  }

  #[allow(clippy::too_many_arguments)]
  async fn do_getlk(&self, inode: u64, fh: u64, lock_owner: u64, start: u64, end: u64, typ: i32, pid: u32) -> FsResult<LockInfo> {
    let req_range = FsLockRange {
      start,
      end,
      kind: posix_lock_type_to_proto(typ).into(),
      pid,
    };
    if self.config.lock_mode != FsLockMode::Remote || HybridTmpOverlay::is_local_fh(fh) || SmallFileCache::is_local_fh(fh) {
      let range = self.local_locks.get_lock(inode, lock_owner, req_range).map_err(|e| e.errno)?;
      return Ok(LockInfo {
        start: range.start,
        end: range.end,
        typ: proto_lock_type_to_posix(range.kind),
        pid: range.pid,
      });
    }
    let range = self
      .client
      .getlock(FsGetLock {
        ino: inode,
        fh,
        lock_owner,
        range: Some(req_range),
      })
      .await?;
    Ok(LockInfo {
      start: range.start,
      end: range.end,
      typ: proto_lock_type_to_posix(range.kind),
      pid: range.pid,
    })
  }

  #[allow(clippy::too_many_arguments)]
  async fn do_setlk(&self, inode: u64, fh: u64, lock_owner: u64, start: u64, end: u64, typ: i32, pid: u32, block: bool) -> FsResult<()> {
    let req_range = FsLockRange {
      start,
      end,
      kind: posix_lock_type_to_proto(typ).into(),
      pid,
    };
    if self.config.lock_mode != FsLockMode::Remote || HybridTmpOverlay::is_local_fh(fh) || SmallFileCache::is_local_fh(fh) {
      loop {
        let notified = self.local_locks_notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        match self.local_locks.set_lock(inode, lock_owner, req_range) {
          Ok(()) => {
            if typ != libc::F_WRLCK {
              self.local_locks_notify.notify_waiters();
            }
            return Ok(());
          }
          Err(err) if err.errno == errno::EAGAIN && block => {
            notified.await;
          }
          Err(err) => return Err(err.errno),
        }
      }
    }
    self
      .client
      .setlock(FsSetLock {
        ino: inode,
        fh,
        lock_owner,
        range: Some(req_range),
        sleep: block,
      })
      .await
  }
}

fn os_str_to_string(s: &OsStr) -> FsResult<String> {
  s.to_str().map(ToOwned::to_owned).ok_or(errno::EINVAL)
}
