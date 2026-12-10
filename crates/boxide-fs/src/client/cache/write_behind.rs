//! Per-handle async write-behind pipeline.
//!
//! Pipelines FUSE `write` chunks onto concurrent in-flight `FsWrite` RPCs with
//! bounded dirty bytes and concurrency per handle, so WAN writes do not stall
//! per 128 KiB FUSE chunk. `flush` / `fsync` / `release` act as barriers that
//! await all in-flight writes and surface the first write error cleanly.

use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex as StdMutex};

use tokio::sync::{Mutex, Semaphore};
use tokio::task::JoinHandle;

use crate::client::rpc::FsRpcClient;
use crate::sync::lock;
use crate::wire::errno::EIO;

/// Default maximum in-flight dirty bytes per open file handle: 4 MiB.
pub(crate) const DEFAULT_MAX_DIRTY_BYTES: usize = 4 * 1024 * 1024;
/// Default maximum concurrent write RPCs per open file handle.
pub(crate) const DEFAULT_MAX_INFLIGHT: usize = 16;

/// Backing write sink used by [`WriteBehind`].
#[async_trait::async_trait]
pub(crate) trait WriteSink: Send + Sync + 'static {
  /// Sends a single write chunk to the remote filesystem.
  async fn write_chunk(&self, ino: u64, fh: u64, offset: u64, data: Vec<u8>) -> Result<u32, i32>;
}

#[async_trait::async_trait]
impl WriteSink for FsRpcClient {
  async fn write_chunk(&self, ino: u64, fh: u64, offset: u64, data: Vec<u8>) -> Result<u32, i32> {
    self.write(ino, fh, offset, data).await.map(|w| w.written)
  }
}

/// Per-handle async write-behind pipeline.
pub(crate) struct WriteBehind<S: WriteSink = FsRpcClient> {
  sink: Arc<S>,
  max_dirty_bytes: usize,
  max_inflight: usize,
  handles: Mutex<HashMap<u64, Arc<HandleWriteState>>>,
}

struct HandleWriteState {
  ino: u64,
  dirty_bytes_sem: Arc<Semaphore>,
  inflight_sem: Arc<Semaphore>,
  written_any: AtomicBool,
  first_error: Arc<StdMutex<Option<i32>>>,
  tasks: Mutex<VecDeque<JoinHandle<()>>>,
}

impl HandleWriteState {
  fn new(ino: u64, max_dirty_bytes: usize, max_inflight: usize) -> Self {
    Self {
      ino,
      dirty_bytes_sem: Arc::new(Semaphore::new(max_dirty_bytes.max(1))),
      inflight_sem: Arc::new(Semaphore::new(max_inflight.max(1))),
      written_any: AtomicBool::new(false),
      first_error: Arc::new(StdMutex::new(None)),
      tasks: Mutex::new(VecDeque::new()),
    }
  }

  fn record_error(&self, errno: i32) {
    let mut guard = lock(&self.first_error);
    if guard.is_none() {
      *guard = Some(errno);
    }
  }

  fn peek_error(&self) -> Option<i32> {
    *lock(&self.first_error)
  }

  fn take_error(&self) -> Option<i32> {
    lock(&self.first_error).take()
  }

  async fn drain_tasks_only(&self) {
    let pending: Vec<JoinHandle<()>> = {
      let mut tasks = self.tasks.lock().await;
      tasks.drain(..).collect()
    };
    for handle in pending {
      if handle.await.is_err() {
        self.record_error(EIO);
      }
    }
  }

  async fn drain_tasks(&self) -> Result<(), i32> {
    self.drain_tasks_only().await;
    if let Some(errno) = self.take_error() {
      Err(errno)
    } else {
      Ok(())
    }
  }
}

impl<S: WriteSink> WriteBehind<S> {
  /// Creates a write-behind pipeline with default limits (4 MiB dirty bytes,
  /// 16 concurrent RPCs per handle).
  pub(crate) fn new(sink: Arc<S>) -> Self {
    Self::with_limits(sink, DEFAULT_MAX_DIRTY_BYTES, DEFAULT_MAX_INFLIGHT)
  }

  /// Creates a write-behind pipeline with custom per-handle limits.
  pub(crate) fn with_limits(sink: Arc<S>, max_dirty_bytes: usize, max_inflight: usize) -> Self {
    Self {
      sink,
      max_dirty_bytes: max_dirty_bytes.max(1),
      max_inflight: max_inflight.max(1),
      handles: Mutex::new(HashMap::new()),
    }
  }

  async fn get_or_create_handle(&self, ino: u64, fh: u64) -> Arc<HandleWriteState> {
    let mut map = self.handles.lock().await;
    Arc::clone(map.entry(fh).or_insert_with(|| Arc::new(HandleWriteState::new(ino, self.max_dirty_bytes, self.max_inflight))))
  }

  /// Enqueues `data` at `offset` on `(ino, fh)` asynchronously.
  pub(crate) async fn write(&self, ino: u64, fh: u64, offset: u64, data: Vec<u8>) -> Result<u32, i32> {
    let len = data.len();
    if len == 0 {
      return Ok(0);
    }

    let state = self.get_or_create_handle(ino, fh).await;
    state.written_any.store(true, Ordering::Release);

    if let Some(errno) = state.peek_error() {
      return Err(errno);
    }

    let byte_permits = len.min(self.max_dirty_bytes) as u32;
    let dirty_permit = Arc::clone(&state.dirty_bytes_sem).acquire_many_owned(byte_permits).await.map_err(|_| EIO)?;
    let inflight_permit = Arc::clone(&state.inflight_sem).acquire_owned().await.map_err(|_| EIO)?;

    if let Some(errno) = state.peek_error() {
      return Err(errno);
    }

    let sink = Arc::clone(&self.sink);
    let first_error = Arc::clone(&state.first_error);
    let expected = len as u32;

    let task = tokio::spawn(async move {
      let _dirty = dirty_permit;
      let _inflight = inflight_permit;
      match sink.write_chunk(ino, fh, offset, data).await {
        Ok(written) if written == expected => {}
        Ok(_) => {
          let mut guard = lock(&first_error);
          if guard.is_none() {
            *guard = Some(EIO);
          }
        }
        Err(errno) => {
          let mut guard = lock(&first_error);
          if guard.is_none() {
            *guard = Some(errno);
          }
        }
      }
    });

    let mut tasks = state.tasks.lock().await;
    while tasks.front().is_some_and(|t| t.is_finished()) {
      tasks.pop_front();
    }
    tasks.push_back(task);

    Ok(expected)
  }

  /// Waits for all in-flight writes on `fh` to complete and returns the first
  /// write error, if any.
  pub(crate) async fn flush(&self, fh: u64) -> Result<(), i32> {
    let state = {
      let map = self.handles.lock().await;
      map.get(&fh).cloned()
    };
    match state {
      Some(state) => state.drain_tasks().await,
      None => Ok(()),
    }
  }

  /// Waits for all in-flight writes on `fh`, removes its tracking state, and
  /// returns the first write error, if any.
  pub(crate) async fn release(&self, fh: u64) -> Result<(), i32> {
    let state = {
      let mut map = self.handles.lock().await;
      map.remove(&fh)
    };
    match state {
      Some(state) => state.drain_tasks().await,
      None => Ok(()),
    }
  }

  /// Waits for all in-flight writes on any open handle belonging to `ino`
  /// without consuming deferred handle errors.
  pub(crate) async fn flush_inode(&self, ino: u64) -> bool {
    let states: Vec<Arc<HandleWriteState>> = {
      let map = self.handles.lock().await;
      map.values().filter(|s| s.ino == ino && s.written_any.load(Ordering::Acquire)).cloned().collect()
    };
    if states.is_empty() {
      return false;
    }
    for state in states {
      state.drain_tasks_only().await;
    }
    true
  }

  /// Returns `true` if any write has been issued on `fh` since it was opened.
  pub(crate) async fn has_written(&self, fh: u64) -> bool {
    let map = self.handles.lock().await;
    map.get(&fh).is_some_and(|state| state.written_any.load(Ordering::Acquire))
  }
}

#[cfg(test)]
mod tests {
  use super::*;
  use std::sync::atomic::AtomicUsize;
  use std::sync::{Arc, Mutex};
  use std::time::Duration;
  use tokio::sync::Notify;

  struct MockWriteSink {
    inflight: AtomicUsize,
    max_inflight: AtomicUsize,
    writes: Mutex<HashMap<u64, Vec<u8>>>,
    gate: Option<Arc<Notify>>,
    fail_offset: Option<(u64, i32)>,
  }

  impl MockWriteSink {
    fn new(gate: Option<Arc<Notify>>, fail_offset: Option<(u64, i32)>) -> Arc<Self> {
      Arc::new(Self {
        inflight: AtomicUsize::new(0),
        max_inflight: AtomicUsize::new(0),
        writes: Mutex::new(HashMap::new()),
        gate,
        fail_offset,
      })
    }
  }

  #[async_trait::async_trait]
  impl WriteSink for MockWriteSink {
    async fn write_chunk(&self, _ino: u64, _fh: u64, offset: u64, data: Vec<u8>) -> Result<u32, i32> {
      let cur = self.inflight.fetch_add(1, Ordering::SeqCst) + 1;
      self.max_inflight.fetch_max(cur, Ordering::SeqCst);

      if let Some(gate) = &self.gate {
        gate.notified().await;
      }

      self.inflight.fetch_sub(1, Ordering::SeqCst);

      if let Some((bad_offset, errno)) = self.fail_offset
        && offset == bad_offset
      {
        return Err(errno);
      }

      let len = data.len() as u32;
      self.writes.lock().unwrap().insert(offset, data);
      Ok(len)
    }
  }

  #[tokio::test]
  async fn write_behind_pipelines_concurrently_and_orders_flush_barrier() {
    let gate = Arc::new(Notify::new());
    let sink = MockWriteSink::new(Some(Arc::clone(&gate)), None);
    let wb = WriteBehind::new(Arc::clone(&sink));

    assert!(!wb.has_written(7).await);

    // Enqueue 4 chunks; none have finished yet because `gate` is held.
    for i in 0..4u64 {
      let written = wb.write(1, 7, i * 1024, vec![i as u8; 1024]).await.unwrap();
      assert_eq!(written, 1024);
    }
    assert!(wb.has_written(7).await);

    // Give spawned tasks a moment to enter `write_chunk` concurrently.
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert!(sink.max_inflight.load(Ordering::SeqCst) >= 2, "expected concurrent pipelined writes");

    // Start flush barrier while writes are still in flight, then release gate.
    let flush_task = {
      let wb_flush = async { wb.flush(7).await };
      let release_gate = async {
        tokio::time::sleep(Duration::from_millis(15)).await;
        gate.notify_waiters();
      };
      let (res, ()) = tokio::join!(wb_flush, release_gate);
      res
    };
    flush_task.unwrap();

    let recorded = sink.writes.lock().unwrap();
    assert_eq!(recorded.len(), 4);
    for i in 0..4u64 {
      assert_eq!(recorded.get(&(i * 1024)).unwrap(), &vec![i as u8; 1024]);
    }
  }

  #[tokio::test]
  async fn write_behind_propagates_first_error_on_flush() {
    const ENOSPC: i32 = 28;
    let sink = MockWriteSink::new(None, Some((1024, ENOSPC)));
    let wb = WriteBehind::new(Arc::clone(&sink));

    wb.write(1, 9, 0, vec![1; 1024]).await.unwrap();
    wb.write(1, 9, 1024, vec![2; 1024]).await.unwrap();

    let err = wb.flush(9).await.unwrap_err();
    assert_eq!(err, ENOSPC);
  }

  // ROOT CAUSE:
  //
  // Path-based `stat(path)` issues FUSE `getattr(inode, fh = None)` right after a
  // write. Previously `WriteBehind` only flushed by `fh`, so `getattr(inode, None)`
  // did not wait for in-flight write-behind RPCs on `inode`, causing remote
  // `getattr` to observe a stale `0`-byte size and poison `attr_cache`.
  //
  // Before the fix, there was no inode-level write-behind barrier.
  // The fix adds `WriteBehind::flush_inode(ino)` so `getattr`/`lookup`/`read`/
  // `setattr` drain all in-flight writes for that inode without blocking on other
  // inodes or swallowing deferred handle errors meant for `flush`/`release`.
  #[tokio::test]
  async fn write_behind_flush_inode_drains_matching_inode_only() {
    let gate = Arc::new(Notify::new());
    let sink = MockWriteSink::new(Some(Arc::clone(&gate)), None);
    let wb = WriteBehind::new(Arc::clone(&sink));

    assert!(!wb.flush_inode(42).await);

    wb.write(42, 10, 0, vec![0xaa; 512]).await.unwrap();
    wb.write(42, 11, 512, vec![0xbb; 512]).await.unwrap();
    // Unrelated inode with no writes must not report flushed.
    assert!(!wb.flush_inode(99).await);

    let (flushed, ()) = tokio::join!(wb.flush_inode(42), async {
      tokio::time::sleep(Duration::from_millis(15)).await;
      gate.notify_waiters();
    });
    assert!(flushed);

    {
      let recorded = sink.writes.lock().unwrap();
      assert_eq!(recorded.get(&0).unwrap(), &vec![0xaa; 512]);
      assert_eq!(recorded.get(&512).unwrap(), &vec![0xbb; 512]);
    }

    wb.release(10).await.unwrap();
    wb.release(11).await.unwrap();
    assert!(!wb.flush_inode(42).await);
  }

  #[tokio::test]
  async fn write_behind_flush_inode_preserves_deferred_error_for_handle_flush() {
    const ENOSPC: i32 = 28;
    let sink = MockWriteSink::new(None, Some((0, ENOSPC)));
    let wb = WriteBehind::new(Arc::clone(&sink));

    wb.write(7, 20, 0, vec![1; 512]).await.unwrap();
    assert!(wb.flush_inode(7).await);

    let err = wb.flush(20).await.unwrap_err();
    assert_eq!(err, ENOSPC);
  }

  // ---------------------------------------------------------------------------
  // FsRpcClient tests
  // ---------------------------------------------------------------------------
}
