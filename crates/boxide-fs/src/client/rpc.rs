//! Multiplexed async RPC client over an RBEP v1 file stream (`FsRequest` / `FsResponse`).
//!
//! Each outbound [`FsRequest`] receives a monotonic `id` correlated to a
//! `oneshot` waiter. Unsolicited server-pushed [`FsEventBatch`] frames arrive
//! with `id = 0` and are forwarded to [`FsRpcClient::take_events_rx`].

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use boxide_proto::rbep::v1::{
  FsAttr, FsCreate, FsCreateAndWrite, FsCreated, FsData, FsEntry, FsEventBatch, FsFlush, FsForget, FsForgetItem, FsFsync, FsGetAttr,
  FsGetLock, FsLink, FsLockRange, FsLookup, FsMkdir, FsMounted, FsOpen, FsOpened, FsPrefetchTree, FsPrefetchTreeReply, FsRead,
  FsReadDirPlus, FsReadDirPlusReply, FsReadLink, FsRelease, FsRename, FsRequest, FsResponse, FsRmdir, FsSetAttr, FsSetLock, FsStatFs,
  FsStatFsReply, FsSymlink, FsUnlink, FsWatchControl, FsWrite, FsWritten, fs_request, fs_response,
};
use futures_util::{Stream, StreamExt as _};
use tokio::sync::{mpsc, oneshot, watch};
use tokio_util::sync::CancellationToken;

use crate::sync::lock;
use crate::wire::errno::{EIO, EPROTO};

/// Default window for reconnecting a dropped RBEP v1 file stream.
pub const DEFAULT_RECONNECT_WINDOW: Duration = Duration::from_secs(120);

const RETRY_MIN: Duration = Duration::from_millis(250);
const RETRY_MAX: Duration = Duration::from_secs(5);
const RECONNECT_ATTEMPT_TIMEOUT: Duration = Duration::from_secs(15);

/// Boxed inbound `FsResponse` stream returned by a [`SessionConnector`].
pub type SessionResponseStream = Pin<Box<dyn Stream<Item = Result<FsResponse, String>> + Send + 'static>>;

/// A freshly opened RBEP v1 file stream pair (already opened with `FsMount`).
pub type ConnectedSession = (mpsc::Sender<FsRequest>, SessionResponseStream);

/// Async factory that opens a fresh RBEP v1 file stream on reconnect.
pub type SessionConnector = Arc<dyn Fn() -> Pin<Box<dyn Future<Output = Result<ConnectedSession, String>> + Send>> + Send + Sync>;

struct ReconnectConfig {
  connector: SessionConnector,
  window: Duration,
}

#[derive(Clone)]
enum StreamState {
  Connected {
    tx: mpsc::Sender<FsRequest>,
    epoch: u64,
  },
  Reconnecting,
  Closed,
}

struct PendingState {
  epoch: u64,
  reconnecting: bool,
  waiters: HashMap<u64, oneshot::Sender<Result<FsResponse, i32>>>,
}

type PendingMap = Mutex<PendingState>;

/// Multiplexed async RPC client for an RBEP v1 file stream, with optional
/// transparent reconnection across transient disconnects.
pub struct FsRpcClient {
  state_tx: watch::Sender<StreamState>,
  state_rx: watch::Receiver<StreamState>,
  next_id: Arc<AtomicU64>,
  epoch: Arc<AtomicU64>,
  watch_seq: Arc<AtomicU64>,
  events_rx: Mutex<Option<mpsc::UnboundedReceiver<FsEventBatch>>>,
  pending: Arc<PendingMap>,
  cancel: CancellationToken,
  reconnectable: bool,
}

impl Drop for FsRpcClient {
  fn drop(&mut self) {
    self.cancel.cancel();
  }
}

impl FsRpcClient {
  /// Reads the initial `id = 0` `FsMounted` handshake frame from `rx` (skipping
  /// any early `FsEvents` frames) and returns `(FsMounted, remaining_stream)`.
  pub async fn read_mounted<S>(mut rx: S) -> Result<(FsMounted, S), i32>
  where
    S: Stream<Item = Result<FsResponse, String>> + Unpin,
  {
    loop {
      match rx.next().await {
        Some(Ok(resp)) => match resp.body {
          Some(fs_response::Body::Mounted(m)) if resp.id == 0 => return Ok((m, rx)),
          Some(fs_response::Body::FsEvents(_)) if resp.id == 0 => continue,
          Some(fs_response::Body::Error(err)) => return Err(if err.errno != 0 { err.errno } else { EIO }),
          _ => return Err(EPROTO),
        },
        Some(Err(_)) | None => return Err(EIO),
      }
    }
  }

  /// Constructs a multiplexed client over an outbound request channel and an
  /// inbound `FsResponse` stream, spawning a background demuxer task.
  pub fn from_stream<S>(tx: mpsc::Sender<FsRequest>, rx: S) -> Arc<Self>
  where
    S: Stream<Item = Result<FsResponse, String>> + Send + 'static,
  {
    Self::build(tx, Box::pin(rx), None)
  }

  /// Constructs a multiplexed client with transparent session reconnection.
  ///
  /// When the active stream ends unexpectedly, in-flight calls fail with `EIO`
  /// while the client retries `connector` (which opens a fresh file stream and
  /// awaits its `FsMounted` handshake) with exponential backoff up to
  /// `reconnect_window`.
  pub fn with_connector<S>(tx: mpsc::Sender<FsRequest>, rx: S, connector: SessionConnector, reconnect_window: Duration) -> Arc<Self>
  where
    S: Stream<Item = Result<FsResponse, String>> + Send + 'static,
  {
    Self::build(
      tx,
      Box::pin(rx),
      Some(ReconnectConfig {
        connector,
        window: reconnect_window,
      }),
    )
  }

  fn build(tx: mpsc::Sender<FsRequest>, rx: SessionResponseStream, reconnect: Option<ReconnectConfig>) -> Arc<Self> {
    let reconnectable = reconnect.is_some();
    let pending: Arc<PendingMap> = Arc::new(Mutex::new(PendingState {
      epoch: 0,
      reconnecting: false,
      waiters: HashMap::new(),
    }));
    let cancel = CancellationToken::new();
    let next_id = Arc::new(AtomicU64::new(1));
    let epoch = Arc::new(AtomicU64::new(0));
    let watch_seq = Arc::new(AtomicU64::new(0));
    let (events_tx, events_rx) = mpsc::unbounded_channel();
    let (state_tx, state_rx) = watch::channel(StreamState::Connected { tx, epoch: 0 });

    let reader_pending = Arc::clone(&pending);
    let reader_cancel = cancel.clone();
    let reader_state_tx = state_tx.clone();
    let reader_epoch = Arc::clone(&epoch);
    let reader_watch_seq = Arc::clone(&watch_seq);

    tokio::spawn(async move {
      run_session_loop(rx, reconnect, reader_pending, reader_cancel, reader_state_tx, reader_epoch, reader_watch_seq, events_tx).await;
    });

    Arc::new(Self {
      state_tx,
      state_rx,
      next_id,
      epoch,
      watch_seq,
      events_rx: Mutex::new(Some(events_rx)),
      pending,
      cancel,
      reconnectable,
    })
  }

  /// Returns a [`CancellationToken`] that fires when the session terminates permanently.
  pub fn cancelled(&self) -> CancellationToken {
    self.cancel.clone()
  }

  /// Returns whether the session has been permanently cancelled/disconnected.
  pub fn is_cancelled(&self) -> bool {
    self.cancel.is_cancelled()
  }

  /// Returns the current session epoch, incremented on each successful reconnect.
  pub fn session_epoch(&self) -> u64 {
    self.epoch.load(Ordering::Acquire)
  }

  /// Returns the highest `FsEventBatch.seq` observed on this session stream.
  pub fn watch_seq(&self) -> u64 {
    self.watch_seq.load(Ordering::Acquire)
  }

  /// Takes the single-consumer receiver for server-pushed [`FsEventBatch`]
  /// notifications on this bidirectional session stream.
  pub fn take_events_rx(&self) -> Option<mpsc::UnboundedReceiver<FsEventBatch>> {
    lock(&self.events_rx).take()
  }

  /// Sends an [`FsWatchControl`] request to toggle or tune host-side watching.
  pub async fn watch_control(&self, enabled: bool, debounce_ms: u32) -> Result<(), i32> {
    let body = self
      .call(fs_request::Body::WatchControl(FsWatchControl {
        enabled,
        debounce_ms,
      }))
      .await?;
    match body {
      fs_response::Body::Ok(_) => Ok(()),
      _ => Err(EPROTO),
    }
  }

  async fn active_sender(&self) -> Result<(mpsc::Sender<FsRequest>, u64), i32> {
    let mut rx = self.state_rx.clone();
    loop {
      if self.cancel.is_cancelled() {
        return Err(EIO);
      }
      let state = rx.borrow_and_update().clone();
      match state {
        StreamState::Connected { tx, epoch } => return Ok((tx, epoch)),
        StreamState::Closed => return Err(EIO),
        StreamState::Reconnecting => {
          tokio::select! {
            changed = rx.changed() => {
              if changed.is_err() {
                return Err(EIO);
              }
            }
            () = self.cancel.cancelled() => return Err(EIO),
          }
        }
      }
    }
  }

  async fn call(&self, body: fs_request::Body) -> Result<fs_response::Body, i32> {
    loop {
      let (tx, epoch) = self.active_sender().await?;
      let id = self.next_id.fetch_add(1, Ordering::Relaxed);
      let (resp_tx, resp_rx) = oneshot::channel();

      {
        let mut state = lock(&self.pending);
        if self.cancel.is_cancelled() {
          return Err(EIO);
        }
        if state.reconnecting || state.epoch != epoch {
          continue;
        }
        state.waiters.insert(id, resp_tx);
      }

      let req = FsRequest {
        id,
        body: Some(body),
      };
      if tx.send(req).await.is_err() {
        if self.reconnectable {
          lock(&self.pending).waiters.remove(&id);
        } else {
          fail_all_and_cancel(&self.pending, &self.cancel, &self.state_tx, EIO);
        }
        return Err(EIO);
      }

      let resp = resp_rx.await.map_err(|_| EIO)??;
      return resp.body.ok_or(EPROTO);
    }
  }

  /// Looks up a child entry by name under `parent`.
  pub async fn lookup(&self, parent: u64, name: String) -> Result<FsEntry, i32> {
    match self
      .call(fs_request::Body::Lookup(FsLookup {
        parent,
        name: name.into_bytes(),
      }))
      .await?
    {
      fs_response::Body::Entry(entry) => Ok(entry),
      _ => Err(EPROTO),
    }
  }

  /// Fetches attributes for `ino` (optionally via open handle `fh`).
  pub async fn getattr(&self, ino: u64, fh: Option<u64>) -> Result<FsAttr, i32> {
    match self.call(fs_request::Body::Getattr(FsGetAttr { ino, fh })).await? {
      fs_response::Body::Attr(reply) => reply.attr.ok_or(EPROTO),
      _ => Err(EPROTO),
    }
  }

  /// Updates file attributes (mode, size, atime, mtime).
  pub async fn setattr(&self, req: FsSetAttr) -> Result<FsAttr, i32> {
    match self.call(fs_request::Body::Setattr(req)).await? {
      fs_response::Body::Attr(reply) => reply.attr.ok_or(EPROTO),
      _ => Err(EPROTO),
    }
  }

  /// Reads directory entries along with their attributes.
  pub async fn readdirplus(&self, ino: u64, offset: u64, max_entries: u32) -> Result<FsReadDirPlusReply, i32> {
    match self
      .call(fs_request::Body::Readdirplus(FsReadDirPlus {
        ino,
        offset,
        max_entries,
      }))
      .await?
    {
      fs_response::Body::Readdirplus(reply) => Ok(reply),
      _ => Err(EPROTO),
    }
  }

  /// Prefetches a bounded BFS subtree of directory listings in one RPC.
  pub async fn prefetch_tree(&self, ino: u64, max_depth: u32, max_dirs: u32, skip_names: Vec<String>) -> Result<FsPrefetchTreeReply, i32> {
    match self
      .call(fs_request::Body::PrefetchTree(FsPrefetchTree {
        ino,
        max_depth,
        max_dirs,
        skip_names: skip_names.into_iter().map(String::into_bytes).collect(),
      }))
      .await?
    {
      fs_response::Body::PrefetchTree(reply) => Ok(reply),
      _ => Err(EPROTO),
    }
  }

  /// Opens an existing file inode.
  pub async fn open(&self, ino: u64, flags: u32, writeback: bool) -> Result<FsOpened, i32> {
    match self
      .call(fs_request::Body::Open(FsOpen {
        ino,
        flags,
        writeback,
      }))
      .await?
    {
      fs_response::Body::Opened(opened) => Ok(opened),
      _ => Err(EPROTO),
    }
  }

  /// Reads up to `size` bytes at `offset` from an open file handle.
  pub async fn read(&self, ino: u64, fh: u64, offset: u64, size: u32) -> Result<FsData, i32> {
    match self
      .call(fs_request::Body::Read(FsRead {
        ino,
        fh,
        offset,
        size,
      }))
      .await?
    {
      fs_response::Body::Data(data) => Ok(data),
      _ => Err(EPROTO),
    }
  }

  /// Writes `data` at `offset` to an open file handle.
  pub async fn write(&self, ino: u64, fh: u64, offset: u64, data: Vec<u8>) -> Result<FsWritten, i32> {
    match self
      .call(fs_request::Body::Write(FsWrite {
        ino,
        fh,
        offset,
        data,
      }))
      .await?
    {
      fs_response::Body::Written(written) => Ok(written),
      _ => Err(EPROTO),
    }
  }

  /// Flushes a file handle on `close()`.
  pub async fn flush(&self, ino: u64, fh: u64, lock_owner: u64) -> Result<(), i32> {
    match self
      .call(fs_request::Body::Flush(FsFlush {
        ino,
        fh,
        lock_owner,
      }))
      .await?
    {
      fs_response::Body::Ok(_) => Ok(()),
      _ => Err(EPROTO),
    }
  }

  /// Synchronizes file data (and optionally metadata) to storage.
  pub async fn fsync(&self, ino: u64, fh: u64, datasync: bool) -> Result<(), i32> {
    match self.call(fs_request::Body::Fsync(FsFsync { ino, fh, datasync })).await? {
      fs_response::Body::Ok(_) => Ok(()),
      _ => Err(EPROTO),
    }
  }

  /// Releases an open file handle when its last reference closes.
  pub async fn release(&self, ino: u64, fh: u64, lock_owner: u64) -> Result<(), i32> {
    match self
      .call(fs_request::Body::Release(FsRelease {
        ino,
        fh,
        lock_owner,
      }))
      .await?
    {
      fs_response::Body::Ok(_) => Ok(()),
      _ => Err(EPROTO),
    }
  }

  /// Creates and opens a file in one RPC.
  pub async fn create(&self, req: FsCreate) -> Result<FsCreated, i32> {
    match self.call(fs_request::Body::Create(req)).await? {
      fs_response::Body::Created(created) => Ok(created),
      _ => Err(EPROTO),
    }
  }

  /// Compound RPC: creates (or truncates), writes, and closes a small file.
  pub async fn create_and_write(&self, req: FsCreateAndWrite) -> Result<FsEntry, i32> {
    match self.call(fs_request::Body::CreateAndWrite(req)).await? {
      fs_response::Body::Entry(entry) => Ok(entry),
      fs_response::Body::Created(created) => Ok(FsEntry {
        attr: created.attr,
        generation: created.generation,
      }),
      fs_response::Body::Ok(_) => Ok(FsEntry::default()),
      _ => Err(EPROTO),
    }
  }

  /// Creates a directory under `parent`.
  pub async fn mkdir(&self, parent: u64, name: String, mode: u32) -> Result<FsEntry, i32> {
    match self
      .call(fs_request::Body::Mkdir(FsMkdir {
        parent,
        name: name.into_bytes(),
        mode,
      }))
      .await?
    {
      fs_response::Body::Entry(entry) => Ok(entry),
      _ => Err(EPROTO),
    }
  }

  /// Unlinks a file under `parent`.
  pub async fn unlink(&self, parent: u64, name: String) -> Result<(), i32> {
    match self
      .call(fs_request::Body::Unlink(FsUnlink {
        parent,
        name: name.into_bytes(),
      }))
      .await?
    {
      fs_response::Body::Ok(_) => Ok(()),
      _ => Err(EPROTO),
    }
  }

  /// Removes an empty directory under `parent`.
  pub async fn rmdir(&self, parent: u64, name: String) -> Result<(), i32> {
    match self
      .call(fs_request::Body::Rmdir(FsRmdir {
        parent,
        name: name.into_bytes(),
      }))
      .await?
    {
      fs_response::Body::Ok(_) => Ok(()),
      _ => Err(EPROTO),
    }
  }

  /// Renames an entry (supporting `renameat2` flags).
  pub async fn rename(&self, req: FsRename) -> Result<(), i32> {
    match self.call(fs_request::Body::Rename(req)).await? {
      fs_response::Body::Ok(_) => Ok(()),
      _ => Err(EPROTO),
    }
  }

  /// Creates a symbolic link under `parent`.
  pub async fn symlink(&self, parent: u64, name: String, link_target: String) -> Result<FsEntry, i32> {
    match self
      .call(fs_request::Body::Symlink(FsSymlink {
        parent,
        name: name.into_bytes(),
        link_target: link_target.into_bytes(),
      }))
      .await?
    {
      fs_response::Body::Entry(entry) => Ok(entry),
      _ => Err(EPROTO),
    }
  }

  /// Reads the target of a symbolic link.
  pub async fn readlink(&self, ino: u64) -> Result<Vec<u8>, i32> {
    match self.call(fs_request::Body::Readlink(FsReadLink { ino })).await? {
      fs_response::Body::LinkTarget(target) => Ok(target.target),
      _ => Err(EPROTO),
    }
  }

  /// Creates a hard link to `ino` at `(new_parent, new_name)`.
  pub async fn link(&self, ino: u64, new_parent: u64, new_name: String) -> Result<FsEntry, i32> {
    match self
      .call(fs_request::Body::Link(FsLink {
        ino,
        new_parent,
        new_name: new_name.into_bytes(),
      }))
      .await?
    {
      fs_response::Body::Entry(entry) => Ok(entry),
      _ => Err(EPROTO),
    }
  }

  /// Fetches filesystem statistics.
  pub async fn statfs(&self, ino: u64) -> Result<FsStatFsReply, i32> {
    match self.call(fs_request::Body::Statfs(FsStatFs { ino })).await? {
      fs_response::Body::Statfs(reply) => Ok(reply),
      _ => Err(EPROTO),
    }
  }

  /// Notifies the server that the kernel forgot inode lookup references.
  pub async fn forget(&self, items: Vec<FsForgetItem>) -> Result<(), i32> {
    if items.is_empty() {
      return Ok(());
    }
    if self.cancel.is_cancelled() {
      return Err(EIO);
    }
    let tx = match self.state_rx.borrow().clone() {
      StreamState::Connected { tx, .. } => tx,
      StreamState::Reconnecting | StreamState::Closed => return Err(EIO),
    };
    let id = self.next_id.fetch_add(1, Ordering::Relaxed);
    let req = FsRequest {
      id,
      body: Some(fs_request::Body::Forget(FsForget { items })),
    };
    tx.send(req).await.map_err(|_| EIO)
  }

  /// Tests for a conflicting POSIX byte-range lock.
  pub async fn getlock(&self, req: FsGetLock) -> Result<FsLockRange, i32> {
    match self.call(fs_request::Body::Getlock(req)).await? {
      fs_response::Body::Lock(reply) => reply.range.ok_or(EPROTO),
      _ => Err(EPROTO),
    }
  }

  /// Acquires, modifies, or releases a POSIX byte-range lock.
  pub async fn setlock(&self, req: FsSetLock) -> Result<(), i32> {
    match self.call(fs_request::Body::Setlock(req)).await? {
      fs_response::Body::Ok(_) => Ok(()),
      _ => Err(EPROTO),
    }
  }
}

enum AttemptResult {
  Connected(mpsc::Sender<FsRequest>, SessionResponseStream),
  Retry(String),
}

#[allow(clippy::too_many_arguments)]
async fn run_session_loop(
  mut rx: SessionResponseStream,
  reconnect: Option<ReconnectConfig>,
  pending: Arc<PendingMap>,
  cancel: CancellationToken,
  state_tx: watch::Sender<StreamState>,
  epoch_counter: Arc<AtomicU64>,
  watch_seq: Arc<AtomicU64>,
  events_tx: mpsc::UnboundedSender<FsEventBatch>,
) {
  loop {
    let disconnect_reason = loop {
      let item = tokio::select! {
        item = rx.next() => item,
        () = cancel.cancelled() => {
          fail_all_and_cancel(&pending, &cancel, &state_tx, EIO);
          return;
        }
      };
      match item {
        Some(Ok(resp)) => {
          if let Some(fs_response::Body::FsEvents(batch)) = resp.body {
            watch_seq.fetch_max(batch.seq, Ordering::AcqRel);
            let _ = events_tx.send(batch);
            continue;
          }
          let waiter = lock(&pending).waiters.remove(&resp.id);
          if let Some(waiter) = waiter {
            let result = match resp.body {
              Some(fs_response::Body::Error(err)) => {
                let code = if err.errno != 0 { err.errno } else { EIO };
                Err(code)
              }
              _ => Ok(resp),
            };
            let _ = waiter.send(result);
          }
        }
        Some(Err(status)) => {
          break format!("stream error: {status}");
        }
        None => {
          break "stream closed".to_string();
        }
      }
    };

    let Some(cfg) = &reconnect else {
      tracing::debug!("fs session disconnected ({disconnect_reason})");
      fail_all_and_cancel(&pending, &cancel, &state_tx, EIO);
      return;
    };

    tracing::warn!("fs session lost ({disconnect_reason}); reconnecting for up to {:?}", cfg.window);
    begin_reconnect(&pending, &state_tx, EIO);

    match reconnect_session(cfg, &cancel).await {
      Some((new_tx, new_rx)) => {
        let new_epoch = {
          let mut state = lock(&pending);
          state.epoch += 1;
          state.reconnecting = false;
          state.epoch
        };
        watch_seq.store(0, Ordering::Release);
        epoch_counter.store(new_epoch, Ordering::Release);
        tracing::info!("fs session reconnected (epoch {new_epoch})");
        state_tx.send_replace(StreamState::Connected {
          tx: new_tx,
          epoch: new_epoch,
        });
        rx = new_rx;
      }
      None => {
        fail_all_and_cancel(&pending, &cancel, &state_tx, EIO);
        return;
      }
    }
  }
}

async fn reconnect_session(cfg: &ReconnectConfig, cancel: &CancellationToken) -> Option<ConnectedSession> {
  let deadline = tokio::time::Instant::now() + cfg.window;
  let mut delay = RETRY_MIN;
  loop {
    let now = tokio::time::Instant::now();
    let remaining = deadline.saturating_duration_since(now);
    let attempt_timeout = remaining.min(RECONNECT_ATTEMPT_TIMEOUT);

    let outcome = tokio::select! {
      () = cancel.cancelled() => return None,
      res = tokio::time::timeout(attempt_timeout, attempt_reconnect(cfg)) => {
        match res {
          Ok(outcome) => outcome,
          Err(_) => AttemptResult::Retry("reconnect attempt timed out".into()),
        }
      }
    };

    match outcome {
      AttemptResult::Connected(tx, rx) => return Some((tx, rx)),
      AttemptResult::Retry(err) => {
        tracing::debug!("fs session reconnect attempt failed: {err}");
      }
    }

    let now = tokio::time::Instant::now();
    if now >= deadline {
      tracing::warn!("fs session did not reconnect within {:?}; unmounting", cfg.window);
      return None;
    }
    let sleep_for = delay.min(deadline - now);
    tokio::select! {
      () = cancel.cancelled() => return None,
      () = tokio::time::sleep(sleep_for) => {}
    }
    delay = (delay * 2).min(RETRY_MAX);
  }
}

async fn attempt_reconnect(cfg: &ReconnectConfig) -> AttemptResult {
  let (tx, mut rx) = match (cfg.connector)().await {
    Ok(pair) => pair,
    Err(err) => return AttemptResult::Retry(err),
  };

  loop {
    match rx.next().await {
      Some(Ok(resp)) => match resp.body {
        Some(fs_response::Body::FsEvents(_)) if resp.id == 0 => continue,
        Some(fs_response::Body::Mounted(_)) if resp.id == 0 => {
          return AttemptResult::Connected(tx, rx);
        }
        Some(fs_response::Body::Error(err)) => {
          return AttemptResult::Retry(format!("FsMount failed (errno {}): {}", err.errno, err.message));
        }
        _ => return AttemptResult::Retry("unexpected response awaiting FsMounted".into()),
      },
      Some(Err(status)) => return AttemptResult::Retry(format!("stream error during FsMount: {status}")),
      None => return AttemptResult::Retry("stream closed before FsMounted".into()),
    }
  }
}

fn begin_reconnect(pending: &PendingMap, state_tx: &watch::Sender<StreamState>, errno: i32) {
  state_tx.send_replace(StreamState::Reconnecting);
  let mut state = lock(pending);
  state.reconnecting = true;
  for (_, waiter) in state.waiters.drain() {
    let _ = waiter.send(Err(errno));
  }
}

fn fail_all_and_cancel(pending: &PendingMap, cancel: &CancellationToken, state_tx: &watch::Sender<StreamState>, errno: i32) {
  cancel.cancel();
  state_tx.send_replace(StreamState::Closed);
  let mut state = lock(pending);
  state.reconnecting = false;
  for (_, waiter) in state.waiters.drain() {
    let _ = waiter.send(Err(errno));
  }
}
