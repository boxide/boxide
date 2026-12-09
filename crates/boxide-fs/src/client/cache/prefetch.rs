//! Adaptive sequential read prefetcher for high-latency WAN links.
//!
//! - Initial fetch size: `1 MiB + 128 KiB` (`1_179_648` bytes), so a single
//!   sequential burst covers multiple 128 KiB FUSE reads.
//! - 2-stage fetch pipeline with 2x window scaling up to `16 MiB` as sequential
//!   reads consume buffered chunks.
//! - `1 MiB` backward `SeekWindow` ring so small backward seeks hit RAM at 0 RTT.
//! - `4 MiB` forward-skip tolerance so out-of-order kernel readahead does not
//!   cancel active prefetch streams.
//! - Invalidated whenever writes or truncates touch the same inode.

use std::collections::{HashMap, VecDeque};
use std::sync::Arc;

use boxide_proto::rbep::v1::FsData;
use bytes::{Bytes, BytesMut};
use tokio::sync::{Mutex, oneshot};

use crate::client::rpc::FsRpcClient;
use crate::wire::errno::EIO;

/// Initial prefetch request size: 1 MiB + 128 KiB.
pub(crate) const INITIAL_REQUEST_SIZE: usize = 1024 * 1024 + 128 * 1024;
/// Maximum adaptive prefetch window size: 16 MiB.
pub(crate) const MAX_REQUEST_SIZE: usize = 16 * 1024 * 1024;
/// Maximum retained backward seek window per open handle: 1 MiB.
pub(crate) const BACKWARD_SEEK_WINDOW: usize = 1024 * 1024;
/// Forward skip distance tolerated without resetting the prefetch stream: 4 MiB.
pub(crate) const FORWARD_SKIP_TOLERANCE: u64 = 4 * 1024 * 1024;
/// Number of pipelined prefetch stages kept in flight.
const MAX_INFLIGHT_PARTS: usize = 2;

/// Backing byte-range reader used by [`Prefetcher`].
#[async_trait::async_trait]
pub(crate) trait ReadSource: Send + Sync + 'static {
  /// Reads up to `size` bytes starting at `offset` from `(ino, fh)`.
  async fn read_range(&self, ino: u64, fh: u64, offset: u64, size: u32) -> Result<FsData, i32>;
}

#[async_trait::async_trait]
impl ReadSource for FsRpcClient {
  async fn read_range(&self, ino: u64, fh: u64, offset: u64, size: u32) -> Result<FsData, i32> {
    self.read(ino, fh, offset, size).await
  }
}

type SharedHandle = Arc<Mutex<HandleState>>;

/// Per-handle adaptive read prefetcher.
pub(crate) struct Prefetcher<S: ReadSource = FsRpcClient> {
  source: Arc<S>,
  max_request_size: usize,
  handles: Mutex<HashMap<u64, (u64, SharedHandle)>>,
}

#[derive(Clone)]
struct CompletedChunk {
  offset: u64,
  data: Bytes,
  eof: bool,
}

impl CompletedChunk {
  fn end(&self) -> u64 {
    self.offset.saturating_add(self.data.len() as u64)
  }

  fn slice_from(&self, offset: u64, max_len: usize) -> Option<Bytes> {
    if offset < self.offset || offset >= self.end() {
      return None;
    }
    let start = (offset - self.offset) as usize;
    let take = (self.data.len() - start).min(max_len);
    Some(self.data.slice(start..start + take))
  }
}

enum PartState {
  Pending(oneshot::Receiver<Result<CompletedChunk, i32>>),
  Ready(CompletedChunk),
}

struct InflightPart {
  offset: u64,
  requested_size: usize,
  state: PartState,
}

struct HandleState {
  ino: u64,
  fh: u64,
  initial_request_size: usize,
  max_request_size: usize,
  next_request_offset: u64,
  next_request_size: usize,
  eof_offset: Option<u64>,
  backward_window: VecDeque<CompletedChunk>,
  backward_bytes: usize,
  queue: VecDeque<InflightPart>,
}

impl<S: ReadSource> Prefetcher<S> {
  /// Creates a new prefetcher backed by `source`.
  #[cfg_attr(not(test), allow(dead_code))]
  pub(crate) fn new(source: Arc<S>) -> Self {
    Self::with_max_request_size(source, MAX_REQUEST_SIZE)
  }

  /// Creates a new prefetcher whose per-RPC read size never exceeds `max_request_size`
  /// (e.g. `FsMounted.max_io_bytes` advertised by an RBEP v1 server).
  pub(crate) fn with_max_request_size(source: Arc<S>, max_request_size: usize) -> Self {
    let clamped = if max_request_size == 0 {
      MAX_REQUEST_SIZE
    } else {
      max_request_size.min(MAX_REQUEST_SIZE)
    };
    Self {
      source,
      max_request_size: clamped,
      handles: Mutex::new(HashMap::new()),
    }
  }

  /// Reads up to `size` bytes at `offset` from `(ino, fh)`, serving from the
  /// backward seek window or adaptive prefetch pipeline when possible.
  pub(crate) async fn read(&self, ino: u64, fh: u64, offset: u64, size: u32) -> Result<Bytes, i32> {
    if size == 0 {
      return Ok(Bytes::new());
    }

    let max_req = self.max_request_size;
    let handle = {
      let mut map = self.handles.lock().await;
      let (_, handle) = map.entry(fh).or_insert_with(|| (ino, Arc::new(Mutex::new(HandleState::new(ino, fh, max_req)))));
      Arc::clone(handle)
    };

    let mut state = handle.lock().await;
    state.read_from(&self.source, offset, size as usize).await
  }

  /// Drops all cached and in-flight prefetch state for every handle pointing to `ino`.
  pub(crate) async fn invalidate_inode(&self, ino: u64) {
    // Snapshot and detach matching handles under `self.handles`, then drop the
    // map lock BEFORE locking individual handles so invalidating one inode
    // never stalls `read()` or `release_handle()` on unrelated files.
    let matching: Vec<SharedHandle> = {
      let mut map = self.handles.lock().await;
      let fhs: Vec<u64> = map.iter().filter_map(|(&fh, (handle_ino, _))| (*handle_ino == ino).then_some(fh)).collect();
      fhs.into_iter().filter_map(|fh| map.remove(&fh).map(|(_, handle)| handle)).collect()
    };
    for handle in matching {
      let mut state = handle.lock().await;
      state.reset(0);
      state.backward_window.clear();
      state.backward_bytes = 0;
    }
  }

  /// Releases prefetch state for a closed file handle.
  pub(crate) async fn release_handle(&self, fh: u64) {
    let mut map = self.handles.lock().await;
    map.remove(&fh);
  }

  /// Clears all handle state.
  pub(crate) async fn clear(&self) {
    let mut map = self.handles.lock().await;
    map.clear();
  }
}

impl HandleState {
  fn new(ino: u64, fh: u64, max_request_size: usize) -> Self {
    let initial_request_size = INITIAL_REQUEST_SIZE.min(max_request_size).max(1);
    Self {
      ino,
      fh,
      initial_request_size,
      max_request_size: max_request_size.max(1),
      next_request_offset: 0,
      next_request_size: initial_request_size,
      eof_offset: None,
      backward_window: VecDeque::new(),
      backward_bytes: 0,
      queue: VecDeque::new(),
    }
  }

  fn reset(&mut self, start_offset: u64) {
    self.queue.clear();
    self.eof_offset = None;
    self.next_request_offset = start_offset;
    self.next_request_size = self.initial_request_size;
  }

  fn push_backward(&mut self, chunk: CompletedChunk) {
    if chunk.data.is_empty() {
      return;
    }
    if let Some(last) = self.backward_window.back()
      && last.offset == chunk.offset
      && last.data.len() == chunk.data.len()
    {
      return;
    }
    let chunk = if chunk.data.len() > BACKWARD_SEEK_WINDOW {
      let trim = chunk.data.len() - BACKWARD_SEEK_WINDOW;
      CompletedChunk {
        offset: chunk.offset + trim as u64,
        data: chunk.data.slice(trim..),
        eof: chunk.eof,
      }
    } else {
      chunk
    };
    self.backward_bytes += chunk.data.len();
    self.backward_window.push_back(chunk);
    while self.backward_bytes > BACKWARD_SEEK_WINDOW {
      let Some(evicted) = self.backward_window.pop_front() else {
        break;
      };
      self.backward_bytes = self.backward_bytes.saturating_sub(evicted.data.len());
    }
  }

  fn try_read_backward(&self, offset: u64, size: usize) -> Option<Bytes> {
    let mut cursor = offset;
    let mut remaining = size;
    let mut first: Option<Bytes> = None;
    let mut combined: Option<BytesMut> = None;

    for chunk in &self.backward_window {
      if let Some(slice) = chunk.slice_from(cursor, remaining) {
        let len = slice.len();
        cursor += len as u64;
        remaining -= len;
        if let Some(buf) = &mut combined {
          buf.extend_from_slice(&slice);
        } else if let Some(prev) = first.take() {
          let mut buf = BytesMut::with_capacity(prev.len() + len);
          buf.extend_from_slice(&prev);
          buf.extend_from_slice(&slice);
          combined = Some(buf);
        } else {
          first = Some(slice);
        }
        if remaining == 0 {
          break;
        }
      }
    }

    if let Some(buf) = combined {
      Some(buf.freeze())
    } else {
      first
    }
  }

  fn spawn_part<S: ReadSource>(&mut self, source: &Arc<S>, offset: u64, size: usize) {
    let size = size.min(u32::MAX as usize);
    let (tx, rx) = oneshot::channel();
    let src = Arc::clone(source);
    let ino = self.ino;
    let fh = self.fh;
    tokio::spawn(async move {
      let res = src.read_range(ino, fh, offset, size as u32).await.map(|d| CompletedChunk {
        offset,
        data: Bytes::from(d.data),
        eof: d.eof,
      });
      let _ = tx.send(res);
    });
    self.queue.push_back(InflightPart {
      offset,
      requested_size: size,
      state: PartState::Pending(rx),
    });
  }

  fn fill_pipeline<S: ReadSource>(&mut self, source: &Arc<S>, min_size: usize) {
    let target_inflight = if self.queue.is_empty() && self.next_request_offset == 0 && min_size <= self.initial_request_size {
      1
    } else {
      MAX_INFLIGHT_PARTS
    };
    while self.queue.len() < target_inflight && self.eof_offset.is_none() {
      let req_size = self.next_request_size.max(min_size).min(self.max_request_size);
      let req_offset = self.next_request_offset;
      self.spawn_part(source, req_offset, req_size);
      self.next_request_offset = req_offset.saturating_add(req_size as u64);
      self.next_request_size = (self.next_request_size.saturating_mul(2)).min(self.max_request_size);
    }
  }

  async fn read_from<S: ReadSource>(&mut self, source: &Arc<S>, offset: u64, size: usize) -> Result<Bytes, i32> {
    if let Some(hit) = self.try_read_backward(offset, size)
      && (hit.len() == size || self.eof_offset.is_some_and(|eof| offset + hit.len() as u64 >= eof))
    {
      return Ok(hit);
    }

    if let Some(front) = self.queue.front() {
      let front_offset = front.offset;
      let pipeline_end = self.next_request_offset;
      if offset < front_offset || offset >= pipeline_end.saturating_add(FORWARD_SKIP_TOLERANCE) {
        self.reset(offset);
      }
    } else {
      if let Some(eof) = self.eof_offset
        && offset >= eof
      {
        return Ok(Bytes::new());
      }
      if self.next_request_offset != offset {
        self.reset(offset);
      }
    }

    let mut cursor = offset;
    let mut remaining = size;
    let mut first: Option<Bytes> = None;
    let mut combined: Option<BytesMut> = None;

    while remaining > 0 {
      if let Some(eof) = self.eof_offset
        && cursor >= eof
      {
        break;
      }

      self.fill_pipeline(source, remaining);

      let Some(front) = self.queue.front_mut() else {
        break;
      };

      let chunk = match &mut front.state {
        PartState::Ready(chunk) => chunk.clone(),
        PartState::Pending(_) => {
          let PartState::Pending(rx) = std::mem::replace(
            &mut front.state,
            PartState::Ready(CompletedChunk {
              offset: front.offset,
              data: Bytes::new(),
              eof: false,
            }),
          ) else {
            unreachable!();
          };
          match rx.await {
            Ok(Ok(chunk)) => {
              let short_read = chunk.data.len() < front.requested_size;
              let eof_hit = chunk.eof || short_read;
              let eof_pos = chunk.end();
              front.state = PartState::Ready(chunk.clone());
              if eof_hit {
                self.eof_offset = Some(eof_pos);
                while self.queue.len() > 1 && self.queue.back().is_some_and(|p| p.offset >= eof_pos) {
                  self.queue.pop_back();
                }
              }
              chunk
            }
            Ok(Err(errno)) => {
              self.queue.pop_front();
              return Err(errno);
            }
            Err(_) => {
              self.queue.pop_front();
              return Err(EIO);
            }
          }
        }
      };

      let chunk_end = chunk.end();
      if cursor >= chunk_end {
        self.queue.pop_front();
        self.push_backward(chunk);
        if self.eof_offset.is_some_and(|eof| cursor >= eof) {
          break;
        }
        continue;
      }

      if cursor < chunk.offset {
        self.reset(cursor);
        continue;
      }

      let slice = chunk.slice_from(cursor, remaining).unwrap_or_default();
      let take = slice.len();
      if take == 0 {
        break;
      }
      cursor += take as u64;
      remaining -= take;

      if let Some(buf) = &mut combined {
        buf.extend_from_slice(&slice);
      } else if let Some(prev) = first.take() {
        let mut buf = BytesMut::with_capacity(prev.len() + take);
        buf.extend_from_slice(&prev);
        buf.extend_from_slice(&slice);
        combined = Some(buf);
      } else {
        first = Some(slice);
      }

      if cursor >= chunk_end {
        self.queue.pop_front();
        self.push_backward(chunk);
        self.fill_pipeline(source, remaining);
      }
    }

    if let Some(buf) = combined {
      Ok(buf.freeze())
    } else {
      Ok(first.unwrap_or_default())
    }
  }
}
