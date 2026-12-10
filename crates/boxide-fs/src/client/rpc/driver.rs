//! Background session demuxer, handshake reader, and exponential-backoff
//! reconnection driver for [`super::FsClient`].

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use boxide_proto::rbep::v1::{FsEventBatch, FsMounted, FsRequest, FsResponse, fs_response};
use futures_util::{Stream, StreamExt as _};
use tokio::sync::{mpsc, oneshot, watch};
use tokio_util::sync::CancellationToken;

use crate::sync::lock;
use crate::wire::errno::{EIO, EPROTO};

use super::{ConnectedSession, SessionConnector, SessionResponseStream};

const RETRY_MIN: Duration = Duration::from_millis(250);
const RETRY_MAX: Duration = Duration::from_secs(5);
const RECONNECT_ATTEMPT_TIMEOUT: Duration = Duration::from_secs(15);

pub(super) struct ReconnectConfig {
  pub(super) connector: SessionConnector,
  pub(super) window: Duration,
}

#[derive(Clone)]
pub(super) enum StreamState {
  Connected {
    tx: mpsc::Sender<FsRequest>,
    epoch: u64,
  },
  Reconnecting,
  Closed,
}

pub(super) struct PendingState {
  pub(super) epoch: u64,
  pub(super) reconnecting: bool,
  pub(super) waiters: HashMap<u64, oneshot::Sender<Result<FsResponse, i32>>>,
}

pub(super) type PendingMap = Mutex<PendingState>;

/// Reads the initial `id = 0` `FsMounted` handshake frame from `rx` (skipping
/// any early `FsEvents` frames) and returns `(FsMounted, remaining_stream)`.
pub(super) async fn read_mounted_stream<S>(mut rx: S) -> Result<(FsMounted, S), i32>
where
  S: Stream<Item = crate::Result<FsResponse>> + Unpin,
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

enum AttemptResult {
  Connected(mpsc::Sender<FsRequest>, SessionResponseStream),
  Retry(String),
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn run_session_loop(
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
        biased;
        () = cancel.cancelled() => {
          fail_all_and_cancel(&pending, &cancel, &state_tx, EIO);
          return;
        }
        item = rx.next() => item,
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

    if cancel.is_cancelled() {
      fail_all_and_cancel(&pending, &cancel, &state_tx, EIO);
      return;
    }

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
      biased;
      () = cancel.cancelled() => return None,
      res = tokio::time::timeout(attempt_timeout, attempt_reconnect(cfg)) => {
        match res {
          Ok(outcome) => outcome,
          Err(_) => AttemptResult::Retry("reconnect attempt timed out".into()),
        }
      }
    };
    if cancel.is_cancelled() {
      return None;
    }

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
      biased;
      () = cancel.cancelled() => return None,
      () = tokio::time::sleep(sleep_for) => {}
    }
    delay = (delay * 2).min(RETRY_MAX);
  }
}

async fn attempt_reconnect(cfg: &ReconnectConfig) -> AttemptResult {
  let (tx, mut rx) = match (cfg.connector)().await {
    Ok(pair) => pair,
    Err(err) => return AttemptResult::Retry(err.to_string()),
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

pub(super) fn fail_all_and_cancel(pending: &PendingMap, cancel: &CancellationToken, state_tx: &watch::Sender<StreamState>, errno: i32) {
  cancel.cancel();
  state_tx.send_replace(StreamState::Closed);
  let mut state = lock(pending);
  state.reconnecting = false;
  for (_, waiter) in state.waiters.drain() {
    let _ = waiter.send(Err(errno));
  }
}
