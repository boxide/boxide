//! Background transport read/write/liveness driver tasks and shared session state.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use boxide_proto::rbep::v1::{self as rbep, Frame, frame};
use futures_util::StreamExt;
use prost::Message;
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt};
use tokio::sync::{Semaphore, mpsc};
use tokio_util::codec::{FramedRead, LengthDelimitedCodec};
use tokio_util::sync::CancellationToken;

use crate::config::DEFAULT_INCOMING_STREAM_BUFFER;
use crate::error::EndCause;
use crate::state::{Inner, Route};
use crate::stream::{IncomingStream, Stream, StreamReceiver, StreamSender};
use crate::wire::{add_credit, credited, encode_frame, initial_session_credit, initial_stream_credit};

/// Default liveness ping interval (RBEP spec §4).
pub(crate) const PING_INTERVAL: Duration = Duration::from_secs(15);

/// Consecutive unanswered pings before the session is ended.
const MISSED_PONGS: usize = 3;

fn now_ms() -> i64 {
  SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_millis() as i64).unwrap_or(0)
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn start_driver<R>(
  reader: FramedRead<R, LengthDelimitedCodec>,
  out: mpsc::UnboundedSender<Frame>,
  ended: CancellationToken,
  cause: Arc<Mutex<Option<EndCause>>>,
  welcome: rbep::Welcome,
  peer_limit: usize,
  local_is_odd: bool,
  ping_interval: Duration,
) -> Arc<Inner>
where
  R: AsyncRead + Send + Unpin + 'static,
{
  let (incoming_tx, incoming_rx) = mpsc::channel(DEFAULT_INCOMING_STREAM_BUFFER);
  let inner = Arc::new(Inner {
    out,
    routes: Mutex::new(HashMap::new()),
    next_stream: AtomicU32::new(if local_is_odd { 1 } else { 2 }),
    local_is_odd,
    welcome,
    session_credit: Arc::new(Semaphore::new(initial_session_credit(peer_limit))),
    peer_limit,
    ended,
    cause,
    missed_pongs: AtomicUsize::new(0),
    incoming_rx: tokio::sync::Mutex::new(Some(incoming_rx)),
    incoming_rejected: AtomicBool::new(false),
    incoming_reject_notify: CancellationToken::new(),
  });
  tokio::spawn(read_frames(reader, inner.clone(), incoming_tx));
  tokio::spawn(ping(inner.clone(), ping_interval));
  inner
}

/// Writes queued frames, batching all queued frames into one write.
pub(crate) async fn write_frames<W: AsyncWrite + Send + Unpin + 'static>(
  mut write: W,
  mut rx: mpsc::UnboundedReceiver<Frame>,
  ended: CancellationToken,
  cause: Arc<Mutex<Option<EndCause>>>,
) {
  let mut buffer = Vec::new();
  loop {
    // Queued frames go first, so a `Close` queued as the session ends is written.
    let first = tokio::select! {
      biased;
      frame = rx.recv() => frame,
      () = ended.cancelled() => rx.try_recv().ok(),
    };
    let Some(first) = first else { break };
    buffer.clear();
    let mut next = Some(first);
    while let Some(frame) = next {
      encode_frame(&frame, &mut buffer);
      next = rx.try_recv().ok();
    }
    let write_res = match write.write_all(&buffer).await {
      Ok(()) => write.flush().await,
      Err(err) => Err(err),
    };
    if let Err(err) = write_res {
      let mut held = cause.lock().unwrap_or_else(|e| e.into_inner());
      if held.is_none() {
        *held = Some(EndCause::Ended(format!("transport write: {err}")));
      }
      drop(held);
      ended.cancel();
      break;
    }
  }
  // The peer sees the end of its input; a failure means it is gone already.
  let _ = write.shutdown().await;
}

async fn read_frames<R: AsyncRead + Send + Unpin + 'static>(
  mut reader: FramedRead<R, LengthDelimitedCodec>,
  inner: Arc<Inner>,
  incoming_tx: mpsc::Sender<IncomingStream>,
) {
  let cause = loop {
    let bytes = tokio::select! {
      next = reader.next() => next,
      () = inner.ended.cancelled() => break inner.end_cause(),
    };
    let frame = match bytes {
      Some(Ok(bytes)) => match Frame::decode(bytes) {
        Ok(frame) => frame,
        Err(e) => break EndCause::Protocol(format!("undecodable frame: {e}")),
      },
      Some(Err(e)) => break EndCause::Ended(format!("transport: {e}")),
      None => break EndCause::Ended("the peer closed the transport".into()),
    };
    if frame.stream == 0 {
      match frame.body {
        Some(frame::Body::Credit(credit)) => {
          if let Err(err) = add_credit(&inner.session_credit, credit.bytes, inner.peer_limit) {
            break EndCause::Protocol(format!("protocol error: {err}"));
          }
        }
        Some(frame::Body::Ping(ping)) => inner.send_now(
          0,
          frame::Body::Pong(rbep::Pong {
            timestamp_ms: ping.timestamp_ms,
          }),
        ),
        Some(frame::Body::Pong(_)) => inner.missed_pongs.store(0, Ordering::SeqCst),
        Some(frame::Body::Close(close)) => {
          let code = close.code();
          let msg = format!("the peer ended the session ({code:?}): {}", close.message);
          if code == rbep::StatusCode::Ok {
            break EndCause::Clean(msg);
          }
          break EndCause::Ended(msg);
        }
        other => break EndCause::Protocol(format!("unexpected frame on stream 0: {other:?}")),
      }
      continue;
    }
    if let Some(frame::Body::Open(open)) = frame.body {
      handle_incoming_open(&inner, &incoming_tx, frame.stream, open);
      continue;
    }
    let mut routes = inner.routes.lock().unwrap_or_else(|e| e.into_inner());
    match &frame.body {
      Some(frame::Body::Credit(credit)) => {
        if let Some(route) = routes.get(&frame.stream)
          && let Err(err) = add_credit(&route.credit, credit.bytes, inner.peer_limit)
        {
          break EndCause::Protocol(format!("protocol error: {err}"));
        }
      }
      Some(frame::Body::Close(_)) => {
        if let Some(route) = routes.remove(&frame.stream) {
          route.credit.close();
          let _ = route.tx.send(frame);
        }
      }
      _ => {
        // A frame for a stream already closed crossed its close.
        // It is never read, nor is a frame whose receiver is gone, so its
        // session credit comes back here, as RFC 9113 §6.9 has HTTP/2 do.
        let bytes = credited(&frame) as u64;
        let delivered = routes.get(&frame.stream).is_some_and(|route| route.tx.send(frame).is_ok());
        if !delivered && bytes > 0 {
          inner.send_now(0, frame::Body::Credit(rbep::Credit { bytes }));
        }
      }
    }
  };
  tracing::debug!(reason = cause.reason(), "endpoint session ended");
  inner.end(cause);
}

fn reject_stream(inner: &Inner, stream_id: u32, code: rbep::StatusCode, message: impl Into<String>) {
  inner.send_now(
    stream_id,
    frame::Body::Close(rbep::StreamClose {
      code: code.into(),
      message: message.into(),
    }),
  );
}

fn handle_incoming_open(inner: &Arc<Inner>, incoming_tx: &mpsc::Sender<IncomingStream>, stream_id: u32, open: rbep::StreamOpen) {
  let remote_is_odd = stream_id % 2 == 1;
  if remote_is_odd == inner.local_is_odd {
    reject_stream(inner, stream_id, rbep::StatusCode::Invalid, format!("invalid stream id {stream_id} for remote peer"));
    return;
  }
  let Some(kind) = open.kind else {
    reject_stream(inner, stream_id, rbep::StatusCode::Invalid, "StreamOpen missing kind");
    return;
  };
  if inner.incoming_rejected.load(Ordering::SeqCst) {
    reject_stream(inner, stream_id, rbep::StatusCode::Unsupported, "incoming streams are not accepted");
    return;
  }
  let (tx, rx) = mpsc::unbounded_channel();
  let credit = Arc::new(Semaphore::new(initial_stream_credit(inner.peer_limit)));
  let inserted = {
    let mut routes = inner.routes.lock().unwrap_or_else(|e| e.into_inner());
    match routes.entry(stream_id) {
      std::collections::hash_map::Entry::Vacant(entry) => {
        entry.insert(Route {
          tx,
          credit: credit.clone(),
        });
        true
      }
      std::collections::hash_map::Entry::Occupied(_) => false,
    }
  };
  if !inserted {
    reject_stream(inner, stream_id, rbep::StatusCode::Invalid, format!("stream {stream_id} is already open"));
    return;
  }
  let incoming = IncomingStream {
    id: stream_id,
    open: kind,
    stream: Stream {
      sender: StreamSender::new(stream_id, inner.clone(), credit),
      receiver: StreamReceiver::new(stream_id, inner.clone(), rx),
    },
  };
  if let Err(err) = incoming_tx.try_send(incoming) {
    // Drop the unsent IncomingStream (and its StreamReceiver) before
    // locking `routes` to avoid deadlocking with StreamReceiver::drop.
    let (code, message) = match err {
      mpsc::error::TrySendError::Full(unsent) => {
        drop(unsent);
        (rbep::StatusCode::Unavailable, "incoming stream queue full")
      }
      mpsc::error::TrySendError::Closed(unsent) => {
        drop(unsent);
        (rbep::StatusCode::Unsupported, "incoming streams are not accepted")
      }
    };
    inner.routes.lock().unwrap_or_else(|e| e.into_inner()).remove(&stream_id);
    reject_stream(inner, stream_id, code, message);
  }
}

async fn ping(inner: Arc<Inner>, ping_interval: Duration) {
  let mut interval = tokio::time::interval(ping_interval);
  interval.tick().await;
  loop {
    tokio::select! {
      _ = interval.tick() => {}
      () = inner.ended.cancelled() => return,
    }
    if inner.missed_pongs.fetch_add(1, Ordering::SeqCst) >= MISSED_PONGS {
      inner.end(EndCause::Ended(format!("{MISSED_PONGS} pings were not answered")));
      return;
    }
    inner.send_now(
      0,
      frame::Body::Ping(rbep::Ping {
        timestamp_ms: now_ms(),
      }),
    );
  }
}
