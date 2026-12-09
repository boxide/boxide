//! Multiplexed stream handles (`Stream`, `StreamSender`, `StreamReceiver`, `IncomingStream`).

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use boxide_proto::rbep::v1::{self as rbep, Frame, frame};
use prost::Message;
use tokio::sync::{Semaphore, mpsc};

use crate::error::SessionError;
use crate::state::Inner;
use crate::wire::credited;

/// A bidirectional multiplexed stream; split it with [`Stream::into_split`] to
/// send and receive from separate tasks.
#[must_use]
pub struct Stream {
  pub sender: StreamSender,
  pub receiver: StreamReceiver,
}

impl Stream {
  /// Returns the stream's wire identifier.
  pub fn id(&self) -> u32 {
    self.sender.id()
  }

  /// Splits the stream into independent send and receive halves.
  pub fn into_split(self) -> (StreamSender, StreamReceiver) {
    (self.sender, self.receiver)
  }
}

/// A stream opened by the remote peer via `StreamOpen`.
#[must_use]
pub struct IncomingStream {
  pub id: u32,
  pub open: rbep::stream_open::Kind,
  pub stream: Stream,
}

/// Handle for accepting streams opened by the remote peer.
#[must_use]
pub struct IncomingStreams {
  inner: Arc<Inner>,
}

impl IncomingStreams {
  pub(crate) fn new(inner: Arc<Inner>) -> Self {
    Self { inner }
  }

  /// Waits for the next remote-opened stream.
  ///
  /// Returns `Ok(None)` when the session closes cleanly or incoming streams are
  /// rejected, and `Err(SessionError)` if the session ends abnormally.
  pub async fn recv(&mut self) -> Result<Option<IncomingStream>, SessionError> {
    let mut guard = self.inner.incoming_rx.lock().await;
    if self.inner.incoming_rejected.load(Ordering::SeqCst) {
      guard.take();
      return Ok(None);
    }
    let Some(rx) = guard.as_mut() else {
      return Ok(None);
    };
    tokio::select! {
      incoming = rx.recv() => match incoming {
        Some(stream) => Ok(Some(stream)),
        None => {
          if self.inner.is_ended() {
            let cause = self.inner.end_cause();
            if cause.is_clean() {
              Ok(None)
            } else {
              Err(cause.into_error())
            }
          } else {
            Ok(None)
          }
        }
      },
      () = self.inner.incoming_reject_notify.cancelled() => {
        guard.take();
        Ok(None)
      }
    }
  }
}

/// Outbound half of an RBEP v1 stream.
#[must_use]
#[derive(Clone)]
pub struct StreamSender {
  id: u32,
  inner: Arc<Inner>,
  credit: Arc<Semaphore>,
}

impl StreamSender {
  pub(crate) fn new(id: u32, inner: Arc<Inner>, credit: Arc<Semaphore>) -> Self {
    Self { id, inner, credit }
  }

  pub fn id(&self) -> u32 {
    self.id
  }

  /// Sends a frame body, waiting for stream and session credit first when it
  /// carries data.
  pub async fn send(&self, body: frame::Body) -> Result<(), SessionError> {
    let stream_ended = || {
      if self.inner.is_ended() {
        self.inner.end_error()
      } else {
        SessionError::Ended(format!("stream {} closed", self.id))
      }
    };
    if self.credit.is_closed() {
      return Err(stream_ended());
    }
    let frame = Frame {
      stream: self.id,
      body: Some(body),
      extensions: HashMap::new(),
    };
    let encoded_len = frame.encoded_len();
    let bytes = credited(&frame);
    if encoded_len > self.inner.peer_limit || bytes > self.inner.peer_limit {
      return Err(SessionError::Protocol(format!(
        "frame size {encoded_len} (credited {bytes}) exceeds peer frame limit {}",
        self.inner.peer_limit
      )));
    }
    let permits = if bytes > 0 {
      let n = u32::try_from(bytes).map_err(|_| SessionError::Protocol("a frame larger than 4 GiB".into()))?;
      // Keep both permits alive until both are acquired and the frame is
      // enqueued; if cancelled mid-wait, dropping the first permit refunds
      // stream credit automatically.
      let stream_permit = tokio::select! {
        acquired = self.credit.acquire_many(n) => acquired.map_err(|_| stream_ended())?,
        () = self.inner.ended.cancelled() => return Err(self.inner.end_error()),
      };
      let session_permit = tokio::select! {
        acquired = self.inner.session_credit.acquire_many(n) => acquired.map_err(|_| self.inner.end_error())?,
        () = self.inner.ended.cancelled() => return Err(self.inner.end_error()),
      };
      Some((stream_permit, session_permit))
    } else {
      None
    };
    if self.inner.out.send(frame).is_err() {
      return Err(self.inner.end_error());
    }
    if let Some((stream_permit, session_permit)) = permits {
      stream_permit.forget();
      session_permit.forget();
    }
    Ok(())
  }

  /// Ends the stream with a status (spec §4).
  pub fn close(&self, code: rbep::StatusCode, message: &str) {
    self.credit.close();
    if self.inner.routes.lock().unwrap_or_else(|e| e.into_inner()).remove(&self.id).is_some() {
      self.inner.send_now(
        self.id,
        frame::Body::Close(rbep::StreamClose {
          code: code.into(),
          message: message.into(),
        }),
      );
    }
  }
}

/// Inbound half of an RBEP v1 stream.
#[must_use]
pub struct StreamReceiver {
  id: u32,
  inner: Arc<Inner>,
  rx: mpsc::UnboundedReceiver<Frame>,
  closed_cleanly: bool,
}

impl StreamReceiver {
  pub(crate) fn new(id: u32, inner: Arc<Inner>, rx: mpsc::UnboundedReceiver<Frame>) -> Self {
    Self {
      id,
      inner,
      rx,
      closed_cleanly: false,
    }
  }

  pub fn id(&self) -> u32 {
    self.id
  }

  /// Receives the next frame on this stream, returning its `Close` frame last.
  ///
  /// Returns `Ok(None)` after clean stream or session shutdown, and
  /// `Err(SessionError)` if the underlying session ended abnormally before the
  /// stream closed. Credit for data frames is returned as they are consumed
  /// (spec §4).
  // A frame's session credit comes back exactly once: here, in `Drop` if the
  // frame is still queued, or in `read_frames` if no receiver takes it.
  // Credit that never comes back stops the whole session.
  pub async fn recv(&mut self) -> Result<Option<Frame>, SessionError> {
    match self.rx.recv().await {
      Some(frame) => {
        if matches!(frame.body, Some(frame::Body::Close(_))) {
          self.closed_cleanly = true;
        }
        let bytes = credited(&frame) as u64;
        if bytes > 0 {
          self.inner.send_now(self.id, frame::Body::Credit(rbep::Credit { bytes }));
          self.inner.send_now(0, frame::Body::Credit(rbep::Credit { bytes }));
        }
        Ok(Some(frame))
      }
      None => {
        if self.closed_cleanly {
          return Ok(None);
        }
        if self.inner.is_ended() {
          let cause = self.inner.end_cause();
          if cause.is_clean() {
            Ok(None)
          } else {
            Err(cause.into_error())
          }
        } else {
          Ok(None)
        }
      }
    }
  }

  /// Why the session ended, once it did.
  pub fn session_reason(&self) -> Option<String> {
    self.inner.is_ended().then(|| self.inner.reason())
  }
}

impl Drop for StreamReceiver {
  fn drop(&mut self) {
    // `read_frames` sends only under the routes lock, so while it is held
    // `try_recv` sees every sent frame and later sends fail.
    let _routes = self.inner.routes.lock().unwrap_or_else(|e| e.into_inner());
    self.rx.close();
    let mut bytes = 0u64;
    while let Ok(frame) = self.rx.try_recv() {
      bytes += credited(&frame) as u64;
    }
    if bytes > 0 {
      self.inner.send_now(0, frame::Body::Credit(rbep::Credit { bytes }));
    }
  }
}
