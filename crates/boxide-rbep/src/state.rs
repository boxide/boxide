//! Shared mutable session state and per-stream routing entries.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicUsize};
use std::sync::{Arc, Mutex};

use boxide_proto::rbep::v1::{self as rbep, Frame, frame};
use tokio::sync::{Semaphore, mpsc};
use tokio_util::sync::CancellationToken;

use crate::error::{EndCause, SessionError};
use crate::stream::IncomingStream;

/// One stream's delivery channel and its send credit semaphore.
pub(crate) struct Route {
  pub(crate) tx: mpsc::UnboundedSender<Frame>,
  pub(crate) credit: Arc<Semaphore>,
}

/// Shared state owned by [`Session`](crate::Session), its streams, and its
/// background driver tasks.
pub(crate) struct Inner {
  pub(crate) out: mpsc::UnboundedSender<Frame>,
  pub(crate) routes: Mutex<HashMap<u32, Route>>,
  pub(crate) next_stream: AtomicU32,
  pub(crate) local_is_odd: bool,
  pub(crate) welcome: rbep::Welcome,
  pub(crate) session_credit: Arc<Semaphore>,
  pub(crate) peer_limit: usize,
  pub(crate) ended: CancellationToken,
  pub(crate) cause: Arc<Mutex<Option<EndCause>>>,
  pub(crate) missed_pongs: AtomicUsize,
  pub(crate) incoming_rx: tokio::sync::Mutex<Option<mpsc::Receiver<IncomingStream>>>,
  pub(crate) incoming_rejected: AtomicBool,
  pub(crate) incoming_reject_notify: CancellationToken,
}

impl Inner {
  pub(crate) fn send_now(&self, stream: u32, body: frame::Body) {
    // The writer is gone once the session ended; a late frame has nowhere to go.
    let _ = self.out.send(Frame {
      stream,
      body: Some(body),
      extensions: HashMap::new(),
    });
  }

  pub(crate) fn end(&self, cause: EndCause) {
    let mut held = self.cause.lock().unwrap_or_else(|e| e.into_inner());
    if held.is_none() {
      *held = Some(cause);
    }
    drop(held);
    self.ended.cancel();
    self.routes.lock().unwrap_or_else(|e| e.into_inner()).clear();
    self.session_credit.close();
  }

  pub(crate) fn end_cause(&self) -> EndCause {
    self
      .cause
      .lock()
      .unwrap_or_else(|e| e.into_inner())
      .clone()
      .unwrap_or_else(|| EndCause::Ended("ended".into()))
  }

  pub(crate) fn end_error(&self) -> SessionError {
    self.end_cause().into_error()
  }

  pub(crate) fn reason(&self) -> String {
    self.end_cause().reason().to_owned()
  }

  pub(crate) fn is_ended(&self) -> bool {
    self.ended.is_cancelled()
  }
}
