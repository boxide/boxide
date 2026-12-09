//! High-level [`Session`] handle for connecting, accepting, and opening streams.

use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use boxide_proto::rbep::v1::{self as rbep, frame};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::sync::{Semaphore, mpsc};

use crate::config::{Hello, ServerConfig};
use crate::driver::PING_INTERVAL;
use crate::error::{EndCause, SessionError};
use crate::handshake::{client_handshake, server_handshake};
use crate::state::{Inner, Route};
use crate::stream::{IncomingStream, IncomingStreams, Stream, StreamReceiver, StreamSender};
use crate::wire::initial_stream_credit;

/// A connected RBEP v1 session. Cloning shares the underlying connection so
/// exec and filesystem subsystems can open independent streams concurrently.
#[derive(Clone)]
pub struct Session {
  inner: Arc<Inner>,
}

impl Session {
  /// Sends `Hello` over `io` and waits for `Welcome`.
  pub async fn connect<IO>(io: IO, hello: Hello) -> Result<Self, SessionError>
  where
    IO: AsyncRead + AsyncWrite + Send + 'static,
  {
    Self::connect_with_ping_interval(io, hello, PING_INTERVAL).await
  }

  /// Sends `Hello` over `io` and waits for `Welcome`, using a custom keepalive
  /// ping interval.
  pub async fn connect_with_ping_interval<IO>(io: IO, hello: Hello, ping_interval: Duration) -> Result<Self, SessionError>
  where
    IO: AsyncRead + AsyncWrite + Send + 'static,
  {
    let inner = client_handshake(io, hello, ping_interval).await?;
    Ok(Self { inner })
  }

  /// Accepts an incoming RBEP v1 session on `io`, verifies the client's `Hello`,
  /// sends `Welcome`, and starts the multiplexed driver loop.
  pub async fn accept<IO>(io: IO, config: ServerConfig) -> Result<Self, SessionError>
  where
    IO: AsyncRead + AsyncWrite + Send + 'static,
  {
    Self::accept_with_ping_interval(io, config, PING_INTERVAL).await
  }

  /// Accepts an incoming RBEP v1 session on `io` using a custom keepalive
  /// ping interval.
  pub async fn accept_with_ping_interval<IO>(io: IO, config: ServerConfig, ping_interval: Duration) -> Result<Self, SessionError>
  where
    IO: AsyncRead + AsyncWrite + Send + 'static,
  {
    let inner = server_handshake(io, config, ping_interval).await?;
    Ok(Self { inner })
  }

  /// Accepts the next stream opened by the remote peer via `StreamOpen`.
  ///
  /// Symmetric with [`Session::open`]; returns `Err(SessionError)` if the
  /// session ends or incoming streams have been rejected.
  pub async fn accept_stream(&self) -> Result<IncomingStream, SessionError> {
    let mut guard = self.inner.incoming_rx.lock().await;
    if self.inner.incoming_rejected.load(Ordering::SeqCst) {
      guard.take();
      return Err(SessionError::Ended("incoming streams are not accepted".into()));
    }
    let Some(rx) = guard.as_mut() else {
      return Err(SessionError::Ended("incoming streams are not accepted".into()));
    };
    tokio::select! {
      incoming = rx.recv() => match incoming {
        Some(stream) => Ok(stream),
        None => Err(self.inner.end_error()),
      },
      () = self.inner.incoming_reject_notify.cancelled() => {
        guard.take();
        Err(SessionError::Ended("incoming streams are not accepted".into()))
      }
    }
  }

  /// Returns an [`IncomingStreams`] handle for iterating remote-opened streams.
  pub fn incoming_streams(&self) -> IncomingStreams {
    IncomingStreams::new(self.inner.clone())
  }

  /// Explicitly declines remote-opened streams. Subsequent remote `StreamOpen`
  /// frames are rejected immediately with `StatusCode::Unsupported`.
  pub fn reject_incoming_streams(&self) {
    self.inner.incoming_rejected.store(true, Ordering::SeqCst);
    self.inner.incoming_reject_notify.cancel();
    if let Ok(mut guard) = self.inner.incoming_rx.try_lock() {
      guard.take();
    }
  }

  /// Returns the negotiated `Welcome` parameters for this session.
  pub fn welcome(&self) -> &rbep::Welcome {
    &self.inner.welcome
  }

  /// Returns `true` if `capability` was granted during handshake negotiation.
  pub fn granted(&self, capability: &str) -> bool {
    self.inner.welcome.capabilities.iter().any(|c| c == capability)
  }

  /// The peer's frame limit: no outbound frame may exceed it.
  pub fn peer_frame_limit(&self) -> usize {
    self.inner.peer_limit
  }

  /// Returns `true` once the session has ended.
  pub fn is_ended(&self) -> bool {
    self.inner.is_ended()
  }

  /// Resolves when the session ends.
  ///
  /// Returns `Ok(reason)` for clean `StatusCode::Ok` shutdowns and
  /// `Err(SessionError)` for protocol, transport, or liveness failures.
  pub async fn ended(&self) -> Result<String, SessionError> {
    self.inner.ended.cancelled().await;
    self.inner.end_cause().into_ended_result()
  }

  /// Opens a stream (odd IDs for client, even IDs for server; spec §4) with `kind`.
  pub fn open(&self, kind: rbep::stream_open::Kind) -> Result<Stream, SessionError> {
    if self.is_ended() {
      return Err(self.inner.end_error());
    }
    let id = self.inner.next_stream.fetch_add(2, Ordering::SeqCst);
    let (tx, rx) = mpsc::unbounded_channel();
    let credit = Arc::new(Semaphore::new(initial_stream_credit(self.inner.peer_limit)));
    self.inner.routes.lock().unwrap_or_else(|e| e.into_inner()).insert(
      id,
      Route {
        tx,
        credit: credit.clone(),
      },
    );
    self.inner.send_now(id, frame::Body::Open(rbep::StreamOpen { kind: Some(kind) }));
    Ok(Stream {
      sender: StreamSender::new(id, self.inner.clone(), credit),
      receiver: StreamReceiver::new(id, self.inner.clone(), rx),
    })
  }

  /// Opens an exec stream starting a new command.
  pub fn open_exec(&self, start: rbep::ExecStart) -> Result<Stream, SessionError> {
    self.open(rbep::stream_open::Kind::Exec(start))
  }

  /// Opens an exec stream attaching to a held process.
  pub fn open_attach(&self, attach: rbep::ExecAttach) -> Result<Stream, SessionError> {
    self.open(rbep::stream_open::Kind::Attach(attach))
  }

  /// Opens a filesystem mount stream over the same session.
  pub fn open_fs(&self, mount: rbep::FsMount) -> Result<Stream, SessionError> {
    self.open(rbep::stream_open::Kind::Fs(mount))
  }

  /// Ends the session with a status.
  pub fn close(&self, code: rbep::StatusCode, message: &str) {
    self.inner.send_now(
      0,
      frame::Body::Close(rbep::StreamClose {
        code: code.into(),
        message: message.into(),
      }),
    );
    let cause = if code == rbep::StatusCode::Ok {
      EndCause::Clean(message.into())
    } else {
      EndCause::Ended(message.into())
    };
    self.inner.end(cause);
  }
}
