//! Full-duplex RBEP v1 session multiplexer (client and server): handshake,
//! bidirectional stream multiplexing, credit-based flow control, and liveness
//! over any `AsyncRead + AsyncWrite` byte transport (big-endian `u32` length
//! prefix before each `Frame`).

use std::collections::HashMap;
use std::sync::atomic::{AtomicU32, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use boxide_proto::RBEP_PROTOCOL_VERSION;
use boxide_proto::rbep::v1::{self as rbep, Frame, frame};
use futures_util::StreamExt;
use prost::Message;
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt};
use tokio::sync::{Semaphore, mpsc};
use tokio_util::codec::{FramedRead, LengthDelimitedCodec};
use tokio_util::sync::CancellationToken;

/// The frame limit every peer accepts, and what a `max_frame_bytes` of 0 means.
pub const MIN_FRAME_BYTES: usize = 1 << 20;
/// The default largest frame this client accepts. File replies are at most this.
pub const OWN_FRAME_BYTES: usize = 16 << 20;
/// Default liveness ping interval (RBEP spec §4).
const PING_INTERVAL: Duration = Duration::from_secs(15);
/// Consecutive unanswered pings before the session is ended.
const MISSED_PONGS: usize = 3;
/// Bounded buffer size for remote-opened [`IncomingStream`]s.
const INCOMING_STREAM_BUFFER: usize = 64;

/// Standard RBEP v1 capabilities covering exec and writable host filesystem mounts.
pub const DEFAULT_CAPABILITIES: &[&str] = &[
  "exec",
  "exec.pty",
  "exec.pgroup",
  "exec.signals.posix",
  "fs",
  "fs.write",
  "fs.symlink",
  "fs.symlink-dangling",
  "fs.link",
  "fs.prefetch-tree",
  "fs.mode-bits",
  "fs.case-sensitive",
  "fs.unlink-open",
  "fs.rename-replace-open",
  "fs.watch",
];

#[derive(Debug, thiserror::Error)]
pub enum SessionError {
  #[error("endpoint transport: {0}")]
  Io(#[from] std::io::Error),
  #[error("endpoint frame: {0}")]
  Decode(#[from] prost::DecodeError),
  #[error("the endpoint refused the session ({code:?}): {message}")]
  Refused {
    code: rbep::StatusCode,
    message: String,
  },
  #[error("the endpoint session ended: {0}")]
  Ended(String),
  #[error("endpoint protocol: {0}")]
  Protocol(String),
}

/// Parameters sent in the client's `Hello` frame.
#[derive(Debug, Clone, Default)]
pub struct Hello {
  pub capabilities: Vec<String>,
  pub extensions: Vec<String>,
  pub token: Vec<u8>,
  /// Optional client implementation metadata; defaults to `boxide` and crate version.
  pub implementation: Option<rbep::Implementation>,
  /// Optional largest encoded frame size accepted by this client; defaults to [`OWN_FRAME_BYTES`].
  pub max_frame_bytes: Option<usize>,
}

/// Configuration for accepting an RBEP v1 session via [`Session::accept`].
#[derive(Debug, Clone)]
pub struct ServerConfig {
  /// Optional server implementation metadata; defaults to `boxide` and crate version.
  pub implementation: Option<rbep::Implementation>,
  /// Capabilities offered by this server; intersecting client capabilities are granted.
  pub capabilities: Vec<String>,
  /// Extension keys supported by this server; intersecting client extensions are granted.
  pub extensions: Vec<String>,
  /// Optional expected session token; if set, mismatches are refused with `Permission`.
  pub expected_token: Option<Vec<u8>>,
  /// Largest encoded frame size accepted by this server (`0` means [`MIN_FRAME_BYTES`]).
  pub max_frame_bytes: u32,
  /// Grace period (ms) after `TERM` before ending a process tree.
  pub term_grace_ms: u32,
  /// How long (ms) a held process outlives its session (`exec.hold`).
  pub hold_ms: u32,
  /// Maximum buffered output bytes kept for replay (`exec.hold`).
  pub hold_buffer_bytes: u64,
}

impl Default for ServerConfig {
  fn default() -> Self {
    Self {
      implementation: None,
      capabilities: DEFAULT_CAPABILITIES.iter().map(|cap| (*cap).to_owned()).collect(),
      extensions: Vec::new(),
      expected_token: None,
      max_frame_bytes: OWN_FRAME_BYTES as u32,
      term_grace_ms: 5_000,
      hold_ms: 0,
      hold_buffer_bytes: 0,
    }
  }
}

impl ServerConfig {
  pub fn with_implementation(mut self, implementation: rbep::Implementation) -> Self {
    self.implementation = Some(implementation);
    self
  }

  pub fn with_capabilities(mut self, capabilities: Vec<String>) -> Self {
    self.capabilities = capabilities;
    self
  }

  pub fn with_extensions(mut self, extensions: Vec<String>) -> Self {
    self.extensions = extensions;
    self
  }

  pub fn with_expected_token(mut self, token: Vec<u8>) -> Self {
    self.expected_token = Some(token);
    self
  }

  pub fn with_max_frame_bytes(mut self, max_frame_bytes: u32) -> Self {
    self.max_frame_bytes = max_frame_bytes;
    self
  }

  pub fn with_term_grace_ms(mut self, term_grace_ms: u32) -> Self {
    self.term_grace_ms = term_grace_ms;
    self
  }

  pub fn with_hold_ms(mut self, hold_ms: u32) -> Self {
    self.hold_ms = hold_ms;
    self
  }

  pub fn with_hold_buffer_bytes(mut self, hold_buffer_bytes: u64) -> Self {
    self.hold_buffer_bytes = hold_buffer_bytes;
    self
  }
}

/// A stream opened by the remote peer via `StreamOpen`.
pub struct IncomingStream {
  pub id: u32,
  pub open: rbep::stream_open::Kind,
  pub stream: Stream,
}

/// Creates a length-delimited codec for the RBEP v1 byte-stream binding
/// (big-endian `u32` length prefix).
pub fn new_frame_codec(max_frame_bytes: usize) -> LengthDelimitedCodec {
  LengthDelimitedCodec::builder().big_endian().length_field_type::<u32>().max_frame_length(max_frame_bytes.max(MIN_FRAME_BYTES)).new_codec()
}

/// Appends a length-prefixed `Frame` (big-endian `u32` length + protobuf payload)
/// to `buffer`.
pub fn encode_frame(frame: &Frame, buffer: &mut Vec<u8>) {
  let length = frame.encoded_len();
  buffer.extend_from_slice(&(length as u32).to_be_bytes());
  // Encoding into a Vec cannot fail for lack of room.
  let _ = frame.encode(buffer);
}

/// The frame limit a peer stated, with 0 read as the minimum.
fn limit(stated: u32) -> usize {
  (stated as usize).max(MIN_FRAME_BYTES)
}

// Each stream starts with credit equal to the receiver's frame limit so a single
// maximum-sized file response can always be sent without splitting; the session
// window starts at twice that.
fn initial_stream_credit(receiver_limit: usize) -> usize {
  receiver_limit
}

fn initial_session_credit(receiver_limit: usize) -> usize {
  2 * receiver_limit
}

fn now_ms() -> i64 {
  SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_millis() as i64).unwrap_or(0)
}

fn intersect_strings(requested: &[String], offered: &[String]) -> Vec<String> {
  let mut granted = Vec::new();
  for item in requested {
    if offered.iter().any(|o| o == item) && !granted.iter().any(|g| g == item) {
      granted.push(item.clone());
    }
  }
  granted
}

/// Bytes a frame counts against flow-control credit (RBEP spec §4).
pub fn credited(frame: &Frame) -> usize {
  match &frame.body {
    Some(frame::Body::ExecInput(input)) => match &input.body {
      Some(rbep::exec_input::Body::Stdin(bytes)) => bytes.len(),
      _ => 0,
    },
    Some(frame::Body::ExecOutput(output)) => match &output.body {
      Some(rbep::exec_output::Body::Stdout(bytes) | rbep::exec_output::Body::Stderr(bytes)) => bytes.len(),
      _ => 0,
    },
    // The request or response itself, not the frame around it.
    Some(frame::Body::FsRequest(request)) => request.encoded_len(),
    Some(frame::Body::FsResponse(response)) => response.encoded_len(),
    _ => 0,
  }
}

/// Upper bound on permits a peer's `Credit` frames may accumulate on a single
/// semaphore, preventing `Semaphore::add_permits` panics on untrusted input.
fn add_credit(sem: &Semaphore, bytes: u64, peer_limit: usize) -> Result<(), String> {
  let max_permits = peer_limit.saturating_mul(8).min(usize::MAX >> 4).min(Semaphore::MAX_PERMITS);
  let Ok(n) = usize::try_from(bytes) else {
    return Err(format!("credit overflow: {bytes} bytes exceeds platform limit"));
  };
  if n > max_permits || sem.available_permits().saturating_add(n) > max_permits {
    return Err(format!("credit overflow: {bytes} bytes exceeds safe window limit {max_permits}"));
  }
  sem.add_permits(n);
  Ok(())
}

/// One stream's delivery and its send credit.
struct Route {
  tx: mpsc::UnboundedSender<Frame>,
  credit: Arc<Semaphore>,
}

struct Inner {
  out: mpsc::UnboundedSender<Frame>,
  routes: Mutex<HashMap<u32, Route>>,
  next_stream: AtomicU32,
  local_is_odd: bool,
  welcome: rbep::Welcome,
  session_credit: Arc<Semaphore>,
  peer_limit: usize,
  ended: CancellationToken,
  reason: Arc<Mutex<Option<String>>>,
  missed_pongs: AtomicUsize,
  incoming_rx: Mutex<Option<mpsc::Receiver<IncomingStream>>>,
}

impl Inner {
  fn send_now(&self, stream: u32, body: frame::Body) {
    // The writer is gone once the session ended; a late frame has nowhere to go.
    let _ = self.out.send(Frame {
      stream,
      body: Some(body),
      extensions: HashMap::new(),
    });
  }

  fn end(&self, reason: String) {
    let mut held = self.reason.lock().unwrap_or_else(|e| e.into_inner());
    if held.is_none() {
      *held = Some(reason);
    }
    drop(held);
    self.ended.cancel();
    self.routes.lock().unwrap_or_else(|e| e.into_inner()).clear();
    self.session_credit.close();
  }

  fn reason(&self) -> String {
    self.reason.lock().unwrap_or_else(|e| e.into_inner()).clone().unwrap_or_else(|| "ended".into())
  }
}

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
    let own_frame_bytes = hello.max_frame_bytes.unwrap_or(OWN_FRAME_BYTES).max(MIN_FRAME_BYTES);
    let (read, write) = tokio::io::split(io);
    let mut reader = FramedRead::new(read, new_frame_codec(own_frame_bytes));
    let (out, out_rx) = mpsc::unbounded_channel::<Frame>();
    let ended = CancellationToken::new();
    let reason = Arc::new(Mutex::new(None));
    tokio::spawn(write_frames(write, out_rx, ended.clone(), reason.clone()));

    let implementation = hello.implementation.unwrap_or_else(|| rbep::Implementation {
      name: "boxide".into(),
      version: env!("CARGO_PKG_VERSION").into(),
    });

    let _ = out.send(Frame {
      stream: 0,
      body: Some(frame::Body::Hello(rbep::Hello {
        versions: vec![rbep::Version {
          major: RBEP_PROTOCOL_VERSION.0,
          minor: RBEP_PROTOCOL_VERSION.1,
        }],
        implementation: Some(implementation),
        capabilities: hello.capabilities,
        extensions: hello.extensions,
        token: hello.token,
        max_frame_bytes: own_frame_bytes as u32,
      })),
      extensions: HashMap::new(),
    });

    let first = match reader.next().await {
      Some(bytes) => Frame::decode(bytes?)?,
      None => {
        ended.cancel();
        return Err(SessionError::Ended("the server closed the transport before Welcome".into()));
      }
    };
    let welcome = match first.body {
      Some(frame::Body::Welcome(welcome)) if first.stream == 0 => welcome,
      Some(frame::Body::Close(close)) => {
        ended.cancel();
        return Err(SessionError::Refused {
          code: close.code(),
          message: close.message,
        });
      }
      other => {
        ended.cancel();
        return Err(SessionError::Protocol(format!("expected Welcome, got {other:?}")));
      }
    };
    let peer_limit = limit(welcome.max_frame_bytes);
    let inner = start_driver(reader, out, ended, reason, welcome, peer_limit, true, ping_interval);
    Ok(Self { inner })
  }

  /// Accepts an incoming RBEP v1 session on `io`, verifies the client's `Hello`,
  /// sends `Welcome`, and starts the multiplexed driver loop.
  pub async fn accept<T>(io: T, config: ServerConfig) -> Result<Arc<Self>, SessionError>
  where
    T: AsyncRead + AsyncWrite + Unpin + Send + 'static,
  {
    Self::accept_with_ping_interval(io, config, PING_INTERVAL).await
  }

  /// Accepts an incoming RBEP v1 session on `io` using a custom keepalive
  /// ping interval.
  pub async fn accept_with_ping_interval<T>(io: T, config: ServerConfig, ping_interval: Duration) -> Result<Arc<Self>, SessionError>
  where
    T: AsyncRead + AsyncWrite + Unpin + Send + 'static,
  {
    let own_frame_bytes = limit(config.max_frame_bytes);
    let (read, write) = tokio::io::split(io);
    let mut reader = FramedRead::new(read, new_frame_codec(own_frame_bytes));
    let (out, out_rx) = mpsc::unbounded_channel::<Frame>();
    let ended = CancellationToken::new();
    let reason = Arc::new(Mutex::new(None));
    tokio::spawn(write_frames(write, out_rx, ended.clone(), reason.clone()));

    let refuse = |code: rbep::StatusCode, message: String| {
      let _ = out.send(Frame {
        stream: 0,
        body: Some(frame::Body::Close(rbep::StreamClose {
          code: code.into(),
          message: message.clone(),
        })),
        extensions: HashMap::new(),
      });
      ended.cancel();
      SessionError::Refused { code, message }
    };

    let first = match reader.next().await {
      Some(bytes) => Frame::decode(bytes?)?,
      None => {
        ended.cancel();
        return Err(SessionError::Ended("the client closed the transport before Hello".into()));
      }
    };
    let hello = match first.body {
      Some(frame::Body::Hello(hello)) if first.stream == 0 => hello,
      other => {
        let message = format!("expected Hello on stream 0, got {other:?}");
        let _ = refuse(rbep::StatusCode::Invalid, message.clone());
        return Err(SessionError::Protocol(message));
      }
    };

    let Some(negotiated_minor) =
      hello.versions.iter().find(|v| v.major == RBEP_PROTOCOL_VERSION.0).map(|v| v.minor.min(RBEP_PROTOCOL_VERSION.1))
    else {
      return Err(refuse(rbep::StatusCode::Unsupported, format!("unsupported protocol versions: {:?}", hello.versions)));
    };

    if let Some(expected) = &config.expected_token
      && hello.token != *expected
    {
      return Err(refuse(rbep::StatusCode::Permission, "invalid session token".into()));
    }

    let capabilities = intersect_strings(&hello.capabilities, &config.capabilities);
    let extensions = intersect_strings(&hello.extensions, &config.extensions);
    let implementation = config.implementation.unwrap_or_else(|| rbep::Implementation {
      name: "boxide".into(),
      version: env!("CARGO_PKG_VERSION").into(),
    });
    let welcome = rbep::Welcome {
      version: Some(rbep::Version {
        major: RBEP_PROTOCOL_VERSION.0,
        minor: negotiated_minor,
      }),
      implementation: Some(implementation),
      capabilities,
      extensions,
      term_grace_ms: config.term_grace_ms,
      hold_ms: config.hold_ms,
      hold_buffer_bytes: config.hold_buffer_bytes,
      max_frame_bytes: own_frame_bytes as u32,
    };

    let _ = out.send(Frame {
      stream: 0,
      body: Some(frame::Body::Welcome(welcome.clone())),
      extensions: HashMap::new(),
    });

    let peer_limit = limit(hello.max_frame_bytes);
    let inner = start_driver(reader, out, ended, reason, welcome, peer_limit, false, ping_interval);
    Ok(Arc::new(Self { inner }))
  }

  /// Takes the receiver for streams opened by the remote peer via `StreamOpen`.
  ///
  /// Returns `Some` at most once per session. If the returned receiver is
  /// dropped, subsequent remote `StreamOpen` frames are rejected with
  /// `StatusCode::Unsupported`; if the bounded queue is full, they are
  /// rejected with `StatusCode::Unavailable`.
  pub fn take_incoming_streams(&self) -> Option<mpsc::Receiver<IncomingStream>> {
    self.inner.incoming_rx.lock().unwrap_or_else(|e| e.into_inner()).take()
  }

  /// Explicitly declines remote-opened streams by dropping the incoming
  /// stream receiver. Subsequent remote `StreamOpen` frames are rejected
  /// immediately with `StatusCode::Unsupported`.
  pub fn reject_incoming_streams(&self) {
    drop(self.take_incoming_streams());
  }

  pub fn welcome(&self) -> &rbep::Welcome {
    &self.inner.welcome
  }

  pub fn granted(&self, capability: &str) -> bool {
    self.inner.welcome.capabilities.iter().any(|c| c == capability)
  }

  /// The server's frame limit: no frame this client sends may exceed it.
  pub fn peer_frame_limit(&self) -> usize {
    self.inner.peer_limit
  }

  pub fn is_ended(&self) -> bool {
    self.inner.ended.is_cancelled()
  }

  /// Resolves when the session ends and returns the shutdown reason.
  pub async fn ended(&self) -> String {
    self.inner.ended.cancelled().await;
    self.inner.reason()
  }

  /// Opens a stream (odd IDs for client, even IDs for server; spec §4) with `kind`.
  pub fn open(&self, kind: rbep::stream_open::Kind) -> Result<Stream, SessionError> {
    if self.is_ended() {
      return Err(SessionError::Ended(self.inner.reason()));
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
      sender: StreamSender {
        id,
        inner: self.inner.clone(),
        credit,
      },
      receiver: StreamReceiver {
        id,
        inner: self.inner.clone(),
        rx,
      },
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
    self.inner.end(message.into());
  }
}

/// A client stream; split it to send and receive from separate tasks.
pub struct Stream {
  pub sender: StreamSender,
  pub receiver: StreamReceiver,
}

#[derive(Clone)]
pub struct StreamSender {
  id: u32,
  inner: Arc<Inner>,
  credit: Arc<Semaphore>,
}

impl StreamSender {
  pub fn id(&self) -> u32 {
    self.id
  }

  /// Sends a frame body, waiting for stream and session credit first when it
  /// carries data.
  pub async fn send(&self, body: frame::Body) -> Result<(), SessionError> {
    let stream_ended = || {
      if self.inner.ended.is_cancelled() {
        SessionError::Ended(self.inner.reason())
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
        () = self.inner.ended.cancelled() => return Err(SessionError::Ended(self.inner.reason())),
      };
      let session_permit = tokio::select! {
        acquired = self.inner.session_credit.acquire_many(n) => acquired.map_err(|_| SessionError::Ended(self.inner.reason()))?,
        () = self.inner.ended.cancelled() => return Err(SessionError::Ended(self.inner.reason())),
      };
      Some((stream_permit, session_permit))
    } else {
      None
    };
    if self.inner.out.send(frame).is_err() {
      return Err(SessionError::Ended(self.inner.reason()));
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

pub struct StreamReceiver {
  id: u32,
  inner: Arc<Inner>,
  rx: mpsc::UnboundedReceiver<Frame>,
}

impl StreamReceiver {
  pub fn id(&self) -> u32 {
    self.id
  }

  /// The next frame on this stream, its `Close` last; `None` after that or
  /// when the session ends. Credit for a data frame is returned as it is
  /// taken (spec §4).
  // A frame's session credit comes back exactly once: here, in `Drop` if the
  // frame is still queued, or in `read_frames` if no receiver takes it.
  // Credit that never comes back stops the whole session.
  pub async fn recv(&mut self) -> Option<Frame> {
    let frame = self.rx.recv().await?;
    let bytes = credited(&frame) as u64;
    if bytes > 0 {
      self.inner.send_now(self.id, frame::Body::Credit(rbep::Credit { bytes }));
      self.inner.send_now(0, frame::Body::Credit(rbep::Credit { bytes }));
    }
    Some(frame)
  }

  /// Why the session ended, once it did.
  pub fn session_reason(&self) -> Option<String> {
    self.inner.ended.is_cancelled().then(|| self.inner.reason())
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

#[allow(clippy::too_many_arguments)]
fn start_driver<R>(
  reader: FramedRead<R, LengthDelimitedCodec>,
  out: mpsc::UnboundedSender<Frame>,
  ended: CancellationToken,
  reason: Arc<Mutex<Option<String>>>,
  welcome: rbep::Welcome,
  peer_limit: usize,
  local_is_odd: bool,
  ping_interval: Duration,
) -> Arc<Inner>
where
  R: AsyncRead + Send + Unpin + 'static,
{
  let (incoming_tx, incoming_rx) = mpsc::channel(INCOMING_STREAM_BUFFER);
  let inner = Arc::new(Inner {
    out,
    routes: Mutex::new(HashMap::new()),
    next_stream: AtomicU32::new(if local_is_odd { 1 } else { 2 }),
    local_is_odd,
    welcome,
    session_credit: Arc::new(Semaphore::new(initial_session_credit(peer_limit))),
    peer_limit,
    ended,
    reason,
    missed_pongs: AtomicUsize::new(0),
    incoming_rx: Mutex::new(Some(incoming_rx)),
  });
  tokio::spawn(read_frames(reader, inner.clone(), incoming_tx));
  tokio::spawn(ping(inner.clone(), ping_interval));
  inner
}

/// Writes queued frames, batching all queued frames into one write.
async fn write_frames<W: AsyncWrite + Send + Unpin + 'static>(
  mut write: W,
  mut rx: mpsc::UnboundedReceiver<Frame>,
  ended: CancellationToken,
  reason: Arc<Mutex<Option<String>>>,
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
      let mut held = reason.lock().unwrap_or_else(|e| e.into_inner());
      if held.is_none() {
        *held = Some(format!("transport write: {err}"));
      }
      drop(held);
      ended.cancel();
      break;
    }
  }
  // The server sees the end of its input; a failure means it is gone already.
  let _ = write.shutdown().await;
}

async fn read_frames<R: AsyncRead + Send + Unpin + 'static>(
  mut reader: FramedRead<R, LengthDelimitedCodec>,
  inner: Arc<Inner>,
  incoming_tx: mpsc::Sender<IncomingStream>,
) {
  let reason = loop {
    let bytes = tokio::select! {
      next = reader.next() => next,
      () = inner.ended.cancelled() => break inner.reason(),
    };
    let frame = match bytes {
      Some(Ok(bytes)) => match Frame::decode(bytes) {
        Ok(frame) => frame,
        Err(e) => break format!("undecodable frame: {e}"),
      },
      Some(Err(e)) => break format!("transport: {e}"),
      None => break "the peer closed the transport".into(),
    };
    if frame.stream == 0 {
      match frame.body {
        Some(frame::Body::Credit(credit)) => {
          if let Err(err) = add_credit(&inner.session_credit, credit.bytes, inner.peer_limit) {
            break format!("protocol error: {err}");
          }
        }
        Some(frame::Body::Ping(ping)) => inner.send_now(
          0,
          frame::Body::Pong(rbep::Pong {
            timestamp_ms: ping.timestamp_ms,
          }),
        ),
        Some(frame::Body::Pong(_)) => inner.missed_pongs.store(0, Ordering::SeqCst),
        Some(frame::Body::Close(close)) => break format!("the peer ended the session ({:?}): {}", close.code(), close.message),
        other => break format!("unexpected frame on stream 0: {other:?}"),
      }
      continue;
    }
    if let Some(frame::Body::Open(open)) = frame.body {
      let remote_is_odd = frame.stream % 2 == 1;
      if remote_is_odd == inner.local_is_odd {
        inner.send_now(
          frame.stream,
          frame::Body::Close(rbep::StreamClose {
            code: rbep::StatusCode::Invalid.into(),
            message: format!("invalid stream id {} for remote peer", frame.stream),
          }),
        );
        continue;
      }
      let Some(kind) = open.kind else {
        inner.send_now(
          frame.stream,
          frame::Body::Close(rbep::StreamClose {
            code: rbep::StatusCode::Invalid.into(),
            message: "StreamOpen missing kind".into(),
          }),
        );
        continue;
      };
      let (tx, rx) = mpsc::unbounded_channel();
      let credit = Arc::new(Semaphore::new(initial_stream_credit(inner.peer_limit)));
      let inserted = {
        let mut routes = inner.routes.lock().unwrap_or_else(|e| e.into_inner());
        if let std::collections::hash_map::Entry::Vacant(entry) = routes.entry(frame.stream) {
          entry.insert(Route {
            tx,
            credit: credit.clone(),
          });
          true
        } else {
          false
        }
      };
      if !inserted {
        inner.send_now(
          frame.stream,
          frame::Body::Close(rbep::StreamClose {
            code: rbep::StatusCode::Invalid.into(),
            message: format!("stream {} is already open", frame.stream),
          }),
        );
        continue;
      }
      let incoming = IncomingStream {
        id: frame.stream,
        open: kind,
        stream: Stream {
          sender: StreamSender {
            id: frame.stream,
            inner: inner.clone(),
            credit,
          },
          receiver: StreamReceiver {
            id: frame.stream,
            inner: inner.clone(),
            rx,
          },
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
        inner.routes.lock().unwrap_or_else(|e| e.into_inner()).remove(&frame.stream);
        inner.send_now(
          frame.stream,
          frame::Body::Close(rbep::StreamClose {
            code: code.into(),
            message: message.into(),
          }),
        );
      }
      continue;
    }
    let mut routes = inner.routes.lock().unwrap_or_else(|e| e.into_inner());
    match &frame.body {
      Some(frame::Body::Credit(credit)) => {
        if let Some(route) = routes.get(&frame.stream)
          && let Err(err) = add_credit(&route.credit, credit.bytes, inner.peer_limit)
        {
          break format!("protocol error: {err}");
        }
      }
      Some(frame::Body::Close(_)) => {
        if let Some(route) = routes.remove(&frame.stream) {
          route.credit.close();
          let _ = route.tx.send(frame);
        }
      }
      _ => {
        // A frame for a stream this client already closed crossed its close.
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
  tracing::debug!(%reason, "endpoint session ended");
  inner.end(reason);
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
      inner.end(format!("{MISSED_PONGS} pings were not answered"));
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

#[cfg(test)]
#[path = "session_test.rs"]
mod tests;
