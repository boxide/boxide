//! Client and server `Hello`/`Welcome` handshake negotiation.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use boxide_proto::RBEP_PROTOCOL_VERSION;
use boxide_proto::rbep::v1::{self as rbep, Frame, frame};
use futures_util::StreamExt;
use prost::Message;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::sync::mpsc;
use tokio_util::codec::FramedRead;
use tokio_util::sync::CancellationToken;

use crate::config::{Hello, ServerConfig};
use crate::driver::{start_driver, write_frames};
use crate::error::SessionError;
use crate::state::Inner;
use crate::wire::{MIN_FRAME_BYTES, OWN_FRAME_BYTES, limit, new_frame_codec};

fn intersect_strings(requested: &[String], offered: &[String]) -> Vec<String> {
  let mut granted = Vec::new();
  for item in requested {
    if offered.iter().any(|o| o == item) && !granted.iter().any(|g| g == item) {
      granted.push(item.clone());
    }
  }
  granted
}

/// Runs the client side of the RBEP v1 handshake and starts the background driver.
pub(crate) async fn client_handshake<IO>(io: IO, hello: Hello, ping_interval: Duration) -> Result<Arc<Inner>, SessionError>
where
  IO: AsyncRead + AsyncWrite + Send + 'static,
{
  let own_frame_bytes = hello.max_frame_bytes.unwrap_or(OWN_FRAME_BYTES).max(MIN_FRAME_BYTES);
  let (read, write) = tokio::io::split(io);
  let mut reader = FramedRead::new(read, new_frame_codec(own_frame_bytes));
  let (out, out_rx) = mpsc::unbounded_channel::<Frame>();
  let ended = CancellationToken::new();
  let cause = Arc::new(Mutex::new(None));
  tokio::spawn(write_frames(write, out_rx, ended.clone(), cause.clone()));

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
  Ok(start_driver(reader, out, ended, cause, welcome, peer_limit, true, ping_interval))
}

/// Runs the server side of the RBEP v1 handshake and starts the background driver.
pub(crate) async fn server_handshake<IO>(io: IO, config: ServerConfig, ping_interval: Duration) -> Result<Arc<Inner>, SessionError>
where
  IO: AsyncRead + AsyncWrite + Send + 'static,
{
  let own_frame_bytes = limit(config.max_frame_bytes);
  let (read, write) = tokio::io::split(io);
  let mut reader = FramedRead::new(read, new_frame_codec(own_frame_bytes));
  let (out, out_rx) = mpsc::unbounded_channel::<Frame>();
  let ended = CancellationToken::new();
  let cause = Arc::new(Mutex::new(None));
  tokio::spawn(write_frames(write, out_rx, ended.clone(), cause.clone()));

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
  Ok(start_driver(reader, out, ended, cause, welcome, peer_limit, false, ping_interval))
}
