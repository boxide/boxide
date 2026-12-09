//! RBEP v1 framed flow-controlled session multiplexer.
//!
//! Provides a transport-agnostic RBEP v1 session over any `AsyncRead + AsyncWrite`
//! byte stream (big-endian `u32` length-prefixed `rbep.v1.Frame`), with
//! `Hello`/`Welcome` handshake, concurrent `Exec` and `Fs` stream multiplexing,
//! per-stream and session-level `Credit` flow control, `Ping`/`Pong` liveness,
//! and `StreamClose` teardown.

#![warn(unreachable_pub)]

pub mod session;

pub use session::{
  DEFAULT_CAPABILITIES, Hello, IncomingStream, MIN_FRAME_BYTES, OWN_FRAME_BYTES, ServerConfig, Session, SessionError, Stream,
  StreamReceiver, StreamSender, credited, encode_frame, new_frame_codec,
};
