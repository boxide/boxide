//! RBEP v1 framed, flow-controlled session multiplexer.
//!
//! `boxide-rbep` implements the transport-agnostic RBEP v1 session layer over any
//! `AsyncRead + AsyncWrite` byte stream (big-endian `u32` length-prefixed
//! `rbep.v1.Frame`).
//!
//! # Primary Entry Points
//!
//! - [`Session::connect`] / [`Session::accept`]: perform the `Hello`/`Welcome`
//!   handshake using [`Hello`] and [`ServerConfig`], then spawn the background
//!   frame reader, batched writer, and `Ping`/`Pong` liveness tasks.
//! - [`Session::open_exec`], [`Session::open_attach`], [`Session::open_fs`], and
//!   [`Session::open`]: open outbound multiplexed [`Stream`]s (odd IDs on clients,
//!   even IDs on servers).
//! - [`Session::accept_stream`] / [`Session::incoming_streams`]: accept
//!   remote-opened [`IncomingStream`]s (or decline them with
//!   [`Session::reject_incoming_streams`]).
//! - [`Stream::into_split`]: split a stream into [`StreamSender`] and
//!   [`StreamReceiver`] with automatic per-stream and session-level `Credit`
//!   flow control.
//! - [`SessionError`]: structured transport, decode, refusal, protocol, and
//!   terminal-shutdown errors.
//!
//! # Example
//!
//! ```rust,no_run
//! use boxide_proto::rbep::v1::{self as rbep, frame};
//! use boxide_rbep::{Hello, ServerConfig, Session, SessionError};
//!
//! # async fn run() -> Result<(), SessionError> {
//! let (client_io, server_io) = tokio::io::duplex(64 * 1024);
//!
//! let server_cfg = ServerConfig::new().with_capabilities(vec!["exec".into()]);
//! let hello = Hello::new().with_capabilities(vec!["exec".into()]);
//!
//! let (client, server) = tokio::try_join!(
//!   Session::connect(client_io, hello),
//!   Session::accept(server_io, server_cfg),
//! )?;
//!
//! let stream = client.open_exec(rbep::ExecStart {
//!   argv: vec!["echo".into(), "hello".into()],
//!   ..Default::default()
//! })?;
//! let (sender, mut receiver) = stream.into_split();
//!
//! let incoming = server.accept_stream().await?;
//! incoming.stream.sender.close(rbep::StatusCode::Ok, "done");
//!
//! sender.close(rbep::StatusCode::Ok, "done");
//! while let Some(_frame) = receiver.recv().await? {}
//! client.close(rbep::StatusCode::Ok, "bye");
//! # Ok(())
//! # }
//! ```

#![warn(unreachable_pub)]

mod config;
mod driver;
mod error;
mod handshake;
mod session;
mod state;
mod stream;
mod wire;

pub use config::{DEFAULT_CAPABILITIES, DEFAULT_INCOMING_STREAM_BUFFER, Hello, ServerConfig};
pub use error::SessionError;
pub use session::Session;
pub use stream::{IncomingStream, IncomingStreams, Stream, StreamReceiver, StreamSender};
