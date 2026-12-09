# boxide-rbep

Transport-agnostic RBEP v1 framed, flow-controlled session multiplexer over any `AsyncRead + AsyncWrite` byte stream.

## Overview

`boxide-rbep` handles the RBEP v1 session lifecycle:

- Big-endian `u32` length-prefixed protobuf `Frame` transport framing
- Client/server `Hello`/`Welcome` version, token, capability, and extension negotiation
- Bidirectional concurrent stream multiplexing (`Exec`, `Attach`, `Fs`) with odd client / even server stream IDs
- Automatic per-stream and session-level `Credit` flow control
- `Ping`/`Pong` liveness monitoring and `StreamClose` teardown

## Public API

| Item | Role |
| --- | --- |
| `Session` | Connected session handle (`connect`, `accept`, `open*`, `accept_stream`, `incoming_streams`, `reject_incoming_streams`, `ended`, `close`) |
| `Hello` | Client handshake parameters with `Default`, `new()`, and chainable `with_*` builders |
| `ServerConfig` | Server handshake configuration with `Default`, `new()`, and chainable `with_*` builders |
| `Stream`, `StreamSender`, `StreamReceiver` | Bidirectional stream handle (`into_split`), credit-aware sender, and auto-crediting receiver |
| `IncomingStream`, `IncomingStreams` | Remote-opened stream descriptor and async stream acceptor |
| `SessionError` | `#[non_exhaustive]` error enum for transport, decode, refusal, protocol, and shutdown failures |
| `DEFAULT_CAPABILITIES`, `DEFAULT_INCOMING_STREAM_BUFFER` | Standard capability list and default incoming-stream queue depth |

## Usage

```rust
use boxide_proto::rbep::v1 as rbep;
use boxide_rbep::{Hello, ServerConfig, Session, SessionError};

async fn run() -> Result<(), SessionError> {
  let (client_io, server_io) = tokio::io::duplex(64 * 1024);

  let (client, server) = tokio::try_join!(
    Session::connect(client_io, Hello::new().with_capabilities(vec!["exec".into()])),
    Session::accept(server_io, ServerConfig::new().with_capabilities(vec!["exec".into()])),
  )?;

  let stream = client.open_exec(rbep::ExecStart {
    argv: vec!["echo".into(), "hello".into()],
    ..Default::default()
  })?;
  let (sender, mut receiver) = stream.into_split();

  let incoming = server.accept_stream().await?;
  incoming.stream.sender.close(rbep::StatusCode::Ok, "done");

  sender.close(rbep::StatusCode::Ok, "done");
  while let Some(_frame) = receiver.recv().await? {}
  client.close(rbep::StatusCode::Ok, "bye");
  Ok(())
}
```
