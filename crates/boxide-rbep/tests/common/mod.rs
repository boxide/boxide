#![allow(dead_code)]

use std::collections::HashMap;

use boxide_proto::rbep::v1::{self as rbep, Frame, frame};
use futures_util::StreamExt;
use prost::Message;
use tokio::io::{AsyncWriteExt, DuplexStream, ReadHalf, WriteHalf};
use tokio_util::codec::{FramedRead, LengthDelimitedCodec};

pub const MIN_FRAME_BYTES: usize = 1 << 20;
pub const OWN_FRAME_BYTES: usize = 16 << 20;

pub fn frame_codec(max_frame_bytes: usize) -> LengthDelimitedCodec {
  LengthDelimitedCodec::builder()
    .big_endian()
    .length_field_type::<u32>()
    .max_frame_length(max_frame_bytes.max(MIN_FRAME_BYTES))
    .new_codec()
}

pub fn encode_frame(frame: &Frame, buffer: &mut Vec<u8>) {
  let length = frame.encoded_len();
  buffer.extend_from_slice(&(length as u32).to_be_bytes());
  frame.encode(buffer).expect("encode frame into Vec");
}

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
    Some(frame::Body::FsRequest(request)) => request.encoded_len(),
    Some(frame::Body::FsResponse(response)) => response.encoded_len(),
    _ => 0,
  }
}

pub struct MockPeer {
  reader: FramedRead<ReadHalf<DuplexStream>, LengthDelimitedCodec>,
  writer: WriteHalf<DuplexStream>,
}

impl MockPeer {
  pub fn new(io: DuplexStream) -> Self {
    let (read, write) = tokio::io::split(io);
    Self {
      reader: FramedRead::new(read, frame_codec(OWN_FRAME_BYTES)),
      writer: write,
    }
  }

  pub async fn recv(&mut self) -> Option<Frame> {
    let bytes = self.reader.next().await?.expect("read frame");
    Some(Frame::decode(bytes).expect("decode frame"))
  }

  pub async fn send(&mut self, stream: u32, body: frame::Body) {
    let frame = Frame {
      stream,
      body: Some(body),
      extensions: HashMap::new(),
    };
    let mut buf = Vec::new();
    encode_frame(&frame, &mut buf);
    self.writer.write_all(&buf).await.expect("write frame");
    self.writer.flush().await.expect("flush frame");
  }

  pub async fn handshake(&mut self, capabilities: Vec<String>, max_frame_bytes: u32) -> rbep::Hello {
    let frame = self.recv().await.expect("expected Hello");
    assert_eq!(frame.stream, 0);
    let Some(frame::Body::Hello(hello)) = frame.body else {
      panic!("expected Hello, got {:?}", frame.body);
    };
    self
      .send(
        0,
        frame::Body::Welcome(rbep::Welcome {
          version: Some(rbep::Version { major: 1, minor: 0 }),
          implementation: Some(rbep::Implementation {
            name: "mock-server".into(),
            version: "0.1.0".into(),
          }),
          capabilities,
          extensions: Vec::new(),
          term_grace_ms: 5000,
          hold_ms: 60_000,
          hold_buffer_bytes: 256 * 1024,
          max_frame_bytes,
        }),
      )
      .await;
    hello
  }
}
