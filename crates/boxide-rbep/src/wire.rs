//! Internal RBEP v1 wire framing, credit accounting, and frame-size limits.

use boxide_proto::rbep::v1::{self as rbep, Frame, frame};
use prost::Message;
use tokio::sync::Semaphore;
use tokio_util::codec::LengthDelimitedCodec;

/// The frame limit every peer accepts, and what a `max_frame_bytes` of 0 means.
pub(crate) const MIN_FRAME_BYTES: usize = 1 << 20;

/// The default largest frame this endpoint accepts.
pub(crate) const OWN_FRAME_BYTES: usize = 16 << 20;

/// Creates a length-delimited codec for the RBEP v1 byte-stream binding
/// (big-endian `u32` length prefix).
pub(crate) fn new_frame_codec(max_frame_bytes: usize) -> LengthDelimitedCodec {
  LengthDelimitedCodec::builder()
    .big_endian()
    .length_field_type::<u32>()
    .max_frame_length(max_frame_bytes.max(MIN_FRAME_BYTES))
    .new_codec()
}

/// Appends a length-prefixed `Frame` (big-endian `u32` length + protobuf payload)
/// to `buffer`.
pub(crate) fn encode_frame(frame: &Frame, buffer: &mut Vec<u8>) {
  let length = frame.encoded_len();
  buffer.extend_from_slice(&(length as u32).to_be_bytes());
  // Encoding into a Vec cannot fail for lack of room.
  let _ = frame.encode(buffer);
}

/// The frame limit a peer stated, with 0 read as the minimum.
pub(crate) fn limit(stated: u32) -> usize {
  (stated as usize).max(MIN_FRAME_BYTES)
}

// Each stream starts with credit equal to the receiver's frame limit so a single
// maximum-sized file response can always be sent without splitting; the session
// window starts at twice that.
pub(crate) fn initial_stream_credit(receiver_limit: usize) -> usize {
  receiver_limit
}

pub(crate) fn initial_session_credit(receiver_limit: usize) -> usize {
  2 * receiver_limit
}

/// Bytes a frame counts against flow-control credit (RBEP spec §4).
pub(crate) fn credited(frame: &Frame) -> usize {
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
pub(crate) fn add_credit(sem: &Semaphore, bytes: u64, peer_limit: usize) -> Result<(), String> {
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

#[cfg(test)]
mod tests {
  use std::collections::HashMap;

  use super::*;

  #[test]
  fn encode_frame_writes_big_endian_length_prefix_and_decodes_roundtrip() {
    let frame = Frame {
      stream: 7,
      body: Some(frame::Body::Ping(rbep::Ping { timestamp_ms: 42 })),
      extensions: HashMap::new(),
    };
    let mut buf = Vec::new();
    encode_frame(&frame, &mut buf);

    assert!(buf.len() >= 4);
    let len = u32::from_be_bytes([buf[0], buf[1], buf[2], buf[3]]) as usize;
    assert_eq!(len, buf.len() - 4);

    let decoded = Frame::decode(&buf[4..]).expect("decode frame");
    assert_eq!(decoded.stream, 7);
    assert_eq!(decoded.body, frame.body);
  }

  #[test]
  fn credited_counts_only_data_bearing_bodies() {
    let stdin = Frame {
      stream: 1,
      body: Some(frame::Body::ExecInput(rbep::ExecInput {
        body: Some(rbep::exec_input::Body::Stdin(vec![b'a'; 128])),
      })),
      extensions: HashMap::new(),
    };
    assert_eq!(credited(&stdin), 128);

    let stdout = Frame {
      stream: 1,
      body: Some(frame::Body::ExecOutput(rbep::ExecOutput {
        offset: 0,
        body: Some(rbep::exec_output::Body::Stdout(vec![b'b'; 64])),
      })),
      extensions: HashMap::new(),
    };
    assert_eq!(credited(&stdout), 64);

    let stderr = Frame {
      stream: 1,
      body: Some(frame::Body::ExecOutput(rbep::ExecOutput {
        offset: 0,
        body: Some(rbep::exec_output::Body::Stderr(vec![b'c'; 32])),
      })),
      extensions: HashMap::new(),
    };
    assert_eq!(credited(&stderr), 32);

    let fs_req = rbep::FsRequest {
      id: 9,
      body: Some(rbep::fs_request::Body::Statfs(rbep::FsStatFs { ino: 1 })),
    };
    let expected_fs_len = fs_req.encoded_len();
    let fs_frame = Frame {
      stream: 3,
      body: Some(frame::Body::FsRequest(fs_req)),
      extensions: HashMap::new(),
    };
    assert_eq!(credited(&fs_frame), expected_fs_len);

    let ping = Frame {
      stream: 0,
      body: Some(frame::Body::Ping(rbep::Ping { timestamp_ms: 1 })),
      extensions: HashMap::new(),
    };
    assert_eq!(credited(&ping), 0);
  }

  #[test]
  fn limit_clamps_small_values_to_min_frame_bytes() {
    assert_eq!(limit(0), MIN_FRAME_BYTES);
    assert_eq!(limit(1024), MIN_FRAME_BYTES);
    assert_eq!(limit((OWN_FRAME_BYTES) as u32), OWN_FRAME_BYTES);
  }

  #[test]
  fn add_credit_rejects_overflow() {
    let sem = Semaphore::new(0);
    assert!(add_credit(&sem, 1024, MIN_FRAME_BYTES).is_ok());
    assert_eq!(sem.available_permits(), 1024);
    assert!(add_credit(&sem, u64::MAX, MIN_FRAME_BYTES).is_err());
  }
}
