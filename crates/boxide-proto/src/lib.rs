//! Generated Protobuf wire types for RBEP v1 (`rbep.v1`).

/// RBEP wire protocol version matching `RBEP_PROTOCOL_VERSION` in `session.proto`.
pub const RBEP_PROTOCOL_VERSION: (u32, u32) = (1, 0);

pub mod rbep {
  pub mod v1 {
    include!(concat!(env!("OUT_DIR"), "/rbep.v1.rs"));
  }
}

#[cfg(test)]
mod tests {
  use prost::Message;

  use crate::rbep::v1;

  #[test]
  fn roundtrip_hello_frame() {
    let frame = v1::Frame {
      stream: 0,
      body: Some(v1::frame::Body::Hello(v1::Hello {
        versions: vec![v1::Version { major: 1, minor: 0 }],
        implementation: Some(v1::Implementation {
          name: "boxide".into(),
          version: "0.1.0".into(),
        }),
        capabilities: vec!["fs.symlink".into(), "fs.locks".into()],
        extensions: vec![],
        token: b"test-token".to_vec(),
        max_frame_bytes: 1024 * 1024,
      })),
      extensions: Default::default(),
    };

    let encoded = frame.encode_to_vec();
    let decoded = v1::Frame::decode(encoded.as_slice()).expect("decode Frame");
    assert_eq!(decoded, frame);
  }

  #[test]
  fn roundtrip_fs_mount_open() {
    let open = v1::StreamOpen {
      kind: Some(v1::stream_open::Kind::Fs(v1::FsMount {
        root: b"/workspace".to_vec(),
        read_only: false,
        lock_mode: v1::FsLockMode::Local as i32,
        resume: vec![],
        extensions: Default::default(),
      })),
    };

    let encoded = open.encode_to_vec();
    let decoded = v1::StreamOpen::decode(encoded.as_slice()).expect("decode StreamOpen");
    assert_eq!(decoded, open);
  }
}
