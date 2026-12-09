use boxide_rbep::{Hello, IncomingStream, IncomingStreams, ServerConfig, Session, SessionError, Stream, StreamReceiver, StreamSender};

fn assert_send<T: Send>() {}
fn assert_send_sync<T: Send + Sync>() {}

#[test]
fn public_types_are_send_and_sync_as_expected() {
  assert_send_sync::<Session>();
  assert_send_sync::<StreamSender>();
  assert_send_sync::<Hello>();
  assert_send_sync::<ServerConfig>();
  assert_send_sync::<SessionError>();

  assert_send::<Stream>();
  assert_send::<StreamReceiver>();
  assert_send::<IncomingStream>();
  assert_send::<IncomingStreams>();
}

#[test]
fn builders_populate_expected_fields() {
  let hello = Hello::new()
    .with_capabilities(vec!["exec".into()])
    .with_extensions(vec!["ext.a".into()])
    .with_token(b"tok".to_vec())
    .with_max_frame_bytes(2 << 20);
  assert_eq!(hello.capabilities, vec!["exec"]);
  assert_eq!(hello.extensions, vec!["ext.a"]);
  assert_eq!(hello.token, b"tok");
  assert_eq!(hello.max_frame_bytes, Some(2 << 20));

  let cfg = ServerConfig::new()
    .with_capabilities(vec!["fs".into()])
    .with_extensions(vec!["ext.b".into()])
    .with_expected_token(b"secret".to_vec())
    .with_max_frame_bytes(4 << 20)
    .with_term_grace_ms(1000)
    .with_hold_ms(2000)
    .with_hold_buffer_bytes(4096);
  assert_eq!(cfg.capabilities, vec!["fs"]);
  assert_eq!(cfg.extensions, vec!["ext.b"]);
  assert_eq!(cfg.expected_token.as_deref(), Some(b"secret".as_slice()));
  assert_eq!(cfg.max_frame_bytes, 4 << 20);
  assert_eq!(cfg.term_grace_ms, 1000);
  assert_eq!(cfg.hold_ms, 2000);
  assert_eq!(cfg.hold_buffer_bytes, 4096);
}
