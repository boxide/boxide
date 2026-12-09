mod common;

use boxide_proto::rbep::v1::{self as rbep, frame};
use boxide_rbep::{Hello, ServerConfig, Session, SessionError};

use common::{MIN_FRAME_BYTES, MockPeer};

#[tokio::test]
async fn handshake_succeeds_and_exposes_welcome_and_capabilities() {
  let (client_io, server_io) = tokio::io::duplex(64 * 1024);
  let mut server = MockPeer::new(server_io);

  let server_task = tokio::spawn(async move {
    let hello = server.handshake(vec!["exec".into(), "fs".into()], 0).await;
    assert_eq!(hello.token, b"session-token");
    assert_eq!(hello.implementation.as_ref().map(|i| i.name.as_str()), Some("boxide"));
    server
  });

  let session = Session::connect(
    client_io,
    Hello::new()
      .with_capabilities(vec!["exec".into(), "fs".into(), "fs.watch".into()])
      .with_token(b"session-token".to_vec()),
  )
  .await
  .expect("handshake should succeed");

  let _server = server_task.await.expect("server task join");
  assert!(session.granted("exec"));
  assert!(session.granted("fs"));
  assert!(!session.granted("fs.watch"));
  assert_eq!(session.peer_frame_limit(), MIN_FRAME_BYTES);
  assert!(!session.is_ended());
}

#[tokio::test]
async fn handshake_refused_returns_refused_error() {
  let (client_io, server_io) = tokio::io::duplex(64 * 1024);
  let mut server = MockPeer::new(server_io);

  let server_task = tokio::spawn(async move {
    let hello = server.recv().await.expect("expected client Hello frame");
    assert_eq!(hello.stream, 0);
    assert!(matches!(hello.body, Some(frame::Body::Hello(_))));
    server
      .send(
        0,
        frame::Body::Close(rbep::StreamClose {
          code: rbep::StatusCode::Permission.into(),
          message: "bad token".into(),
        }),
      )
      .await;
  });

  let err = match Session::connect(client_io, Hello::default()).await {
    Ok(_) => panic!("expected refusal"),
    Err(err) => err,
  };
  assert!(
    matches!(
      err,
      SessionError::Refused {
        code: rbep::StatusCode::Permission,
        ref message,
      } if message == "bad token"
    ),
    "unexpected error: {err:?}"
  );
  server_task.await.expect("server task join");
}

#[tokio::test]
async fn accept_rejects_bad_token_and_unsupported_version() {
  // Wrong token -> Permission refusal on both sides.
  let (client_io, server_io) = tokio::io::duplex(64 * 1024);
  let server_cfg = ServerConfig::new().with_expected_token(b"secret".to_vec());
  let server_task = tokio::spawn(Session::accept(server_io, server_cfg));

  let client_err = match Session::connect(client_io, Hello::new().with_token(b"wrong".to_vec())).await {
    Ok(_) => panic!("expected token refusal"),
    Err(err) => err,
  };
  let server_err = match server_task.await.expect("server task join") {
    Ok(_) => panic!("expected server token refusal"),
    Err(err) => err,
  };
  assert!(matches!(
    client_err,
    SessionError::Refused {
      code: rbep::StatusCode::Permission,
      ..
    }
  ));
  assert!(matches!(
    server_err,
    SessionError::Refused {
      code: rbep::StatusCode::Permission,
      ..
    }
  ));

  // Unsupported major version -> Unsupported refusal.
  let (client_io, server_io) = tokio::io::duplex(64 * 1024);
  let mut raw_client = MockPeer::new(client_io);
  let server_task = tokio::spawn(Session::accept(server_io, ServerConfig::default()));

  raw_client
    .send(
      0,
      frame::Body::Hello(rbep::Hello {
        versions: vec![rbep::Version { major: 2, minor: 0 }],
        ..Default::default()
      }),
    )
    .await;

  let close = raw_client.recv().await.expect("expected Close frame");
  assert_eq!(close.stream, 0);
  assert!(matches!(
    close.body,
    Some(frame::Body::Close(rbep::StreamClose { code, .. })) if code == i32::from(rbep::StatusCode::Unsupported)
  ));
  let server_err = match server_task.await.expect("server task join") {
    Ok(_) => panic!("expected version refusal"),
    Err(err) => err,
  };
  assert!(matches!(
    server_err,
    SessionError::Refused {
      code: rbep::StatusCode::Unsupported,
      ..
    }
  ));
}
