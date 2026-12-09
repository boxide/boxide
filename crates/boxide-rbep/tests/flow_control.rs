mod common;

use std::time::Duration;

use boxide_proto::rbep::v1::{self as rbep, frame};
use boxide_rbep::{Hello, Session, SessionError};

use common::{MIN_FRAME_BYTES, MockPeer, credited};

#[tokio::test]
async fn flow_control_credit_blocks_send_and_returns_credit_on_recv() {
  let (client_io, server_io) = tokio::io::duplex(4 * MIN_FRAME_BYTES);
  let mut server = MockPeer::new(server_io);

  let server_task = tokio::spawn(async move {
    server.handshake(vec!["exec".into()], MIN_FRAME_BYTES as u32).await;

    let open = server.recv().await.expect("open");
    let stream_id = open.stream;

    let first_a = server.recv().await.expect("first payload part 1");
    let first_b = server.recv().await.expect("first payload part 2");
    assert_eq!(credited(&first_a) + credited(&first_b), MIN_FRAME_BYTES);

    tokio::time::sleep(Duration::from_millis(40)).await;

    server.send(stream_id, frame::Body::Credit(rbep::Credit { bytes: 4096 })).await;

    let second = server.recv().await.expect("second payload after credit");
    assert_eq!(credited(&second), 4096);

    server
      .send(
        stream_id,
        frame::Body::ExecOutput(rbep::ExecOutput {
          offset: 0,
          body: Some(rbep::exec_output::Body::Stdout(vec![b'x'; 512])),
        }),
      )
      .await;

    let mut stream_credit = 0u64;
    let mut session_credit = 0u64;
    while stream_credit < 512 || session_credit < 512 {
      let frame = server.recv().await.expect("credit frame");
      match (frame.stream, frame.body) {
        (id, Some(frame::Body::Credit(c))) if id == stream_id => stream_credit += c.bytes,
        (0, Some(frame::Body::Credit(c))) => session_credit += c.bytes,
        other => panic!("unexpected frame: {other:?}"),
      }
    }
    assert_eq!(stream_credit, 512);
    assert_eq!(session_credit, 512);
  });

  let session = Session::connect(client_io, Hello::default()).await.expect("connect");
  let mut stream = session.open_exec(rbep::ExecStart::default()).expect("open");

  for _ in 0..2 {
    stream
      .sender
      .send(frame::Body::ExecInput(rbep::ExecInput {
        body: Some(rbep::exec_input::Body::Stdin(vec![b'a'; MIN_FRAME_BYTES / 2])),
      }))
      .await
      .expect("initial send");
  }

  let sender = stream.sender.clone();
  let blocked_send = tokio::spawn(async move {
    sender
      .send(frame::Body::ExecInput(rbep::ExecInput {
        body: Some(rbep::exec_input::Body::Stdin(vec![b'b'; 4096])),
      }))
      .await
  });

  tokio::time::timeout(Duration::from_secs(5), blocked_send)
    .await
    .expect("send should resume after credit")
    .expect("join")
    .expect("second send");

  let received = stream.receiver.recv().await.expect("recv").expect("server output");
  assert_eq!(credited(&received), 512);

  tokio::time::timeout(Duration::from_secs(5), server_task)
    .await
    .expect("server task completes")
    .expect("join");
}

#[tokio::test]
async fn credit_overflow_ends_session_without_panicking() {
  // 1. Session-level (stream 0) credit overflow.
  let (client_io, server_io) = tokio::io::duplex(64 * 1024);
  let mut server = MockPeer::new(server_io);
  let server_task = tokio::spawn(async move {
    server.handshake(vec!["exec".into()], MIN_FRAME_BYTES as u32).await;
    server.send(0, frame::Body::Credit(rbep::Credit { bytes: u64::MAX })).await;
  });

  let session = Session::connect(client_io, Hello::default()).await.expect("connect");
  let err = tokio::time::timeout(Duration::from_secs(5), session.ended())
    .await
    .expect("session should end on credit overflow")
    .expect_err("credit overflow must surface as protocol error");
  assert!(
    matches!(err, SessionError::Protocol(ref msg) if msg.contains("credit overflow")),
    "unexpected error: {err:?}"
  );
  server_task.await.expect("server task join");

  // 2. Stream-level credit overflow.
  let (client_io, server_io) = tokio::io::duplex(64 * 1024);
  let mut server = MockPeer::new(server_io);
  let server_task = tokio::spawn(async move {
    server.handshake(vec!["exec".into()], MIN_FRAME_BYTES as u32).await;
    let open = server.recv().await.expect("open");
    server.send(open.stream, frame::Body::Credit(rbep::Credit { bytes: u64::MAX })).await;
  });

  let session = Session::connect(client_io, Hello::default()).await.expect("connect");
  let _stream = session.open_exec(rbep::ExecStart::default()).expect("open");
  let err = tokio::time::timeout(Duration::from_secs(5), session.ended())
    .await
    .expect("session should end on stream credit overflow")
    .expect_err("stream credit overflow must surface as protocol error");
  assert!(
    matches!(err, SessionError::Protocol(ref msg) if msg.contains("credit overflow")),
    "unexpected error: {err:?}"
  );
  server_task.await.expect("server task join");
}

#[tokio::test]
async fn oversized_frame_rejected_upfront_without_deadlock() {
  let (client_io, server_io) = tokio::io::duplex(64 * 1024);
  let mut server = MockPeer::new(server_io);
  let server_task = tokio::spawn(async move {
    server.handshake(vec!["exec".into()], MIN_FRAME_BYTES as u32).await;
    let open = server.recv().await.expect("expected StreamOpen frame");
    assert!(matches!(open.body, Some(frame::Body::Open(_))));
  });

  let session = Session::connect(client_io, Hello::default()).await.expect("connect");
  let stream = session.open_exec(rbep::ExecStart::default()).expect("open");

  let oversized = vec![b'z'; MIN_FRAME_BYTES + 1];
  let err = tokio::time::timeout(
    Duration::from_secs(2),
    stream.sender.send(frame::Body::ExecInput(rbep::ExecInput {
      body: Some(rbep::exec_input::Body::Stdin(oversized)),
    })),
  )
  .await
  .expect("oversized send must not deadlock")
  .expect_err("oversized send must fail");
  assert!(matches!(err, SessionError::Protocol(_)), "expected Protocol error, got {err:?}");

  tokio::time::timeout(Duration::from_secs(5), server_task)
    .await
    .expect("server task completes")
    .expect("join");
}

#[tokio::test]
async fn stream_close_wakes_blocked_send() {
  let (client_io, server_io) = tokio::io::duplex(4 * MIN_FRAME_BYTES);
  let mut server = MockPeer::new(server_io);
  let server_task = tokio::spawn(async move {
    server.handshake(vec!["exec".into()], MIN_FRAME_BYTES as u32).await;
    let open = server.recv().await.expect("open");
    assert!(matches!(open.body, Some(frame::Body::Open(_))));
    let first = server.recv().await.expect("first payload");
    let second = server.recv().await.expect("second payload");
    assert_eq!(credited(&first) + credited(&second), MIN_FRAME_BYTES);
    let close = server.recv().await.expect("stream close");
    assert!(matches!(close.body, Some(frame::Body::Close(_))));
    server
  });

  let session = Session::connect(client_io, Hello::default()).await.expect("connect");
  let stream = session.open_exec(rbep::ExecStart::default()).expect("open");

  for _ in 0..2 {
    stream
      .sender
      .send(frame::Body::ExecInput(rbep::ExecInput {
        body: Some(rbep::exec_input::Body::Stdin(vec![b'a'; MIN_FRAME_BYTES / 2])),
      }))
      .await
      .expect("exhaust credit");
  }

  let sender = stream.sender.clone();
  let blocked = tokio::spawn(async move {
    sender
      .send(frame::Body::ExecInput(rbep::ExecInput {
        body: Some(rbep::exec_input::Body::Stdin(vec![b'b'; 1024])),
      }))
      .await
  });

  tokio::time::sleep(Duration::from_millis(30)).await;
  stream.sender.close(rbep::StatusCode::Cancelled, "cancelled");

  let res = tokio::time::timeout(Duration::from_secs(2), blocked)
    .await
    .expect("blocked send should wake up on stream close")
    .expect("join");
  assert!(matches!(res, Err(SessionError::Ended(_))), "expected Ended error, got {res:?}");
  let _server = server_task.await.expect("server task join");
  assert!(!session.is_ended(), "closing one stream must not end the session");
}
