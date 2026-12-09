mod common;

use std::time::Duration;

use boxide_proto::rbep::v1::{self as rbep, frame};
use boxide_rbep::{Hello, Session, SessionError};

use common::MockPeer;

#[tokio::test]
async fn ping_pong_replies_to_server_and_ends_on_missed_pongs() {
  let (client_io, server_io) = tokio::io::duplex(64 * 1024);
  let mut server = MockPeer::new(server_io);

  let server_task = tokio::spawn(async move {
    server.handshake(Vec::new(), 0).await;

    server
      .send(
        0,
        frame::Body::Ping(rbep::Ping {
          timestamp_ms: 12345,
        }),
      )
      .await;
    loop {
      let frame = server.recv().await.expect("frame");
      match frame.body {
        Some(frame::Body::Pong(pong)) => {
          assert_eq!(pong.timestamp_ms, 12345);
          break;
        }
        Some(frame::Body::Ping(_)) => {
          // Ignore client pings so missed-pong timeout fires.
        }
        other => panic!("unexpected frame: {other:?}"),
      }
    }
    while server.recv().await.is_some() {}
  });

  let session = Session::connect_with_ping_interval(client_io, Hello::default(), Duration::from_millis(20))
    .await
    .expect("connect");

  let err = tokio::time::timeout(Duration::from_secs(5), session.ended())
    .await
    .expect("session should end after missed pongs")
    .expect_err("missed pongs must end with error");
  assert!(
    matches!(err, SessionError::Ended(ref msg) if msg.contains("pings were not answered")),
    "unexpected error: {err:?}"
  );
  assert!(session.is_ended());

  tokio::time::timeout(Duration::from_secs(5), server_task)
    .await
    .expect("server task should observe transport close")
    .expect("server task join");
}

#[tokio::test]
async fn clean_stream_close_and_session_close() {
  let (client_io, server_io) = tokio::io::duplex(64 * 1024);
  let mut server = MockPeer::new(server_io);

  let server_task = tokio::spawn(async move {
    server.handshake(Vec::new(), 0).await;

    let open = server.recv().await.expect("open");
    let stream_id = open.stream;

    let close_stream = server.recv().await.expect("stream close");
    assert_eq!(close_stream.stream, stream_id);
    assert!(matches!(
      close_stream.body,
      Some(frame::Body::Close(rbep::StreamClose { code, ref message }))
        if code == i32::from(rbep::StatusCode::Ok) && message == "stream done"
    ));

    let close_session = server.recv().await.expect("session close");
    assert_eq!(close_session.stream, 0);
    assert!(matches!(
      close_session.body,
      Some(frame::Body::Close(rbep::StreamClose { code, ref message }))
        if code == i32::from(rbep::StatusCode::Ok) && message == "bye"
    ));
  });

  let session = Session::connect(client_io, Hello::default()).await.expect("connect");
  let stream = session.open_exec(rbep::ExecStart::default()).expect("open");

  stream.sender.close(rbep::StatusCode::Ok, "stream done");
  session.close(rbep::StatusCode::Ok, "bye");

  assert!(session.is_ended());
  assert_eq!(stream.receiver.session_reason().as_deref(), Some("bye"));
  assert_eq!(session.ended().await.expect("clean close returns Ok"), "bye");

  assert!(matches!(session.open_exec(rbep::ExecStart::default()), Err(SessionError::Ended(_))));

  tokio::time::timeout(Duration::from_secs(5), server_task)
    .await
    .expect("server received closes")
    .expect("join");
}
