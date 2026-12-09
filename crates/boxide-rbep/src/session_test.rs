use std::collections::HashMap;
use std::time::Duration;

use boxide_proto::rbep::v1::{self as rbep, Frame, frame};
use futures_util::StreamExt;
use prost::Message;
use tokio::io::{AsyncWriteExt, DuplexStream, ReadHalf, WriteHalf};
use tokio_util::codec::{FramedRead, LengthDelimitedCodec};

use super::*;

struct MockPeer {
  reader: FramedRead<ReadHalf<DuplexStream>, LengthDelimitedCodec>,
  writer: WriteHalf<DuplexStream>,
}

impl MockPeer {
  fn new(io: DuplexStream) -> Self {
    let (read, write) = tokio::io::split(io);
    Self {
      reader: FramedRead::new(read, new_frame_codec(OWN_FRAME_BYTES)),
      writer: write,
    }
  }

  async fn recv(&mut self) -> Option<Frame> {
    let bytes = self.reader.next().await?.expect("read frame");
    Some(Frame::decode(bytes).expect("decode frame"))
  }

  async fn send(&mut self, stream: u32, body: frame::Body) {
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

  async fn handshake(&mut self, capabilities: Vec<String>, max_frame_bytes: u32) -> rbep::Hello {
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
    Hello {
      capabilities: vec!["exec".into(), "fs".into(), "fs.watch".into()],
      token: b"session-token".to_vec(),
      ..Hello::default()
    },
  )
  .await
  .expect("handshake should succeed");

  let _server = server_task.await.unwrap();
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

  tokio::spawn(async move {
    let _ = server.recv().await;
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
}

#[tokio::test]
async fn multiplexes_concurrent_exec_and_fs_streams_over_single_connection() {
  let (client_io, server_io) = tokio::io::duplex(256 * 1024);
  let mut server = MockPeer::new(server_io);

  let server_task = tokio::spawn(async move {
    server.handshake(vec!["exec".into(), "exec.hold".into(), "fs".into()], 0).await;

    let mut opened = HashMap::new();
    for _ in 0..3 {
      let frame = server.recv().await.expect("open frame");
      let Some(frame::Body::Open(open)) = frame.body else {
        panic!("expected StreamOpen, got {:?}", frame.body);
      };
      match open.kind {
        Some(rbep::stream_open::Kind::Exec(_)) => {
          opened.insert("exec", frame.stream);
        }
        Some(rbep::stream_open::Kind::Fs(_)) => {
          opened.insert("fs", frame.stream);
        }
        Some(rbep::stream_open::Kind::Attach(_)) => {
          opened.insert("attach", frame.stream);
        }
        None => panic!("empty StreamOpen"),
      }
    }

    let exec_id = opened["exec"];
    let fs_id = opened["fs"];
    let attach_id = opened["attach"];

    // Receive one ExecInput and one FsRequest (in any order).
    let mut got_stdin = false;
    let mut got_fs_req = false;
    while !got_stdin || !got_fs_req {
      let frame = server.recv().await.expect("data frame");
      match (frame.stream, frame.body) {
        (id, Some(frame::Body::ExecInput(input))) if id == exec_id => {
          assert_eq!(input.body, Some(rbep::exec_input::Body::Stdin(b"hi exec\n".to_vec())));
          got_stdin = true;
        }
        (id, Some(frame::Body::FsRequest(req))) if id == fs_id => {
          assert_eq!(req.id, 42);
          got_fs_req = true;
        }
        other => panic!("unexpected frame: {other:?}"),
      }
    }

    // Interleave responses across all three streams.
    server
      .send(
        fs_id,
        frame::Body::FsResponse(rbep::FsResponse {
          id: 42,
          body: Some(rbep::fs_response::Body::Mounted(rbep::FsMounted {
            root: None,
            generation: 7,
            max_io_bytes: 65536,
            capabilities: vec!["fs.write".into()],
            ..Default::default()
          })),
        }),
      )
      .await;
    server
      .send(
        exec_id,
        frame::Body::ExecOutput(rbep::ExecOutput {
          offset: 0,
          body: Some(rbep::exec_output::Body::Stdout(b"from exec\n".to_vec())),
        }),
      )
      .await;
    server
      .send(
        attach_id,
        frame::Body::ExecOutput(rbep::ExecOutput {
          offset: 100,
          body: Some(rbep::exec_output::Body::Stdout(b"replayed".to_vec())),
        }),
      )
      .await;

    server
  });

  let session = Session::connect(
    client_io,
    Hello {
      capabilities: vec!["exec".into(), "exec.hold".into(), "fs".into()],
      ..Hello::default()
    },
  )
  .await
  .expect("connect");

  // Clone session to simulate independent exec and fs subsystems sharing one connection.
  let fs_session = session.clone();

  let mut exec_stream = session
    .open_exec(rbep::ExecStart {
      argv: vec!["cat".into()],
      ..Default::default()
    })
    .expect("open exec");
  let mut fs_stream = fs_session
    .open_fs(rbep::FsMount {
      root: b"/workspace".to_vec(),
      read_only: false,
      lock_mode: rbep::FsLockMode::Local as i32,
      resume: Vec::new(),
      extensions: HashMap::new(),
    })
    .expect("open fs");
  let mut attach_stream = session
    .open_attach(rbep::ExecAttach {
      process: "proc-1".into(),
      offset: 100,
    })
    .expect("open attach");

  // Client stream IDs are strictly odd and distinct.
  assert_eq!(exec_stream.sender.id(), 1);
  assert_eq!(fs_stream.sender.id(), 3);
  assert_eq!(attach_stream.sender.id(), 5);

  exec_stream
    .sender
    .send(frame::Body::ExecInput(rbep::ExecInput {
      body: Some(rbep::exec_input::Body::Stdin(b"hi exec\n".to_vec())),
    }))
    .await
    .expect("send exec stdin");
  fs_stream
    .sender
    .send(frame::Body::FsRequest(rbep::FsRequest {
      id: 42,
      body: Some(rbep::fs_request::Body::Statfs(rbep::FsStatFs { ino: 1 })),
    }))
    .await
    .expect("send fs request");

  let (fs_reply, exec_reply, attach_reply) =
    tokio::join!(fs_stream.receiver.recv(), exec_stream.receiver.recv(), attach_stream.receiver.recv(),);

  assert!(matches!(
    fs_reply.and_then(|f| f.body),
    Some(frame::Body::FsResponse(rbep::FsResponse {
      id: 42,
      body: Some(rbep::fs_response::Body::Mounted(ref m)),
    })) if m.generation == 7
  ));
  assert!(matches!(
    exec_reply.and_then(|f| f.body),
    Some(frame::Body::ExecOutput(rbep::ExecOutput {
      offset: 0,
      body: Some(rbep::exec_output::Body::Stdout(ref b)),
    })) if b == b"from exec\n"
  ));
  assert!(matches!(
    attach_reply.and_then(|f| f.body),
    Some(frame::Body::ExecOutput(rbep::ExecOutput {
      offset: 100,
      body: Some(rbep::exec_output::Body::Stdout(ref b)),
    })) if b == b"replayed"
  ));

  let _server = server_task.await.unwrap();
}

#[tokio::test]
async fn flow_control_credit_blocks_send_and_returns_credit_on_recv() {
  // Large duplex buffer so transport backpressure doesn't interfere with credit tests.
  let (client_io, server_io) = tokio::io::duplex(4 * MIN_FRAME_BYTES);
  let mut server = MockPeer::new(server_io);

  let server_task = tokio::spawn(async move {
    server.handshake(vec!["exec".into()], MIN_FRAME_BYTES as u32).await;

    let open = server.recv().await.expect("open");
    let stream_id = open.stream;

    // Receive the first full-window payload (two MIN_FRAME_BYTES / 2 frames).
    let first_a = server.recv().await.expect("first payload part 1");
    let first_b = server.recv().await.expect("first payload part 2");
    assert_eq!(credited(&first_a) + credited(&first_b), MIN_FRAME_BYTES);

    // Wait briefly so the client's second send is guaranteed to be waiting on credit.
    tokio::time::sleep(Duration::from_millis(40)).await;

    // Grant stream credit (session credit still has MIN_FRAME_BYTES left).
    server.send(stream_id, frame::Body::Credit(rbep::Credit { bytes: 4096 })).await;

    let second = server.recv().await.expect("second payload after credit");
    assert_eq!(credited(&second), 4096);

    // Now send data from server -> client and verify the client returns credit on both stream and stream 0.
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

  // Exhaust the initial stream credit window (MIN_FRAME_BYTES) without exceeding peer_limit per frame.
  for _ in 0..2 {
    stream
      .sender
      .send(frame::Body::ExecInput(rbep::ExecInput {
        body: Some(rbep::exec_input::Body::Stdin(vec![b'a'; MIN_FRAME_BYTES / 2])),
      }))
      .await
      .expect("initial send");
  }

  // Next send must wait for the server's Credit frame.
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

  let received = stream.receiver.recv().await.expect("server output");
  assert_eq!(credited(&received), 512);

  tokio::time::timeout(Duration::from_secs(5), server_task).await.expect("server task completes").expect("join");
}

#[tokio::test]
async fn ping_pong_replies_to_server_and_ends_on_missed_pongs() {
  let (client_io, server_io) = tokio::io::duplex(64 * 1024);
  let mut server = MockPeer::new(server_io);

  let server_task = tokio::spawn(async move {
    server.handshake(Vec::new(), 0).await;

    // Server sends a Ping; client must answer with a matching Pong.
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
          // Ignore client pings so it eventually triggers missed-pong timeout.
        }
        other => panic!("unexpected frame: {other:?}"),
      }
    }
    // Keep transport open without answering client pings so missed_pongs fires.
    while server.recv().await.is_some() {}
  });

  let session = Session::connect_with_ping_interval(client_io, Hello::default(), Duration::from_millis(20)).await.expect("connect");

  let reason = tokio::time::timeout(Duration::from_secs(5), session.ended()).await.expect("session should end after missed pongs");
  assert!(reason.contains("pings were not answered"), "unexpected reason: {reason}");
  assert!(session.is_ended());

  let _ = tokio::time::timeout(Duration::from_secs(5), server_task).await;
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

  // Opening a stream after close returns SessionError::Ended.
  assert!(matches!(session.open_exec(rbep::ExecStart::default()), Err(SessionError::Ended(_))));

  tokio::time::timeout(Duration::from_secs(5), server_task).await.expect("server received closes").expect("join");
}

#[tokio::test]
async fn accept_rejects_bad_token_and_unsupported_version() {
  // Wrong token -> Permission refusal on both sides.
  let (client_io, server_io) = tokio::io::duplex(64 * 1024);
  let server_cfg = ServerConfig::default().with_expected_token(b"secret".to_vec());
  let server_task = tokio::spawn(Session::accept(server_io, server_cfg));

  let client_err = match Session::connect(
    client_io,
    Hello {
      token: b"wrong".to_vec(),
      ..Hello::default()
    },
  )
  .await
  {
    Ok(_) => panic!("expected token refusal"),
    Err(err) => err,
  };
  let server_err = match server_task.await.unwrap() {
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
  let server_err = match server_task.await.unwrap() {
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

#[tokio::test]
async fn incoming_stream_rejected_when_no_receiver_or_wrong_parity() {
  // 1. No receiver listening -> StreamClose(StatusCode::Unsupported).
  let (client_io, server_io) = tokio::io::duplex(64 * 1024);
  let server_task = tokio::spawn(Session::accept(server_io, ServerConfig::default()));
  let client = Session::connect(
    client_io,
    Hello {
      capabilities: vec!["exec".into()],
      ..Hello::default()
    },
  )
  .await
  .expect("connect");
  let server = server_task.await.unwrap().expect("accept");

  // Taking incoming streams once succeeds; second call returns None.
  let rx = client.take_incoming_streams().expect("first take should return Some");
  assert!(client.take_incoming_streams().is_none());
  drop(rx);

  let mut rev_stream = server.open_exec(rbep::ExecStart::default()).expect("server open_exec");
  assert_eq!(rev_stream.sender.id(), 2);

  let close = tokio::time::timeout(Duration::from_secs(5), rev_stream.receiver.recv())
    .await
    .expect("timeout waiting for unsupported close")
    .expect("expected Close frame");
  assert_eq!(close.stream, 2);
  assert!(matches!(
    close.body,
    Some(frame::Body::Close(rbep::StreamClose { code, .. })) if code == i32::from(rbep::StatusCode::Unsupported)
  ));

  // 2. Wrong stream ID parity from server (odd ID sent to client) -> StreamClose(StatusCode::Invalid).
  let (client_io, server_io) = tokio::io::duplex(64 * 1024);
  let mut mock_server = MockPeer::new(server_io);
  let server_task = tokio::spawn(async move {
    mock_server.handshake(vec!["exec".into()], 0).await;
    // Server illegally uses odd stream ID 1.
    mock_server
      .send(
        1,
        frame::Body::Open(rbep::StreamOpen {
          kind: Some(rbep::stream_open::Kind::Exec(rbep::ExecStart::default())),
        }),
      )
      .await;
    let reply = mock_server.recv().await.expect("expected Invalid close");
    assert_eq!(reply.stream, 1);
    assert!(matches!(
      reply.body,
      Some(frame::Body::Close(rbep::StreamClose { code, .. })) if code == i32::from(rbep::StatusCode::Invalid)
    ));
  });

  let _client = Session::connect(client_io, Hello::default()).await.expect("connect");
  tokio::time::timeout(Duration::from_secs(5), server_task).await.expect("parity check").expect("join");
}

#[tokio::test]
async fn bidirectional_mirror_multiplexes_forward_exec_and_reverse_fs_and_exec() {
  let (client_io, server_io) = tokio::io::duplex(256 * 1024);

  let server_cfg = ServerConfig::default()
    .with_expected_token(b"mirror-token".to_vec())
    .with_capabilities(vec!["exec".into(), "fs".into(), "fs.write".into()])
    .with_extensions(vec!["boxide.mirror".into()])
    .with_term_grace_ms(3_000)
    .with_hold_ms(30_000)
    .with_hold_buffer_bytes(128 * 1024);

  let (client_res, server_res) = tokio::join!(
    Session::connect(
      client_io,
      Hello {
        capabilities: vec!["exec".into(), "fs".into(), "fs.watch".into()],
        extensions: vec!["boxide.mirror".into(), "boxide.unknown".into()],
        token: b"mirror-token".to_vec(),
        ..Hello::default()
      },
    ),
    Session::accept(server_io, server_cfg),
  );
  let client = client_res.expect("client connect");
  let server = server_res.expect("server accept");

  // Verify capability & extension intersection on both sides.
  assert!(client.granted("exec"));
  assert!(client.granted("fs"));
  assert!(!client.granted("fs.watch"));
  assert!(!client.granted("fs.write"));
  assert_eq!(client.welcome().extensions, vec!["boxide.mirror"]);
  assert_eq!(server.welcome().capabilities, vec!["exec", "fs"]);
  assert_eq!(server.welcome().term_grace_ms, 3_000);
  assert_eq!(server.welcome().hold_ms, 30_000);
  assert_eq!(server.welcome().hold_buffer_bytes, 128 * 1024);

  let mut client_incoming = client.take_incoming_streams().expect("client incoming");
  let mut server_incoming = server.take_incoming_streams().expect("server incoming");

  // Concurrently open:
  // - Forward ExecStart (client -> server, odd stream 1)
  // - Reverse FsMount   (server -> client, even stream 2)
  // - Reverse ExecStart (server -> client, even stream 4)
  let mut fwd_exec = client
    .open_exec(rbep::ExecStart {
      argv: vec!["sh".into(), "-c".into(), "echo forward".into()],
      ..Default::default()
    })
    .expect("open forward exec");
  assert_eq!(fwd_exec.sender.id(), 1);

  let mut rev_fs = server
    .open_fs(rbep::FsMount {
      root: b"/host-mirror".to_vec(),
      read_only: false,
      lock_mode: rbep::FsLockMode::Local as i32,
      resume: Vec::new(),
      extensions: HashMap::new(),
    })
    .expect("open reverse fs");
  assert_eq!(rev_fs.sender.id(), 2);

  let mut rev_exec = server
    .open_exec(rbep::ExecStart {
      argv: vec!["git".into(), "status".into()],
      ..Default::default()
    })
    .expect("open reverse exec");
  assert_eq!(rev_exec.sender.id(), 4);

  // Server-side handler for forward ExecStart (stream 1).
  let server_fwd_handler = tokio::spawn(async move {
    let mut inc = server_incoming.recv().await.expect("server incoming forward exec");
    assert_eq!(inc.id, 1);
    assert!(matches!(
      inc.open,
      rbep::stream_open::Kind::Exec(ref start) if start.argv == vec!["sh", "-c", "echo forward"]
    ));

    let stdin_frame = inc.stream.receiver.recv().await.expect("forward stdin");
    assert!(matches!(
      stdin_frame.body,
      Some(frame::Body::ExecInput(rbep::ExecInput {
        body: Some(rbep::exec_input::Body::Stdin(ref b)),
      })) if b == b"hello-sandbox\n"
    ));

    inc
      .stream
      .sender
      .send(frame::Body::ExecOutput(rbep::ExecOutput {
        offset: 0,
        body: Some(rbep::exec_output::Body::Stdout(b"hello-from-sandbox\n".to_vec())),
      }))
      .await
      .expect("send forward stdout");
    inc.stream.sender.close(rbep::StatusCode::Ok, "fwd done");
  });

  // Client-side handler for reverse FsMount (stream 2) and reverse ExecStart (stream 4).
  let client_rev_handler = tokio::spawn(async move {
    let mut handled_fs = false;
    let mut handled_exec = false;
    let mut tasks = Vec::new();
    while !handled_fs || !handled_exec {
      let mut inc = client_incoming.recv().await.expect("client incoming reverse stream");
      match inc.open {
        rbep::stream_open::Kind::Fs(mount) => {
          assert_eq!(inc.id, 2);
          assert_eq!(mount.root, b"/host-mirror");
          handled_fs = true;
          tasks.push(tokio::spawn(async move {
            let req = inc.stream.receiver.recv().await.expect("reverse fs request");
            assert!(matches!(req.body, Some(frame::Body::FsRequest(rbep::FsRequest { id: 99, .. }))));
            inc
              .stream
              .sender
              .send(frame::Body::FsResponse(rbep::FsResponse {
                id: 99,
                body: Some(rbep::fs_response::Body::Mounted(rbep::FsMounted {
                  root: None,
                  generation: 11,
                  max_io_bytes: 65536,
                  capabilities: vec!["fs.write".into()],
                  ..Default::default()
                })),
              }))
              .await
              .expect("send reverse fs response");
            inc.stream.sender.close(rbep::StatusCode::Ok, "fs done");
          }));
        }
        rbep::stream_open::Kind::Exec(start) => {
          assert_eq!(inc.id, 4);
          assert_eq!(start.argv, vec!["git", "status"]);
          handled_exec = true;
          tasks.push(tokio::spawn(async move {
            let stdin_frame = inc.stream.receiver.recv().await.expect("reverse exec stdin");
            assert!(matches!(
              stdin_frame.body,
              Some(frame::Body::ExecInput(rbep::ExecInput {
                body: Some(rbep::exec_input::Body::Stdin(ref b)),
              })) if b == b"reverse-input\n"
            ));
            inc
              .stream
              .sender
              .send(frame::Body::ExecOutput(rbep::ExecOutput {
                offset: 0,
                body: Some(rbep::exec_output::Body::Stdout(b"reverse-output\n".to_vec())),
              }))
              .await
              .expect("send reverse stdout");
            inc.stream.sender.close(rbep::StatusCode::Ok, "rev exec done");
          }));
        }
        other => panic!("unexpected incoming stream kind: {other:?}"),
      }
    }
    for task in tasks {
      task.await.unwrap();
    }
  });

  // Drive all three streams concurrently across the same connection.
  let fwd_client_flow = async {
    fwd_exec
      .sender
      .send(frame::Body::ExecInput(rbep::ExecInput {
        body: Some(rbep::exec_input::Body::Stdin(b"hello-sandbox\n".to_vec())),
      }))
      .await
      .expect("send fwd stdin");
    let out = fwd_exec.receiver.recv().await.expect("recv fwd stdout");
    assert!(matches!(
      out.body,
      Some(frame::Body::ExecOutput(rbep::ExecOutput {
        offset: 0,
        body: Some(rbep::exec_output::Body::Stdout(ref b)),
      })) if b == b"hello-from-sandbox\n"
    ));
    let close = fwd_exec.receiver.recv().await.expect("recv fwd close");
    assert!(matches!(
      close.body,
      Some(frame::Body::Close(rbep::StreamClose { code, ref message }))
        if code == i32::from(rbep::StatusCode::Ok) && message == "fwd done"
    ));
  };

  let rev_fs_flow = async {
    rev_fs
      .sender
      .send(frame::Body::FsRequest(rbep::FsRequest {
        id: 99,
        body: Some(rbep::fs_request::Body::Statfs(rbep::FsStatFs { ino: 1 })),
      }))
      .await
      .expect("send rev fs req");
    let resp = rev_fs.receiver.recv().await.expect("recv rev fs resp");
    assert!(matches!(
      resp.body,
      Some(frame::Body::FsResponse(rbep::FsResponse {
        id: 99,
        body: Some(rbep::fs_response::Body::Mounted(ref m)),
      })) if m.generation == 11
    ));
    let close = rev_fs.receiver.recv().await.expect("recv rev fs close");
    assert!(matches!(
      close.body,
      Some(frame::Body::Close(rbep::StreamClose { code, ref message }))
        if code == i32::from(rbep::StatusCode::Ok) && message == "fs done"
    ));
  };

  let rev_exec_flow = async {
    rev_exec
      .sender
      .send(frame::Body::ExecInput(rbep::ExecInput {
        body: Some(rbep::exec_input::Body::Stdin(b"reverse-input\n".to_vec())),
      }))
      .await
      .expect("send rev exec stdin");
    let out = rev_exec.receiver.recv().await.expect("recv rev exec stdout");
    assert!(matches!(
      out.body,
      Some(frame::Body::ExecOutput(rbep::ExecOutput {
        offset: 0,
        body: Some(rbep::exec_output::Body::Stdout(ref b)),
      })) if b == b"reverse-output\n"
    ));
    let close = rev_exec.receiver.recv().await.expect("recv rev exec close");
    assert!(matches!(
      close.body,
      Some(frame::Body::Close(rbep::StreamClose { code, ref message }))
        if code == i32::from(rbep::StatusCode::Ok) && message == "rev exec done"
    ));
  };

  tokio::time::timeout(Duration::from_secs(5), async {
    tokio::join!(fwd_client_flow, rev_fs_flow, rev_exec_flow);
    server_fwd_handler.await.unwrap();
    client_rev_handler.await.unwrap();
  })
  .await
  .expect("bidirectional mirror streams should complete without deadlock");

  client.close(rbep::StatusCode::Ok, "mirror done");
  let server_reason = tokio::time::timeout(Duration::from_secs(5), server.ended()).await.expect("server should observe client close");
  assert!(server_reason.contains("mirror done"), "unexpected reason: {server_reason}");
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
  let reason = tokio::time::timeout(Duration::from_secs(5), session.ended()).await.expect("session should end on credit overflow");
  assert!(reason.contains("credit overflow"), "unexpected reason: {reason}");
  server_task.await.unwrap();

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
  let reason = tokio::time::timeout(Duration::from_secs(5), session.ended()).await.expect("session should end on stream credit overflow");
  assert!(reason.contains("credit overflow"), "unexpected reason: {reason}");
  server_task.await.unwrap();
}

#[tokio::test]
async fn oversized_frame_rejected_upfront_without_deadlock() {
  let (client_io, server_io) = tokio::io::duplex(64 * 1024);
  let mut server = MockPeer::new(server_io);
  let _server_task = tokio::spawn(async move {
    server.handshake(vec!["exec".into()], MIN_FRAME_BYTES as u32).await;
    let _open = server.recv().await;
  });

  let session = Session::connect(client_io, Hello::default()).await.expect("connect");
  let stream = session.open_exec(rbep::ExecStart::default()).expect("open");

  // Payload larger than peer_limit must fail immediately with Protocol error rather than deadlocking.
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
}

#[tokio::test]
async fn stream_close_wakes_blocked_send() {
  let (client_io, server_io) = tokio::io::duplex(4 * MIN_FRAME_BYTES);
  let mut server = MockPeer::new(server_io);
  let server_task = tokio::spawn(async move {
    server.handshake(vec!["exec".into()], MIN_FRAME_BYTES as u32).await;
    let _open = server.recv().await;
    let _a = server.recv().await;
    let _b = server.recv().await;
    let _close = server.recv().await;
    server
  });

  let session = Session::connect(client_io, Hello::default()).await.expect("connect");
  let stream = session.open_exec(rbep::ExecStart::default()).expect("open");

  // Exhaust stream credit completely.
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

  let res = tokio::time::timeout(Duration::from_secs(2), blocked).await.expect("blocked send should wake up on stream close").expect("join");
  assert!(matches!(res, Err(SessionError::Ended(_))), "expected Ended error, got {res:?}");
  let _server = server_task.await.unwrap();
  assert!(!session.is_ended(), "closing one stream must not end the session");
}

#[tokio::test]
async fn incoming_stream_queue_full_returns_unavailable_and_reject_returns_unsupported() {
  let (client_io, server_io) = tokio::io::duplex(256 * 1024);
  let server_task = tokio::spawn(Session::accept(server_io, ServerConfig::default()));
  let client = Session::connect(client_io, Hello::default()).await.expect("connect");
  let server = server_task.await.unwrap().expect("accept");

  // Fill the bounded incoming stream queue without draining it.
  let mut held = Vec::new();
  for _ in 0..INCOMING_STREAM_BUFFER {
    held.push(server.open_exec(rbep::ExecStart::default()).expect("open"));
  }
  // One more stream overflows the queue -> StatusCode::Unavailable.
  let mut overflow = server.open_exec(rbep::ExecStart::default()).expect("open overflow");
  let close = tokio::time::timeout(Duration::from_secs(5), overflow.receiver.recv())
    .await
    .expect("timeout waiting for Unavailable")
    .expect("Close frame");
  assert!(matches!(
    close.body,
    Some(frame::Body::Close(rbep::StreamClose { code, .. })) if code == i32::from(rbep::StatusCode::Unavailable)
  ));

  // Explicitly rejecting incoming streams -> StatusCode::Unsupported.
  client.reject_incoming_streams();
  let mut rejected = server.open_exec(rbep::ExecStart::default()).expect("open after reject");
  let close = tokio::time::timeout(Duration::from_secs(5), rejected.receiver.recv())
    .await
    .expect("timeout waiting for Unsupported")
    .expect("Close frame");
  assert!(matches!(
    close.body,
    Some(frame::Body::Close(rbep::StreamClose { code, .. })) if code == i32::from(rbep::StatusCode::Unsupported)
  ));
}
