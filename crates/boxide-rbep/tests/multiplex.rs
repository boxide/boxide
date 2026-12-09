mod common;

use std::collections::HashMap;
use std::time::Duration;

use boxide_proto::rbep::v1::{self as rbep, frame};
use boxide_rbep::{DEFAULT_INCOMING_STREAM_BUFFER, Hello, ServerConfig, Session};

use common::MockPeer;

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
    Hello::new().with_capabilities(vec!["exec".into(), "exec.hold".into(), "fs".into()]),
  )
  .await
  .expect("connect");

  let fs_session = session.clone();

  let (exec_tx, mut exec_rx) = session
    .open_exec(rbep::ExecStart {
      argv: vec!["cat".into()],
      ..Default::default()
    })
    .expect("open exec")
    .into_split();
  let (fs_tx, mut fs_rx) = fs_session
    .open_fs(rbep::FsMount {
      root: b"/workspace".to_vec(),
      read_only: false,
      lock_mode: rbep::FsLockMode::Local as i32,
      resume: Vec::new(),
      extensions: HashMap::new(),
    })
    .expect("open fs")
    .into_split();
  let (attach_tx, mut attach_rx) = session
    .open_attach(rbep::ExecAttach {
      process: "proc-1".into(),
      offset: 100,
    })
    .expect("open attach")
    .into_split();

  assert_eq!(exec_tx.id(), 1);
  assert_eq!(fs_tx.id(), 3);
  assert_eq!(attach_tx.id(), 5);

  exec_tx
    .send(frame::Body::ExecInput(rbep::ExecInput {
      body: Some(rbep::exec_input::Body::Stdin(b"hi exec\n".to_vec())),
    }))
    .await
    .expect("send exec stdin");
  fs_tx
    .send(frame::Body::FsRequest(rbep::FsRequest {
      id: 42,
      body: Some(rbep::fs_request::Body::Statfs(rbep::FsStatFs { ino: 1 })),
    }))
    .await
    .expect("send fs request");

  let (fs_reply, exec_reply, attach_reply) = tokio::join!(fs_rx.recv(), exec_rx.recv(), attach_rx.recv());

  assert!(matches!(
    fs_reply.expect("fs recv").and_then(|f| f.body),
    Some(frame::Body::FsResponse(rbep::FsResponse {
      id: 42,
      body: Some(rbep::fs_response::Body::Mounted(ref m)),
    })) if m.generation == 7
  ));
  assert!(matches!(
    exec_reply.expect("exec recv").and_then(|f| f.body),
    Some(frame::Body::ExecOutput(rbep::ExecOutput {
      offset: 0,
      body: Some(rbep::exec_output::Body::Stdout(ref b)),
    })) if b == b"from exec\n"
  ));
  assert!(matches!(
    attach_reply.expect("attach recv").and_then(|f| f.body),
    Some(frame::Body::ExecOutput(rbep::ExecOutput {
      offset: 100,
      body: Some(rbep::exec_output::Body::Stdout(ref b)),
    })) if b == b"replayed"
  ));

  let _server = server_task.await.expect("server task join");
}

#[tokio::test]
async fn incoming_stream_rejected_when_rejected_or_wrong_parity() {
  // 1. Explicitly rejected -> StreamClose(StatusCode::Unsupported).
  let (client_io, server_io) = tokio::io::duplex(64 * 1024);
  let server_task = tokio::spawn(Session::accept(server_io, ServerConfig::default()));
  let client = Session::connect(client_io, Hello::new().with_capabilities(vec!["exec".into()]))
    .await
    .expect("connect");
  let server = server_task.await.expect("server join").expect("accept");

  client.reject_incoming_streams();

  let mut rev_stream = server.open_exec(rbep::ExecStart::default()).expect("server open_exec");
  assert_eq!(rev_stream.id(), 2);

  let close = tokio::time::timeout(Duration::from_secs(5), rev_stream.receiver.recv())
    .await
    .expect("timeout waiting for unsupported close")
    .expect("recv result")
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
  tokio::time::timeout(Duration::from_secs(5), server_task)
    .await
    .expect("parity check")
    .expect("join");
}

#[tokio::test]
async fn bidirectional_mirror_multiplexes_forward_exec_and_reverse_fs_and_exec() {
  let (client_io, server_io) = tokio::io::duplex(256 * 1024);

  let server_cfg = ServerConfig::new()
    .with_expected_token(b"mirror-token".to_vec())
    .with_capabilities(vec!["exec".into(), "fs".into(), "fs.write".into()])
    .with_extensions(vec!["boxide.mirror".into()])
    .with_term_grace_ms(3_000)
    .with_hold_ms(30_000)
    .with_hold_buffer_bytes(128 * 1024);

  let (client_res, server_res) = tokio::join!(
    Session::connect(
      client_io,
      Hello::new()
        .with_capabilities(vec!["exec".into(), "fs".into(), "fs.watch".into()])
        .with_extensions(vec!["boxide.mirror".into(), "boxide.unknown".into()])
        .with_token(b"mirror-token".to_vec()),
    ),
    Session::accept(server_io, server_cfg),
  );
  let client = client_res.expect("client connect");
  let server = server_res.expect("server accept");

  assert!(client.granted("exec"));
  assert!(client.granted("fs"));
  assert!(!client.granted("fs.watch"));
  assert!(!client.granted("fs.write"));
  assert_eq!(client.welcome().extensions, vec!["boxide.mirror"]);
  assert_eq!(server.welcome().capabilities, vec!["exec", "fs"]);
  assert_eq!(server.welcome().term_grace_ms, 3_000);
  assert_eq!(server.welcome().hold_ms, 30_000);
  assert_eq!(server.welcome().hold_buffer_bytes, 128 * 1024);

  let mut client_incoming = client.incoming_streams();

  let mut fwd_exec = client
    .open_exec(rbep::ExecStart {
      argv: vec!["sh".into(), "-c".into(), "echo forward".into()],
      ..Default::default()
    })
    .expect("open forward exec");
  assert_eq!(fwd_exec.id(), 1);

  let mut rev_fs = server
    .open_fs(rbep::FsMount {
      root: b"/host-mirror".to_vec(),
      read_only: false,
      lock_mode: rbep::FsLockMode::Local as i32,
      resume: Vec::new(),
      extensions: HashMap::new(),
    })
    .expect("open reverse fs");
  assert_eq!(rev_fs.id(), 2);

  let mut rev_exec = server
    .open_exec(rbep::ExecStart {
      argv: vec!["git".into(), "status".into()],
      ..Default::default()
    })
    .expect("open reverse exec");
  assert_eq!(rev_exec.id(), 4);

  let server_for_fwd = server.clone();
  let server_fwd_handler = tokio::spawn(async move {
    let mut inc = server_for_fwd.accept_stream().await.expect("server incoming forward exec");
    assert_eq!(inc.id, 1);
    assert!(matches!(
      inc.open,
      rbep::stream_open::Kind::Exec(ref start) if start.argv == vec!["sh", "-c", "echo forward"]
    ));

    let stdin_frame = inc.stream.receiver.recv().await.expect("recv").expect("forward stdin");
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

  let client_rev_handler = tokio::spawn(async move {
    let mut handled_fs = false;
    let mut handled_exec = false;
    let mut tasks = Vec::new();
    while !handled_fs || !handled_exec {
      let mut inc = client_incoming.recv().await.expect("recv").expect("client incoming reverse stream");
      match inc.open {
        rbep::stream_open::Kind::Fs(mount) => {
          assert_eq!(inc.id, 2);
          assert_eq!(mount.root, b"/host-mirror");
          handled_fs = true;
          tasks.push(tokio::spawn(async move {
            let req = inc.stream.receiver.recv().await.expect("recv").expect("reverse fs request");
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
            let stdin_frame = inc.stream.receiver.recv().await.expect("recv").expect("reverse exec stdin");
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
      task.await.expect("handler join");
    }
  });

  let fwd_client_flow = async {
    fwd_exec
      .sender
      .send(frame::Body::ExecInput(rbep::ExecInput {
        body: Some(rbep::exec_input::Body::Stdin(b"hello-sandbox\n".to_vec())),
      }))
      .await
      .expect("send fwd stdin");
    let out = fwd_exec.receiver.recv().await.expect("recv").expect("recv fwd stdout");
    assert!(matches!(
      out.body,
      Some(frame::Body::ExecOutput(rbep::ExecOutput {
        offset: 0,
        body: Some(rbep::exec_output::Body::Stdout(ref b)),
      })) if b == b"hello-from-sandbox\n"
    ));
    let close = fwd_exec.receiver.recv().await.expect("recv").expect("recv fwd close");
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
    let resp = rev_fs.receiver.recv().await.expect("recv").expect("recv rev fs resp");
    assert!(matches!(
      resp.body,
      Some(frame::Body::FsResponse(rbep::FsResponse {
        id: 99,
        body: Some(rbep::fs_response::Body::Mounted(ref m)),
      })) if m.generation == 11
    ));
    let close = rev_fs.receiver.recv().await.expect("recv").expect("recv rev fs close");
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
    let out = rev_exec.receiver.recv().await.expect("recv").expect("recv rev exec stdout");
    assert!(matches!(
      out.body,
      Some(frame::Body::ExecOutput(rbep::ExecOutput {
        offset: 0,
        body: Some(rbep::exec_output::Body::Stdout(ref b)),
      })) if b == b"reverse-output\n"
    ));
    let close = rev_exec.receiver.recv().await.expect("recv").expect("recv rev exec close");
    assert!(matches!(
      close.body,
      Some(frame::Body::Close(rbep::StreamClose { code, ref message }))
        if code == i32::from(rbep::StatusCode::Ok) && message == "rev exec done"
    ));
  };

  tokio::time::timeout(Duration::from_secs(5), async {
    tokio::join!(fwd_client_flow, rev_fs_flow, rev_exec_flow);
    server_fwd_handler.await.expect("server fwd join");
    client_rev_handler.await.expect("client rev join");
  })
  .await
  .expect("bidirectional mirror streams should complete without deadlock");

  client.close(rbep::StatusCode::Ok, "mirror done");
  let server_reason = tokio::time::timeout(Duration::from_secs(5), server.ended())
    .await
    .expect("server should observe client close")
    .expect("clean client close should yield Ok");
  assert!(server_reason.contains("mirror done"), "unexpected reason: {server_reason}");
}

#[tokio::test]
async fn incoming_stream_queue_full_returns_unavailable_and_reject_returns_unsupported() {
  let (client_io, server_io) = tokio::io::duplex(256 * 1024);
  let server_task = tokio::spawn(Session::accept(server_io, ServerConfig::default()));
  let client = Session::connect(client_io, Hello::default()).await.expect("connect");
  let server = server_task.await.expect("server join").expect("accept");

  let mut held = Vec::new();
  for _ in 0..DEFAULT_INCOMING_STREAM_BUFFER {
    held.push(server.open_exec(rbep::ExecStart::default()).expect("open"));
  }

  let mut overflow = server.open_exec(rbep::ExecStart::default()).expect("open overflow");
  let close = tokio::time::timeout(Duration::from_secs(5), overflow.receiver.recv())
    .await
    .expect("timeout waiting for Unavailable")
    .expect("recv result")
    .expect("Close frame");
  assert!(matches!(
    close.body,
    Some(frame::Body::Close(rbep::StreamClose { code, .. })) if code == i32::from(rbep::StatusCode::Unavailable)
  ));

  client.reject_incoming_streams();
  let mut rejected = server.open_exec(rbep::ExecStart::default()).expect("open after reject");
  let close = tokio::time::timeout(Duration::from_secs(5), rejected.receiver.recv())
    .await
    .expect("timeout waiting for Unsupported")
    .expect("recv result")
    .expect("Close frame");
  assert!(matches!(
    close.body,
    Some(frame::Body::Close(rbep::StreamClose { code, .. })) if code == i32::from(rbep::StatusCode::Unsupported)
  ));
}
