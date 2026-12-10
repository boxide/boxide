//! Integration tests for [`boxide_fs::client::FsClient`] multiplexing and reconnection.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use boxide_fs::client::{FsClient, SessionConnector, SessionResponseStream};
use boxide_fs::rbep_cap;
use boxide_fs::wire::errno::EIO;
use boxide_fs::{ChannelTransport, Error};
use boxide_proto::rbep::v1::{
  FsAttr, FsAttrReply, FsError, FsEventBatch, FsLockMode, FsMounted, FsRequest, FsResponse, FsStatFsReply, fs_request, fs_response,
};
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;

#[tokio::test]
async fn rpc_client_multiplexes_out_of_order_responses() {
  let (req_tx, mut req_rx) = mpsc::channel::<FsRequest>(16);
  let (resp_tx, resp_rx) = mpsc::channel::<FsResponse>(16);

  let client = FsClient::from_transport(ChannelTransport::new(req_tx, resp_rx));

  // Mock server that collects two requests and replies in reverse order.
  tokio::spawn(async move {
    let r1 = req_rx.recv().await.unwrap();
    let r2 = req_rx.recv().await.unwrap();

    // Reply to r2 first, then r1.
    for r in [r2, r1] {
      let body = match r.body.unwrap() {
        fs_request::Body::Statfs(s) => fs_response::Body::Statfs(FsStatFsReply {
          blocks: s.ino * 100,
          ..Default::default()
        }),
        fs_request::Body::Getattr(g) => fs_response::Body::Attr(FsAttrReply {
          attr: Some(FsAttr {
            ino: g.ino,
            size: g.ino * 10,
            ..Default::default()
          }),
        }),
        _ => fs_response::Body::Error(FsError {
          errno: EIO,
          message: "unexpected".into(),
        }),
      };
      resp_tx
        .send(FsResponse {
          id: r.id,
          body: Some(body),
        })
        .await
        .unwrap();
    }
  });

  let (stat, attr) = tokio::join!(client.statfs(123), client.getattr(42, None));
  assert_eq!(stat.unwrap().blocks, 12300);
  assert_eq!(attr.unwrap().size, 420);
}

#[tokio::test]
async fn rpc_client_fails_fast_with_eio_on_disconnect() {
  let (req_tx, mut req_rx) = mpsc::channel::<FsRequest>(8);
  let (resp_tx, resp_rx) = mpsc::channel::<FsResponse>(8);

  let client = FsClient::from_transport(ChannelTransport::new(req_tx, resp_rx));

  // Receive the request and immediately drop the response stream (disconnect).
  tokio::spawn(async move {
    let _req = req_rx.recv().await.unwrap();
    drop(resp_tx);
  });

  let err = client.statfs(1).await.unwrap_err();
  assert_eq!(err, EIO);
  assert!(client.is_cancelled());

  // Subsequent calls after disconnect also fail immediately with EIO.
  assert_eq!(client.statfs(2).await.unwrap_err(), EIO);
}

#[tokio::test]
async fn rpc_client_reconnects_after_transient_disconnect_and_replays_mount() {
  let (req_tx1, mut req_rx1) = mpsc::channel::<FsRequest>(8);
  let (resp_tx1, resp_rx1) = mpsc::channel::<boxide_fs::Result<FsResponse>>(8);

  let attempts = Arc::new(AtomicUsize::new(0));
  let attempts_for_conn = Arc::clone(&attempts);
  let connector: SessionConnector = Arc::new(move || {
    let attempt = attempts_for_conn.fetch_add(1, Ordering::SeqCst);
    Box::pin(async move {
      let (tx, mut rx) = mpsc::channel::<FsRequest>(8);
      let (resp_tx, resp_rx) = mpsc::channel::<boxide_fs::Result<FsResponse>>(8);

      tokio::spawn(async move {
        if attempt == 0 {
          let _ = resp_tx
            .send(Ok(FsResponse {
              id: 0,
              body: Some(fs_response::Body::Error(FsError {
                errno: EIO,
                message: "host not connected".into(),
              })),
            }))
            .await;
          return;
        }

        resp_tx
          .send(Ok(FsResponse {
            id: 0,
            body: Some(fs_response::Body::Mounted(FsMounted {
              read_only: false,
              lock_mode: FsLockMode::Local.into(),
              ..Default::default()
            })),
          }))
          .await
          .unwrap();

        while let Some(req) = rx.recv().await {
          let body = match req.body.unwrap() {
            fs_request::Body::Statfs(s) => fs_response::Body::Statfs(FsStatFsReply {
              blocks: s.ino,
              ..Default::default()
            }),
            fs_request::Body::Getattr(g) => fs_response::Body::Attr(FsAttrReply {
              attr: Some(FsAttr {
                ino: g.ino,
                size: 77,
                ..Default::default()
              }),
            }),
            _ => fs_response::Body::Error(FsError {
              errno: EIO,
              message: "unexpected".into(),
            }),
          };
          if resp_tx
            .send(Ok(FsResponse {
              id: req.id,
              body: Some(body),
            }))
            .await
            .is_err()
          {
            break;
          }
        }
      });

      let stream: SessionResponseStream = Box::pin(ReceiverStream::new(resp_rx));
      Ok((tx, stream))
    })
  });

  let client = FsClient::with_connector(req_tx1, ReceiverStream::new(resp_rx1), connector, Duration::from_secs(5));

  tokio::spawn(async move {
    let _req = req_rx1.recv().await.unwrap();
    drop(resp_tx1);
  });

  let err = client.statfs(1).await.unwrap_err();
  assert_eq!(err, EIO);
  assert!(!client.is_cancelled());

  let stat = client.statfs(999).await.unwrap();
  assert_eq!(stat.blocks, 999);
  let attr = client.getattr(1, None).await.unwrap();
  assert_eq!(attr.ino, 1);
  assert_eq!(attr.size, 77);

  assert!(!client.is_cancelled());
  assert_eq!(client.session_epoch(), 1);
  assert_eq!(attempts.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn rpc_client_cancels_when_reconnect_window_exhausted() {
  let (req_tx, mut req_rx) = mpsc::channel::<FsRequest>(8);
  let (resp_tx, resp_rx) = mpsc::channel::<boxide_fs::Result<FsResponse>>(8);

  let attempts = Arc::new(AtomicUsize::new(0));
  let attempts_for_conn = Arc::clone(&attempts);
  let connector: SessionConnector = Arc::new(move || {
    attempts_for_conn.fetch_add(1, Ordering::SeqCst);
    Box::pin(async move { Err(Error::Protocol("host unavailable".into())) })
  });

  let client = FsClient::with_connector(req_tx, ReceiverStream::new(resp_rx), connector, Duration::from_millis(120));

  tokio::spawn(async move {
    let _req = req_rx.recv().await.unwrap();
    drop(resp_tx);
  });

  let err = client.statfs(1).await.unwrap_err();
  assert_eq!(err, EIO);

  tokio::time::timeout(Duration::from_secs(2), client.cancelled()).await.expect("expected cancellation after reconnect window");
  assert!(client.is_cancelled());
  assert!(attempts.load(Ordering::SeqCst) >= 1);
  assert_eq!(client.statfs(2).await.unwrap_err(), EIO);
}

#[tokio::test]
async fn repro_f13_reconnect_survives_early_fs_events_before_mounted() {
  let attempts = Arc::new(AtomicUsize::new(0));
  let attempts_for_conn = Arc::clone(&attempts);

  let (init_req_tx, init_req_rx) = mpsc::channel::<FsRequest>(16);
  let (init_resp_tx, init_resp_rx) = mpsc::channel::<boxide_fs::Result<FsResponse>>(16);
  // Immediately close initial stream to trigger reconnect.
  drop(init_req_rx);
  drop(init_resp_tx);

  let connector: SessionConnector = Arc::new(move || {
    let attempts = Arc::clone(&attempts_for_conn);
    Box::pin(async move {
      let n = attempts.fetch_add(1, Ordering::SeqCst);
      let (req_tx, mut req_rx) = mpsc::channel::<FsRequest>(16);
      let (resp_tx, resp_rx) = mpsc::channel::<boxide_fs::Result<FsResponse>>(16);
      tokio::spawn(async move {
        if n == 0 {
          // Early FsEventBatch (id=0) arrives ahead of FsMounted on reconnect.
          let _ = resp_tx
            .send(Ok(FsResponse {
              id: 0,
              body: Some(fs_response::Body::FsEvents(FsEventBatch {
                seq: 1,
                events: vec![],
              })),
            }))
            .await;
        }
        let _ = resp_tx
          .send(Ok(FsResponse {
            id: 0,
            body: Some(fs_response::Body::Mounted(FsMounted {
              root: Some(FsAttr {
                ino: 1,
                ..Default::default()
              }),
              generation: 1,
              read_only: false,
              lock_mode: FsLockMode::Local.into(),
              capabilities: vec![rbep_cap::WATCH.to_owned()],
              ..Default::default()
            })),
          }))
          .await;
        while let Some(req) = req_rx.recv().await {
          if let Some(fs_request::Body::Statfs(s)) = req.body {
            let _ = resp_tx
              .send(Ok(FsResponse {
                id: req.id,
                body: Some(fs_response::Body::Statfs(FsStatFsReply {
                  blocks: s.ino,
                  ..Default::default()
                })),
              }))
              .await;
          }
        }
      });
      Ok((req_tx, Box::pin(ReceiverStream::new(resp_rx)) as _))
    })
  });

  let client = FsClient::with_connector(init_req_tx, ReceiverStream::new(init_resp_rx), connector, Duration::from_secs(2));

  let deadline = std::time::Instant::now() + Duration::from_secs(2);
  while client.session_epoch() < 1 && std::time::Instant::now() < deadline {
    tokio::time::sleep(Duration::from_millis(10)).await;
  }
  assert_eq!(client.session_epoch(), 1, "client should have reconnected once");

  let stat = tokio::time::timeout(Duration::from_secs(2), client.statfs(1)).await;
  assert!(matches!(stat, Ok(Ok(_))), "statfs after reconnect failed: {stat:?}");
  assert_eq!(attempts.load(Ordering::SeqCst), 1, "early FsEventBatch before FsMounted tore down reconnect attempt 0 and forced retries!");
}

#[tokio::test]
async fn rpc_client_cancel_aborts_reconnect_immediately() {
  let (req_tx, mut req_rx) = mpsc::channel::<FsRequest>(8);
  let (resp_tx, resp_rx) = mpsc::channel::<boxide_fs::Result<FsResponse>>(8);

  let attempts = Arc::new(AtomicUsize::new(0));
  let attempts_for_conn = Arc::clone(&attempts);
  let first_attempt_seen = Arc::new(tokio::sync::Notify::new());
  let first_attempt_notify = Arc::clone(&first_attempt_seen);

  let connector: SessionConnector = Arc::new(move || {
    let attempts = Arc::clone(&attempts_for_conn);
    let notify = Arc::clone(&first_attempt_notify);
    Box::pin(async move {
      attempts.fetch_add(1, Ordering::SeqCst);
      notify.notify_one();
      Err(Error::Protocol("temporary outage".into()))
    })
  });

  // Use a long reconnect window so cancellation must abort immediately rather
  // than waiting for the window to expire.
  let client = FsClient::with_connector(req_tx, ReceiverStream::new(resp_rx), connector, Duration::from_secs(60));

  // Trigger disconnect -> enters reconnect loop.
  tokio::spawn(async move {
    let _req = req_rx.recv().await.unwrap();
    drop(resp_tx);
  });
  assert_eq!(client.statfs(1).await.unwrap_err(), EIO);

  // Wait for the first reconnect attempt, then cancel as on FsForceUnmount.
  tokio::time::timeout(Duration::from_secs(2), first_attempt_seen.notified()).await.expect("expected reconnect loop to start");

  let start = std::time::Instant::now();
  client.cancel();
  tokio::time::timeout(Duration::from_secs(1), client.cancelled()).await.expect("cancel() must terminate reconnect loop immediately");
  assert!(start.elapsed() < Duration::from_secs(1));
  assert!(client.is_cancelled());
  assert_eq!(client.statfs(2).await.unwrap_err(), EIO);
}

#[tokio::test]
async fn rpc_client_cancel_before_disconnect_skips_reconnect_entirely() {
  let (req_tx, _req_rx) = mpsc::channel::<FsRequest>(8);
  let (resp_tx, resp_rx) = mpsc::channel::<boxide_fs::Result<FsResponse>>(8);

  let attempts = Arc::new(AtomicUsize::new(0));
  let attempts_for_conn = Arc::clone(&attempts);
  let connector: SessionConnector = Arc::new(move || {
    attempts_for_conn.fetch_add(1, Ordering::SeqCst);
    Box::pin(async move { Err(Error::Protocol("should never be called".into())) })
  });

  let client = FsClient::with_connector(req_tx, ReceiverStream::new(resp_rx), connector, Duration::from_secs(60));

  // Explicit cancel (e.g. server-initiated FsForceUnmount) followed by stream drop.
  client.cancel();
  drop(resp_tx);

  tokio::time::timeout(Duration::from_secs(1), client.cancelled()).await.expect("expected immediate cancellation");
  // Give the background loop a moment to exit and confirm zero reconnect attempts.
  tokio::time::sleep(Duration::from_millis(50)).await;
  assert_eq!(attempts.load(Ordering::SeqCst), 0);
}
