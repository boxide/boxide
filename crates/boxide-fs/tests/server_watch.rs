//! Integration tests for host filesystem watcher event streaming over `serve_stream`.

mod common;

use boxide_fs::rbep_cap;
use boxide_fs::server::HostFs;
use boxide_fs::wire::ROOT_INO;
use boxide_proto::rbep::v1;
use common::req;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;

#[tokio::test]
async fn serve_stream_pushes_fs_events_on_external_host_writes() {
  let tmp = tempfile::tempdir().unwrap();
  let tracked = tmp.path().join("tracked.txt");
  std::fs::write(&tracked, b"v1").unwrap();

  let (req_tx, req_rx) = mpsc::channel::<Result<v1::FsRequest, &'static str>>(32);
  let (resp_tx, mut resp_rx) = mpsc::channel::<v1::FsResponse>(32);

  let root_bytes = tmp.path().to_string_lossy().into_owned().into_bytes();
  let mount_req = v1::FsMount {
    root: root_bytes,
    read_only: false,
    lock_mode: v1::FsLockMode::Local as i32,
    ..Default::default()
  };
  let server = tokio::spawn(HostFs::serve_stream(mount_req, ReceiverStream::new(req_rx), resp_tx, HostFs::open_mount));

  let mounted_resp = resp_rx.recv().await.expect("mounted reply");
  let Some(v1::fs_response::Body::Mounted(mounted)) = mounted_resp.body else {
    panic!("expected Mounted, got {:?}", mounted_resp.body);
  };
  assert!(mounted.capabilities.iter().any(|c| c == rbep_cap::WATCH), "writable directory mount should advertise fs.watch");

  // Lookup `tracked.txt` so HostFs assigns and tracks its session inode.
  let lookup_req = req(v1::fs_request::Body::Lookup(v1::FsLookup {
    parent: ROOT_INO,
    name: b"tracked.txt".to_vec(),
  }));
  let lookup_id = lookup_req.id;
  req_tx.send(Ok(lookup_req)).await.unwrap();

  let tracked_ino = loop {
    let resp = resp_rx.recv().await.expect("lookup reply");
    if resp.id == lookup_id {
      let Some(v1::fs_response::Body::Entry(entry)) = resp.body else {
        panic!("expected Entry, got {:?}", resp.body);
      };
      break entry.attr.unwrap().ino;
    }
  };

  // Give the OS watcher a brief moment to arm on macOS FSEvents / Linux inotify.
  tokio::time::sleep(std::time::Duration::from_millis(80)).await;

  // Simulate an external host edit (e.g. macOS IDE or routed command).
  std::fs::write(&tracked, b"v2-external").unwrap();

  let received = tokio::time::timeout(std::time::Duration::from_secs(5), async {
    while let Some(resp) = resp_rx.recv().await {
      if resp.id == 0
        && let Some(v1::fs_response::Body::FsEvents(batch)) = resp.body
        && let Some(ev) = batch.events.iter().find(|e| e.path == b"tracked.txt")
      {
        return (batch.seq, ev.clone());
      }
    }
    panic!("stream closed before FsEventBatch arrived");
  })
  .await
  .expect("expected FsEventBatch within 5s after external host write");

  assert!(received.0 >= 1);
  assert_eq!(received.1.name, b"tracked.txt");
  assert_eq!(received.1.parent_ino, ROOT_INO);
  assert_eq!(received.1.ino, tracked_ino);

  // Verify WatchControl round-trip succeeds cleanly.
  let ctrl_req = req(v1::fs_request::Body::WatchControl(v1::FsWatchControl {
    enabled: false,
    debounce_ms: 50,
  }));
  let ctrl_id = ctrl_req.id;
  req_tx.send(Ok(ctrl_req)).await.unwrap();
  loop {
    let resp = resp_rx.recv().await.expect("watch_control reply");
    if resp.id == ctrl_id {
      assert!(matches!(resp.body, Some(v1::fs_response::Body::Ok(_))));
      break;
    }
  }

  drop(req_tx);
  server.await.expect("serve_stream task panicked").expect("serve_stream exited cleanly");
}

