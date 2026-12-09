//! Integration tests for host filesystem watcher event streaming over `HostFs::serve`.

use boxide_fs::client::FsClient;
use boxide_fs::server::HostFs;
use boxide_fs::wire::ROOT_INO;
use boxide_fs::{ChannelTransport, rbep_cap};
use boxide_proto::rbep::v1;

#[tokio::test]
async fn serve_pushes_fs_events_on_external_host_writes() {
  let tmp = tempfile::tempdir().unwrap();
  let tracked = tmp.path().join("tracked.txt");
  std::fs::write(&tracked, b"v1").unwrap();

  let (client_transport, server_transport) = ChannelTransport::pair(32);

  let root_bytes = tmp.path().to_string_lossy().into_owned().into_bytes();
  let mount_req = v1::FsMount {
    root: root_bytes,
    read_only: false,
    lock_mode: v1::FsLockMode::Local as i32,
    ..Default::default()
  };
  let server = tokio::spawn(HostFs::serve(mount_req, server_transport, HostFs::open_mount));

  let (mounted, client) = FsClient::connect(client_transport).await.expect("connect");
  assert!(mounted.capabilities.iter().any(|c| c == rbep_cap::WATCH), "writable directory mount should advertise fs.watch");

  // Lookup `tracked.txt` so HostFs assigns and tracks its session inode.
  let entry = client.lookup(ROOT_INO, "tracked.txt".into()).await.expect("lookup tracked.txt");
  let tracked_ino = entry.attr.unwrap().ino;

  // Give the OS watcher a brief moment to arm on macOS FSEvents / Linux inotify.
  tokio::time::sleep(std::time::Duration::from_millis(80)).await;

  // Simulate an external host edit (e.g. macOS IDE or routed command).
  std::fs::write(&tracked, b"v2-external").unwrap();

  let received = tokio::time::timeout(std::time::Duration::from_secs(5), async {
    loop {
      let batch = client.recv_events().await.expect("event batch");
      if let Some(ev) = batch.events.iter().find(|e| e.path == b"tracked.txt") {
        return (batch.seq, ev.clone());
      }
    }
  })
  .await
  .expect("expected FsEventBatch within 5s after external host write");

  assert!(received.0 >= 1);
  assert_eq!(received.1.name, b"tracked.txt");
  assert_eq!(received.1.parent_ino, ROOT_INO);
  assert_eq!(received.1.ino, tracked_ino);

  // Verify WatchControl round-trip succeeds cleanly.
  client.watch_control(false, 50).await.expect("watch_control");

  drop(client);
  server.await.expect("serve task panicked").expect("serve exited cleanly");
}
