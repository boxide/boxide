use std::ffi::OsStr;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use boxide_proto::rbep::v1::{FsAttr, FsCreated, FsFileType, FsLockMode, FsOpened, FsRequest, FsResponse, fs_request, fs_response};
use bytes::Bytes;
use fuser::{FopenFlags, OpenFlags};
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;

use super::mount::target;
use super::{BoxideFs, mount_with_stream};
use crate::client::MountConfig;
use crate::client::cache::inode_ledger::InodeLedger;
use crate::client::cache::small_file::SmallFileCache;
use crate::client::rpc::FsRpcClient;

fn current_uid_gid() -> (u32, u32) {
  unsafe { (libc::geteuid(), libc::getegid()) }
}

// ---------------------------------------------------------------------------
// Mount target preparation tests
// ---------------------------------------------------------------------------

#[test]
fn file_target_preserves_existing_content_and_siblings() {
  let dir = tempfile::tempdir().unwrap();
  let target_path = dir.path().join("config/settings.json");
  let (uid, gid) = current_uid_gid();
  target::prepare(&target_path, FsFileType::Regular, uid, gid).unwrap();
  assert!(target_path.is_file());
  std::fs::write(&target_path, b"existing").unwrap();
  let sibling = target_path.with_file_name("history.json");
  std::fs::write(&sibling, b"history").unwrap();
  target::prepare(&target_path, FsFileType::Regular, uid, gid).unwrap();
  assert_eq!(std::fs::read(&target_path).unwrap(), b"existing");
  assert_eq!(std::fs::read(&sibling).unwrap(), b"history");
  assert!(target::prepare(&target_path, FsFileType::Directory, uid, gid).is_err());
  assert!(target::prepare(target_path.parent().unwrap(), FsFileType::Regular, uid, gid).is_err());
}

#[test]
fn target_symlinks_are_rejected_without_touching_the_destination() {
  let dir = tempfile::tempdir().unwrap();
  let file = dir.path().join("original");
  let link = dir.path().join("link");
  std::fs::write(&file, b"original").unwrap();
  std::os::unix::fs::symlink(&file, &link).unwrap();
  let (uid, gid) = current_uid_gid();
  assert!(target::prepare(&link, FsFileType::Regular, uid, gid).is_err());
  assert_eq!(std::fs::read(&file).unwrap(), b"original");
}

#[test]
fn directory_fast_path_accepts_existing_dir_and_symlink_and_rejects_file() {
  let dir = tempfile::tempdir().unwrap();
  let (uid, gid) = current_uid_gid();
  let existing = dir.path().join("existing");
  std::fs::create_dir(&existing).unwrap();
  target::prepare(&existing, FsFileType::Directory, uid, gid).unwrap();

  let dir_link = dir.path().join("dir-link");
  std::os::unix::fs::symlink(&existing, &dir_link).unwrap();
  target::prepare(&dir_link, FsFileType::Directory, uid, gid).unwrap();

  let file = dir.path().join("regular");
  std::fs::write(&file, b"x").unwrap();
  assert!(target::prepare(&file, FsFileType::Directory, uid, gid).is_err());
}

// ---------------------------------------------------------------------------
// FUSE3 unit & live /dev/fuse integration tests
// ---------------------------------------------------------------------------

// ROOT CAUSE:
//
// If a guest opened or created a file with POSIX `O_*` flags (such as
// `O_WRONLY | O_CREAT | O_EXCL` used for atomic temp-file writes), the
// executor returned adjusted POSIX `O_*` bits in `FsOpened.open_flags` /
// `FsCreated.open_flags` and `BoxideFs` forwarded them verbatim into FUSE's
// `ReplyOpen.flags` / `ReplyCreate.flags` (`FOPEN_*` bitmask). On Linux 6.9+
// kernels, `O_EXCL` (0x80) collided with `FOPEN_PASSTHROUGH` (1 << 7) without
// a backing_id and caused the kernel to fail the syscall with `EIO`, leaving
// behind a 0-byte file on the executor.
//
// Before the fix, `ReplyOpen.flags` and `ReplyCreate.flags` carried POSIX `O_*` bits.
// The fix returns valid `FopenFlags` for both `open` and `create`.
#[tokio::test]
async fn open_and_create_do_not_forward_posix_o_flags_as_fopen_flags() {
  let (req_tx, mut req_rx) = mpsc::channel::<FsRequest>(8);
  let (resp_tx, resp_rx) = mpsc::channel::<std::result::Result<FsResponse, String>>(8);

  let server = tokio::spawn(async move {
    let posix_flags = (libc::O_RDWR | libc::O_CREAT | libc::O_EXCL) as u32;
    while let Some(req) = req_rx.recv().await {
      let body = match req.body {
        Some(fs_request::Body::Create(_)) => fs_response::Body::Created(FsCreated {
          attr: Some(FsAttr {
            ino: 2,
            size: 0,
            blocks: 0,
            atime_sec: 0,
            atime_nsec: 0,
            mtime_sec: 0,
            mtime_nsec: 0,
            ctime_sec: 0,
            ctime_nsec: 0,
            kind: FsFileType::Regular as i32,
            perm: 0o600,
            nlink: 1,
            uid: 1000,
            gid: 1000,
            blksize: 4096,
            valid_ms: 1000,
          }),
          generation: 1,
          fh: 11,
          open_flags: posix_flags,
        }),
        Some(fs_request::Body::Open(_)) => fs_response::Body::Opened(FsOpened {
          fh: 12,
          open_flags: posix_flags,
        }),
        _ => continue,
      };
      let _ = resp_tx
        .send(Ok(FsResponse {
          id: req.id,
          body: Some(body),
        }))
        .await;
    }
  });

  let client = FsRpcClient::from_stream(req_tx, ReceiverStream::new(resp_rx));
  let config = MountConfig::new("/tmp/mnt", "build", "/src", true, 1000, 1000);
  let mut fs = BoxideFs::new(client, config);

  let created = fs
    .do_create(1, OsStr::new(".credentials.json.tmp"), 0o600, libc::O_WRONLY | libc::O_CREAT | libc::O_EXCL)
    .await
    .expect("create should succeed");
  assert_eq!(created.fh, 11);
  assert_eq!(created.flags, FopenFlags::empty());

  let opened = fs.do_open(2, OpenFlags(libc::O_RDWR | libc::O_EXCL)).await.expect("open should succeed");
  assert_eq!(opened.fh, 12);
  assert_eq!(opened.flags, FopenFlags::empty());

  fs.file_root = true;
  let opened = fs.do_open(1, OpenFlags(libc::O_RDONLY)).await.expect("open file root should succeed");
  assert_eq!(opened.fh, 12);
  assert_eq!(opened.flags, FopenFlags::FOPEN_DIRECT_IO, "a regular root must bypass the kernel's initially zero/stale size");

  drop(fs);
  server.await.expect("mock server task panicked");
}

#[tokio::test]
async fn live_fuser_mount_kernel_cache_and_host_notify_invalidation() {
  if !Path::new("/dev/fuse").exists() {
    eprintln!("skipping live FUSE test: /dev/fuse not available");
    return;
  }
  if let Err(err) = std::fs::OpenOptions::new().read(true).write(true).open("/dev/fuse")
    && matches!(err.kind(), std::io::ErrorKind::PermissionDenied | std::io::ErrorKind::NotFound)
  {
    eprintln!("skipping live FUSE test: /dev/fuse inaccessible ({err})");
    return;
  }

  let host_dir = tempfile::tempdir().expect("host tempdir");
  let mnt_dir = tempfile::tempdir().expect("mount tempdir");
  std::fs::write(host_dir.path().join("hello.txt"), "v1-initial-content").expect("seed hello.txt");
  std::fs::create_dir_all(host_dir.path().join("sub/dir")).expect("seed sub/dir");
  std::fs::write(host_dir.path().join("sub/dir/nested.txt"), "nested-v1").expect("seed nested.txt");

  let rpc_count = Arc::new(AtomicU64::new(0));
  let (client_req_tx, mut client_req_rx) = mpsc::channel::<FsRequest>(128);
  let (server_req_tx, server_req_rx) = mpsc::channel::<std::result::Result<FsRequest, String>>(128);
  let (raw_resp_tx, mut raw_resp_rx) = mpsc::channel::<FsResponse>(128);
  let (client_resp_tx, client_resp_rx) = mpsc::channel::<std::result::Result<FsResponse, String>>(128);

  let rpc_count_fwd = Arc::clone(&rpc_count);
  let forwarder = tokio::spawn(async move {
    while let Some(req) = client_req_rx.recv().await {
      rpc_count_fwd.fetch_add(1, Ordering::Relaxed);
      if server_req_tx.send(Ok(req)).await.is_err() {
        break;
      }
    }
  });
  let resp_forwarder = tokio::spawn(async move {
    while let Some(resp) = raw_resp_rx.recv().await {
      if client_resp_tx.send(Ok(resp)).await.is_err() {
        break;
      }
    }
  });

  let mount_req = boxide_proto::rbep::v1::FsMount {
    root: host_dir.path().to_string_lossy().into_owned().into_bytes(),
    read_only: false,
    lock_mode: FsLockMode::Local as i32,
    ..Default::default()
  };
  let server = tokio::spawn(async move {
    crate::server::HostFs::serve_stream(mount_req, ReceiverStream::new(server_req_rx), raw_resp_tx, crate::server::HostFs::open_mount).await
  });

  let (uid, gid) = current_uid_gid();
  let config =
    MountConfig::new(mnt_dir.path().to_string_lossy().into_owned(), "local", host_dir.path().to_string_lossy().into_owned(), true, uid, gid);
  let guard = mount_with_stream(client_req_tx, ReceiverStream::new(client_resp_rx), config)
    .await
    .expect("live FUSE mount should succeed once /dev/fuse is accessible");

  let mnt_hello = mnt_dir.path().join("hello.txt");
  let mnt_nested = mnt_dir.path().join("sub/dir/nested.txt");

  // First read warms kernel dcache + attr cache + page cache (FOPEN_KEEP_CACHE).
  let initial = tokio::task::spawn_blocking({
    let p = mnt_hello.clone();
    move || std::fs::read_to_string(&p)
  })
  .await
  .unwrap()
  .expect("read initial hello.txt");
  assert_eq!(initial, "v1-initial-content");

  let rpcs_after_warm = rpc_count.load(Ordering::Relaxed);

  // 1) Benchmark 1000x stat() + 100x open()+read() against the live Linux kernel cache.
  let (stat_elapsed, read_elapsed) = tokio::task::spawn_blocking({
    let p_hello = mnt_hello.clone();
    let p_nested = mnt_nested.clone();
    move || {
      let t0 = Instant::now();
      for _ in 0..1000 {
        let meta = std::fs::metadata(&p_nested).expect("stat nested");
        assert_eq!(meta.len(), 9);
      }
      let stat_elapsed = t0.elapsed();

      let t1 = Instant::now();
      for _ in 0..100 {
        let content = std::fs::read_to_string(&p_hello).expect("read cached hello");
        assert_eq!(content, "v1-initial-content");
      }
      let read_elapsed = t1.elapsed();
      (stat_elapsed, read_elapsed)
    }
  })
  .await
  .unwrap();
  let rpcs_during_hot = rpc_count.load(Ordering::Relaxed) - rpcs_after_warm;
  eprintln!(
    "[live fuser 0.19 bench] 1000x stat={:?} ({:.2}µs/op), 100x open+read={:?} ({:.2}µs/op), extra_rpcs={}",
    stat_elapsed,
    stat_elapsed.as_secs_f64() * 1e6 / 1000.0,
    read_elapsed,
    read_elapsed.as_secs_f64() * 1e6 / 100.0,
    rpcs_during_hot,
  );

  // 2) External host write must invalidate Linux kernel page cache + attr cache
  //    via FsEventBatch -> fuser::Notifier::inval_inode well before the 300s TTL.
  let modify_start = Instant::now();
  std::fs::write(host_dir.path().join("hello.txt"), "v2-updated-on-host-12345").expect("host modify");
  let mut saw_v2 = false;
  for _ in 0..40 {
    tokio::time::sleep(Duration::from_millis(25)).await;
    let content = tokio::task::spawn_blocking({
      let p = mnt_hello.clone();
      move || std::fs::read_to_string(&p)
    })
    .await
    .unwrap()
    .expect("read after host modify");
    if content == "v2-updated-on-host-12345" {
      saw_v2 = true;
      break;
    }
  }
  let inval_latency = modify_start.elapsed();
  eprintln!("[live fuser 0.19 notify] host modify -> kernel cache invalidated in {:?}", inval_latency);
  assert!(saw_v2, "guest did not observe host modification via FUSE_NOTIFY_INVAL_INODE");

  // 3) Prime negative dcache for a missing file, then create it on host and verify visibility.
  let mnt_created = mnt_dir.path().join("created_on_host.txt");
  let missing_err = tokio::task::spawn_blocking({
    let p = mnt_created.clone();
    move || std::fs::metadata(&p)
  })
  .await
  .unwrap();
  assert!(missing_err.is_err());

  std::fs::write(host_dir.path().join("created_on_host.txt"), "brand-new").expect("host create");
  let mut saw_created = false;
  for _ in 0..40 {
    tokio::time::sleep(Duration::from_millis(25)).await;
    let res = tokio::task::spawn_blocking({
      let p = mnt_created.clone();
      move || std::fs::read_to_string(&p)
    })
    .await
    .unwrap();
    if res.ok().as_deref() == Some("brand-new") {
      saw_created = true;
      break;
    }
  }
  assert!(saw_created, "guest did not observe host file creation via FUSE_NOTIFY_INVAL_ENTRY");

  // 4) Delete the file on host and verify kernel dcache drops it via FUSE_NOTIFY_DELETE.
  std::fs::remove_file(host_dir.path().join("created_on_host.txt")).expect("host remove");
  let mut saw_deleted = false;
  for _ in 0..40 {
    tokio::time::sleep(Duration::from_millis(25)).await;
    let res = tokio::task::spawn_blocking({
      let p = mnt_created.clone();
      move || std::fs::metadata(&p)
    })
    .await
    .unwrap();
    if res.is_err() {
      saw_deleted = true;
      break;
    }
  }
  assert!(saw_deleted, "guest did not observe host file deletion via FUSE_NOTIFY_DELETE");

  guard.unmount().await.expect("unmount");
  forwarder.abort();
  resp_forwarder.abort();
  server.await.expect("serve_stream task panicked").expect("serve_stream exited cleanly");
}

/// Empirical repro for F3: `InodeLedger` decouples kernel `nlookup` from
/// server refs, sheds duplicate server refs immediately, refuses to send
/// `FORGET` until kernel `nlookup == 0`, and ignores cross-epoch forgets.
#[test]
fn repro_f3_inode_ledger_prevents_dead_inode_resurrection_and_excess_ref_leak() {
  let ledger = InodeLedger::new();

  // First server lookup acquires 1 server ref (0 excess).
  assert_eq!(ledger.record_server_ref(1, 42), 0);
  assert!(ledger.is_live(1, 42));

  // A second server ref (e.g. readdirplus / prefetch) sheds 1 immediately so
  // the actor never leaks unbounded server nlookup refs.
  assert_eq!(ledger.record_server_ref(1, 42), 1);

  // Kernel receives 2 lookups (1 from lookup, 1 from readdirplus).
  ledger.add_kernel_ref(1, 42);
  ledger.add_kernel_ref(1, 42);

  // Kernel forgets 1 -> inode must stay live (1 ref still in kernel).
  assert_eq!(ledger.on_kernel_forget(1, 42, 1), None);
  assert!(ledger.is_live(1, 42));

  // Kernel forgets the last 1 -> ledger releases the single server ref and
  // marks the inode no longer live so `meta_cache` cannot resurrect it.
  assert_eq!(ledger.on_kernel_forget(1, 42, 1), Some(1));
  assert!(!ledger.is_live(1, 42));

  // Cross-epoch forget (after reconnect) must NOT emit a server FORGET.
  assert_eq!(ledger.record_server_ref(1, 99), 0);
  ledger.add_kernel_ref(1, 99);
  assert_eq!(ledger.on_kernel_forget(2, 99, 1), None);
}

/// Empirical repro for F10: `SmallFileCache::clear()` (triggered by
/// `OVERFLOW` / reconnect) must clear the file-content cache while preserving
/// already-open local read handles so active readers never see `EBADF`.
#[tokio::test]
async fn repro_f10_small_file_cache_clear_preserves_open_handles() {
  let cache = SmallFileCache::new();
  let seq = cache.current_seq();
  cache.insert_read_through_fenced(10, Bytes::from_static(b"hello-world"), seq).await;

  let fh = cache.try_open_readonly(10, Duration::from_secs(60)).await.expect("cached small file should open locally");
  assert!(SmallFileCache::is_local_fh(fh));

  // Simulate `OVERFLOW` / reconnect cache clear while `fh` is still open.
  cache.clear().await;

  // New opens must miss the cleared cache...
  assert!(cache.try_open_readonly(10, Duration::from_secs(60)).await.is_none());
  // ...but the already-open handle must still read cleanly without EBADF.
  let data = cache.read(fh, 0, 64).await.expect("open handle must survive clear()");
  assert_eq!(data.as_ref(), b"hello-world");

  cache.release(fh).await;
  assert!(cache.read(fh, 0, 64).await.is_none());
}

/// Empirical repro for F18a: in `FsLockMode::Remote`, `do_open` must NOT
/// hand out a synthetic local `SmallFileCache` fh (which would fail `fcntl`
/// with `EBADF` on the server), and `do_getlk`/`do_setlk` on a local overlay
/// fh must route to `LockTable` instead of the server.
#[tokio::test]
async fn repro_f18_remote_lock_handles_local_fh_without_ebadf() {
  let (req_tx, mut req_rx) = mpsc::channel::<FsRequest>(8);
  let (resp_tx, resp_rx) = mpsc::channel::<std::result::Result<FsResponse, String>>(8);
  let server = tokio::spawn(async move {
    while let Some(req) = req_rx.recv().await {
      if let Some(fs_request::Body::Open(_)) = req.body {
        let _ = resp_tx
          .send(Ok(FsResponse {
            id: req.id,
            body: Some(fs_response::Body::Opened(FsOpened {
              fh: 77,
              open_flags: 0,
            })),
          }))
          .await;
      }
    }
  });

  let client = FsRpcClient::from_stream(req_tx, ReceiverStream::new(resp_rx));
  let mut config = MountConfig::new("/tmp/mnt", "build", "/src", true, 1000, 1000);
  config.lock_mode = FsLockMode::Remote;
  let fs = BoxideFs::new(client, config);

  // Seed small_files cache for inode 5.
  let seq = fs.small_files.current_seq();
  fs.small_files.insert_read_through_fenced(5, Bytes::from_static(b"abc"), seq).await;

  // Even though inode 5 is in `small_files`, `FsLockMode::Remote` must open
  // on the server so `fh` is valid for remote locks.
  let opened = fs.do_open(5, OpenFlags(libc::O_RDONLY)).await.expect("remote open");
  assert_eq!(opened.fh, 77);
  assert!(!SmallFileCache::is_local_fh(opened.fh));

  // And if a local handle (e.g. from `HybridTmpOverlay`) ever receives
  // `getlk`/`setlk` under `FsLockMode::Remote`, it must use `local_locks`
  // rather than failing with EBADF on the server.
  let local_fh = 1u64 << 63;
  fs.do_setlk(5, local_fh, 1, 0, 10, libc::F_WRLCK, 100, false).await.expect("local lock on local fh should succeed");
  let conflict = fs.do_getlk(5, local_fh, 2, 0, 10, libc::F_WRLCK, 200).await.expect("getlk on local fh should succeed");
  assert_eq!(conflict.typ, libc::F_WRLCK);
  assert_eq!(conflict.pid, 100);

  drop(fs);
  server.await.expect("mock server task panicked");
}
