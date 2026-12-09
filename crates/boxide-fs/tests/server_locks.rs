//! Integration tests for `HostFs` advisory byte-range locking.

mod common;

use boxide_fs::server::HostFs;
use boxide_fs::wire::{ROOT_INO, errno, linux_flags};
use boxide_proto::rbep::v1;
use common::{call, expect_err};

#[tokio::test]
async fn byte_range_lock_conflict_detection() {
  let tmp = tempfile::tempdir().unwrap();
  let fs = HostFs::builder(tmp.path()).lock_mode(v1::FsLockMode::Remote).build().unwrap();

  let entry = match call(
    &fs,
    v1::fs_request::Body::CreateAndWrite(v1::FsCreateAndWrite {
      parent: ROOT_INO,
      name: b"locked.db".to_vec(),
      mode: 0o644,
      data: vec![0u8; 4096],
    }),
  )
  .await
  {
    v1::fs_response::Body::Entry(e) => e.attr.unwrap(),
    other => panic!("expected Entry, got {other:?}"),
  };

  let fh1 = match call(
    &fs,
    v1::fs_request::Body::Open(v1::FsOpen {
      ino: entry.ino,
      flags: linux_flags::O_RDWR,
      writeback: false,
    }),
  )
  .await
  {
    v1::fs_response::Body::Opened(o) => o.fh,
    other => panic!("expected Opened, got {other:?}"),
  };

  let fh2 = match call(
    &fs,
    v1::fs_request::Body::Open(v1::FsOpen {
      ino: entry.ino,
      flags: linux_flags::O_RDWR,
      writeback: false,
    }),
  )
  .await
  {
    v1::fs_response::Body::Opened(o) => o.fh,
    other => panic!("expected Opened, got {other:?}"),
  };

  // Owner 1 acquires an exclusive write lock on [0, 99].
  assert!(matches!(
    call(
      &fs,
      v1::fs_request::Body::Setlock(v1::FsSetLock {
        ino: entry.ino,
        fh: fh1,
        lock_owner: 101,
        range: Some(v1::FsLockRange {
          start: 0,
          end: 99,
          kind: v1::FsLockType::Write as i32,
          pid: 1001,
        }),
        sleep: false,
      }),
    )
    .await,
    v1::fs_response::Body::Ok(_)
  ));

  // Owner 2 probes [50, 150] -> reports Write conflict on [0, 99].
  let conflict = match call(
    &fs,
    v1::fs_request::Body::Getlock(v1::FsGetLock {
      ino: entry.ino,
      fh: fh2,
      lock_owner: 202,
      range: Some(v1::FsLockRange {
        start: 50,
        end: 150,
        kind: v1::FsLockType::Read as i32,
        pid: 2002,
      }),
    }),
  )
  .await
  {
    v1::fs_response::Body::Lock(l) => l.range.unwrap(),
    other => panic!("expected Lock, got {other:?}"),
  };
  assert_eq!(conflict.kind, v1::FsLockType::Write as i32);
  assert_eq!(conflict.start, 0);
  assert_eq!(conflict.end, 99);

  // Owner 2 non-blocking SetLock on overlapping range returns EAGAIN.
  expect_err(
    call(
      &fs,
      v1::fs_request::Body::Setlock(v1::FsSetLock {
        ino: entry.ino,
        fh: fh2,
        lock_owner: 202,
        range: Some(v1::FsLockRange {
          start: 50,
          end: 150,
          kind: v1::FsLockType::Write as i32,
          pid: 2002,
        }),
        sleep: false,
      }),
    )
    .await,
    errno::EAGAIN,
  );

  // Non-overlapping range [200, 299] succeeds for Owner 2.
  assert!(matches!(
    call(
      &fs,
      v1::fs_request::Body::Setlock(v1::FsSetLock {
        ino: entry.ino,
        fh: fh2,
        lock_owner: 202,
        range: Some(v1::FsLockRange {
          start: 200,
          end: 299,
          kind: v1::FsLockType::Write as i32,
          pid: 2002,
        }),
        sleep: false,
      }),
    )
    .await,
    v1::fs_response::Body::Ok(_)
  ));

  // Owner 1 unlocks [0, 99]; Owner 2 can now acquire it.
  assert!(matches!(
    call(
      &fs,
      v1::fs_request::Body::Setlock(v1::FsSetLock {
        ino: entry.ino,
        fh: fh1,
        lock_owner: 101,
        range: Some(v1::FsLockRange {
          start: 0,
          end: 99,
          kind: v1::FsLockType::Unlock as i32,
          pid: 1001,
        }),
        sleep: false,
      }),
    )
    .await,
    v1::fs_response::Body::Ok(_)
  ));

  assert!(matches!(
    call(
      &fs,
      v1::fs_request::Body::Setlock(v1::FsSetLock {
        ino: entry.ino,
        fh: fh2,
        lock_owner: 202,
        range: Some(v1::FsLockRange {
          start: 0,
          end: 99,
          kind: v1::FsLockType::Write as i32,
          pid: 2002,
        }),
        sleep: false,
      }),
    )
    .await,
    v1::fs_response::Body::Ok(_)
  ));

  let _ = call(
    &fs,
    v1::fs_request::Body::Release(v1::FsRelease {
      ino: entry.ino,
      fh: fh1,
      lock_owner: 101,
    }),
  )
  .await;
  let _ = call(
    &fs,
    v1::fs_request::Body::Release(v1::FsRelease {
      ino: entry.ino,
      fh: fh2,
      lock_owner: 202,
    }),
  )
  .await;
}

