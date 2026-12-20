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

#[tokio::test]
async fn release_with_zero_lock_owner_releases_fh_keyed_lock() {
  let tmp = tempfile::tempdir().unwrap();
  let fs = HostFs::builder(tmp.path()).lock_mode(v1::FsLockMode::Remote).build().unwrap();

  let entry = match call(
    &fs,
    v1::fs_request::Body::CreateAndWrite(v1::FsCreateAndWrite {
      parent: ROOT_INO,
      name: b"zero_owner.db".to_vec(),
      mode: 0o644,
      data: vec![0u8; 256],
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

  assert!(matches!(
    call(
      &fs,
      v1::fs_request::Body::Setlock(v1::FsSetLock {
        ino: entry.ino,
        fh: fh1,
        lock_owner: 0,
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

  expect_err(
    call(
      &fs,
      v1::fs_request::Body::Setlock(v1::FsSetLock {
        ino: entry.ino,
        fh: fh2,
        lock_owner: 0,
        range: Some(v1::FsLockRange {
          start: 0,
          end: 99,
          kind: v1::FsLockType::Write as i32,
          pid: 1002,
        }),
        sleep: false,
      }),
    )
    .await,
    errno::EAGAIN,
  );

  assert!(matches!(
    call(
      &fs,
      v1::fs_request::Body::Release(v1::FsRelease {
        ino: entry.ino,
        fh: fh1,
        lock_owner: 0,
      }),
    )
    .await,
    v1::fs_response::Body::Ok(_)
  ));

  // After releasing fh1 (lock_owner == 0), fh2 must be able to acquire [0, 99].
  assert!(matches!(
    call(
      &fs,
      v1::fs_request::Body::Setlock(v1::FsSetLock {
        ino: entry.ino,
        fh: fh2,
        lock_owner: 0,
        range: Some(v1::FsLockRange {
          start: 0,
          end: 99,
          kind: v1::FsLockType::Write as i32,
          pid: 1002,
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
      fh: fh2,
      lock_owner: 0,
    }),
  )
  .await;
}

#[tokio::test]
async fn bogus_release_and_mismatched_ino_cannot_manipulate_locks() {
  let tmp = tempfile::tempdir().unwrap();
  let fs = HostFs::builder(tmp.path()).lock_mode(v1::FsLockMode::Remote).build().unwrap();

  let file_a = match call(
    &fs,
    v1::fs_request::Body::CreateAndWrite(v1::FsCreateAndWrite {
      parent: ROOT_INO,
      name: b"a.db".to_vec(),
      mode: 0o644,
      data: vec![0u8; 256],
    }),
  )
  .await
  {
    v1::fs_response::Body::Entry(e) => e.attr.unwrap(),
    other => panic!("expected Entry, got {other:?}"),
  };
  let file_b = match call(
    &fs,
    v1::fs_request::Body::CreateAndWrite(v1::FsCreateAndWrite {
      parent: ROOT_INO,
      name: b"b.db".to_vec(),
      mode: 0o644,
      data: vec![0u8; 256],
    }),
  )
  .await
  {
    v1::fs_response::Body::Entry(e) => e.attr.unwrap(),
    other => panic!("expected Entry, got {other:?}"),
  };

  let fh_a1 = match call(
    &fs,
    v1::fs_request::Body::Open(v1::FsOpen {
      ino: file_a.ino,
      flags: linux_flags::O_RDWR,
      writeback: false,
    }),
  )
  .await
  {
    v1::fs_response::Body::Opened(o) => o.fh,
    other => panic!("expected Opened, got {other:?}"),
  };
  let fh_a2 = match call(
    &fs,
    v1::fs_request::Body::Open(v1::FsOpen {
      ino: file_a.ino,
      flags: linux_flags::O_RDWR,
      writeback: false,
    }),
  )
  .await
  {
    v1::fs_response::Body::Opened(o) => o.fh,
    other => panic!("expected Opened, got {other:?}"),
  };
  let fh_b = match call(
    &fs,
    v1::fs_request::Body::Open(v1::FsOpen {
      ino: file_b.ino,
      flags: linux_flags::O_RDWR,
      writeback: false,
    }),
  )
  .await
  {
    v1::fs_response::Body::Opened(o) => o.fh,
    other => panic!("expected Opened, got {other:?}"),
  };

  assert!(matches!(
    call(
      &fs,
      v1::fs_request::Body::Setlock(v1::FsSetLock {
        ino: file_a.ino,
        fh: fh_a1,
        lock_owner: 505,
        range: Some(v1::FsLockRange {
          start: 0,
          end: 99,
          kind: v1::FsLockType::Write as i32,
          pid: 5005,
        }),
        sleep: false,
      }),
    )
    .await,
    v1::fs_response::Body::Ok(_)
  ));

  // Releasing a nonexistent fh must NOT release owner 505's lock on file_a.
  let _ = call(
    &fs,
    v1::fs_request::Body::Release(v1::FsRelease {
      ino: file_a.ino,
      fh: 999_999,
      lock_owner: 505,
    }),
  )
  .await;
  expect_err(
    call(
      &fs,
      v1::fs_request::Body::Setlock(v1::FsSetLock {
        ino: file_a.ino,
        fh: fh_a2,
        lock_owner: 606,
        range: Some(v1::FsLockRange {
          start: 0,
          end: 99,
          kind: v1::FsLockType::Write as i32,
          pid: 6006,
        }),
        sleep: false,
      }),
    )
    .await,
    errno::EAGAIN,
  );

  // Using fh_b (belongs to file_b) against file_a must fail with EBADF.
  expect_err(
    call(
      &fs,
      v1::fs_request::Body::Getlock(v1::FsGetLock {
        ino: file_a.ino,
        fh: fh_b,
        lock_owner: 606,
        range: Some(v1::FsLockRange {
          start: 0,
          end: 99,
          kind: v1::FsLockType::Read as i32,
          pid: 6006,
        }),
      }),
    )
    .await,
    errno::EBADF,
  );
  expect_err(
    call(
      &fs,
      v1::fs_request::Body::Setlock(v1::FsSetLock {
        ino: file_a.ino,
        fh: fh_b,
        lock_owner: 606,
        range: Some(v1::FsLockRange {
          start: 0,
          end: 99,
          kind: v1::FsLockType::Unlock as i32,
          pid: 6006,
        }),
        sleep: false,
      }),
    )
    .await,
    errno::EBADF,
  );
  expect_err(
    call(
      &fs,
      v1::fs_request::Body::Release(v1::FsRelease {
        ino: file_a.ino,
        fh: fh_b,
        lock_owner: 505,
      }),
    )
    .await,
    errno::EBADF,
  );

  // Lock on file_a is still intact.
  expect_err(
    call(
      &fs,
      v1::fs_request::Body::Setlock(v1::FsSetLock {
        ino: file_a.ino,
        fh: fh_a2,
        lock_owner: 606,
        range: Some(v1::FsLockRange {
          start: 0,
          end: 99,
          kind: v1::FsLockType::Write as i32,
          pid: 6006,
        }),
        sleep: false,
      }),
    )
    .await,
    errno::EAGAIN,
  );

  let _ = call(
    &fs,
    v1::fs_request::Body::Release(v1::FsRelease {
      ino: file_a.ino,
      fh: fh_a1,
      lock_owner: 505,
    }),
  )
  .await;
  let _ = call(
    &fs,
    v1::fs_request::Body::Release(v1::FsRelease {
      ino: file_a.ino,
      fh: fh_a2,
      lock_owner: 606,
    }),
  )
  .await;
  let _ = call(
    &fs,
    v1::fs_request::Body::Release(v1::FsRelease {
      ino: file_b.ino,
      fh: fh_b,
      lock_owner: 0,
    }),
  )
  .await;
}

#[cfg(unix)]
#[tokio::test]
async fn failed_write_lock_upgrade_on_readonly_fd_preserves_read_lock() {
  let tmp = tempfile::tempdir().unwrap();
  let fs = HostFs::builder(tmp.path()).lock_mode(v1::FsLockMode::Remote).build().unwrap();

  let entry = match call(
    &fs,
    v1::fs_request::Body::CreateAndWrite(v1::FsCreateAndWrite {
      parent: ROOT_INO,
      name: b"upgrade.db".to_vec(),
      mode: 0o644,
      data: vec![0u8; 256],
    }),
  )
  .await
  {
    v1::fs_response::Body::Entry(e) => e.attr.unwrap(),
    other => panic!("expected Entry, got {other:?}"),
  };

  let fh_ro = match call(
    &fs,
    v1::fs_request::Body::Open(v1::FsOpen {
      ino: entry.ino,
      flags: linux_flags::O_RDONLY,
      writeback: false,
    }),
  )
  .await
  {
    v1::fs_response::Body::Opened(o) => o.fh,
    other => panic!("expected Opened, got {other:?}"),
  };
  let fh_rw = match call(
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

  // Acquire a Read lock on the O_RDONLY handle.
  assert!(matches!(
    call(
      &fs,
      v1::fs_request::Body::Setlock(v1::FsSetLock {
        ino: entry.ino,
        fh: fh_ro,
        lock_owner: 301,
        range: Some(v1::FsLockRange {
          start: 0,
          end: 99,
          kind: v1::FsLockType::Read as i32,
          pid: 3001,
        }),
        sleep: false,
      }),
    )
    .await,
    v1::fs_response::Body::Ok(_)
  ));

  // Attempting to upgrade to a Write lock on O_RDONLY must fail with EBADF.
  expect_err(
    call(
      &fs,
      v1::fs_request::Body::Setlock(v1::FsSetLock {
        ino: entry.ino,
        fh: fh_ro,
        lock_owner: 301,
        range: Some(v1::FsLockRange {
          start: 0,
          end: 99,
          kind: v1::FsLockType::Write as i32,
          pid: 3001,
        }),
        sleep: false,
      }),
    )
    .await,
    errno::EBADF,
  );

  // The pre-existing Read lock must remain intact and block Owner 302's Write lock.
  expect_err(
    call(
      &fs,
      v1::fs_request::Body::Setlock(v1::FsSetLock {
        ino: entry.ino,
        fh: fh_rw,
        lock_owner: 302,
        range: Some(v1::FsLockRange {
          start: 0,
          end: 99,
          kind: v1::FsLockType::Write as i32,
          pid: 3002,
        }),
        sleep: false,
      }),
    )
    .await,
    errno::EAGAIN,
  );

  let _ = call(
    &fs,
    v1::fs_request::Body::Release(v1::FsRelease {
      ino: entry.ino,
      fh: fh_ro,
      lock_owner: 301,
    }),
  )
  .await;
  let _ = call(
    &fs,
    v1::fs_request::Body::Release(v1::FsRelease {
      ino: entry.ino,
      fh: fh_rw,
      lock_owner: 302,
    }),
  )
  .await;
}
