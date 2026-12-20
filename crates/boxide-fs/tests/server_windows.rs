//! Windows-specific `HostFs` POSIX unlink/rename, case-aliasing, and locking tests.

#![cfg(windows)]

mod common;

use boxide_fs::server::HostFs;
use boxide_fs::wire::{ROOT_INO, errno, linux_flags};
use boxide_proto::rbep::v1;
use common::{call, expect_err};

#[cfg(windows)]
#[tokio::test]
async fn windows_posix_unlink_rename_case_aliasing_invalid_names_binary_and_advisory_locks() {
  let tmp = tempfile::tempdir().unwrap();
  let fs = HostFs::builder(tmp.path()).lock_mode(v1::FsLockMode::Remote).build().unwrap();

  // 1. Unlink while open with O_RDONLY (was EPERM on sftp-server.exe).
  let ro_entry = match call(
    &fs,
    v1::fs_request::Body::CreateAndWrite(v1::FsCreateAndWrite {
      parent: ROOT_INO,
      name: b"unlink_ro.txt".to_vec(),
      mode: 0o644,
      data: b"readonly open payload".to_vec(),
    }),
  )
  .await
  {
    v1::fs_response::Body::Entry(e) => e.attr.unwrap(),
    other => panic!("expected Entry, got {other:?}"),
  };
  let ro_fh = match call(
    &fs,
    v1::fs_request::Body::Open(v1::FsOpen {
      ino: ro_entry.ino,
      flags: linux_flags::O_RDONLY,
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
      v1::fs_request::Body::Unlink(v1::FsUnlink {
        parent: ROOT_INO,
        name: b"unlink_ro.txt".to_vec(),
      }),
    )
    .await,
    v1::fs_response::Body::Ok(_)
  ));
  expect_err(
    call(
      &fs,
      v1::fs_request::Body::Lookup(v1::FsLookup {
        parent: ROOT_INO,
        name: b"unlink_ro.txt".to_vec(),
      }),
    )
    .await,
    errno::ENOENT,
  );
  let ro_data = match call(
    &fs,
    v1::fs_request::Body::Read(v1::FsRead {
      ino: ro_entry.ino,
      fh: ro_fh,
      offset: 0,
      size: 64,
    }),
  )
  .await
  {
    v1::fs_response::Body::Data(d) => d.data,
    other => panic!("expected Data, got {other:?}"),
  };
  assert_eq!(ro_data, b"readonly open payload");
  let _ = call(
    &fs,
    v1::fs_request::Body::Release(v1::FsRelease {
      ino: ro_entry.ino,
      fh: ro_fh,
      lock_owner: 0,
    }),
  )
  .await;

  // 2. Case-aliasing lookup (foo.txt vs FOO.TXT) returns the same NTFS FileId-backed inode.
  let foo = match call(
    &fs,
    v1::fs_request::Body::CreateAndWrite(v1::FsCreateAndWrite {
      parent: ROOT_INO,
      name: b"foo.txt".to_vec(),
      mode: 0o644,
      data: b"case-alias".to_vec(),
    }),
  )
  .await
  {
    v1::fs_response::Body::Entry(e) => e.attr.unwrap(),
    other => panic!("expected Entry, got {other:?}"),
  };
  let foo_upper = match call(
    &fs,
    v1::fs_request::Body::Lookup(v1::FsLookup {
      parent: ROOT_INO,
      name: b"FOO.TXT".to_vec(),
    }),
  )
  .await
  {
    v1::fs_response::Body::Entry(e) => e.attr.unwrap(),
    other => panic!("expected Entry, got {other:?}"),
  };
  assert_eq!(foo_upper.ino, foo.ino);
  assert_eq!(foo_upper.size, 10);

  // 3. Invalid Win32 filenames rejected with EINVAL (never ENOENT or silent NTFS ADS).
  for bad in ["quest?name.txt", "colon:name.txt", r"back\slash.txt"] {
    expect_err(
      call(
        &fs,
        v1::fs_request::Body::Lookup(v1::FsLookup {
          parent: ROOT_INO,
          name: bad.into(),
        }),
      )
      .await,
      errno::EINVAL,
    );
    expect_err(
      call(
        &fs,
        v1::fs_request::Body::CreateAndWrite(v1::FsCreateAndWrite {
          parent: ROOT_INO,
          name: bad.into(),
          mode: 0o644,
          data: b"nope".to_vec(),
        }),
      )
      .await,
      errno::EINVAL,
    );
  }
  assert!(!tmp.path().join("colon").exists());

  // 4. Binary fidelity (all 256 byte values + CRLF/LF/NUL preserved verbatim).
  let payload: Vec<u8> = (0u8..=255u8).chain(*b"\r\n\n\r\0binary\x00end").collect();
  let bin = match call(
    &fs,
    v1::fs_request::Body::CreateAndWrite(v1::FsCreateAndWrite {
      parent: ROOT_INO,
      name: b"binary.dat".to_vec(),
      mode: 0o644,
      data: payload.clone(),
    }),
  )
  .await
  {
    v1::fs_response::Body::Entry(e) => e.attr.unwrap(),
    other => panic!("expected Entry, got {other:?}"),
  };
  assert_eq!(bin.size, payload.len() as u64);
  let bin_fh = match call(
    &fs,
    v1::fs_request::Body::Open(v1::FsOpen {
      ino: bin.ino,
      flags: linux_flags::O_RDONLY,
      writeback: false,
    }),
  )
  .await
  {
    v1::fs_response::Body::Opened(o) => o.fh,
    other => panic!("expected Opened, got {other:?}"),
  };
  let bin_read = match call(
    &fs,
    v1::fs_request::Body::Read(v1::FsRead {
      ino: bin.ino,
      fh: bin_fh,
      offset: 0,
      size: (payload.len() + 16) as u32,
    }),
  )
  .await
  {
    v1::fs_response::Body::Data(d) => d.data,
    other => panic!("expected Data, got {other:?}"),
  };
  assert_eq!(bin_read, payload);
  assert_eq!(std::fs::read(tmp.path().join("binary.dat")).unwrap(), payload);
  let _ = call(
    &fs,
    v1::fs_request::Body::Release(v1::FsRelease {
      ino: bin.ino,
      fh: bin_fh,
      lock_owner: 0,
    }),
  )
  .await;

  // 5. Advisory byte-range lock does not block host readers (no mandatory LockFileEx).
  let lock_fh = match call(
    &fs,
    v1::fs_request::Body::Open(v1::FsOpen {
      ino: foo.ino,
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
        ino: foo.ino,
        fh: lock_fh,
        lock_owner: 77,
        range: Some(v1::FsLockRange {
          start: 0,
          end: 100,
          kind: v1::FsLockType::Write as i32,
          pid: 777,
        }),
        sleep: false,
      }),
    )
    .await,
    v1::fs_response::Body::Ok(_)
  ));
  assert_eq!(std::fs::read(tmp.path().join("foo.txt")).unwrap(), b"case-alias");
  let _ = call(
    &fs,
    v1::fs_request::Body::Release(v1::FsRelease {
      ino: foo.ino,
      fh: lock_fh,
      lock_owner: 77,
    }),
  )
  .await;
}

#[cfg(windows)]
#[tokio::test]
async fn windows_open_create_and_create_and_write_reject_symlinks() {
  let outside = tempfile::tempdir().unwrap();
  let secret_path = outside.path().join("outside_secret.txt");
  std::fs::write(&secret_path, b"precious").unwrap();

  let workspace = tempfile::tempdir().unwrap();
  let link_path = workspace.path().join("escape_link.txt");
  if let Err(err) = std::os::windows::fs::symlink_file(&secret_path, &link_path) {
    if err.kind() == std::io::ErrorKind::PermissionDenied {
      return;
    }
    panic!("failed to create test symlink: {err}");
  }

  let fs = HostFs::builder(workspace.path()).build().unwrap();

  // 1. `Create` with O_TRUNC on an existing symlink must fail with ELOOP without truncating target.
  expect_err(
    call(
      &fs,
      v1::fs_request::Body::Create(v1::FsCreate {
        parent: ROOT_INO,
        name: b"escape_link.txt".to_vec(),
        mode: 0o644,
        flags: linux_flags::O_RDWR | linux_flags::O_TRUNC,
        writeback: false,
      }),
    )
    .await,
    errno::ELOOP,
  );
  assert_eq!(std::fs::read(&secret_path).unwrap(), b"precious");

  // 2. `CreateAndWrite` on an existing symlink must fail with ELOOP without modifying target.
  expect_err(
    call(
      &fs,
      v1::fs_request::Body::CreateAndWrite(v1::FsCreateAndWrite {
        parent: ROOT_INO,
        name: b"escape_link.txt".to_vec(),
        mode: 0o644,
        data: b"pwned".to_vec(),
      }),
    )
    .await,
    errno::ELOOP,
  );
  assert_eq!(std::fs::read(&secret_path).unwrap(), b"precious");

  // 3. Regular file replaced on disk by a symlink before `Open(..., O_TRUNC)` must fail with ELOOP.
  let victim_path = workspace.path().join("victim.txt");
  std::fs::write(&victim_path, b"original").unwrap();
  let victim = match call(
    &fs,
    v1::fs_request::Body::Lookup(v1::FsLookup {
      parent: ROOT_INO,
      name: b"victim.txt".to_vec(),
    }),
  )
  .await
  {
    v1::fs_response::Body::Entry(e) => e.attr.unwrap(),
    other => panic!("expected Entry for victim.txt, got {other:?}"),
  };
  std::fs::remove_file(&victim_path).unwrap();
  std::os::windows::fs::symlink_file(&secret_path, &victim_path).unwrap();

  expect_err(
    call(
      &fs,
      v1::fs_request::Body::Open(v1::FsOpen {
        ino: victim.ino,
        flags: linux_flags::O_RDWR | linux_flags::O_TRUNC,
        writeback: false,
      }),
    )
    .await,
    errno::ELOOP,
  );
  assert_eq!(std::fs::read(&secret_path).unwrap(), b"precious");
}
