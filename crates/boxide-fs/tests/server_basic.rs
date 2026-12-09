//! Integration tests for `HostFs` construction, lookup, attributes, directory
//! listing, and basic file read/write lifecycle.

mod common;

use std::fs;

use boxide_fs::server::{HostFs, PathPolicy};
use boxide_fs::wire::{DEFAULT_MAX_IO_BYTES, ROOT_INO, errno, linux_flags};
use boxide_fs::{ConfinementError, RootConfinement};
use boxide_proto::rbep::v1;
use common::{call, expect_err, req};
use tempfile::TempDir;

#[test]
fn host_fs_builds_mounted_reply_and_enforces_confinement() {
  let dir = TempDir::new().unwrap();
  let sub = dir.path().join("src");
  fs::create_dir_all(&sub).unwrap();

  let confinement = RootConfinement::new([dir.path()]).unwrap();
  let host_fs = HostFs::builder(dir.path()).confinement(confinement).read_only(false).build().unwrap();
  assert!(!host_fs.is_read_only());

  let mounted = host_fs.mounted_reply(v1::FsLockMode::Local);
  assert_eq!(mounted.root.as_ref().unwrap().ino, ROOT_INO);
  assert_eq!(mounted.max_io_bytes, DEFAULT_MAX_IO_BYTES);
  assert!(mounted.capabilities.contains(&"fs.compound".to_owned()));

  let resolved = host_fs.resolve_relative("src").unwrap();
  assert_eq!(resolved, dunce::canonicalize(&sub).unwrap());

  let err = host_fs.resolve_relative("../outside").unwrap_err();
  assert!(matches!(err, ConfinementError::EscapesRoot { .. }));
}

#[test]
fn host_fs_handle_request_serves_statfs() {
  let dir = TempDir::new().unwrap();
  let host_fs = HostFs::builder(dir.path()).read_only(true).build().unwrap();
  assert!(host_fs.is_read_only());

  let resp = host_fs.handle_request(&v1::FsRequest {
    id: 42,
    body: Some(v1::fs_request::Body::Statfs(v1::FsStatFs { ino: ROOT_INO })),
  });
  assert_eq!(resp.id, 42);
  match resp.body {
    Some(v1::fs_response::Body::Statfs(stat)) => assert!(stat.bsize > 0),
    other => panic!("expected Statfs reply, got {other:?}"),
  }
}

#[test]
fn host_fs_builder_configures_read_only_lock_mode_and_policy() {
  let dir = TempDir::new().unwrap();
  fs::write(dir.path().join("hidden.txt"), b"secret").unwrap();
  fs::write(dir.path().join("visible.txt"), b"ok").unwrap();

  let policy = PathPolicy::builder().exclude(["hidden.txt"]).build().unwrap();
  let host_fs = HostFs::builder(dir.path()).read_only(true).lock_mode(v1::FsLockMode::Remote).policy(policy).build().unwrap();

  assert!(host_fs.is_read_only());
  assert_eq!(host_fs.lock_mode(), v1::FsLockMode::Remote);
  assert_eq!(host_fs.is_case_sensitive(), host_fs.capabilities().case_sensitive);
  assert_eq!(host_fs.root(), dir.path());

  let hidden = host_fs.handle_request(&req(v1::fs_request::Body::Lookup(v1::FsLookup {
    parent: ROOT_INO,
    name: b"hidden.txt".to_vec(),
  })));
  expect_err(hidden.body.unwrap(), errno::ENOENT);

  let visible = host_fs.handle_request(&req(v1::fs_request::Body::Lookup(v1::FsLookup {
    parent: ROOT_INO,
    name: b"visible.txt".to_vec(),
  })));
  assert!(matches!(visible.body, Some(v1::fs_response::Body::Entry(_))));
}


#[tokio::test]
async fn lookup_getattr_setattr_and_readdirplus() {
  let tmp = tempfile::tempdir().unwrap();
  let fs = HostFs::builder(tmp.path()).build().unwrap();

  let root = fs.root_attr();
  assert_eq!(root.ino, ROOT_INO);
  assert_eq!(root.kind, v1::FsFileType::Directory as i32);

  // Create a subdirectory and two files.
  let sub_entry = match call(
    &fs,
    v1::fs_request::Body::Mkdir(v1::FsMkdir {
      parent: ROOT_INO,
      name: b"sub".to_vec(),
      mode: 0o755,
    }),
  )
  .await
  {
    v1::fs_response::Body::Entry(e) => e,
    other => panic!("expected Entry, got {other:?}"),
  };
  let sub_ino = sub_entry.attr.unwrap().ino;
  assert_ne!(sub_ino, ROOT_INO);

  let created = match call(
    &fs,
    v1::fs_request::Body::CreateAndWrite(v1::FsCreateAndWrite {
      parent: sub_ino,
      name: b"hello.txt".to_vec(),
      mode: 0o644,
      data: b"hello world".to_vec(),
    }),
  )
  .await
  {
    v1::fs_response::Body::Entry(e) => e.attr.unwrap(),
    other => panic!("expected Entry, got {other:?}"),
  };
  assert_eq!(created.size, 11);

  // Lookup returns the same inode and attributes.
  let looked_up = match call(
    &fs,
    v1::fs_request::Body::Lookup(v1::FsLookup {
      parent: sub_ino,
      name: b"hello.txt".to_vec(),
    }),
  )
  .await
  {
    v1::fs_response::Body::Entry(e) => e.attr.unwrap(),
    other => panic!("expected Entry, got {other:?}"),
  };
  assert_eq!(looked_up.ino, created.ino);
  assert_eq!(looked_up.size, 11);

  // SetAttr truncates and updates mode & timestamps.
  let updated = match call(
    &fs,
    v1::fs_request::Body::Setattr(v1::FsSetAttr {
      ino: created.ino,
      fh: None,
      mode: Some(0o600),
      size: Some(5),
      atime_sec: Some(1_700_000_000),
      atime_nsec: Some(0),
      mtime_sec: Some(1_700_000_123),
      mtime_nsec: Some(0),
      uid: None,
      gid: None,
    }),
  )
  .await
  {
    v1::fs_response::Body::Attr(a) => a.attr.unwrap(),
    other => panic!("expected Attr, got {other:?}"),
  };
  assert_eq!(updated.size, 5);
  assert_eq!(updated.mtime_sec, 1_700_000_123);
  #[cfg(unix)]
  assert_eq!(updated.perm & 0o777, 0o600);

  // GetAttr matches SetAttr.
  let got = match call(
    &fs,
    v1::fs_request::Body::Getattr(v1::FsGetAttr {
      ino: created.ino,
      fh: None,
    }),
  )
  .await
  {
    v1::fs_response::Body::Attr(a) => a.attr.unwrap(),
    other => panic!("expected Attr, got {other:?}"),
  };
  assert_eq!(got.size, 5);

  // ReadDirPlus returns entries with full attributes and pagination.
  assert!(matches!(
    call(
      &fs,
      v1::fs_request::Body::CreateAndWrite(v1::FsCreateAndWrite {
        parent: sub_ino,
        name: b"second.txt".to_vec(),
        mode: 0o644,
        data: b"abc".to_vec(),
      }),
    )
    .await,
    v1::fs_response::Body::Entry(_)
  ));

  let page1 = match call(
    &fs,
    v1::fs_request::Body::Readdirplus(v1::FsReadDirPlus {
      ino: sub_ino,
      offset: 0,
      max_entries: 1,
    }),
  )
  .await
  {
    v1::fs_response::Body::Readdirplus(r) => r,
    other => panic!("expected Readdirplus, got {other:?}"),
  };
  assert_eq!(page1.entries.len(), 1);
  assert!(!page1.eof);
  assert_eq!(page1.entries[0].name, b"hello.txt");
  assert_eq!(page1.entries[0].attr.unwrap().size, 5);

  let page2 = match call(
    &fs,
    v1::fs_request::Body::Readdirplus(v1::FsReadDirPlus {
      ino: sub_ino,
      offset: page1.entries[0].offset,
      max_entries: 10,
    }),
  )
  .await
  {
    v1::fs_response::Body::Readdirplus(r) => r,
    other => panic!("expected Readdirplus, got {other:?}"),
  };
  assert_eq!(page2.entries.len(), 1);
  assert!(page2.eof);
  assert_eq!(page2.entries[0].name, b"second.txt");
  assert_eq!(page2.entries[0].attr.unwrap().size, 3);
}

#[tokio::test]
async fn create_write_read_flush_fsync_release() {
  let tmp = tempfile::tempdir().unwrap();
  let fs = HostFs::builder(tmp.path()).build().unwrap();

  // Create with O_WRONLY + writeback: true (should promote to O_RDWR).
  let created = match call(
    &fs,
    v1::fs_request::Body::Create(v1::FsCreate {
      parent: ROOT_INO,
      name: b"data.bin".to_vec(),
      mode: 0o644,
      flags: linux_flags::O_WRONLY | linux_flags::O_APPEND,
      writeback: true,
    }),
  )
  .await
  {
    v1::fs_response::Body::Created(c) => c,
    other => panic!("expected Created, got {other:?}"),
  };
  let ino = created.attr.unwrap().ino;
  let fh = created.fh;
  assert_eq!(created.open_flags & linux_flags::O_ACCMODE, linux_flags::O_RDWR);
  assert_eq!(created.open_flags & linux_flags::O_APPEND, 0);

  let written = match call(
    &fs,
    v1::fs_request::Body::Write(v1::FsWrite {
      ino,
      fh,
      offset: 0,
      data: b"0123456789".to_vec(),
    }),
  )
  .await
  {
    v1::fs_response::Body::Written(w) => w.written,
    other => panic!("expected Written, got {other:?}"),
  };
  assert_eq!(written, 10);

  // Because writeback promoted O_WRONLY -> O_RDWR, we can read from the same fh.
  let data = match call(
    &fs,
    v1::fs_request::Body::Read(v1::FsRead {
      ino,
      fh,
      offset: 2,
      size: 4,
    }),
  )
  .await
  {
    v1::fs_response::Body::Data(d) => d,
    other => panic!("expected Data, got {other:?}"),
  };
  assert_eq!(data.data, b"2345");
  assert!(!data.eof);

  assert!(matches!(
    call(
      &fs,
      v1::fs_request::Body::Flush(v1::FsFlush {
        ino,
        fh,
        lock_owner: 0,
      }),
    )
    .await,
    v1::fs_response::Body::Ok(_)
  ));

  assert!(matches!(
    call(
      &fs,
      v1::fs_request::Body::Fsync(v1::FsFsync {
        ino,
        fh,
        datasync: true,
      }),
    )
    .await,
    v1::fs_response::Body::Ok(_)
  ));

  assert!(matches!(
    call(
      &fs,
      v1::fs_request::Body::Release(v1::FsRelease {
        ino,
        fh,
        lock_owner: 0,
      }),
    )
    .await,
    v1::fs_response::Body::Ok(_)
  ));

  // Reading after Release returns EBADF.
  expect_err(
    call(
      &fs,
      v1::fs_request::Body::Read(v1::FsRead {
        ino,
        fh,
        offset: 0,
        size: 4,
      }),
    )
    .await,
    errno::EBADF,
  );
}

