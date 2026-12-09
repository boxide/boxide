use std::collections::HashMap;
use std::fs;
use std::sync::atomic::{AtomicU64, Ordering};

use boxide_proto::rbep::v1;
use tempfile::TempDir;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;

use crate::confinement::ConfinementError;
use crate::wire::{DEFAULT_MAX_IO_BYTES, FileName, ROOT_INO, errno, linux_flags};

use super::{HostFs, PathPolicy, watch};

static NEXT_ID: AtomicU64 = AtomicU64::new(1);

fn req(body: v1::fs_request::Body) -> v1::FsRequest {
  v1::FsRequest {
    id: NEXT_ID.fetch_add(1, Ordering::Relaxed),
    body: Some(body),
  }
}

async fn call(fs: &HostFs, body: v1::fs_request::Body) -> v1::fs_response::Body {
  let r = req(body);
  let id = r.id;
  let resp = fs.handle(r).await;
  assert_eq!(resp.id, id);
  resp.body.expect("response body present")
}

fn expect_err(body: v1::fs_response::Body, expected_errno: i32) {
  match body {
    v1::fs_response::Body::Error(e) => {
      assert_eq!(e.errno, expected_errno, "expected errno {expected_errno}, got {} ({})", e.errno, e.message);
    }
    other => panic!("expected error {expected_errno}, got {other:?}"),
  }
}

#[test]
fn host_fs_builds_mounted_reply_and_enforces_confinement() {
  let dir = TempDir::new().unwrap();
  let sub = dir.path().join("src");
  fs::create_dir_all(&sub).unwrap();

  let host_fs = HostFs::new(dir.path(), false).unwrap();
  assert!(!host_fs.is_read_only());

  let mounted = host_fs.mounted_reply(v1::FsLockMode::Local);
  assert_eq!(mounted.root.as_ref().unwrap().ino, ROOT_INO);
  assert_eq!(mounted.max_io_bytes, DEFAULT_MAX_IO_BYTES);
  assert!(mounted.capabilities.contains(&"fs.compound".to_owned()));

  let resolved = host_fs.resolve_relative("src").unwrap();
  assert_eq!(resolved, fs::canonicalize(&sub).unwrap());

  let err = host_fs.resolve_relative("../outside").unwrap_err();
  assert!(matches!(err, ConfinementError::EscapesRoot { .. }));
}

#[test]
fn host_fs_handle_request_serves_statfs() {
  let dir = TempDir::new().unwrap();
  let host_fs = HostFs::new(dir.path(), true).unwrap();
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

  let policy = PathPolicy::new(dir.path(), vec!["hidden.txt".into()], Vec::new());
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
async fn single_file_root_reads_writes_and_never_exposes_its_parent() {
  use v1::fs_request::Body as Req;
  use v1::fs_response::Body as Resp;

  let tmp = tempfile::tempdir().unwrap();
  let path = tmp.path().join("settings.json");
  std::fs::write(&path, b"initial").unwrap();
  std::fs::write(tmp.path().join("private.json"), b"sibling").unwrap();
  let fs = HostFs::open(&path, true, v1::FsLockMode::Local).unwrap();
  assert_eq!(fs.root_attr().ino, ROOT_INO);
  assert_eq!(fs.root_attr().kind, v1::FsFileType::Regular as i32);

  let Resp::Opened(opened) = call(
    &fs,
    Req::Open(v1::FsOpen {
      ino: ROOT_INO,
      flags: linux_flags::O_RDWR,
      ..Default::default()
    }),
  )
  .await
  else {
    panic!("expected open file")
  };
  let Resp::Data(read) = call(
    &fs,
    Req::Read(v1::FsRead {
      ino: ROOT_INO,
      fh: opened.fh,
      size: 64,
      ..Default::default()
    }),
  )
  .await
  else {
    panic!("expected file data")
  };
  assert_eq!(read.data, b"initial");
  let Resp::Written(written) = call(
    &fs,
    Req::Write(v1::FsWrite {
      ino: ROOT_INO,
      fh: opened.fh,
      data: b"changed".to_vec(),
      ..Default::default()
    }),
  )
  .await
  else {
    panic!("expected written bytes")
  };
  assert_eq!(written.written, 7);
  let Resp::Attr(attr) = call(
    &fs,
    Req::Setattr(v1::FsSetAttr {
      ino: ROOT_INO,
      fh: Some(opened.fh),
      size: Some(4),
      ..Default::default()
    }),
  )
  .await
  else {
    panic!("expected updated attributes")
  };
  assert_eq!(attr.attr.unwrap().ino, ROOT_INO);
  assert_eq!(std::fs::read(&path).unwrap(), b"chan");

  expect_err(
    call(
      &fs,
      Req::Lookup(v1::FsLookup {
        parent: ROOT_INO,
        name: b"private.json".to_vec(),
      }),
    )
    .await,
    errno::ENOTDIR,
  );
  expect_err(
    call(
      &fs,
      Req::Readdirplus(v1::FsReadDirPlus {
        ino: ROOT_INO,
        ..Default::default()
      }),
    )
    .await,
    errno::ENOTDIR,
  );
  expect_err(
    call(
      &fs,
      Req::Getattr(v1::FsGetAttr {
        ino: ROOT_INO + 1,
        ..Default::default()
      }),
    )
    .await,
    errno::ENOENT,
  );
  expect_err(
    call(
      &fs,
      Req::Create(v1::FsCreate {
        parent: ROOT_INO,
        name: b"leak".to_vec(),
        ..Default::default()
      }),
    )
    .await,
    errno::ENOTDIR,
  );
  assert!(!tmp.path().join("leak").exists());
  assert_eq!(std::fs::read(tmp.path().join("private.json")).unwrap(), b"sibling");
  assert!(matches!(
    call(
      &fs,
      Req::Release(v1::FsRelease {
        ino: ROOT_INO,
        fh: opened.fh,
        ..Default::default()
      })
    )
    .await,
    Resp::Ok(_)
  ));
  call(
    &fs,
    Req::Forget(v1::FsForget {
      items: vec![v1::FsForgetItem {
        ino: ROOT_INO + 1,
        nlookup: u64::MAX,
      }],
    }),
  )
  .await;
  let replacement = tmp.path().join("replacement");
  std::fs::write(&replacement, b"replacement").unwrap();
  std::fs::rename(replacement, &path).unwrap();
  let Resp::Opened(reopened) = call(
    &fs,
    Req::Open(v1::FsOpen {
      ino: ROOT_INO,
      ..Default::default()
    }),
  )
  .await
  else {
    panic!("expected reopened file")
  };
  let Resp::Data(read) = call(
    &fs,
    Req::Read(v1::FsRead {
      ino: ROOT_INO,
      fh: reopened.fh,
      size: 64,
      ..Default::default()
    }),
  )
  .await
  else {
    panic!("expected replacement data")
  };
  assert_eq!(read.data, b"replacement");
}

#[tokio::test]
async fn single_file_read_only_mount_rejects_truncation_and_writes() {
  use v1::fs_request::Body as Req;
  let tmp = tempfile::tempdir().unwrap();
  let path = tmp.path().join("settings.json");
  std::fs::write(&path, b"keep").unwrap();
  let fs = HostFs::open(&path, false, v1::FsLockMode::Local).unwrap();
  expect_err(
    call(
      &fs,
      Req::Open(v1::FsOpen {
        ino: ROOT_INO,
        flags: linux_flags::O_WRONLY | linux_flags::O_TRUNC,
        ..Default::default()
      }),
    )
    .await,
    errno::EROFS,
  );
  expect_err(
    call(
      &fs,
      Req::Setattr(v1::FsSetAttr {
        ino: ROOT_INO,
        size: Some(0),
        ..Default::default()
      }),
    )
    .await,
    errno::EROFS,
  );
  expect_err(
    call(
      &fs,
      Req::Write(v1::FsWrite {
        ino: ROOT_INO,
        data: b"overwrite".to_vec(),
        ..Default::default()
      }),
    )
    .await,
    errno::EROFS,
  );
  assert_eq!(std::fs::read(&path).unwrap(), b"keep");
}

#[tokio::test]
async fn filename_validation_rejects_escapes_and_nul() {
  for bad in ["", ".", "..", "a/b", "/abs", "bad\0name"] {
    let err = FileName::parse(bad).expect_err(&format!("should reject {bad:?}"));
    assert_eq!(err.errno, errno::EINVAL);
  }
  assert_eq!(FileName::parse("hello.txt").unwrap().as_str(), "hello.txt");
  assert_eq!(FileName::parse(".hidden").unwrap().as_str(), ".hidden");
  assert_eq!(FileName::parse("..dots").unwrap().as_str(), "..dots");
}

#[tokio::test]
async fn lookup_getattr_setattr_and_readdirplus() {
  let tmp = tempfile::tempdir().unwrap();
  let fs = HostFs::open(tmp.path(), true, v1::FsLockMode::Local).unwrap();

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
  let _ = call(
    &fs,
    v1::fs_request::Body::CreateAndWrite(v1::FsCreateAndWrite {
      parent: sub_ino,
      name: b"second.txt".to_vec(),
      mode: 0o644,
      data: b"abc".to_vec(),
    }),
  )
  .await;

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
  let fs = HostFs::open(tmp.path(), true, v1::FsLockMode::Local).unwrap();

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

#[tokio::test]
async fn open_unlinked_file_read_write_and_atomic_rename_over_open_file() {
  let tmp = tempfile::tempdir().unwrap();
  let fs = HostFs::open(tmp.path(), true, v1::FsLockMode::Local).unwrap();

  // Create and hold an open handle.
  let created = match call(
    &fs,
    v1::fs_request::Body::Create(v1::FsCreate {
      parent: ROOT_INO,
      name: b"ephemeral.txt".to_vec(),
      mode: 0o644,
      flags: linux_flags::O_RDWR,
      writeback: false,
    }),
  )
  .await
  {
    v1::fs_response::Body::Created(c) => c,
    other => panic!("expected Created, got {other:?}"),
  };
  let ino = created.attr.unwrap().ino;
  let fh = created.fh;

  // Unlink while open.
  assert!(matches!(
    call(
      &fs,
      v1::fs_request::Body::Unlink(v1::FsUnlink {
        parent: ROOT_INO,
        name: b"ephemeral.txt".to_vec(),
      }),
    )
    .await,
    v1::fs_response::Body::Ok(_)
  ));

  // Lookup now returns ENOENT, but write + read on the open fh still succeed.
  expect_err(
    call(
      &fs,
      v1::fs_request::Body::Lookup(v1::FsLookup {
        parent: ROOT_INO,
        name: b"ephemeral.txt".to_vec(),
      }),
    )
    .await,
    errno::ENOENT,
  );

  let _ = call(
    &fs,
    v1::fs_request::Body::Write(v1::FsWrite {
      ino,
      fh,
      offset: 0,
      data: b"still alive".to_vec(),
    }),
  )
  .await;

  let read = match call(
    &fs,
    v1::fs_request::Body::Read(v1::FsRead {
      ino,
      fh,
      offset: 0,
      size: 64,
    }),
  )
  .await
  {
    v1::fs_response::Body::Data(d) => d,
    other => panic!("expected Data, got {other:?}"),
  };
  assert_eq!(read.data, b"still alive");
  assert!(read.eof);

  let _ = call(
    &fs,
    v1::fs_request::Body::Release(v1::FsRelease {
      ino,
      fh,
      lock_owner: 0,
    }),
  )
  .await;

  // Atomic rename over an open target file.
  let target = match call(
    &fs,
    v1::fs_request::Body::CreateAndWrite(v1::FsCreateAndWrite {
      parent: ROOT_INO,
      name: b"target.txt".to_vec(),
      mode: 0o644,
      data: b"old version".to_vec(),
    }),
  )
  .await
  {
    v1::fs_response::Body::Entry(e) => e.attr.unwrap(),
    other => panic!("expected Entry, got {other:?}"),
  };

  let opened_old = match call(
    &fs,
    v1::fs_request::Body::Open(v1::FsOpen {
      ino: target.ino,
      flags: linux_flags::O_RDONLY,
      writeback: false,
    }),
  )
  .await
  {
    v1::fs_response::Body::Opened(o) => o,
    other => panic!("expected Opened, got {other:?}"),
  };

  let _ = call(
    &fs,
    v1::fs_request::Body::CreateAndWrite(v1::FsCreateAndWrite {
      parent: ROOT_INO,
      name: b"staging.txt".to_vec(),
      mode: 0o644,
      data: b"new version!".to_vec(),
    }),
  )
  .await;

  assert!(matches!(
    call(
      &fs,
      v1::fs_request::Body::Rename(v1::FsRename {
        parent: ROOT_INO,
        name: b"staging.txt".to_vec(),
        new_parent: ROOT_INO,
        new_name: b"target.txt".to_vec(),
        flags: 0,
      }),
    )
    .await,
    v1::fs_response::Body::Ok(_)
  ));

  // Existing open handle still reads the old version.
  let old_data = match call(
    &fs,
    v1::fs_request::Body::Read(v1::FsRead {
      ino: target.ino,
      fh: opened_old.fh,
      offset: 0,
      size: 64,
    }),
  )
  .await
  {
    v1::fs_response::Body::Data(d) => d.data,
    other => panic!("expected Data, got {other:?}"),
  };
  assert_eq!(old_data, b"old version");

  // New lookup sees the replacement file.
  let new_entry = match call(
    &fs,
    v1::fs_request::Body::Lookup(v1::FsLookup {
      parent: ROOT_INO,
      name: b"target.txt".to_vec(),
    }),
  )
  .await
  {
    v1::fs_response::Body::Entry(e) => e.attr.unwrap(),
    other => panic!("expected Entry, got {other:?}"),
  };
  assert_eq!(new_entry.size, 12);

  let _ = call(
    &fs,
    v1::fs_request::Body::Release(v1::FsRelease {
      ino: target.ino,
      fh: opened_old.fh,
      lock_owner: 0,
    }),
  )
  .await;
}

#[tokio::test]
async fn relative_and_absolute_symlinks() {
  let tmp = tempfile::tempdir().unwrap();
  let fs = HostFs::open(tmp.path(), true, v1::FsLockMode::Local).unwrap();

  for (name, target) in [
    ("rel_link", "../sibling/file.txt"),
    ("abs_link", "/usr/bin/env"),
  ] {
    let entry = match call(
      &fs,
      v1::fs_request::Body::Symlink(v1::FsSymlink {
        parent: ROOT_INO,
        name: name.into(),
        link_target: target.into(),
      }),
    )
    .await
    {
      v1::fs_response::Body::Entry(e) => e.attr.unwrap(),
      other => panic!("expected Entry, got {other:?}"),
    };
    assert_eq!(entry.kind, v1::FsFileType::Symlink as i32);

    let got = match call(&fs, v1::fs_request::Body::Readlink(v1::FsReadLink { ino: entry.ino })).await {
      v1::fs_response::Body::LinkTarget(t) => t.target,
      other => panic!("expected LinkTarget, got {other:?}"),
    };
    assert_eq!(got, target.as_bytes());
  }
}

#[tokio::test]
async fn filename_escape_rejected_through_rpc() {
  let tmp = tempfile::tempdir().unwrap();
  let fs = HostFs::open(tmp.path(), true, v1::FsLockMode::Local).unwrap();

  for bad in ["..", ".", "a/b", "evil\0name"] {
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
  }
}

#[tokio::test]
async fn read_only_mount_enforces_erofs() {
  let tmp = tempfile::tempdir().unwrap();
  std::fs::write(tmp.path().join("seed.txt"), b"readonly").unwrap();
  let fs = HostFs::open(tmp.path(), false, v1::FsLockMode::Local).unwrap();

  let seed = match call(
    &fs,
    v1::fs_request::Body::Lookup(v1::FsLookup {
      parent: ROOT_INO,
      name: b"seed.txt".to_vec(),
    }),
  )
  .await
  {
    v1::fs_response::Body::Entry(e) => e.attr.unwrap(),
    other => panic!("expected Entry, got {other:?}"),
  };

  // Read-only open works.
  let ro_fh = match call(
    &fs,
    v1::fs_request::Body::Open(v1::FsOpen {
      ino: seed.ino,
      flags: linux_flags::O_RDONLY,
      writeback: false,
    }),
  )
  .await
  {
    v1::fs_response::Body::Opened(o) => o.fh,
    other => panic!("expected Opened, got {other:?}"),
  };

  // Mutating operations all return EROFS.
  expect_err(
    call(
      &fs,
      v1::fs_request::Body::Open(v1::FsOpen {
        ino: seed.ino,
        flags: linux_flags::O_RDWR,
        writeback: false,
      }),
    )
    .await,
    errno::EROFS,
  );
  expect_err(
    call(
      &fs,
      v1::fs_request::Body::Write(v1::FsWrite {
        ino: seed.ino,
        fh: ro_fh,
        offset: 0,
        data: b"nope".to_vec(),
      }),
    )
    .await,
    errno::EROFS,
  );
  expect_err(
    call(
      &fs,
      v1::fs_request::Body::Create(v1::FsCreate {
        parent: ROOT_INO,
        name: b"new.txt".to_vec(),
        mode: 0o644,
        flags: linux_flags::O_WRONLY,
        writeback: false,
      }),
    )
    .await,
    errno::EROFS,
  );
  expect_err(
    call(
      &fs,
      v1::fs_request::Body::CreateAndWrite(v1::FsCreateAndWrite {
        parent: ROOT_INO,
        name: b"new.txt".to_vec(),
        mode: 0o644,
        data: b"x".to_vec(),
      }),
    )
    .await,
    errno::EROFS,
  );
  expect_err(
    call(
      &fs,
      v1::fs_request::Body::Mkdir(v1::FsMkdir {
        parent: ROOT_INO,
        name: b"dir".to_vec(),
        mode: 0o755,
      }),
    )
    .await,
    errno::EROFS,
  );
  expect_err(
    call(
      &fs,
      v1::fs_request::Body::Unlink(v1::FsUnlink {
        parent: ROOT_INO,
        name: b"seed.txt".to_vec(),
      }),
    )
    .await,
    errno::EROFS,
  );
  expect_err(
    call(
      &fs,
      v1::fs_request::Body::Rename(v1::FsRename {
        parent: ROOT_INO,
        name: b"seed.txt".to_vec(),
        new_parent: ROOT_INO,
        new_name: b"moved.txt".to_vec(),
        flags: 0,
      }),
    )
    .await,
    errno::EROFS,
  );
  expect_err(
    call(
      &fs,
      v1::fs_request::Body::Setattr(v1::FsSetAttr {
        ino: seed.ino,
        fh: None,
        mode: Some(0o600),
        size: None,
        atime_sec: None,
        atime_nsec: None,
        mtime_sec: None,
        mtime_nsec: None,
        uid: None,
        gid: None,
      }),
    )
    .await,
    errno::EROFS,
  );

  let _ = call(
    &fs,
    v1::fs_request::Body::Release(v1::FsRelease {
      ino: seed.ino,
      fh: ro_fh,
      lock_owner: 0,
    }),
  )
  .await;
}

#[tokio::test]
async fn forget_refcounting_evicts_at_zero() {
  let tmp = tempfile::tempdir().unwrap();
  std::fs::write(tmp.path().join("tracked.txt"), b"hi").unwrap();
  let fs = HostFs::open(tmp.path(), true, v1::FsLockMode::Local).unwrap();

  // Two lookups -> refcount == 2.
  let ino1 = match call(
    &fs,
    v1::fs_request::Body::Lookup(v1::FsLookup {
      parent: ROOT_INO,
      name: b"tracked.txt".to_vec(),
    }),
  )
  .await
  {
    v1::fs_response::Body::Entry(e) => e.attr.unwrap().ino,
    other => panic!("expected Entry, got {other:?}"),
  };
  let ino2 = match call(
    &fs,
    v1::fs_request::Body::Lookup(v1::FsLookup {
      parent: ROOT_INO,
      name: b"tracked.txt".to_vec(),
    }),
  )
  .await
  {
    v1::fs_response::Body::Entry(e) => e.attr.unwrap().ino,
    other => panic!("expected Entry, got {other:?}"),
  };
  assert_eq!(ino1, ino2);

  // Forget 1 -> still alive (refcount == 1).
  let _ = call(
    &fs,
    v1::fs_request::Body::Forget(v1::FsForget {
      items: vec![v1::FsForgetItem {
        ino: ino1,
        nlookup: 1,
      }],
    }),
  )
  .await;
  assert!(matches!(
    call(
      &fs,
      v1::fs_request::Body::Getattr(v1::FsGetAttr {
        ino: ino1,
        fh: None,
      }),
    )
    .await,
    v1::fs_response::Body::Attr(_)
  ));

  // Forget 1 more -> refcount hits 0 and inode is evicted.
  let _ = call(
    &fs,
    v1::fs_request::Body::Forget(v1::FsForget {
      items: vec![v1::FsForgetItem {
        ino: ino1,
        nlookup: 1,
      }],
    }),
  )
  .await;
  expect_err(
    call(
      &fs,
      v1::fs_request::Body::Getattr(v1::FsGetAttr {
        ino: ino1,
        fh: None,
      }),
    )
    .await,
    errno::ENOENT,
  );

  // Root inode is never evicted even if forgotten.
  let _ = call(
    &fs,
    v1::fs_request::Body::Forget(v1::FsForget {
      items: vec![v1::FsForgetItem {
        ino: ROOT_INO,
        nlookup: 99,
      }],
    }),
  )
  .await;
  assert!(matches!(
    call(
      &fs,
      v1::fs_request::Body::Getattr(v1::FsGetAttr {
        ino: ROOT_INO,
        fh: None,
      }),
    )
    .await,
    v1::fs_response::Body::Attr(_)
  ));
}

#[tokio::test]
async fn byte_range_lock_conflict_detection() {
  let tmp = tempfile::tempdir().unwrap();
  let fs = HostFs::open(tmp.path(), true, v1::FsLockMode::Remote).unwrap();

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
async fn serve_stream_mounts_and_handles_concurrent_requests() {
  let tmp = tempfile::tempdir().unwrap();
  let root = tmp.path().to_path_buf();

  let (req_tx, req_rx) = mpsc::channel::<Result<v1::FsRequest, String>>(16);
  let (resp_tx, mut resp_rx) = mpsc::channel::<v1::FsResponse>(16);

  let mount_req = v1::FsMount {
    root: root.to_string_lossy().into_owned().into_bytes(),
    read_only: false,
    lock_mode: v1::FsLockMode::Local as i32,
    ..Default::default()
  };

  let server = tokio::spawn(async move {
    HostFs::serve_stream(mount_req, ReceiverStream::new(req_rx), resp_tx, |mount| {
      let mode = v1::FsLockMode::try_from(mount.lock_mode).unwrap_or(v1::FsLockMode::Local);
      HostFs::open(&root, !mount.read_only, mode)
    })
    .await;
  });

  let mounted = resp_rx.recv().await.unwrap();
  assert_eq!(mounted.id, 0);
  assert!(matches!(mounted.body, Some(v1::fs_response::Body::Mounted(_))));

  // Send concurrent WatchControl + StatFs + CreateAndWrite requests.
  req_tx
    .send(Ok(v1::FsRequest {
      id: 2,
      body: Some(v1::fs_request::Body::WatchControl(v1::FsWatchControl {
        enabled: true,
        debounce_ms: 25,
      })),
    }))
    .await
    .unwrap();
  req_tx
    .send(Ok(v1::FsRequest {
      id: 3,
      body: Some(v1::fs_request::Body::Statfs(v1::FsStatFs { ino: ROOT_INO })),
    }))
    .await
    .unwrap();
  req_tx
    .send(Ok(v1::FsRequest {
      id: 4,
      body: Some(v1::fs_request::Body::CreateAndWrite(v1::FsCreateAndWrite {
        parent: ROOT_INO,
        name: b"stream.txt".to_vec(),
        mode: 0o644,
        data: b"streamed".to_vec(),
      })),
    }))
    .await
    .unwrap();
  drop(req_tx);

  let mut replies = HashMap::new();
  while let Some(r) = resp_rx.recv().await {
    if r.id != 0 {
      replies.insert(r.id, r.body.unwrap());
    }
  }
  server.await.unwrap();

  assert!(matches!(replies.get(&2), Some(v1::fs_response::Body::Ok(_))));
  assert!(matches!(replies.get(&3), Some(v1::fs_response::Body::Statfs(_))));
  assert!(matches!(replies.get(&4), Some(v1::fs_response::Body::Entry(_))));
}

#[cfg(windows)]
#[tokio::test]
async fn windows_posix_unlink_rename_case_aliasing_invalid_names_binary_and_advisory_locks() {
  let tmp = tempfile::tempdir().unwrap();
  let fs = HostFs::open(tmp.path(), true, v1::FsLockMode::Remote).unwrap();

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

#[tokio::test]
async fn host_fs_path_policy_enforces_excludes_symlinks_and_read_only() {
  let tmp = tempfile::tempdir().unwrap();
  std::fs::create_dir_all(tmp.path().join("alice/.ssh")).unwrap();
  std::fs::write(tmp.path().join("alice/.ssh/id_ed25519"), b"secret-key").unwrap();
  std::fs::create_dir_all(tmp.path().join("alice/.claude")).unwrap();
  std::fs::write(tmp.path().join("alice/.claude/settings.json"), b"{}").unwrap();
  std::fs::write(tmp.path().join("alice/.claude.json"), b"{}").unwrap();
  std::fs::create_dir_all(tmp.path().join("alice/repo")).unwrap();
  std::fs::write(tmp.path().join("alice/repo/main.rs"), b"fn main() {}").unwrap();
  std::fs::write(tmp.path().join("alice/repo/.env.production"), b"SECRET=1").unwrap();
  std::fs::create_dir_all(tmp.path().join("readonly")).unwrap();
  std::fs::write(tmp.path().join("readonly/tool"), b"bin").unwrap();
  #[cfg(unix)]
  {
    std::os::unix::fs::symlink(tmp.path().join("alice/.ssh/id_ed25519"), tmp.path().join("alice/repo/escape_abs")).unwrap();
    std::os::unix::fs::symlink("../.ssh/id_ed25519", tmp.path().join("alice/repo/escape_rel")).unwrap();
  }

  let mount = v1::FsMount {
    root: tmp.path().to_string_lossy().into_owned().into_bytes(),
    read_only: false,
    lock_mode: v1::FsLockMode::Local as i32,
    ..Default::default()
  };
  let policy = PathPolicy::new(
    tmp.path(),
    vec![
      tmp.path().join("alice/.ssh").to_string_lossy().into_owned(),
      tmp.path().join("alice/.claude").to_string_lossy().into_owned(),
      tmp.path().join("alice/.claude.json").to_string_lossy().into_owned(),
      "**/.env.production".into(),
    ],
    vec![tmp.path().join("readonly").to_string_lossy().into_owned()],
  );
  let fs = HostFs::open_mount_with_policy(&mount, Some(policy)).unwrap();

  let alice = match call(
    &fs,
    v1::fs_request::Body::Lookup(v1::FsLookup {
      parent: ROOT_INO,
      name: b"alice".to_vec(),
    }),
  )
  .await
  {
    v1::fs_response::Body::Entry(e) => e.attr.unwrap(),
    other => panic!("expected Entry, got {other:?}"),
  };

  // Excluded directories and files vanish from lookup and readdirplus.
  for hidden in [".ssh", ".claude", ".claude.json"] {
    expect_err(
      call(
        &fs,
        v1::fs_request::Body::Lookup(v1::FsLookup {
          parent: alice.ino,
          name: hidden.into(),
        }),
      )
      .await,
      errno::ENOENT,
    );
  }
  let listed = match call(
    &fs,
    v1::fs_request::Body::Readdirplus(v1::FsReadDirPlus {
      ino: alice.ino,
      offset: 0,
      max_entries: 64,
    }),
  )
  .await
  {
    v1::fs_response::Body::Readdirplus(r) => r.entries,
    other => panic!("expected Readdirplus, got {other:?}"),
  };
  let names: Vec<&[u8]> = listed.iter().map(|e| e.name.as_slice()).collect();
  assert_eq!(names, vec![b"repo".as_slice()]);

  // Inside `repo`, `.env.production` and symlinks pointing into `.ssh` are hidden.
  let repo_ino = listed[0].ino;
  let repo_entries = match call(
    &fs,
    v1::fs_request::Body::Readdirplus(v1::FsReadDirPlus {
      ino: repo_ino,
      offset: 0,
      max_entries: 64,
    }),
  )
  .await
  {
    v1::fs_response::Body::Readdirplus(r) => r.entries,
    other => panic!("expected Readdirplus, got {other:?}"),
  };
  let repo_names: Vec<&[u8]> = repo_entries.iter().map(|e| e.name.as_slice()).collect();
  assert_eq!(repo_names, vec![b"main.rs".as_slice()]);

  #[cfg(unix)]
  for escape in ["escape_abs", "escape_rel"] {
    expect_err(
      call(
        &fs,
        v1::fs_request::Body::Lookup(v1::FsLookup {
          parent: repo_ino,
          name: escape.into(),
        }),
      )
      .await,
      errno::ENOENT,
    );
  }

  // `read_only` subtrees allow reads but refuse mutations with EROFS.
  let ro_dir = match call(
    &fs,
    v1::fs_request::Body::Lookup(v1::FsLookup {
      parent: ROOT_INO,
      name: b"readonly".to_vec(),
    }),
  )
  .await
  {
    v1::fs_response::Body::Entry(e) => e.attr.unwrap(),
    other => panic!("expected Entry, got {other:?}"),
  };
  let ro_file = match call(
    &fs,
    v1::fs_request::Body::Lookup(v1::FsLookup {
      parent: ro_dir.ino,
      name: b"tool".to_vec(),
    }),
  )
  .await
  {
    v1::fs_response::Body::Entry(e) => e.attr.unwrap(),
    other => panic!("expected Entry, got {other:?}"),
  };
  assert!(matches!(
    call(
      &fs,
      v1::fs_request::Body::Open(v1::FsOpen {
        ino: ro_file.ino,
        flags: linux_flags::O_RDONLY,
        writeback: false,
      }),
    )
    .await,
    v1::fs_response::Body::Opened(_)
  ));
  expect_err(
    call(
      &fs,
      v1::fs_request::Body::Open(v1::FsOpen {
        ino: ro_file.ino,
        flags: linux_flags::O_WRONLY,
        writeback: false,
      }),
    )
    .await,
    errno::EROFS,
  );
  expect_err(
    call(
      &fs,
      v1::fs_request::Body::CreateAndWrite(v1::FsCreateAndWrite {
        parent: ro_dir.ino,
        name: b"new.txt".to_vec(),
        mode: 0o644,
        data: b"nope".to_vec(),
      }),
    )
    .await,
    errno::EROFS,
  );

  // Creating a file inside `alice/repo` (writable, not excluded) still succeeds.
  assert!(matches!(
    call(
      &fs,
      v1::fs_request::Body::CreateAndWrite(v1::FsCreateAndWrite {
        parent: repo_ino,
        name: b"ok.txt".to_vec(),
        mode: 0o644,
        data: b"allowed".to_vec(),
      }),
    )
    .await,
    v1::fs_response::Body::Entry(_)
  ));
}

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
  assert!(mounted.capabilities.iter().any(|c| c == crate::rbep_cap::WATCH), "writable directory mount should advertise fs.watch");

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
  let _ = server.await;
}

#[tokio::test]
async fn repro_f8_prefetch_tree_on_subdirectory_enforces_policy_and_records_full_rel_path() {
  let dir = tempfile::tempdir().unwrap();
  std::fs::create_dir_all(dir.path().join("sub")).unwrap();
  std::fs::write(dir.path().join("sub/secret.txt"), "top-secret").unwrap();
  std::fs::write(dir.path().join("sub/visible.txt"), "hello").unwrap();

  let policy = PathPolicy::new(dir.path(), vec!["sub/secret.txt".to_string()], Vec::new());
  let fs = HostFs::open_with_policy(dir.path(), true, v1::FsLockMode::Local, Some(policy)).unwrap();

  // Lookup `sub` to get its inode (`ino != ROOT_INO`).
  let sub_resp = fs
    .handle(req(v1::fs_request::Body::Lookup(v1::FsLookup {
      parent: ROOT_INO,
      name: b"sub".to_vec(),
    })))
    .await;
  let Some(v1::fs_response::Body::Entry(sub_entry)) = sub_resp.body else {
    panic!("expected Entry for sub, got {:?}", sub_resp.body);
  };
  let sub_ino = sub_entry.attr.unwrap().ino;

  // Call PrefetchTree rooted at `sub_ino` (non-root).
  let pf_resp = fs
    .handle(req(v1::fs_request::Body::PrefetchTree(v1::FsPrefetchTree {
      ino: sub_ino,
      max_depth: 2,
      max_dirs: 16,
      skip_names: Vec::new(),
    })))
    .await;
  let Some(v1::fs_response::Body::PrefetchTree(reply)) = pf_resp.body else {
    panic!("expected PrefetchTreeReply, got {:?}", pf_resp.body);
  };
  let names: Vec<String> = reply.dirs.iter().flat_map(|d| d.entries.iter().map(|e| String::from_utf8_lossy(&e.name).into_owned())).collect();
  assert!(!names.iter().any(|n| n == "secret.txt"), "excluded sub/secret.txt leaked via PrefetchTree(sub_ino): {names:?}");
  assert!(names.iter().any(|n| n == "visible.txt"));
  let (vis_ino, _, _) = fs.resolve_watch_inodes("sub/visible.txt");
  assert_ne!(vis_ino, 0, "PrefetchTree(sub_ino) must record full relative path sub/visible.txt");
}

#[tokio::test]
async fn repro_f7_self_echo_does_not_swallow_external_host_write_within_200ms() {
  let dir = tempfile::tempdir().unwrap();
  let file = dir.path().join("fmt.rs");
  std::fs::write(&file, b"fn main(){}").unwrap();
  let fs = HostFs::open(dir.path(), true, v1::FsLockMode::Local).unwrap();

  // Guest opens and writes via HostFs.
  let entry = match fs
    .handle(req(v1::fs_request::Body::Lookup(v1::FsLookup {
      parent: ROOT_INO,
      name: b"fmt.rs".to_vec(),
    })))
    .await
    .body
  {
    Some(v1::fs_response::Body::Entry(e)) => e,
    other => panic!("unexpected: {other:?}"),
  };
  let ino = entry.attr.unwrap().ino;
  let fh = match fs
    .handle(req(v1::fs_request::Body::Open(v1::FsOpen {
      ino,
      flags: linux_flags::O_RDWR,
      writeback: false,
    })))
    .await
    .body
  {
    Some(v1::fs_response::Body::Opened(o)) => o.fh,
    other => panic!("unexpected: {other:?}"),
  };
  let _ = fs
    .handle(req(v1::fs_request::Body::Write(v1::FsWrite {
      ino,
      fh,
      offset: 0,
      data: b"fn main() { 1 }".to_vec(),
    })))
    .await;

  // Immediately (<200ms) an external host formatter modifies the file to a different size/content.
  std::fs::write(&file, b"fn main() {\n    let formatted = 1;\n}\n").unwrap();

  // A state-aware self-echo filter must NOT suppress this external modification.
  assert!(!fs.is_recent_self_echo("fmt.rs"), "external host write within 200ms of guest write was wrongly swallowed as self-echo");
}

#[tokio::test]
async fn repro_f15b_watch_resolve_survives_external_host_dir_rename() {
  let dir = tempfile::tempdir().unwrap();
  std::fs::create_dir_all(dir.path().join("dir_a")).unwrap();
  std::fs::write(dir.path().join("dir_a/file.txt"), b"v1").unwrap();
  let fs = HostFs::open(dir.path(), true, v1::FsLockMode::Local).unwrap();

  // Guest tracks dir_a and dir_a/file.txt.
  let dir_ino = match fs
    .handle(req(v1::fs_request::Body::Lookup(v1::FsLookup {
      parent: ROOT_INO,
      name: b"dir_a".to_vec(),
    })))
    .await
    .body
  {
    Some(v1::fs_response::Body::Entry(e)) => e.attr.unwrap().ino,
    other => panic!("unexpected: {other:?}"),
  };
  let file_ino = match fs
    .handle(req(v1::fs_request::Body::Lookup(v1::FsLookup {
      parent: dir_ino,
      name: b"file.txt".to_vec(),
    })))
    .await
    .body
  {
    Some(v1::fs_response::Body::Entry(e)) => e.attr.unwrap().ino,
    other => panic!("unexpected: {other:?}"),
  };

  // External host renames dir_a -> dir_b and edits dir_b/file.txt.
  std::fs::rename(dir.path().join("dir_a"), dir.path().join("dir_b")).unwrap();
  std::fs::write(dir.path().join("dir_b/file.txt"), b"v2").unwrap();

  let (resolved_ino, resolved_parent, name) = fs.resolve_watch_inodes("dir_b/file.txt");
  assert_eq!(name, "file.txt");
  assert_eq!(resolved_ino, file_ino, "must resolve tracked inode even after external host directory rename");
  assert_eq!(resolved_parent, dir_ino, "must resolve tracked parent dir inode after external rename");
}

#[test]
fn watch_overflow_folds_large_bursts_into_single_overflow_event() {
  let burst: Vec<v1::FsEvent> = (0..watch::MAX_BATCH_EVENTS + 10)
    .map(|i| v1::FsEvent {
      kind: v1::FsEventKind::Write as i32,
      path: format!("file-{i}.txt").into_bytes(),
      old_path: Vec::new(),
      ino: i as u64 + 2,
      parent_ino: ROOT_INO,
      name: format!("file-{i}.txt").into_bytes(),
    })
    .collect();
  let folded = watch::fold_events_for_test(burst);
  assert_eq!(folded.len(), 1);
  assert_eq!(folded[0].kind, v1::FsEventKind::Overflow as i32);
}

#[tokio::test]
async fn policy_fails_closed_for_unknown_or_forgotten_inode() {
  let dir = TempDir::new().unwrap();
  fs::write(dir.path().join("visible.txt"), b"ok").unwrap();
  let policy = PathPolicy::new(dir.path(), vec!["secret.txt".into()], Vec::new());
  let host_fs = HostFs::open_with_policy(dir.path(), true, v1::FsLockMode::Local, Some(policy)).unwrap();

  // Unknown inode (never looked up) must fail closed with ENOENT when policy is active.
  let resp = call(
    &host_fs,
    v1::fs_request::Body::Getattr(v1::FsGetAttr {
      ino: 99_999,
      fh: None,
    }),
  )
  .await;
  expect_err(resp, errno::ENOENT);

  // Lookup, then Forget -> subsequent Getattr must fail closed with ENOENT.
  let ino = match call(
    &host_fs,
    v1::fs_request::Body::Lookup(v1::FsLookup {
      parent: ROOT_INO,
      name: b"visible.txt".to_vec(),
    }),
  )
  .await
  {
    v1::fs_response::Body::Entry(e) => e.attr.unwrap().ino,
    other => panic!("expected Entry, got {other:?}"),
  };
  let _ = call(
    &host_fs,
    v1::fs_request::Body::Forget(v1::FsForget {
      items: vec![v1::FsForgetItem { ino, nlookup: 1 }],
    }),
  )
  .await;
  let resp = call(&host_fs, v1::fs_request::Body::Getattr(v1::FsGetAttr { ino, fh: None })).await;
  expect_err(resp, errno::ENOENT);
}

#[tokio::test]
async fn policy_preserves_hardlink_readonly_enforcement_after_unlinking_sibling() {
  let dir = TempDir::new().unwrap();
  fs::create_dir_all(dir.path().join("ro")).unwrap();
  fs::write(dir.path().join("ro/locked.txt"), b"immutable").unwrap();
  fs::hard_link(dir.path().join("ro/locked.txt"), dir.path().join("alias.txt")).unwrap();

  let policy = PathPolicy::new(dir.path(), Vec::new(), vec!["ro".into()]);
  let host_fs = HostFs::open_with_policy(dir.path(), true, v1::FsLockMode::Local, Some(policy)).unwrap();

  // Look up both hardlinks so the inode tracks both `alias.txt` and `ro/locked.txt`.
  let alias_ino = match call(
    &host_fs,
    v1::fs_request::Body::Lookup(v1::FsLookup {
      parent: ROOT_INO,
      name: b"alias.txt".to_vec(),
    }),
  )
  .await
  {
    v1::fs_response::Body::Entry(e) => e.attr.unwrap().ino,
    other => panic!("expected alias.txt Entry, got {other:?}"),
  };
  let ro_ino = match call(
    &host_fs,
    v1::fs_request::Body::Lookup(v1::FsLookup {
      parent: ROOT_INO,
      name: b"ro".to_vec(),
    }),
  )
  .await
  {
    v1::fs_response::Body::Entry(e) => e.attr.unwrap().ino,
    other => panic!("expected ro Entry, got {other:?}"),
  };
  let locked_ino = match call(
    &host_fs,
    v1::fs_request::Body::Lookup(v1::FsLookup {
      parent: ro_ino,
      name: b"locked.txt".to_vec(),
    }),
  )
  .await
  {
    v1::fs_response::Body::Entry(e) => e.attr.unwrap().ino,
    other => panic!("expected locked.txt Entry, got {other:?}"),
  };
  assert_eq!(locked_ino, alias_ino);

  // Opening the inode for write must be rejected with EROFS because one of its
  // tracked hardlink paths (`ro/locked.txt`) is read-only.
  let open_wr = call(
    &host_fs,
    v1::fs_request::Body::Open(v1::FsOpen {
      ino: alias_ino,
      flags: linux_flags::O_RDWR,
      ..Default::default()
    }),
  )
  .await;
  expect_err(open_wr, errno::EROFS);

  // Unlinking `alias.txt` must keep `ro/locked.txt` tracked so writes remain EROFS
  // and reads still succeed.
  let unlink_resp = call(
    &host_fs,
    v1::fs_request::Body::Unlink(v1::FsUnlink {
      parent: ROOT_INO,
      name: b"alias.txt".to_vec(),
    }),
  )
  .await;
  assert!(matches!(unlink_resp, v1::fs_response::Body::Ok(_)));

  let open_wr_after = call(
    &host_fs,
    v1::fs_request::Body::Open(v1::FsOpen {
      ino: locked_ino,
      flags: linux_flags::O_RDWR,
      ..Default::default()
    }),
  )
  .await;
  expect_err(open_wr_after, errno::EROFS);

  let open_ro_after = call(
    &host_fs,
    v1::fs_request::Body::Open(v1::FsOpen {
      ino: locked_ino,
      flags: linux_flags::O_RDONLY,
      ..Default::default()
    }),
  )
  .await;
  assert!(matches!(open_ro_after, v1::fs_response::Body::Opened(_)));
}

#[tokio::test]
async fn policy_blocks_uppercase_ssh_and_env_on_case_insensitive_policy() {
  let dir = TempDir::new().unwrap();
  fs::create_dir_all(dir.path().join(".ssh")).unwrap();
  fs::write(dir.path().join(".ssh/id_ed25519"), b"private").unwrap();
  fs::write(dir.path().join(".env.production"), b"SECRET=1").unwrap();

  let policy = PathPolicy::new(dir.path(), vec![".ssh".into(), "**/.env.production".into()], Vec::new()).with_case_insensitive(true);
  let host_fs = HostFs::open_with_policy(dir.path(), true, v1::FsLockMode::Local, Some(policy)).unwrap();

  let ssh_resp = call(
    &host_fs,
    v1::fs_request::Body::Lookup(v1::FsLookup {
      parent: ROOT_INO,
      name: b".SSH".to_vec(),
    }),
  )
  .await;
  expect_err(ssh_resp, errno::ENOENT);

  let env_resp = call(
    &host_fs,
    v1::fs_request::Body::Lookup(v1::FsLookup {
      parent: ROOT_INO,
      name: b".ENV.PRODUCTION".to_vec(),
    }),
  )
  .await;
  expect_err(env_resp, errno::ENOENT);
}

#[test]
fn resolve_relative_rejects_absolute_path_across_multi_root_confinement() {
  let root_a = TempDir::new().unwrap();
  let root_b = TempDir::new().unwrap();
  let other_file = root_b.path().join("other.txt");
  fs::write(&other_file, b"from root b").unwrap();

  let confinement = crate::confinement::RootConfinement::new([root_a.path(), root_b.path()]).unwrap();
  let host_fs = HostFs::with_confinement(confinement, root_a.path(), false).unwrap();

  // Even though `other_file` is inside `root_b` (allowed by confinement),
  // `resolve_relative` must reject absolute paths so it cannot escape `root_a`.
  let err = host_fs.resolve_relative(&other_file).unwrap_err();
  assert!(matches!(err, ConfinementError::EscapesRoot { .. }));
}
