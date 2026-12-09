//! Integration tests for single-file-root `HostFs` mounts.

mod common;

use boxide_fs::server::HostFs;
use boxide_fs::wire::{ROOT_INO, errno, linux_flags};
use boxide_proto::rbep::v1;
use common::{call, expect_err};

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

