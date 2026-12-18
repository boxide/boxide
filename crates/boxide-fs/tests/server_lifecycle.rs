//! Integration tests for unlinked open files, atomic rename, symlinks,
//! read-only enforcement, inode `Forget` refcounting, and `HostFs::serve`.

mod common;

use boxide_fs::ChannelTransport;
use boxide_fs::client::FsClient;
use boxide_fs::server::{HostFs, HostFsBuilder};
use boxide_fs::wire::{ROOT_INO, errno, linux_flags};
use boxide_proto::rbep::v1;
use common::{call, expect_err};

#[tokio::test]
async fn open_unlinked_file_read_write_and_atomic_rename_over_open_file() {
  let tmp = tempfile::tempdir().unwrap();
  let fs = HostFs::builder(tmp.path()).build().unwrap();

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

  match call(
    &fs,
    v1::fs_request::Body::Write(v1::FsWrite {
      ino,
      fh,
      offset: 0,
      data: b"still alive".to_vec(),
    }),
  )
  .await
  {
    v1::fs_response::Body::Written(w) => assert_eq!(w.written, b"still alive".len() as u32),
    other => panic!("expected Written on unlinked open file, got {other:?}"),
  }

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

  assert!(matches!(
    call(
      &fs,
      v1::fs_request::Body::CreateAndWrite(v1::FsCreateAndWrite {
        parent: ROOT_INO,
        name: b"staging.txt".to_vec(),
        mode: 0o644,
        data: b"new version!".to_vec(),
      }),
    )
    .await,
    v1::fs_response::Body::Entry(_)
  ));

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
  let fs = HostFs::builder(tmp.path()).build().unwrap();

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
  let fs = HostFs::builder(tmp.path()).build().unwrap();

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
  let fs = HostFs::builder(tmp.path()).read_only(true).build().unwrap();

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
  let fs = HostFs::builder(tmp.path()).build().unwrap();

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
  assert!(matches!(
    call(
      &fs,
      v1::fs_request::Body::Forget(v1::FsForget {
        items: vec![v1::FsForgetItem {
          ino: ino1,
          nlookup: 1,
        }],
      }),
    )
    .await,
    v1::fs_response::Body::Ok(_)
  ));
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
  assert!(matches!(
    call(
      &fs,
      v1::fs_request::Body::Forget(v1::FsForget {
        items: vec![v1::FsForgetItem {
          ino: ino1,
          nlookup: 1,
        }],
      }),
    )
    .await,
    v1::fs_response::Body::Ok(_)
  ));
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
  assert!(matches!(
    call(
      &fs,
      v1::fs_request::Body::Forget(v1::FsForget {
        items: vec![v1::FsForgetItem {
          ino: ROOT_INO,
          nlookup: 99,
        }],
      }),
    )
    .await,
    v1::fs_response::Body::Ok(_)
  ));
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
async fn serve_mounts_and_handles_concurrent_requests() {
  let tmp = tempfile::tempdir().unwrap();
  let root = tmp.path().to_path_buf();

  let (client_transport, server_transport) = ChannelTransport::pair(16);

  let mount_req = v1::FsMount {
    root: root.to_string_lossy().into_owned().into_bytes(),
    read_only: false,
    lock_mode: v1::FsLockMode::Local as i32,
    ..Default::default()
  };

  let server = tokio::spawn(async move {
    HostFs::serve(mount_req, server_transport, |mount| HostFsBuilder::from_mount(mount)?.build()).await.expect("serve exited cleanly");
  });

  let (mounted, client) = FsClient::connect(client_transport).await.unwrap();
  assert_eq!(mounted.root.unwrap().ino, ROOT_INO);

  // Send concurrent WatchControl + StatFs + CreateAndWrite requests.
  let (ctrl, statfs, created) = tokio::join!(
    client.watch_control(true, 25),
    client.statfs(ROOT_INO),
    client.create_and_write(v1::FsCreateAndWrite {
      parent: ROOT_INO,
      name: b"stream.txt".to_vec(),
      mode: 0o644,
      data: b"streamed".to_vec(),
    }),
  );
  ctrl.unwrap();
  assert!(statfs.unwrap().bsize > 0);
  assert!(created.unwrap().attr.is_some());

  drop(client);
  server.await.unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn chmod_on_symlink_rejected_without_modifying_target() {
  use std::os::unix::fs::PermissionsExt;

  let outside = tempfile::tempdir().unwrap();
  let target_path = outside.path().join("target.txt");
  std::fs::write(&target_path, b"outside").unwrap();
  std::fs::set_permissions(&target_path, std::fs::Permissions::from_mode(0o644)).unwrap();

  let workspace = tempfile::tempdir().unwrap();
  std::os::unix::fs::symlink(&target_path, workspace.path().join("escape_link")).unwrap();

  let fs = HostFs::builder(workspace.path()).build().unwrap();
  let link_attr = match call(
    &fs,
    v1::fs_request::Body::Lookup(v1::FsLookup {
      parent: ROOT_INO,
      name: b"escape_link".to_vec(),
    }),
  )
  .await
  {
    v1::fs_response::Body::Entry(e) => e.attr.unwrap(),
    other => panic!("expected Entry for symlink, got {other:?}"),
  };
  assert_eq!(link_attr.kind, v1::FsFileType::Symlink as i32);

  expect_err(
    call(
      &fs,
      v1::fs_request::Body::Setattr(v1::FsSetAttr {
        ino: link_attr.ino,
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
    errno::EOPNOTSUPP,
  );

  let mode_after = std::fs::metadata(&target_path).unwrap().permissions().mode() & 0o777;
  assert_eq!(mode_after, 0o644, "symlink target permissions must remain unchanged");
}
