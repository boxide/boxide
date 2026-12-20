//! Integration tests for `HostFs` path policy exclusions, read-only subtrees,
//! hardlink preservation, and multi-root confinement.

mod common;

use std::fs;

use boxide_fs::server::{HostFs, HostFsBuilder, PathPolicy};
use boxide_fs::wire::{ROOT_INO, errno, linux_flags};
use boxide_fs::{RootPolicy, RootPolicyError};
use boxide_proto::rbep::v1;
use common::{call, expect_err};
use tempfile::TempDir;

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
  let policy = PathPolicy::builder()
    .root(tmp.path())
    .exclude([
      tmp.path().join("alice/.ssh").to_string_lossy().into_owned(),
      tmp.path().join("alice/.claude").to_string_lossy().into_owned(),
      tmp.path().join("alice/.claude.json").to_string_lossy().into_owned(),
      "**/.env.production".into(),
    ])
    .read_only([tmp.path().join("readonly").to_string_lossy().into_owned()])
    .build()
    .unwrap();
  let fs = HostFsBuilder::from_mount(&mount).unwrap().policy(policy).build().unwrap();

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
async fn policy_fails_closed_for_unknown_or_forgotten_inode() {
  let dir = TempDir::new().unwrap();
  fs::write(dir.path().join("visible.txt"), b"ok").unwrap();
  let policy = PathPolicy::builder().exclude(["secret.txt"]).build().unwrap();
  let host_fs = HostFs::builder(dir.path()).policy(policy).build().unwrap();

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
  assert!(matches!(
    call(
      &host_fs,
      v1::fs_request::Body::Forget(v1::FsForget {
        items: vec![v1::FsForgetItem { ino, nlookup: 1 }],
      }),
    )
    .await,
    v1::fs_response::Body::Ok(_)
  ));
  let resp = call(&host_fs, v1::fs_request::Body::Getattr(v1::FsGetAttr { ino, fh: None })).await;
  expect_err(resp, errno::ENOENT);
}

#[tokio::test]
async fn policy_preserves_hardlink_readonly_enforcement_after_unlinking_sibling() {
  let dir = TempDir::new().unwrap();
  fs::create_dir_all(dir.path().join("ro")).unwrap();
  fs::write(dir.path().join("ro/locked.txt"), b"immutable").unwrap();
  fs::hard_link(dir.path().join("ro/locked.txt"), dir.path().join("alias.txt")).unwrap();

  let policy = PathPolicy::builder().read_only(["ro"]).build().unwrap();
  let host_fs = HostFs::builder(dir.path()).policy(policy).build().unwrap();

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

  let policy = PathPolicy::builder().exclude([".ssh", "**/.env.production"]).case_insensitive(true).build().unwrap();
  let host_fs = HostFs::builder(dir.path()).policy(policy).build().unwrap();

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

  let root_policy = RootPolicy::new([root_a.path(), root_b.path()]).unwrap();
  let host_fs = HostFs::builder(root_a.path()).root_policy(root_policy).read_only(false).build().unwrap();

  // Even though `other_file` is inside `root_b` (allowed by confinement),
  // `resolve_relative` must reject absolute paths so it cannot escape `root_a`.
  let err = host_fs.resolve_relative(&other_file).unwrap_err();
  assert!(matches!(err, RootPolicyError::EscapesRoot { .. }));
}

#[tokio::test]
async fn policy_blocks_ancestor_directory_rename_bypass() {
  let tmp = TempDir::new().unwrap();
  fs::create_dir_all(tmp.path().join("alice/.ssh")).unwrap();
  fs::write(tmp.path().join("alice/.ssh/id_ed25519"), b"secret-key").unwrap();
  fs::create_dir_all(tmp.path().join("rel_excl/secret")).unwrap();
  fs::write(tmp.path().join("rel_excl/secret/token.txt"), b"tok").unwrap();
  fs::create_dir_all(tmp.path().join("bob/readonly")).unwrap();
  fs::write(tmp.path().join("bob/readonly/config.toml"), b"locked").unwrap();
  fs::create_dir_all(tmp.path().join("rel_ro/locked")).unwrap();
  fs::write(tmp.path().join("rel_ro/locked/data.txt"), b"immutable").unwrap();
  fs::create_dir_all(tmp.path().join("work/sub")).unwrap();
  fs::write(tmp.path().join("work/sub/ok.txt"), b"ok").unwrap();
  fs::write(tmp.path().join("work/.env.production"), b"ENV_SECRET=1").unwrap();
  fs::create_dir_all(tmp.path().join("other")).unwrap();

  let policy = PathPolicy::builder()
    .root(tmp.path())
    .exclude([
      tmp.path().join("alice/.ssh").to_string_lossy().into_owned(),
      "rel_excl/secret".into(),
      "**/.env.production".into(),
      ".git-secret".into(),
    ])
    .read_only([
      tmp.path().join("bob/readonly").to_string_lossy().into_owned(),
      "rel_ro/locked".into(),
    ])
    .build()
    .unwrap();
  let fs_srv = HostFs::builder(tmp.path()).policy(policy).build().unwrap();

  // Renaming an ancestor of an absolute or multi-segment relative excluded path is blocked.
  expect_err(
    call(
      &fs_srv,
      v1::fs_request::Body::Rename(v1::FsRename {
        parent: ROOT_INO,
        name: b"alice".to_vec(),
        new_parent: ROOT_INO,
        new_name: b"alice_moved".to_vec(),
        flags: 0,
      }),
    )
    .await,
    errno::EACCES,
  );
  assert!(!tmp.path().join("alice_moved").exists());

  expect_err(
    call(
      &fs_srv,
      v1::fs_request::Body::Rename(v1::FsRename {
        parent: ROOT_INO,
        name: b"rel_excl".to_vec(),
        new_parent: ROOT_INO,
        new_name: b"rel_excl_moved".to_vec(),
        flags: 0,
      }),
    )
    .await,
    errno::EACCES,
  );
  assert!(!tmp.path().join("rel_excl_moved").exists());

  // Renaming an ancestor of an absolute or multi-segment relative read-only path is blocked.
  expect_err(
    call(
      &fs_srv,
      v1::fs_request::Body::Rename(v1::FsRename {
        parent: ROOT_INO,
        name: b"bob".to_vec(),
        new_parent: ROOT_INO,
        new_name: b"bob_moved".to_vec(),
        flags: 0,
      }),
    )
    .await,
    errno::EROFS,
  );
  assert!(!tmp.path().join("bob_moved").exists());

  expect_err(
    call(
      &fs_srv,
      v1::fs_request::Body::Rename(v1::FsRename {
        parent: ROOT_INO,
        name: b"rel_ro".to_vec(),
        new_parent: ROOT_INO,
        new_name: b"rel_ro_moved".to_vec(),
        flags: 0,
      }),
    )
    .await,
    errno::EROFS,
  );
  assert!(!tmp.path().join("rel_ro_moved").exists());

  // RENAME_EXCHANGE with protected descendant on the destination side is also blocked.
  #[cfg(any(target_os = "macos", target_os = "linux"))]
  {
    expect_err(
      call(
        &fs_srv,
        v1::fs_request::Body::Rename(v1::FsRename {
          parent: ROOT_INO,
          name: b"other".to_vec(),
          new_parent: ROOT_INO,
          new_name: b"alice".to_vec(),
          flags: linux_flags::RENAME_EXCHANGE,
        }),
      )
      .await,
      errno::EACCES,
    );
    expect_err(
      call(
        &fs_srv,
        v1::fs_request::Body::Rename(v1::FsRename {
          parent: ROOT_INO,
          name: b"other".to_vec(),
          new_parent: ROOT_INO,
          new_name: b"bob".to_vec(),
          flags: linux_flags::RENAME_EXCHANGE,
        }),
      )
      .await,
      errno::EROFS,
    );
  }

  // Legitimate rename of an unrelated directory still succeeds even when global
  // basename/recursive globs (`**/.env.production`, `.git-secret`) are active,
  // and the global glob continues to hide `.env.production` at the new path.
  assert!(matches!(
    call(
      &fs_srv,
      v1::fs_request::Body::Rename(v1::FsRename {
        parent: ROOT_INO,
        name: b"work".to_vec(),
        new_parent: ROOT_INO,
        new_name: b"work_moved".to_vec(),
        flags: 0,
      }),
    )
    .await,
    v1::fs_response::Body::Ok(_)
  ));
  let work_moved = match call(
    &fs_srv,
    v1::fs_request::Body::Lookup(v1::FsLookup {
      parent: ROOT_INO,
      name: b"work_moved".to_vec(),
    }),
  )
  .await
  {
    v1::fs_response::Body::Entry(e) => e.attr.unwrap(),
    other => panic!("expected Entry for work_moved, got {other:?}"),
  };
  expect_err(
    call(
      &fs_srv,
      v1::fs_request::Body::Lookup(v1::FsLookup {
        parent: work_moved.ino,
        name: b".env.production".to_vec(),
      }),
    )
    .await,
    errno::ENOENT,
  );

  // Case-insensitive policy also blocks mixed-case ancestor renames.
  let ci_dir = TempDir::new().unwrap();
  fs::create_dir_all(ci_dir.path().join("ALICE/.ssh")).unwrap();
  let ci_policy = PathPolicy::builder().exclude(["alice/.ssh"]).case_insensitive(true).build().unwrap();
  let ci_fs = HostFs::builder(ci_dir.path()).policy(ci_policy).build().unwrap();
  expect_err(
    call(
      &ci_fs,
      v1::fs_request::Body::Rename(v1::FsRename {
        parent: ROOT_INO,
        name: b"ALICE".to_vec(),
        new_parent: ROOT_INO,
        new_name: b"alice_moved".to_vec(),
        flags: 0,
      }),
    )
    .await,
    errno::EACCES,
  );
  assert!(!ci_dir.path().join("alice_moved").exists());
}

#[tokio::test]
async fn policy_blocks_hardlink_from_read_only_file() {
  let tmp = TempDir::new().unwrap();
  fs::create_dir_all(tmp.path().join("ro")).unwrap();
  fs::write(tmp.path().join("ro/secret.txt"), b"immutable").unwrap();

  let policy = PathPolicy::builder().read_only(["ro"]).build().unwrap();
  let fs_srv = HostFs::builder(tmp.path()).policy(policy).build().unwrap();

  let ro_dir = match call(
    &fs_srv,
    v1::fs_request::Body::Lookup(v1::FsLookup {
      parent: ROOT_INO,
      name: b"ro".to_vec(),
    }),
  )
  .await
  {
    v1::fs_response::Body::Entry(e) => e.attr.unwrap(),
    other => panic!("expected Entry for ro, got {other:?}"),
  };
  let ro_file = match call(
    &fs_srv,
    v1::fs_request::Body::Lookup(v1::FsLookup {
      parent: ro_dir.ino,
      name: b"secret.txt".to_vec(),
    }),
  )
  .await
  {
    v1::fs_response::Body::Entry(e) => e.attr.unwrap(),
    other => panic!("expected Entry for ro/secret.txt, got {other:?}"),
  };

  expect_err(
    call(
      &fs_srv,
      v1::fs_request::Body::Link(v1::FsLink {
        ino: ro_file.ino,
        new_parent: ROOT_INO,
        new_name: b"mutable_alias.txt".to_vec(),
      }),
    )
    .await,
    errno::EROFS,
  );
  assert!(!tmp.path().join("mutable_alias.txt").exists());
}
