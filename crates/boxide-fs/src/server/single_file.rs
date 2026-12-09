//! Single-file mount isolation: rewrites root inode requests to the backing
//! regular file's inode and rejects directory/child operations with `ENOTDIR`.

use boxide_proto::rbep::v1;

use crate::wire::{ROOT_INO, errno, fs_err};

/// Rewrite `body` for a single-file mount backed by `file_ino`, rejecting any
/// directory/child RPCs or requests targeting an inode other than `ROOT_INO`.
pub(super) fn rewrite_request(body: &mut v1::fs_request::Body, file_ino: u64) -> Result<(), v1::FsError> {
  use v1::fs_request::Body as Req;
  let ino = match body {
    Req::Getattr(r) => &mut r.ino,
    Req::Setattr(r) => &mut r.ino,
    Req::Open(r) => &mut r.ino,
    Req::Read(r) => &mut r.ino,
    Req::Write(r) => &mut r.ino,
    Req::Flush(r) => &mut r.ino,
    Req::Fsync(r) => &mut r.ino,
    Req::Release(r) => &mut r.ino,
    Req::Statfs(r) => &mut r.ino,
    Req::Getlock(r) => &mut r.ino,
    Req::Setlock(r) => &mut r.ino,
    Req::Forget(r) => {
      r.items.clear();
      return Ok(());
    }
    Req::Readlink(_) => return Err(fs_err(errno::EINVAL, "single-file mount is not a symlink")),
    Req::Lookup(_)
    | Req::Readdirplus(_)
    | Req::Create(_)
    | Req::CreateAndWrite(_)
    | Req::Mkdir(_)
    | Req::Unlink(_)
    | Req::Rmdir(_)
    | Req::Rename(_)
    | Req::Symlink(_)
    | Req::Link(_)
    | Req::PrefetchTree(_) => {
      return Err(fs_err(errno::ENOTDIR, "single-file mount has no children"));
    }
    Req::WatchControl(_) => return Ok(()),
  };
  if *ino != ROOT_INO {
    return Err(fs_err(errno::ENOENT, "inode outside single-file mount"));
  }
  *ino = file_ino;
  Ok(())
}

/// Normalize attributes returned for a single-file mount so the backing file
/// always presents as `ROOT_INO` and fails with `ESTALE` if replaced by a
/// non-regular entry.
pub(super) fn rewrite_reply(reply: &mut v1::fs_response::Body) -> Result<(), v1::FsError> {
  if let v1::fs_response::Body::Attr(r) = reply
    && let Some(attr) = &mut r.attr
  {
    if attr.kind != v1::FsFileType::Regular as i32 {
      return Err(fs_err(errno::ESTALE, "single-file mount source is no longer a regular file"));
    }
    attr.ino = ROOT_INO;
  }
  Ok(())
}
