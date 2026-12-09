//! Synchronous `FsRequest` -> `FsResponse` dispatch, single-file mount
//! isolation, path-policy enforcement, and `PrefetchTree` BFS.

use std::collections::{HashSet, VecDeque};

use boxide_proto::rbep::v1;

use crate::sync::lock;
use crate::wire::{FileName, ROOT_INO, errno, fs_err, linux_flags, open_flags_request_write};

use super::{HostFsInner, policy};

/// Default maximum directory entries returned by `ReadDirPlus` when the client
/// leaves `max_entries == 0`.
const DEFAULT_READDIR_MAX: usize = 256;

/// Upper bound on a single `Read` RPC buffer to avoid unbounded allocations
/// from malformed requests.
const MAX_READ_SIZE: usize = 16 * 1024 * 1024;

fn require_writable(inner: &HostFsInner) -> Result<(), v1::FsError> {
  if !inner.writable {
    return Err(fs_err(errno::EROFS, "read-only workspace mount"));
  }
  Ok(())
}

fn paths_of(inner: &HostFsInner, ino: u64) -> Vec<String> {
  lock(&inner.paths).paths(ino).unwrap_or_default()
}

fn child_paths_of(inner: &HostFsInner, parent: u64, name: &str) -> Vec<String> {
  paths_of(inner, parent).into_iter().map(|parent_rel| policy::join_rel(&parent_rel, name)).collect()
}

fn check_accessible_paths(inner: &HostFsInner, paths: &[String]) -> Result<(), v1::FsError> {
  let Some(pol) = &inner.policy else {
    return Ok(());
  };
  if paths.is_empty() {
    return Err(fs_err(errno::ENOENT, "unknown inode path under host_fs policy"));
  }
  if paths.iter().any(|rel| pol.is_excluded(rel)) {
    return Err(fs_err(errno::ENOENT, "path excluded by host_fs policy"));
  }
  Ok(())
}

fn check_writable_paths(inner: &HostFsInner, paths: &[String]) -> Result<(), v1::FsError> {
  require_writable(inner)?;
  check_accessible_paths(inner, paths)?;
  if let Some(pol) = &inner.policy
    && paths.iter().any(|rel| pol.is_read_only(rel))
  {
    return Err(fs_err(errno::EROFS, "read-only path"));
  }
  Ok(())
}

fn record_self_echo_paths(inner: &HostFsInner, paths: &[String]) {
  for rel in paths {
    inner.self_echo.record(&inner.root_path, rel, inner.case_insensitive);
  }
}

fn record_paths(inner: &HostFsInner, ino: u64, paths: Vec<String>) {
  if paths.is_empty() {
    return;
  }
  let mut table = lock(&inner.paths);
  for rel in paths {
    table.record(ino, rel);
  }
}

fn record_path(inner: &HostFsInner, ino: u64, rel: Option<String>) {
  if let Some(rel) = rel {
    lock(&inner.paths).record(ino, rel);
  }
}

fn symlink_excluded_paths(inner: &HostFsInner, ino: u64, kind: i32, paths: &[String]) -> bool {
  let Some(pol) = &inner.policy else {
    return false;
  };
  if kind != v1::FsFileType::Symlink as i32 || paths.is_empty() {
    return false;
  }
  inner.backend.readlink(ino).is_ok_and(|target| paths.iter().any(|rel| pol.symlink_targets_excluded(rel, &target)))
}

fn symlink_excluded(inner: &HostFsInner, ino: u64, kind: i32, rel: Option<&str>) -> bool {
  let (Some(pol), Some(rel)) = (&inner.policy, rel) else {
    return false;
  };
  if kind != v1::FsFileType::Symlink as i32 {
    return false;
  }
  inner.backend.readlink(ino).is_ok_and(|target| pol.symlink_targets_excluded(rel, &target))
}

fn filter_and_record_entries(inner: &HostFsInner, parent_rel: &str, entries: &mut Vec<v1::FsDirEntry>) {
  if inner.policy.is_some() {
    let mut forgotten = Vec::new();
    entries.retain(|entry| {
      let entry_name = String::from_utf8_lossy(&entry.name);
      let child_rel = policy::join_rel(parent_rel, &entry_name);
      let kind = entry.attr.as_ref().map_or(0, |a| a.kind);
      let hidden =
        inner.policy.as_ref().is_some_and(|p| p.is_excluded(&child_rel)) || symlink_excluded(inner, entry.ino, kind, Some(&child_rel));
      if hidden {
        forgotten.push(v1::FsForgetItem {
          ino: entry.ino,
          nlookup: 1,
        });
        false
      } else {
        record_path(inner, entry.ino, Some(child_rel));
        true
      }
    });
    if !forgotten.is_empty() {
      inner.backend.forget(&forgotten);
    }
  } else {
    for entry in entries.iter() {
      let entry_name = String::from_utf8_lossy(&entry.name);
      let child_rel = policy::join_rel(parent_rel, &entry_name);
      record_path(inner, entry.ino, Some(child_rel));
    }
  }
}

pub(super) fn dispatch_sync(inner: &HostFsInner, mut body: v1::fs_request::Body) -> Result<v1::fs_response::Body, v1::FsError> {
  if let Some(root) = &inner.file_root {
    file_root_request(&mut body, root.ino)?;
  }
  let mut reply = dispatch(inner, body)?;
  if inner.file_root.is_some()
    && let v1::fs_response::Body::Attr(r) = &mut reply
    && let Some(attr) = &mut r.attr
  {
    if attr.kind != v1::FsFileType::Regular as i32 {
      return Err(fs_err(errno::ESTALE, "single-file mount source is no longer a regular file"));
    }
    attr.ino = ROOT_INO;
  }
  Ok(reply)
}

fn file_root_request(body: &mut v1::fs_request::Body, file_ino: u64) -> Result<(), v1::FsError> {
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

fn dispatch(inner: &HostFsInner, body: v1::fs_request::Body) -> Result<v1::fs_response::Body, v1::FsError> {
  use v1::fs_request::Body as Req;
  use v1::fs_response::Body as Resp;

  let b = &inner.backend;
  let generation = inner.generation;

  match body {
    Req::Lookup(r) => {
      let name = FileName::parse_bytes(&r.name)?;
      let child_rels = child_paths_of(inner, r.parent, name.as_str());
      check_accessible_paths(inner, &child_rels)?;
      let attr = b.lookup(r.parent, name)?;
      if symlink_excluded_paths(inner, attr.ino, attr.kind, &child_rels) {
        b.forget(&[v1::FsForgetItem {
          ino: attr.ino,
          nlookup: 1,
        }]);
        return Err(fs_err(errno::ENOENT, "symlink target excluded by host_fs policy"));
      }
      record_paths(inner, attr.ino, child_rels);
      Ok(Resp::Entry(v1::FsEntry {
        attr: Some(attr),
        generation,
      }))
    }
    Req::Getattr(r) => {
      let rels = paths_of(inner, r.ino);
      check_accessible_paths(inner, &rels)?;
      let attr = b.getattr(r.ino, r.fh)?;
      Ok(Resp::Attr(v1::FsAttrReply { attr: Some(attr) }))
    }
    Req::Setattr(r) => {
      let rels = paths_of(inner, r.ino);
      check_writable_paths(inner, &rels)?;
      if (r.uid.is_some() || r.gid.is_some()) && !inner.capabilities.ownership {
        return Err(fs_err(errno::EPERM, "fs.ownership capability not enabled"));
      }
      let attr = b.setattr(&r)?;
      record_self_echo_paths(inner, &rels);
      Ok(Resp::Attr(v1::FsAttrReply { attr: Some(attr) }))
    }
    Req::Readdirplus(r) => {
      let dir_rels = paths_of(inner, r.ino);
      check_accessible_paths(inner, &dir_rels)?;
      let max_entries = if r.max_entries == 0 {
        DEFAULT_READDIR_MAX
      } else {
        r.max_entries as usize
      };
      let (mut entries, eof) = b.readdirplus(r.ino, r.offset, max_entries, generation)?;
      if let Some(parent_rel) = dir_rels.first() {
        filter_and_record_entries(inner, parent_rel, &mut entries);
      }
      Ok(Resp::Readdirplus(v1::FsReadDirPlusReply { entries, eof }))
    }
    Req::Open(r) => {
      let rels = paths_of(inner, r.ino);
      if open_flags_request_write(r.flags) {
        check_writable_paths(inner, &rels)?;
      } else {
        check_accessible_paths(inner, &rels)?;
      }
      let (fh, open_flags) = b.open_file(r.ino, r.flags, r.writeback)?;
      Ok(Resp::Opened(v1::FsOpened { fh, open_flags }))
    }
    Req::Read(r) => {
      let size = (r.size as usize).min(MAX_READ_SIZE);
      let (data, eof) = b.read(r.ino, r.fh, r.offset, size)?;
      Ok(Resp::Data(v1::FsData { data, eof }))
    }
    Req::Write(r) => {
      let rels = paths_of(inner, r.ino);
      check_writable_paths(inner, &rels)?;
      let written = b.write(r.ino, r.fh, r.offset, &r.data)?;
      record_self_echo_paths(inner, &rels);
      Ok(Resp::Written(v1::FsWritten { written }))
    }
    Req::Flush(r) => {
      b.flush(r.ino, r.fh, r.lock_owner)?;
      Ok(Resp::Ok(v1::FsOk {}))
    }
    Req::Fsync(r) => {
      b.fsync(r.ino, r.fh, r.datasync)?;
      Ok(Resp::Ok(v1::FsOk {}))
    }
    Req::Release(r) => {
      b.release(r.ino, r.fh, r.lock_owner)?;
      Ok(Resp::Ok(v1::FsOk {}))
    }
    Req::Create(r) => {
      let name = FileName::parse_bytes(&r.name)?;
      let child_rels = child_paths_of(inner, r.parent, name.as_str());
      check_writable_paths(inner, &child_rels)?;
      let (attr, fh, open_flags) = b.create(r.parent, name, r.mode, r.flags, r.writeback)?;
      record_self_echo_paths(inner, &child_rels);
      record_paths(inner, attr.ino, child_rels);
      Ok(Resp::Created(v1::FsCreated {
        attr: Some(attr),
        generation,
        fh,
        open_flags,
      }))
    }
    Req::CreateAndWrite(r) => {
      let name = FileName::parse_bytes(&r.name)?;
      let child_rels = child_paths_of(inner, r.parent, name.as_str());
      check_writable_paths(inner, &child_rels)?;
      let attr = b.create_and_write(r.parent, name, r.mode, &r.data)?;
      record_self_echo_paths(inner, &child_rels);
      record_paths(inner, attr.ino, child_rels);
      Ok(Resp::Entry(v1::FsEntry {
        attr: Some(attr),
        generation,
      }))
    }
    Req::Mkdir(r) => {
      let name = FileName::parse_bytes(&r.name)?;
      let child_rels = child_paths_of(inner, r.parent, name.as_str());
      check_writable_paths(inner, &child_rels)?;
      let attr = b.mkdir(r.parent, name, r.mode)?;
      record_self_echo_paths(inner, &child_rels);
      record_paths(inner, attr.ino, child_rels);
      Ok(Resp::Entry(v1::FsEntry {
        attr: Some(attr),
        generation,
      }))
    }
    Req::Unlink(r) => {
      let name = FileName::parse_bytes(&r.name)?;
      let child_rels = child_paths_of(inner, r.parent, name.as_str());
      check_writable_paths(inner, &child_rels)?;
      b.unlink(r.parent, name)?;
      record_self_echo_paths(inner, &child_rels);
      let mut table = lock(&inner.paths);
      for rel in &child_rels {
        table.remove_path(rel, inner.case_insensitive);
      }
      Ok(Resp::Ok(v1::FsOk {}))
    }
    Req::Rmdir(r) => {
      let name = FileName::parse_bytes(&r.name)?;
      let child_rels = child_paths_of(inner, r.parent, name.as_str());
      check_writable_paths(inner, &child_rels)?;
      b.rmdir(r.parent, name)?;
      record_self_echo_paths(inner, &child_rels);
      let mut table = lock(&inner.paths);
      for rel in &child_rels {
        table.remove_path(rel, inner.case_insensitive);
      }
      Ok(Resp::Ok(v1::FsOk {}))
    }
    Req::Rename(r) => {
      let name = FileName::parse_bytes(&r.name)?;
      let new_name = FileName::parse_bytes(&r.new_name)?;
      let old_rels = child_paths_of(inner, r.parent, name.as_str());
      let new_rels = child_paths_of(inner, r.new_parent, new_name.as_str());
      check_writable_paths(inner, &old_rels)?;
      check_writable_paths(inner, &new_rels)?;
      b.rename(r.parent, name, r.new_parent, new_name, r.flags)?;
      record_self_echo_paths(inner, &old_rels);
      record_self_echo_paths(inner, &new_rels);
      if let (Some(old_rel), Some(new_rel)) = (old_rels.first(), new_rels.first()) {
        let exchange = (r.flags & linux_flags::RENAME_EXCHANGE) != 0;
        lock(&inner.paths).apply_rename(old_rel, new_rel, exchange, inner.case_insensitive);
      }
      Ok(Resp::Ok(v1::FsOk {}))
    }
    Req::Symlink(r) => {
      let name = FileName::parse_bytes(&r.name)?;
      let link_target = std::str::from_utf8(&r.link_target).map_err(|_| fs_err(errno::EINVAL, "non-UTF-8 symlink target"))?;
      if link_target.contains('\0') {
        return Err(fs_err(errno::EINVAL, "symlink target contains NUL"));
      }
      let child_rels = child_paths_of(inner, r.parent, name.as_str());
      check_writable_paths(inner, &child_rels)?;
      if let Some(pol) = &inner.policy
        && child_rels.iter().any(|rel| pol.symlink_targets_excluded(rel, link_target))
      {
        return Err(fs_err(errno::EACCES, "symlink target excluded by host_fs policy"));
      }
      let attr = b.symlink(r.parent, name, link_target)?;
      record_self_echo_paths(inner, &child_rels);
      record_paths(inner, attr.ino, child_rels);
      Ok(Resp::Entry(v1::FsEntry {
        attr: Some(attr),
        generation,
      }))
    }
    Req::Readlink(r) => {
      let rels = paths_of(inner, r.ino);
      check_accessible_paths(inner, &rels)?;
      let target = b.readlink(r.ino)?;
      if let Some(pol) = &inner.policy
        && rels.iter().any(|rel| pol.symlink_targets_excluded(rel, &target))
      {
        return Err(fs_err(errno::ENOENT, "symlink target excluded by host_fs policy"));
      }
      Ok(Resp::LinkTarget(v1::FsLinkTarget {
        target: target.into_bytes(),
      }))
    }
    Req::Link(r) => {
      let new_name = FileName::parse_bytes(&r.new_name)?;
      let src_rels = paths_of(inner, r.ino);
      let dst_rels = child_paths_of(inner, r.new_parent, new_name.as_str());
      check_accessible_paths(inner, &src_rels)?;
      check_writable_paths(inner, &dst_rels)?;
      let attr = b.link(r.ino, r.new_parent, new_name)?;
      record_self_echo_paths(inner, &dst_rels);
      record_paths(inner, attr.ino, dst_rels);
      Ok(Resp::Entry(v1::FsEntry {
        attr: Some(attr),
        generation,
      }))
    }
    Req::Statfs(r) => {
      let reply = b.statfs(r.ino)?;
      Ok(Resp::Statfs(reply))
    }
    Req::Forget(r) => {
      lock(&inner.paths).forget(&r.items);
      b.forget(&r.items);
      Ok(Resp::Ok(v1::FsOk {}))
    }
    Req::Getlock(r) => {
      let range = r.range.ok_or_else(|| fs_err(errno::EINVAL, "missing lock range"))?;
      let reply = b.getlock(r.ino, r.fh, r.lock_owner, range)?;
      Ok(Resp::Lock(v1::FsLockReply { range: Some(reply) }))
    }
    Req::Setlock(r) => {
      let range = r.range.ok_or_else(|| fs_err(errno::EINVAL, "missing lock range"))?;
      b.setlock(r.ino, r.fh, r.lock_owner, range, r.sleep)?;
      Ok(Resp::Ok(v1::FsOk {}))
    }
    Req::PrefetchTree(r) => {
      const MAX_DEPTH_CAP: usize = 8;
      const MAX_DIRS_CAP: usize = 4096;
      const MAX_TOTAL_ENTRIES: usize = 20_000;

      let max_depth = (r.max_depth as usize).min(MAX_DEPTH_CAP);
      let max_dirs = if r.max_dirs == 0 {
        256
      } else {
        (r.max_dirs as usize).min(MAX_DIRS_CAP)
      };
      let start_rels = paths_of(inner, r.ino);
      check_accessible_paths(inner, &start_rels)?;
      let skip: HashSet<&[u8]> = r.skip_names.iter().map(Vec::as_slice).collect();
      let mut queue = VecDeque::new();
      queue.push_back((r.ino, 0usize, start_rels.into_iter().next().unwrap_or_default()));

      let mut dirs = Vec::new();
      let mut total_entries = 0usize;
      while let Some((dir_ino, depth, rel_dir)) = queue.pop_front() {
        if dirs.len() >= max_dirs || total_entries >= MAX_TOTAL_ENTRIES {
          queue.push_front((dir_ino, depth, rel_dir));
          break;
        }
        let mut all_entries = Vec::new();
        let mut offset = 0u64;
        let mut failed = false;
        loop {
          match b.readdirplus(dir_ino, offset, DEFAULT_READDIR_MAX, generation) {
            Ok((batch, eof)) => {
              let last_offset = batch.last().map(|e| e.offset);
              all_entries.extend(batch);
              if eof {
                break;
              }
              match last_offset {
                Some(next) if next > offset => offset = next,
                _ => break,
              }
            }
            Err(_) => {
              failed = true;
              break;
            }
          }
        }
        if failed {
          continue;
        }
        filter_and_record_entries(inner, &rel_dir, &mut all_entries);
        let in_git = rel_dir == ".git" || rel_dir.starts_with(".git/");

        for entry in &all_entries {
          let Some(attr) = entry.attr.as_ref() else {
            continue;
          };
          let kind = v1::FsFileType::try_from(attr.kind).ok();
          if kind == Some(v1::FsFileType::Directory) && depth < max_depth && entry.ino > ROOT_INO && !skip.contains(entry.name.as_slice()) {
            let entry_name = String::from_utf8_lossy(&entry.name);
            let skip_git_sub = in_git && matches!(entry_name.as_ref(), "objects" | "logs" | "hooks" | "worktrees" | "modules");
            if !skip_git_sub {
              let child_rel = if rel_dir.is_empty() {
                entry_name.into_owned()
              } else {
                format!("{rel_dir}/{entry_name}")
              };
              queue.push_back((entry.ino, depth + 1, child_rel));
            }
          }
        }
        total_entries += all_entries.len();
        dirs.push(v1::FsPrefetchDir {
          ino: dir_ino,
          entries: all_entries,
        });
      }
      let unvisited = queue.into_iter().map(|(ino, _, _)| ino).collect();
      Ok(Resp::PrefetchTree(v1::FsPrefetchTreeReply { dirs, unvisited }))
    }
    Req::WatchControl(_) => Ok(Resp::Ok(v1::FsOk {})),
  }
}
