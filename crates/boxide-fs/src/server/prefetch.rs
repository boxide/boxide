//! Bounded breadth-first directory tree prefetch (`PrefetchTree` RPC).

use std::collections::{HashSet, VecDeque};

use boxide_proto::rbep::v1;

use crate::wire::ROOT_INO;

use super::HostFsInner;
use super::dispatch::{DEFAULT_READDIR_MAX, check_accessible_paths, filter_and_record_entries, paths_of};

const MAX_DEPTH_CAP: usize = 8;
const MAX_DIRS_CAP: usize = 4096;
const MAX_TOTAL_ENTRIES: usize = 20_000;

/// Execute a bounded BFS `PrefetchTree` traversal rooted at `req.ino`,
/// applying path-policy exclusions and recording discovered relative paths.
pub(super) fn prefetch_tree(inner: &HostFsInner, req: v1::FsPrefetchTree) -> Result<v1::FsPrefetchTreeReply, v1::FsError> {
  let max_depth = (req.max_depth as usize).min(MAX_DEPTH_CAP);
  let max_dirs = if req.max_dirs == 0 {
    256
  } else {
    (req.max_dirs as usize).min(MAX_DIRS_CAP)
  };
  let start_rels = paths_of(inner, req.ino);
  check_accessible_paths(inner, &start_rels)?;

  let skip: HashSet<&[u8]> = req.skip_names.iter().map(Vec::as_slice).collect();
  let mut queue = VecDeque::new();
  queue.push_back((req.ino, 0usize, start_rels.into_iter().next().unwrap_or_default()));

  let mut dirs = Vec::new();
  let mut total_entries = 0usize;
  while let Some((dir_ino, depth, rel_dir)) = queue.pop_front() {
    if dirs.len() >= max_dirs || total_entries >= MAX_TOTAL_ENTRIES {
      queue.push_front((dir_ino, depth, rel_dir));
      break;
    }
    let Some(mut all_entries) = read_full_dir(inner, dir_ino) else {
      continue;
    };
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
  Ok(v1::FsPrefetchTreeReply { dirs, unvisited })
}

fn read_full_dir(inner: &HostFsInner, dir_ino: u64) -> Option<Vec<v1::FsDirEntry>> {
  let mut all_entries = Vec::new();
  let mut offset = 0u64;
  loop {
    match inner.backend.readdirplus(dir_ino, offset, DEFAULT_READDIR_MAX, inner.generation) {
      Ok((batch, eof)) => {
        let last_offset = batch.last().map(|e| e.offset);
        all_entries.extend(batch);
        if eof {
          return Some(all_entries);
        }
        match last_offset {
          Some(next) if next > offset => offset = next,
          _ => return Some(all_entries),
        }
      }
      Err(_) => return None,
    }
  }
}
