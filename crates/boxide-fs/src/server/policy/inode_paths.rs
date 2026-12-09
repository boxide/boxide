//! Per-mount inode-to-relative-path bookkeeping for policy enforcement and
//! watcher reverse lookups.

use std::collections::{BTreeSet, HashMap};

use boxide_proto::rbep::v1::FsForgetItem;

use crate::wire::ROOT_INO;

/// Tracks `ino -> rel_paths` inside `HostFs`, mirroring FUSE lookup/forget/rename
/// lifecycles and preserving all known hardlink paths per inode.
pub(crate) struct InodePaths {
  entries: HashMap<u64, InodePathEntry>,
}

struct InodePathEntry {
  rel_paths: BTreeSet<String>,
  nlookup: u64,
}

impl Default for InodePaths {
  fn default() -> Self {
    let mut entries = HashMap::new();
    entries.insert(
      ROOT_INO,
      InodePathEntry {
        rel_paths: BTreeSet::from([String::new()]),
        nlookup: 1,
      },
    );
    Self { entries }
  }
}

impl InodePaths {
  /// Returns all tracked mount-relative paths for `ino` (multiple for hardlinks).
  pub(crate) fn paths(&self, ino: u64) -> Option<Vec<String>> {
    self.entries.get(&ino).map(|e| e.rel_paths.iter().cloned().collect())
  }

  /// Reverse-looks up a tracked session inode by its mount-relative POSIX path.
  pub(crate) fn find_ino(&self, rel_path: &str, case_insensitive: bool) -> Option<u64> {
    let target = rel_path.trim_matches('/');
    if target.is_empty() {
      return Some(ROOT_INO);
    }
    if case_insensitive {
      let lower = target.to_lowercase();
      self.entries.iter().find_map(|(&ino, e)| e.rel_paths.iter().any(|p| p.to_lowercase() == lower).then_some(ino))
    } else {
      self.entries.iter().find_map(|(&ino, e)| e.rel_paths.contains(target).then_some(ino))
    }
  }

  pub(crate) fn record(&mut self, ino: u64, rel_path: String) {
    if ino == ROOT_INO {
      return;
    }
    self
      .entries
      .entry(ino)
      .and_modify(|entry| {
        entry.rel_paths.insert(rel_path.clone());
        entry.nlookup = entry.nlookup.saturating_add(1);
      })
      .or_insert_with(|| InodePathEntry {
        rel_paths: BTreeSet::from([rel_path]),
        nlookup: 1,
      });
  }

  pub(crate) fn forget(&mut self, items: &[FsForgetItem]) {
    for item in items {
      if item.ino == ROOT_INO {
        continue;
      }
      if let Some(entry) = self.entries.get_mut(&item.ino) {
        entry.nlookup = entry.nlookup.saturating_sub(item.nlookup);
        if entry.nlookup == 0 {
          self.entries.remove(&item.ino);
        }
      }
    }
  }

  pub(crate) fn remove_path(&mut self, rel: &str, case_insensitive: bool) {
    let target = rel.trim_matches('/');
    if target.is_empty() {
      return;
    }
    if case_insensitive {
      let lower = target.to_lowercase();
      self.entries.retain(|&ino, e| {
        if ino == ROOT_INO {
          return true;
        }
        e.rel_paths.retain(|p| p.to_lowercase() != lower);
        !e.rel_paths.is_empty()
      });
    } else {
      self.entries.retain(|&ino, e| {
        if ino == ROOT_INO {
          return true;
        }
        e.rel_paths.remove(target);
        !e.rel_paths.is_empty()
      });
    }
  }

  pub(crate) fn apply_rename(&mut self, old_rel: &str, new_rel: &str, exchange: bool, case_insensitive: bool) {
    let eq = |a: &str, b: &str| {
      if case_insensitive {
        a.eq_ignore_ascii_case(b) || a.to_lowercase() == b.to_lowercase()
      } else {
        a == b
      }
    };
    let strip_dir_prefix = |path: &str, dir: &str| -> Option<String> {
      let prefix = format!("{dir}/");
      if case_insensitive {
        if path.len() > prefix.len() && path.to_lowercase().starts_with(&prefix.to_lowercase()) {
          let mut chars_p = path.chars();
          let mut matched = true;
          for dc in prefix.chars() {
            match chars_p.next() {
              Some(pc) if pc.to_lowercase().eq(dc.to_lowercase()) => {}
              _ => {
                matched = false;
                break;
              }
            }
          }
          if matched {
            return Some(chars_p.as_str().to_string());
          }
        }
        None
      } else {
        path.strip_prefix(&prefix).map(str::to_string)
      }
    };

    if !exchange {
      self.remove_path(new_rel, case_insensitive);
    }
    for entry in self.entries.values_mut() {
      let old_paths = std::mem::take(&mut entry.rel_paths);
      for path in old_paths {
        let updated = if eq(&path, old_rel) {
          new_rel.to_string()
        } else if let Some(rest) = strip_dir_prefix(&path, old_rel) {
          format!("{new_rel}/{rest}")
        } else if exchange {
          if eq(&path, new_rel) {
            old_rel.to_string()
          } else if let Some(rest) = strip_dir_prefix(&path, new_rel) {
            format!("{old_rel}/{rest}")
          } else {
            path
          }
        } else {
          path
        };
        entry.rel_paths.insert(updated);
      }
    }
  }
}

pub(crate) fn join_rel(parent: &str, name: &str) -> String {
  if parent.is_empty() {
    name.to_string()
  } else {
    format!("{parent}/{name}")
  }
}

