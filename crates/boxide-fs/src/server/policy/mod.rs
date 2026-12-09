//! Host-side path exclusion and read-only policy for `HostFs`.
//!
//! Enforced uniformly in [`super::HostFs`] across macOS (`UnixFs`), Linux
//! (`LinuxFs`), and Windows (`WindowsFs`) backends so sensitive paths
//! (e.g. `~/.ssh`, `~/Library/Keychains`) and conflicting local configs are
//! hidden from lookup, directory listing, tree prefetch, and symlink
//! resolution, and read-only subtrees reject mutating operations with `EROFS`.

mod glob;
mod inode_paths;

pub(crate) use inode_paths::{InodePaths, join_rel};

use std::path::{Path, PathBuf};

use glob::{expand_rule, home_dir, is_absolute_rule, join_abs, match_abs_rule, match_rel_rule, normalize_abs, normalize_lexically};

/// Compiled exclude and read-only path rules anchored at a mount's host root.
#[derive(Debug, Clone)]
pub struct PathPolicy {
  /// Normalized mount roots: the raw path as requested and (when different,
  /// e.g. macOS `/tmp` -> `/private/tmp`) its canonicalized form.
  roots: Vec<String>,
  exclude: Vec<String>,
  read_only: Vec<String>,
  case_insensitive: bool,
}

impl PathPolicy {
  /// Builds a `PathPolicy` for `mount_root`. Patterns starting with `~` are
  /// expanded against the current user's home directory when known.
  pub fn new(mount_root: &Path, exclude: Vec<String>, read_only: Vec<String>) -> Self {
    let raw = normalize_abs(&mount_root.to_string_lossy());
    let mut roots = vec![raw.clone()];
    if let Ok(canon) = std::fs::canonicalize(mount_root) {
      let canon_str = normalize_abs(&canon.to_string_lossy());
      if canon_str != raw {
        roots.push(canon_str);
      }
    }
    let home = home_dir();
    let normalize_rules = |rules: Vec<String>| -> Vec<String> {
      rules.into_iter().map(|r| r.trim().to_string()).filter(|r| !r.is_empty()).map(|r| expand_rule(&r, &home)).collect()
    };
    Self {
      roots,
      exclude: normalize_rules(exclude),
      read_only: normalize_rules(read_only),
      case_insensitive: false,
    }
  }

  /// Configure whether path and glob comparisons match case-insensitively
  /// (enabled automatically by `HostFs` on case-insensitive filesystems).
  pub fn with_case_insensitive(mut self, case_insensitive: bool) -> Self {
    self.case_insensitive = case_insensitive;
    self
  }

  /// True when neither `exclude` nor `read_only` rules are configured.
  pub fn is_empty(&self) -> bool {
    self.exclude.is_empty() && self.read_only.is_empty()
  }

  /// True when `rel_path` (relative to the mount root, no leading `/`) is
  /// hidden by an `exclude` rule.
  pub fn is_excluded(&self, rel_path: &str) -> bool {
    self.matches_any(&self.exclude, rel_path)
  }

  /// True when `rel_path` falls under a `read_only` rule.
  pub fn is_read_only(&self, rel_path: &str) -> bool {
    self.matches_any(&self.read_only, rel_path)
  }

  /// True when an absolute path (such as a resolved symlink target) matches
  /// an `exclude` rule.
  pub fn is_excluded_absolute(&self, abs_path: &Path) -> bool {
    if self.exclude.is_empty() {
      return false;
    }
    let abs = normalize_abs(&abs_path.to_string_lossy());
    for rule in &self.exclude {
      if match_abs_rule(rule, &abs, self.case_insensitive) {
        return true;
      }
    }
    // Also check relative rules when `abs` lies inside one of our mount roots.
    let abs_cmp = if self.case_insensitive {
      abs.to_lowercase()
    } else {
      abs.clone()
    };
    for root in &self.roots {
      let root_cmp = if self.case_insensitive {
        root.to_lowercase()
      } else {
        root.clone()
      };
      let rel = if root_cmp.is_empty() {
        abs_cmp.strip_prefix('/')
      } else if abs_cmp == root_cmp {
        Some("")
      } else {
        abs_cmp.strip_prefix(&format!("{root_cmp}/"))
      };
      if let Some(rel) = rel
        && self.exclude.iter().any(|rule| !is_absolute_rule(rule) && match_rel_rule(rule, rel, self.case_insensitive))
      {
        return true;
      }
    }
    false
  }

  /// Resolves a symlink target `link_target` encountered at `link_rel_path`
  /// (relative to the mount root) and checks whether the resolved target hits
  /// an excluded path.
  pub fn symlink_targets_excluded(&self, link_rel_path: &str, link_target: &str) -> bool {
    if self.exclude.is_empty() {
      return false;
    }
    let target_path = Path::new(link_target);
    if target_path.is_absolute() {
      if self.is_excluded_absolute(target_path) {
        return true;
      }
      if let Ok(canon) = std::fs::canonicalize(target_path)
        && self.is_excluded_absolute(&canon)
      {
        return true;
      }
      return false;
    }
    // Relative symlink: resolve against the symlink's parent directory on the
    // mount root (both raw and canonical roots).
    let parent_rel = Path::new(link_rel_path).parent().unwrap_or_else(|| Path::new(""));
    for root in &self.roots {
      let base = if root.is_empty() {
        PathBuf::from("/").join(parent_rel)
      } else {
        PathBuf::from(root).join(parent_rel)
      };
      let joined = normalize_lexically(&base.join(target_path));
      if self.is_excluded_absolute(&joined) {
        return true;
      }
      if let Ok(canon) = std::fs::canonicalize(&joined)
        && self.is_excluded_absolute(&canon)
      {
        return true;
      }
    }
    false
  }

  fn matches_any(&self, rules: &[String], rel_path: &str) -> bool {
    if rules.is_empty() {
      return false;
    }
    let rel = rel_path.trim_matches('/');
    for rule in rules {
      if is_absolute_rule(rule) {
        for root in &self.roots {
          let abs = join_abs(root, rel);
          if match_abs_rule(rule, &abs, self.case_insensitive) {
            return true;
          }
        }
      } else if match_rel_rule(rule, rel, self.case_insensitive) {
        return true;
      }
    }
    false
  }
}


#[cfg(test)]
mod tests {
  use super::*;

  #[test]
  fn policy_matches_absolute_relative_and_subtrees() {
    let policy = PathPolicy::new(
      Path::new("/Users"),
      vec![
        "/Users/alice/.ssh".into(),
        "/Users/alice/.claude".into(),
        "/Users/alice/.claude.json".into(),
        "**/.env.production".into(),
        "Library/Caches".into(),
      ],
      vec!["/Users/alice/readonly".into()],
    );

    assert!(policy.is_excluded("alice/.ssh"));
    assert!(policy.is_excluded("alice/.ssh/id_ed25519"));
    assert!(policy.is_excluded("alice/.claude"));
    assert!(policy.is_excluded("alice/.claude/settings.json"));
    assert!(policy.is_excluded("alice/.claude.json"));
    assert!(!policy.is_excluded("alice/.claude-other"));
    assert!(policy.is_excluded("alice/repo/.env.production"));
    assert!(policy.is_excluded("alice/Library/Caches/pip/wheels"));
    assert!(!policy.is_excluded("alice/repo/src/main.rs"));

    assert!(policy.is_read_only("alice/readonly"));
    assert!(policy.is_read_only("alice/readonly/file.txt"));
    assert!(!policy.is_read_only("alice/repo/file.txt"));
  }

  #[test]
  fn windows_drive_paths_are_absolute_rules() {
    let policy = PathPolicy::new(
      Path::new(r"C:\Users"),
      vec![
        r"C:\Users\alice\.ssh".into(),
        "C:/Users/alice/.claude.json".into(),
      ],
      vec![r"C:\Users\alice\readonly\".into()],
    );
    assert!(policy.is_excluded("alice/.ssh"));
    assert!(policy.is_excluded("alice/.ssh/id_ed25519"));
    assert!(policy.is_excluded("alice/.claude.json"));
    assert!(!policy.is_excluded("alice/repo"));
    assert!(policy.is_read_only("alice/readonly/tool"));
    assert!(!policy.is_read_only("alice/repo/main.rs"));
  }

  #[test]
  fn policy_catches_absolute_and_relative_symlinks_into_excluded_trees() {
    let policy = PathPolicy::new(Path::new("/Users"), vec!["/Users/alice/.ssh".into()], Vec::new());

    assert!(policy.symlink_targets_excluded("alice/repo/leak", "/Users/alice/.ssh/id_rsa"));
    assert!(policy.symlink_targets_excluded("alice/repo/leak", "../.ssh/id_rsa"));
    assert!(!policy.symlink_targets_excluded("alice/repo/ok", "../other/file.txt"));
  }

  #[test]
  fn case_insensitive_policy_blocks_mixed_case_excludes_and_readonly() {
    let policy = PathPolicy::new(
      Path::new("/Users"),
      vec![
        ".ssh".into(),
        "**/.env.production".into(),
        "/Users/alice/.aws".into(),
      ],
      vec!["readonly".into()],
    )
    .with_case_insensitive(true);

    assert!(policy.is_excluded(".SSH"));
    assert!(policy.is_excluded(".SSH/ID_ED25519"));
    assert!(policy.is_excluded("repo/.ENV.PRODUCTION"));
    assert!(policy.is_excluded("ALICE/.AWS/credentials"));
    assert!(policy.is_read_only("READONLY/config.toml"));
    assert!(policy.symlink_targets_excluded("repo/leak", "/USERS/ALICE/.SSH/id_rsa"));
    assert!(!policy.is_excluded("repo/src/main.rs"));
  }

  #[test]
  fn inode_paths_preserves_remaining_hardlinks_after_single_unlink() {
    let mut paths = InodePaths::default();
    paths.record(42, "dir/link_a.txt".into());
    paths.record(42, "readonly/link_b.txt".into());

    assert_eq!(
      paths.paths(42).unwrap(),
      vec![
        "dir/link_a.txt".to_string(),
        "readonly/link_b.txt".to_string()
      ]
    );
    assert_eq!(paths.find_ino("dir/link_a.txt", false), Some(42));
    assert_eq!(paths.find_ino("readonly/link_b.txt", false), Some(42));

    paths.remove_path("dir/link_a.txt", false);
    assert_eq!(paths.paths(42).unwrap(), vec!["readonly/link_b.txt".to_string()]);
    assert_eq!(paths.find_ino("dir/link_a.txt", false), None);
    assert_eq!(paths.find_ino("readonly/link_b.txt", false), Some(42));

    paths.remove_path("readonly/link_b.txt", false);
    assert!(paths.paths(42).is_none());
  }
}
