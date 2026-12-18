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

use glob::{CompiledRules, expand_rule, home_dir, join_abs, normalize_abs, normalize_lexically};

/// Fluent builder for constructing a compiled [`PathPolicy`].
#[derive(Debug, Default, Clone)]
#[must_use = "call `.build()` to compile the PathPolicy"]
pub struct PathPolicyBuilder {
  mount_root: Option<PathBuf>,
  exclude: Vec<String>,
  read_only: Vec<String>,
  case_insensitive: bool,
}

impl PathPolicyBuilder {
  /// Anchor absolute rules against `mount_root`.
  ///
  /// When omitted, [`super::HostFsBuilder::build`] automatically anchors the
  /// policy to the mount's host root.
  pub fn root(mut self, mount_root: impl AsRef<Path>) -> Self {
    self.mount_root = Some(mount_root.as_ref().to_path_buf());
    self
  }

  /// Append glob or path patterns to hide from lookup, directory listings,
  /// prefetch, and symlink resolution.
  pub fn exclude<I, S>(mut self, patterns: I) -> Self
  where
    I: IntoIterator<Item = S>,
    S: Into<String>,
  {
    self.exclude.extend(patterns.into_iter().map(Into::into));
    self
  }

  /// Append glob or path patterns that reject mutating operations with `EROFS`.
  pub fn read_only<I, S>(mut self, patterns: I) -> Self
  where
    I: IntoIterator<Item = S>,
    S: Into<String>,
  {
    self.read_only.extend(patterns.into_iter().map(Into::into));
    self
  }

  /// Configure whether path and glob comparisons match case-insensitively
  /// (enabled automatically by [`super::HostFs`] on case-insensitive filesystems).
  pub fn case_insensitive(mut self, case_insensitive: bool) -> Self {
    self.case_insensitive = case_insensitive;
    self
  }

  /// Compile all glob patterns into a [`PathPolicy`].
  pub fn build(self) -> crate::Result<PathPolicy> {
    let roots = self.mount_root.as_deref().map(resolve_policy_roots).unwrap_or_default();
    let home = home_dir();
    let normalize_rules = |rules: Vec<String>| -> Vec<String> {
      rules.into_iter().map(|r| r.trim().to_string()).filter(|r| !r.is_empty()).map(|r| expand_rule(&r, &home)).collect()
    };
    let exclude_raw = normalize_rules(self.exclude);
    let read_only_raw = normalize_rules(self.read_only);
    let exclude = CompiledRules::compile(&exclude_raw, self.case_insensitive)?;
    let read_only = CompiledRules::compile(&read_only_raw, self.case_insensitive)?;
    Ok(PathPolicy {
      roots,
      exclude_raw,
      read_only_raw,
      exclude,
      read_only,
      case_insensitive: self.case_insensitive,
    })
  }
}

fn resolve_policy_roots(mount_root: &Path) -> Vec<String> {
  let raw = normalize_abs(&mount_root.to_string_lossy());
  let mut roots = vec![raw.clone()];
  if let Ok(canon) = dunce::canonicalize(mount_root) {
    let canon_str = normalize_abs(&canon.to_string_lossy());
    if canon_str != raw {
      roots.push(canon_str);
    }
  }
  roots
}

/// Compiled exclude and read-only path rules anchored at a mount's host root.
#[derive(Debug, Clone)]
pub struct PathPolicy {
  /// Normalized mount roots: the raw path as requested and (when different,
  /// e.g. macOS `/tmp` -> `/private/tmp`) its canonicalized form.
  roots: Vec<String>,
  exclude_raw: Vec<String>,
  read_only_raw: Vec<String>,
  exclude: CompiledRules,
  read_only: CompiledRules,
  case_insensitive: bool,
}

impl PathPolicy {
  /// Start building a [`PathPolicy`].
  pub fn builder() -> PathPolicyBuilder {
    PathPolicyBuilder::default()
  }

  /// Anchor this policy to `mount_root` when no root was set explicitly.
  pub(crate) fn anchor_root(mut self, mount_root: &Path) -> Self {
    if self.roots.is_empty() {
      self.roots = resolve_policy_roots(mount_root);
    }
    self
  }

  /// Recompile this policy with case-insensitive matching if needed.
  pub(crate) fn with_case_insensitive(mut self, case_insensitive: bool) -> crate::Result<Self> {
    if self.case_insensitive == case_insensitive {
      return Ok(self);
    }
    self.exclude = CompiledRules::compile(&self.exclude_raw, case_insensitive)?;
    self.read_only = CompiledRules::compile(&self.read_only_raw, case_insensitive)?;
    self.case_insensitive = case_insensitive;
    Ok(self)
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

  /// True when any `exclude` or `read_only` rule protects a path strictly
  /// beneath `rel_path` such that renaming `rel_path` could bypass the rule.
  pub fn has_protected_descendant(&self, rel_path: &str) -> bool {
    self.has_excluded_descendant(rel_path) || self.has_read_only_descendant(rel_path)
  }

  /// True when an `exclude` rule protects a path strictly beneath `rel_path`.
  pub(crate) fn has_excluded_descendant(&self, rel_path: &str) -> bool {
    self.matches_ancestor(&self.exclude, rel_path)
  }

  /// True when a `read_only` rule protects a path strictly beneath `rel_path`.
  pub(crate) fn has_read_only_descendant(&self, rel_path: &str) -> bool {
    self.matches_ancestor(&self.read_only, rel_path)
  }

  /// True when an absolute path (such as a resolved symlink target) matches
  /// an `exclude` rule.
  pub fn is_excluded_absolute(&self, abs_path: &Path) -> bool {
    if self.exclude.is_empty() {
      return false;
    }
    let abs = normalize_abs(&abs_path.to_string_lossy());
    if self.exclude.matches_abs(&abs) {
      return true;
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
        && self.exclude.matches_rel(rel)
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
      if let Ok(canon) = dunce::canonicalize(target_path)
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
      if let Ok(canon) = dunce::canonicalize(&joined)
        && self.is_excluded_absolute(&canon)
      {
        return true;
      }
    }
    false
  }

  fn matches_any(&self, rules: &CompiledRules, rel_path: &str) -> bool {
    if rules.is_empty() {
      return false;
    }
    let rel = rel_path.trim_matches('/');
    if rules.matches_rel(rel) {
      return true;
    }
    for root in &self.roots {
      let abs = join_abs(root, rel);
      if rules.matches_abs(&abs) {
        return true;
      }
    }
    false
  }

  fn matches_ancestor(&self, rules: &CompiledRules, rel_path: &str) -> bool {
    if rules.is_empty() {
      return false;
    }
    let rel = rel_path.trim_matches('/');
    if rel.is_empty() {
      return true;
    }
    if rules.matches_rel_ancestor(rel) {
      return true;
    }
    for root in &self.roots {
      let abs = join_abs(root, rel);
      if rules.matches_abs_ancestor(&abs) {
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
    let policy = PathPolicy::builder()
      .root("/Users")
      .exclude([
        "/Users/alice/.ssh",
        "/Users/alice/.claude",
        "/Users/alice/.claude.json",
        "**/.env.production",
        "Library/Caches",
      ])
      .read_only(["/Users/alice/readonly"])
      .build()
      .unwrap();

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
    let policy = PathPolicy::builder()
      .root(r"C:\Users")
      .exclude([r"C:\Users\alice\.ssh", "C:/Users/alice/.claude.json"])
      .read_only([r"C:\Users\alice\readonly\"])
      .build()
      .unwrap();
    assert!(policy.is_excluded("alice/.ssh"));
    assert!(policy.is_excluded("alice/.ssh/id_ed25519"));
    assert!(policy.is_excluded("alice/.claude.json"));
    assert!(!policy.is_excluded("alice/repo"));
    assert!(policy.is_read_only("alice/readonly/tool"));
    assert!(!policy.is_read_only("alice/repo/main.rs"));
  }

  #[test]
  fn policy_catches_absolute_and_relative_symlinks_into_excluded_trees() {
    let policy = PathPolicy::builder().root("/Users").exclude(["/Users/alice/.ssh"]).build().unwrap();

    assert!(policy.symlink_targets_excluded("alice/repo/leak", "/Users/alice/.ssh/id_rsa"));
    assert!(policy.symlink_targets_excluded("alice/repo/leak", "../.ssh/id_rsa"));
    assert!(!policy.symlink_targets_excluded("alice/repo/ok", "../other/file.txt"));
  }

  #[test]
  fn case_insensitive_policy_blocks_mixed_case_excludes_and_readonly() {
    let policy = PathPolicy::builder()
      .root("/Users")
      .exclude([".ssh", "**/.env.production", "/Users/alice/.aws"])
      .read_only(["readonly"])
      .case_insensitive(true)
      .build()
      .unwrap();

    assert!(policy.is_excluded(".SSH"));
    assert!(policy.is_excluded(".SSH/ID_ED25519"));
    assert!(policy.is_excluded("repo/.ENV.PRODUCTION"));
    assert!(policy.is_excluded("ALICE/.AWS/credentials"));
    assert!(policy.is_read_only("READONLY/config.toml"));
    assert!(policy.symlink_targets_excluded("repo/leak", "/USERS/ALICE/.SSH/id_rsa"));
    assert!(!policy.is_excluded("repo/src/main.rs"));
  }

  #[test]
  fn invalid_glob_returns_invalid_input_error() {
    let err = PathPolicy::builder().exclude(["[unclosed"]).build().unwrap_err();
    assert_eq!(err.kind(), crate::ErrorKind::InvalidInput);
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

  #[test]
  fn has_protected_descendant_detects_anchored_rules_without_blocking_global_globs() {
    let policy = PathPolicy::builder()
      .root("/Users")
      .exclude([
        "/Users/alice/.ssh",
        "Library/Caches",
        "foo/*/bar",
        "team/**/secret",
        "**/.env.production",
        "*.key",
        ".git-secret",
      ])
      .read_only(["/Users/bob/readonly", "sub/locked"])
      .build()
      .unwrap();

    // Absolute and multi-segment relative ancestors are flagged.
    assert!(policy.has_protected_descendant("alice"));
    assert!(policy.has_protected_descendant("bob"));
    assert!(policy.has_protected_descendant("Library"));
    assert!(policy.has_protected_descendant("alice/Library"));
    assert!(policy.has_protected_descendant("foo"));
    assert!(policy.has_protected_descendant("foo/any"));
    assert!(policy.has_protected_descendant("team"));
    assert!(policy.has_protected_descendant("team/nested/deep"));
    assert!(policy.has_protected_descendant("sub"));
    assert!(policy.has_protected_descendant("outer/sub"));

    // Unrelated directories are NOT blocked by global single-segment globs.
    assert!(!policy.has_protected_descendant("charlie"));
    assert!(!policy.has_protected_descendant("alice_other"));
    assert!(!policy.has_protected_descendant("alice/repo"));
    assert!(!policy.has_protected_descendant("bob/work"));

    // Case-insensitive and Windows drive rules work identically.
    let ci_win = PathPolicy::builder()
      .root(r"C:\Users")
      .exclude([r"C:\Users\alice\.ssh", "corp/secrets"])
      .read_only([r"C:\Users\bob\ro"])
      .case_insensitive(true)
      .build()
      .unwrap();
    assert!(ci_win.has_protected_descendant("ALICE"));
    assert!(ci_win.has_protected_descendant("BOB"));
    assert!(ci_win.has_protected_descendant("CORP"));
    assert!(!ci_win.has_protected_descendant("CHARLIE"));
  }
}
