//! Host-side path exclusion and read-only policy for `HostFs`.
//!
//! Enforced uniformly in [`super::HostFs`] across macOS (`UnixFs`), Linux
//! (`LinuxFs`), and Windows (`WindowsFs`) backends so sensitive paths
//! (e.g. `~/.ssh`, `~/Library/Keychains`) and conflicting local configs are
//! hidden from lookup, directory listing, tree prefetch, and symlink
//! resolution, and read-only subtrees reject mutating operations with `EROFS`.

use std::collections::{BTreeSet, HashMap};
use std::path::{Component, Path, PathBuf};

use boxide_proto::rbep::v1::FsForgetItem;

use crate::wire::ROOT_INO;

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

fn home_dir() -> String {
  std::env::home_dir().map(|home| home.display().to_string()).unwrap_or_default()
}

fn expand_home(path: &str, home: &str) -> String {
  if home.is_empty() {
    return path.into();
  }
  match path.strip_prefix('~') {
    Some("") => home.into(),
    Some(rest) if rest.starts_with('/') => format!("{}{rest}", home.trim_end_matches('/')),
    _ => path.into(),
  }
}

fn expand_rule(rule: &str, home: &str) -> String {
  let replaced = rule.replace('\\', "/");
  let expanded = if replaced == "~" || replaced.starts_with("~/") {
    expand_home(&replaced, home).replace('\\', "/")
  } else {
    replaced
  };
  if is_absolute_rule(&expanded) {
    normalize_abs(&expanded)
  } else {
    expanded.trim_end_matches('/').to_string()
  }
}

/// Whether a rule, with `/` separators, names an absolute path: a Unix path
/// (`/...`, which also covers UNC `//server/...` and verbatim `//?/C:/...`
/// paths) or a Windows drive path (`C:` or `C:/...`). Any other rule is
/// relative to the mount root.
fn is_absolute_rule(rule: &str) -> bool {
  let bytes = rule.as_bytes();
  let drive = bytes.len() >= 2 && bytes[0].is_ascii_alphabetic() && bytes[1] == b':' && (bytes.len() == 2 || bytes[2] == b'/');
  rule.starts_with('/') || drive
}

fn normalize_abs(path: &str) -> String {
  let slash = path.replace('\\', "/");
  let trimmed = slash.trim_end_matches('/');
  if trimmed.is_empty() {
    String::new()
  } else {
    trimmed.to_string()
  }
}

fn join_abs(root: &str, rel: &str) -> String {
  if rel.is_empty() {
    if root.is_empty() {
      "/".to_string()
    } else {
      root.to_string()
    }
  } else if root.is_empty() {
    format!("/{rel}")
  } else {
    format!("{root}/{rel}")
  }
}

fn match_abs_rule(rule: &str, abs: &str, case_insensitive: bool) -> bool {
  let rule = rule.trim_end_matches('/');
  if rule.is_empty() {
    return true;
  }
  if case_insensitive {
    let rule = rule.to_lowercase();
    let abs = abs.to_lowercase();
    if abs == rule || abs.starts_with(&format!("{rule}/")) {
      return true;
    }
    return filter_matches(&rule, &abs);
  }
  if abs == rule || abs.starts_with(&format!("{rule}/")) {
    return true;
  }
  filter_matches(rule, abs)
}

fn match_rel_rule(rule: &str, rel: &str, case_insensitive: bool) -> bool {
  let rule = rule.trim_end_matches('/');
  if rule.is_empty() || rel.is_empty() {
    return false;
  }
  if case_insensitive {
    let rule = rule.to_lowercase();
    let rel = rel.to_lowercase();
    if filter_matches(&rule, &rel) {
      return true;
    }
    if !rule.contains(['*', '?', '[', '{'])
      && (rel == rule || rel.starts_with(&format!("{rule}/")) || rel.ends_with(&format!("/{rule}")) || rel.contains(&format!("/{rule}/")))
    {
      return true;
    }
    return false;
  }
  if filter_matches(rule, rel) {
    return true;
  }
  // Treat plain directory/name exclusions (e.g. `.ssh` or `Documents/private`)
  // as matching the entire subtree beneath that directory as well.
  if !rule.contains(['*', '?', '[', '{'])
    && (rel == rule || rel.starts_with(&format!("{rule}/")) || rel.ends_with(&format!("/{rule}")) || rel.contains(&format!("/{rule}/")))
  {
    return true;
  }
  false
}

/// rclone-style pattern matching: a leading `/` anchors at the root, otherwise
/// the pattern may match at any directory level, and a trailing `/` matches a
/// directory and its contents.
fn filter_matches(pattern: &str, rel: &str) -> bool {
  let rel = rel.trim_start_matches('/');
  let mut pattern = pattern.to_string();
  if pattern.ends_with('/') {
    pattern.push_str("**");
  }
  if let Some(anchored) = pattern.strip_prefix('/') {
    glob_match(anchored, rel)
  } else {
    glob_match(&pattern, rel) || rel.match_indices('/').any(|(i, _)| glob_match(&pattern, &rel[i + 1..]))
  }
}

/// Minimal path-aware glob matcher supporting `*`, `**`, `?`, `[abc]`/`[!abc]`
/// character classes, and `{a,b}` brace alternation.
fn glob_match(pattern: &str, text: &str) -> bool {
  let pat: Vec<char> = pattern.chars().collect();
  let txt: Vec<char> = text.chars().collect();
  glob_match_slice(&pat, &txt)
}

fn glob_match_slice(pat: &[char], txt: &[char]) -> bool {
  let mut pi = 0;
  let mut ti = 0;
  while pi < pat.len() {
    match pat[pi] {
      '*' => {
        if pi + 1 < pat.len() && pat[pi + 1] == '*' {
          // `**` matches across `/` boundaries.
          let mut next_pi = pi + 2;
          // `**/` can match zero directory segments (e.g. `**/foo` matches `foo`).
          if next_pi < pat.len() && pat[next_pi] == '/' {
            next_pi += 1;
            if glob_match_slice(&pat[next_pi..], &txt[ti..]) {
              return true;
            }
            for k in ti..txt.len() {
              if txt[k] == '/' && glob_match_slice(&pat[next_pi..], &txt[k + 1..]) {
                return true;
              }
            }
            return false;
          }
          for k in ti..=txt.len() {
            if glob_match_slice(&pat[next_pi..], &txt[k..]) {
              return true;
            }
          }
          return false;
        } else {
          // Single `*` matches any sequence of non-`/` characters.
          let next_pi = pi + 1;
          for k in ti..=txt.len() {
            if k > ti && txt[k - 1] == '/' {
              break;
            }
            if glob_match_slice(&pat[next_pi..], &txt[k..]) {
              return true;
            }
          }
          return false;
        }
      }
      '?' => {
        if ti >= txt.len() || txt[ti] == '/' {
          return false;
        }
        pi += 1;
        ti += 1;
      }
      '[' => {
        if ti >= txt.len() || txt[ti] == '/' {
          return false;
        }
        if let Some((matched, end_idx)) = match_char_class(&pat[pi + 1..], txt[ti]) {
          if !matched {
            return false;
          }
          pi += 1 + end_idx + 1;
          ti += 1;
        } else {
          if txt[ti] != '[' {
            return false;
          }
          pi += 1;
          ti += 1;
        }
      }
      '{' => {
        if let Some((alts, end_idx)) = parse_braces(&pat[pi + 1..]) {
          let rest = &pat[pi + 1 + end_idx + 1..];
          for alt in alts {
            let mut expanded = Vec::with_capacity(alt.len() + rest.len());
            expanded.extend_from_slice(&alt);
            expanded.extend_from_slice(rest);
            if glob_match_slice(&expanded, &txt[ti..]) {
              return true;
            }
          }
          return false;
        }
        if ti >= txt.len() || txt[ti] != '{' {
          return false;
        }
        pi += 1;
        ti += 1;
      }
      c => {
        if ti >= txt.len() || txt[ti] != c {
          return false;
        }
        pi += 1;
        ti += 1;
      }
    }
  }
  ti == txt.len()
}

fn match_char_class(pat: &[char], ch: char) -> Option<(bool, usize)> {
  let mut idx = 0;
  let negate = if idx < pat.len() && (pat[idx] == '!' || pat[idx] == '^') {
    idx += 1;
    true
  } else {
    false
  };
  let mut matched = false;
  while idx < pat.len() {
    if pat[idx] == ']' {
      return Some((if negate { !matched } else { matched }, idx));
    }
    if idx + 2 < pat.len() && pat[idx + 1] == '-' && pat[idx + 2] != ']' {
      if ch >= pat[idx] && ch <= pat[idx + 2] {
        matched = true;
      }
      idx += 3;
    } else {
      if ch == pat[idx] {
        matched = true;
      }
      idx += 1;
    }
  }
  None
}

fn parse_braces(pat: &[char]) -> Option<(Vec<Vec<char>>, usize)> {
  let mut depth = 1usize;
  let mut alts = Vec::new();
  let mut cur = Vec::new();
  for (i, &c) in pat.iter().enumerate() {
    match c {
      '{' => {
        depth += 1;
        cur.push(c);
      }
      '}' => {
        depth -= 1;
        if depth == 0 {
          alts.push(cur);
          return Some((alts, i));
        }
        cur.push(c);
      }
      ',' if depth == 1 => {
        alts.push(std::mem::take(&mut cur));
      }
      _ => cur.push(c),
    }
  }
  None
}

fn normalize_lexically(path: &Path) -> PathBuf {
  let mut out = PathBuf::new();
  for comp in path.components() {
    match comp {
      Component::Prefix(p) => out.push(p.as_os_str()),
      Component::RootDir => out.push(comp.as_os_str()),
      Component::CurDir => {}
      Component::ParentDir => {
        out.pop();
      }
      Component::Normal(s) => out.push(s),
    }
  }
  out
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
