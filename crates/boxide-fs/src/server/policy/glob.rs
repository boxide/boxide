//! Path normalization and `globset`-backed rule compilation for [`super::PathPolicy`].

use std::path::{Component, Path, PathBuf};

use globset::{GlobBuilder, GlobSet, GlobSetBuilder};

use crate::wire::errno;

/// Compiled absolute and relative glob sets for fast O(path) matching, plus
/// ancestor-prefix sets used to block directory renames that would move
/// protected descendants out from under an anchored rule.
#[derive(Debug, Clone)]
pub(super) struct CompiledRules {
  abs_set: GlobSet,
  abs_match_all: bool,
  has_abs: bool,
  abs_ancestor_set: GlobSet,
  has_abs_ancestor: bool,
  rel_set: GlobSet,
  has_rel: bool,
  rel_ancestor_set: GlobSet,
  has_rel_ancestor: bool,
}

impl CompiledRules {
  pub(super) fn compile(rules: &[String], case_insensitive: bool) -> crate::Result<Self> {
    let mut abs_builder = GlobSetBuilder::new();
    let mut abs_ancestor_builder = GlobSetBuilder::new();
    let mut rel_builder = GlobSetBuilder::new();
    let mut rel_ancestor_builder = GlobSetBuilder::new();
    let mut abs_match_all = false;
    let mut has_abs = false;
    let mut has_abs_ancestor = false;
    let mut has_rel = false;
    let mut has_rel_ancestor = false;

    for raw in rules {
      let dir_only = raw.ends_with('/');
      if is_absolute_rule(raw) {
        has_abs = true;
        let trimmed = raw.trim_end_matches('/');
        if trimmed.is_empty() {
          abs_match_all = true;
          continue;
        }
        add_glob(&mut abs_builder, trimmed, case_insensitive)?;
        add_glob(&mut abs_builder, &format!("{trimmed}/**"), case_insensitive)?;

        let (prefix, rest) = if trimmed.starts_with("//") {
          ("//", trimmed.trim_start_matches('/'))
        } else if let Some(rest) = trimmed.strip_prefix('/') {
          ("/", rest)
        } else {
          ("", trimmed)
        };
        let segs = split_top_level_segments(rest);
        for depth in 1..segs.len() {
          let ancestor = format!("{prefix}{}", segs[..depth].join("/"));
          add_glob(&mut abs_ancestor_builder, &ancestor, case_insensitive)?;
          has_abs_ancestor = true;
        }
      } else {
        let trimmed = raw.trim_end_matches('/');
        if trimmed.is_empty() {
          continue;
        }
        has_rel = true;
        let has_meta = trimmed.contains(['*', '?', '[', '{']);
        if trimmed.starts_with("**/") {
          add_glob(&mut rel_builder, trimmed, case_insensitive)?;
          if dir_only {
            add_glob(&mut rel_builder, &format!("{trimmed}/**"), case_insensitive)?;
          }
        } else {
          add_glob(&mut rel_builder, &format!("**/{trimmed}"), case_insensitive)?;
          if !has_meta || dir_only {
            add_glob(&mut rel_builder, &format!("**/{trimmed}/**"), case_insensitive)?;
          }
        }

        let mut stripped = trimmed;
        while let Some(rest) = stripped.strip_prefix("**/") {
          stripped = rest;
        }
        let segs = split_top_level_segments(stripped);
        // Single-segment relative rules (e.g. `.ssh`, `*.key`, `**/.env`) match
        // at any directory depth regardless of ancestor renames. Only
        // multi-segment relative rules can be bypassed by renaming an ancestor
        // that matches a proper prefix of the rule.
        for depth in 1..segs.len() {
          let ancestor = format!("**/{}", segs[..depth].join("/"));
          add_glob(&mut rel_ancestor_builder, &ancestor, case_insensitive)?;
          has_rel_ancestor = true;
        }
      }
    }

    let abs_set =
      abs_builder.build().map_err(|err| crate::Error::backend(errno::EINVAL, format!("failed to compile absolute policy globs: {err}")))?;
    let abs_ancestor_set = abs_ancestor_builder
      .build()
      .map_err(|err| crate::Error::backend(errno::EINVAL, format!("failed to compile absolute policy ancestor globs: {err}")))?;
    let rel_set =
      rel_builder.build().map_err(|err| crate::Error::backend(errno::EINVAL, format!("failed to compile relative policy globs: {err}")))?;
    let rel_ancestor_set = rel_ancestor_builder
      .build()
      .map_err(|err| crate::Error::backend(errno::EINVAL, format!("failed to compile relative policy ancestor globs: {err}")))?;

    Ok(Self {
      abs_set,
      abs_match_all,
      has_abs,
      abs_ancestor_set,
      has_abs_ancestor,
      rel_set,
      has_rel,
      rel_ancestor_set,
      has_rel_ancestor,
    })
  }

  pub(super) fn is_empty(&self) -> bool {
    !self.has_abs && !self.has_rel
  }

  pub(super) fn matches_abs(&self, abs: &str) -> bool {
    if !self.has_abs {
      return false;
    }
    if self.abs_match_all {
      return true;
    }
    self.abs_set.is_match(abs)
  }

  pub(super) fn matches_abs_ancestor(&self, abs: &str) -> bool {
    if self.abs_match_all {
      return true;
    }
    if !self.has_abs_ancestor {
      return false;
    }
    self.abs_ancestor_set.is_match(abs)
  }

  pub(super) fn matches_rel(&self, rel: &str) -> bool {
    if !self.has_rel || rel.is_empty() {
      return false;
    }
    self.rel_set.is_match(rel)
  }

  pub(super) fn matches_rel_ancestor(&self, rel: &str) -> bool {
    if !self.has_rel_ancestor || rel.is_empty() {
      return false;
    }
    self.rel_ancestor_set.is_match(rel)
  }
}

/// Split `pattern` on `/` characters outside `{...}` and `[...]`, dropping
/// empty segments.
fn split_top_level_segments(pattern: &str) -> Vec<&str> {
  let mut segments = Vec::new();
  let mut start = 0usize;
  let mut brace_depth = 0usize;
  let mut in_bracket = false;
  let mut escaped = false;

  for (idx, ch) in pattern.char_indices() {
    if escaped {
      escaped = false;
      continue;
    }
    match ch {
      '\\' => escaped = true,
      '[' if !in_bracket => in_bracket = true,
      ']' if in_bracket => in_bracket = false,
      '{' if !in_bracket => brace_depth += 1,
      '}' if !in_bracket => brace_depth = brace_depth.saturating_sub(1),
      '/' if !in_bracket && brace_depth == 0 => {
        let seg = &pattern[start..idx];
        if !seg.is_empty() {
          segments.push(seg);
        }
        start = idx + 1;
      }
      _ => {}
    }
  }
  let tail = &pattern[start..];
  if !tail.is_empty() {
    segments.push(tail);
  }
  segments
}

fn add_glob(builder: &mut GlobSetBuilder, pattern: &str, case_insensitive: bool) -> crate::Result<()> {
  let glob = GlobBuilder::new(pattern)
    .literal_separator(true)
    .case_insensitive(case_insensitive)
    .build()
    .map_err(|err| crate::Error::backend(errno::EINVAL, format!("invalid path policy glob {pattern:?}: {err}")))?;
  builder.add(glob);
  Ok(())
}

pub(super) fn home_dir() -> String {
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

pub(super) fn expand_rule(rule: &str, home: &str) -> String {
  let replaced = rule.replace('\\', "/");
  let expanded = if replaced == "~" || replaced.starts_with("~/") {
    expand_home(&replaced, home).replace('\\', "/")
  } else {
    replaced
  };
  if is_absolute_rule(&expanded) {
    let norm = normalize_abs(&expanded);
    if norm.is_empty() {
      "/".to_string()
    } else {
      norm
    }
  } else {
    expanded
  }
}

/// Whether a rule, with `/` separators, names an absolute path: a Unix path
/// (`/...`, which also covers UNC `//server/...` and verbatim `//?/C:/...`
/// paths) or a Windows drive path (`C:` or `C:/...`). Any other rule is
/// relative to the mount root.
pub(super) fn is_absolute_rule(rule: &str) -> bool {
  let bytes = rule.as_bytes();
  let drive = bytes.len() >= 2 && bytes[0].is_ascii_alphabetic() && bytes[1] == b':' && (bytes.len() == 2 || bytes[2] == b'/');
  rule.starts_with('/') || drive
}

pub(super) fn normalize_abs(path: &str) -> String {
  let slash = path.replace('\\', "/");
  let trimmed = slash.trim_end_matches('/');
  if trimmed.is_empty() {
    String::new()
  } else {
    trimmed.to_string()
  }
}

pub(super) fn join_abs(root: &str, rel: &str) -> String {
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

pub(super) fn normalize_lexically(path: &Path) -> PathBuf {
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
