//! Path normalization and rclone-style glob pattern matching for [`super::PathPolicy`].

use std::path::{Component, Path, PathBuf};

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
    normalize_abs(&expanded)
  } else {
    expanded.trim_end_matches('/').to_string()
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

pub(super) fn match_abs_rule(rule: &str, abs: &str, case_insensitive: bool) -> bool {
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

pub(super) fn match_rel_rule(rule: &str, rel: &str, case_insensitive: bool) -> bool {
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

