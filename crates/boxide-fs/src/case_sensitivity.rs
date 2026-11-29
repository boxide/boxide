//! Non-destructive filesystem case-sensitivity probing across macOS, Linux,
//! and Windows.

use std::ffi::OsStr;
use std::fs;
use std::io;
use std::path::Path;

/// Probe whether the filesystem containing `dir` is case-sensitive without
/// creating, modifying, or deleting any files.
///
/// Strategy:
/// 1. Inspect existing directory entries in `dir` for a name containing at
///    least one ASCII letter, then query `symlink_metadata` on the case-toggled
///    sibling name. Probing inside `dir` ensures we measure the mount backing
///    `dir` itself rather than its parent mount.
/// 2. If `dir` has no entries with ASCII letters, probe `dir`'s own directory
///    name inside `dir.parent()`.
/// 3. If neither has ASCII letters (for example, an empty numeric directory
///    such as `/mnt/123`), fall back to the OS default (`true` on Linux,
///    `false` on macOS/Windows).
pub fn probe_case_sensitivity(dir: &Path) -> io::Result<bool> {
  let dir_meta = fs::metadata(dir)?;
  if !dir_meta.is_dir() {
    return Err(io::Error::new(
      io::ErrorKind::NotADirectory,
      format!("{} is not a directory", dir.display()),
    ));
  }

  // 1. Prefer probing an existing entry inside `dir` so mount boundaries are
  //    respected.
  for entry in fs::read_dir(dir)? {
    let entry = match entry {
      Ok(e) => e,
      Err(_) => continue,
    };
    let name = entry.file_name();
    let Some(toggled) = toggle_ascii_case(&name) else {
      continue;
    };
    let orig_path = entry.path();
    let toggled_path = dir.join(toggled);
    if let Some(result) = compare_original_and_toggled(&orig_path, &toggled_path)? {
      return Ok(result);
    }
  }

  // 2. Empty directory (or no ASCII-letter entries): probe `dir` itself in its
  //    parent directory.
  if let (Some(parent), Some(name)) = (dir.parent(), dir.file_name())
    && let Some(toggled) = toggle_ascii_case(name)
  {
    let toggled_path = parent.join(toggled);
    if let Some(result) = compare_original_and_toggled(dir, &toggled_path)? {
      return Ok(result);
    }
  }

  // 3. Platform default fallback when no ASCII-cased name is available.
  Ok(cfg!(target_os = "linux"))
}

fn toggle_ascii_case(name: &OsStr) -> Option<String> {
  let s = name.to_str()?;
  if !s.bytes().any(|b| b.is_ascii_alphabetic()) {
    return None;
  }
  let toggled: String = s
    .chars()
    .map(|c| {
      if c.is_ascii_lowercase() {
        c.to_ascii_uppercase()
      } else if c.is_ascii_uppercase() {
        c.to_ascii_lowercase()
      } else {
        c
      }
    })
    .collect();
  if toggled == s { None } else { Some(toggled) }
}

/// Compare `orig` and `toggled` via `symlink_metadata`.
///
/// Returns `Ok(Some(true))` for case-sensitive, `Ok(Some(false))` for
/// case-insensitive, or `Ok(None)` if indeterminate.
fn compare_original_and_toggled(orig: &Path, toggled: &Path) -> io::Result<Option<bool>> {
  let orig_meta = fs::symlink_metadata(orig)?;
  match fs::symlink_metadata(toggled) {
    Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(Some(true)),
    Err(err) => Err(err),
    Ok(toggled_meta) => Ok(Some(!same_file_identity(&orig_meta, &toggled_meta, orig, toggled))),
  }
}

#[cfg(unix)]
fn same_file_identity(
  a: &fs::Metadata,
  b: &fs::Metadata,
  _path_a: &Path,
  _path_b: &Path,
) -> bool {
  use std::os::unix::fs::MetadataExt;
  a.dev() == b.dev() && a.ino() == b.ino()
}

#[cfg(not(unix))]
fn same_file_identity(
  _a: &fs::Metadata,
  _b: &fs::Metadata,
  path_a: &Path,
  path_b: &Path,
) -> bool {
  // On non-Unix platforms (e.g. Windows), canonicalize resolves both names to
  // the same on-disk casing when they refer to the same entry.
  match (fs::canonicalize(path_a), fs::canonicalize(path_b)) {
    (Ok(ca), Ok(cb)) => ca == cb,
    _ => false,
  }
}

#[cfg(test)]
mod tests {
  use super::*;
  use tempfile::TempDir;

  #[test]
  fn probe_matches_observed_filesystem_behavior() {
    let dir = TempDir::new().unwrap();
    let lower = dir.path().join("boxide_probe_file.txt");
    let upper = dir.path().join("BOXIDE_PROBE_FILE.TXT");
    fs::write(&lower, b"probe").unwrap();

    let observed_case_sensitive = match fs::symlink_metadata(&upper) {
      Err(err) if err.kind() == io::ErrorKind::NotFound => true,
      Ok(_) => false,
      Err(err) => panic!("unexpected metadata error: {err}"),
    };

    let probed = probe_case_sensitivity(dir.path()).unwrap();
    assert_eq!(probed, observed_case_sensitive);
  }

  #[test]
  fn probe_does_not_create_files_in_empty_dir() {
    let dir = TempDir::new().unwrap();
    let _ = probe_case_sensitivity(dir.path()).unwrap();
    let count = fs::read_dir(dir.path()).unwrap().count();
    assert_eq!(count, 0, "probe must remain non-destructive");
  }
}
