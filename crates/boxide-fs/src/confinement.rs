//! Canonical realpath confinement and symlink-escape rejection.

use std::ffi::OsString;
use std::fs;
use std::path::{Component, Path, PathBuf};

use thiserror::Error;

/// Errors returned when validating or resolving paths against allowed roots.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum ConfinementError {
  #[error("no allowed roots configured")]
  NoAllowedRoots,

  #[error("allowed root {path:?} is not an existing directory: {source}")]
  InvalidRoot {
    path: PathBuf,
    #[source]
    source: std::io::Error,
  },

  #[error("allowed root {0:?} is not a directory")]
  RootNotDirectory(PathBuf),

  #[error("path {requested:?} escapes allowed roots (resolved to {resolved:?})")]
  EscapesRoot {
    requested: PathBuf,
    resolved: PathBuf,
  },

  #[error("path {0:?} cannot be resolved: {1}")]
  ResolveFailed(PathBuf, #[source] std::io::Error),
}

/// Enforces that requested filesystem paths stay within one of a fixed set of
/// canonicalized root directories, rejecting `..` traversal and symlinks that
/// point outside any allowed root.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RootConfinement {
  roots: Vec<PathBuf>,
}

impl RootConfinement {
  /// Build a confinement policy from one or more existing root directories.
  ///
  /// Each root is canonicalized via `dunce::canonicalize` so subsequent
  /// prefix checks compare real filesystem paths (resolving `/var` -> `/private/var`
  /// on macOS, stripping `\\?\` verbatim prefixes on Windows, and resolving
  /// symlinked parent directories).
  pub fn new<I, P>(allowed_roots: I) -> Result<Self, ConfinementError>
  where
    I: IntoIterator<Item = P>,
    P: AsRef<Path>,
  {
    let mut roots = Vec::new();
    for root in allowed_roots {
      let raw = root.as_ref();
      let canonical = dunce::canonicalize(raw).map_err(|source| ConfinementError::InvalidRoot {
        path: raw.to_path_buf(),
        source,
      })?;
      let meta = fs::metadata(&canonical).map_err(|source| ConfinementError::InvalidRoot {
        path: canonical.clone(),
        source,
      })?;
      if !meta.is_dir() {
        return Err(ConfinementError::RootNotDirectory(canonical));
      }
      if !roots.contains(&canonical) {
        roots.push(canonical);
      }
    }
    if roots.is_empty() {
      return Err(ConfinementError::NoAllowedRoots);
    }
    Ok(Self { roots })
  }

  /// Canonicalized root directories permitted by this policy.
  pub fn roots(&self) -> &[PathBuf] {
    &self.roots
  }

  /// Resolve `requested` and verify it lies inside at least one allowed root.
  ///
  /// - If `requested` exists on disk, `fs::canonicalize` resolves every symlink
  ///   in the chain before checking containment.
  /// - Otherwise, we walk up from `requested` until we reach the deepest
  ///   existing ancestor, rejecting any dangling symlink or `..` (`ParentDir`)
  ///   component encountered in the non-existent tail, then canonicalize the
  ///   ancestor, re-attach the normal tail segments, and verify containment.
  pub fn resolve(&self, requested: &Path) -> Result<PathBuf, ConfinementError> {
    let mut tail: Vec<OsString> = Vec::new();
    let mut cursor = requested.to_path_buf();

    loop {
      match dunce::canonicalize(&cursor) {
        Ok(canonical_ancestor) => {
          let mut resolved = canonical_ancestor;
          for part in tail.into_iter().rev() {
            resolved.push(part);
          }
          return self.check_contained(requested, resolved);
        }
        Err(err) if err.kind() != std::io::ErrorKind::NotFound => {
          return Err(ConfinementError::ResolveFailed(requested.to_path_buf(), err));
        }
        Err(_) => {
          // Reject any dangling symlink (at the leaf or an intermediate segment)
          // because its target may point outside the allowed roots.
          if let Ok(meta) = fs::symlink_metadata(&cursor)
            && meta.file_type().is_symlink()
          {
            let target = fs::read_link(&cursor).map_err(|err| ConfinementError::ResolveFailed(requested.to_path_buf(), err))?;
            return Err(ConfinementError::EscapesRoot {
              requested: requested.to_path_buf(),
              resolved: target,
            });
          }

          // Inspect the trailing path component before popping so `..` in a
          // non-existent tail is explicitly rejected as an escape rather than
          // failing `file_name()`.
          match cursor.components().next_back() {
            Some(Component::Normal(name)) => tail.push(name.to_os_string()),
            Some(Component::CurDir) => {}
            Some(Component::ParentDir) => {
              return Err(ConfinementError::EscapesRoot {
                requested: requested.to_path_buf(),
                resolved: cursor,
              });
            }
            Some(Component::RootDir | Component::Prefix(_)) | None => {
              return Err(ConfinementError::ResolveFailed(
                requested.to_path_buf(),
                std::io::Error::new(std::io::ErrorKind::NotFound, "no existing ancestor found"),
              ));
            }
          }

          if !cursor.pop() {
            return Err(ConfinementError::ResolveFailed(
              requested.to_path_buf(),
              std::io::Error::new(std::io::ErrorKind::NotFound, "no existing ancestor found"),
            ));
          }
        }
      }
    }
  }

  fn check_contained(&self, requested: &Path, resolved: PathBuf) -> Result<PathBuf, ConfinementError> {
    if self.roots.iter().any(|root| resolved.starts_with(root)) {
      Ok(resolved)
    } else {
      Err(ConfinementError::EscapesRoot {
        requested: requested.to_path_buf(),
        resolved,
      })
    }
  }
}

#[cfg(test)]
mod tests {
  use super::*;
  use tempfile::TempDir;

  #[test]
  fn allows_root_and_nested_paths() {
    let dir = TempDir::new().unwrap();
    let nested = dir.path().join("a").join("b");
    fs::create_dir_all(&nested).unwrap();
    let file = nested.join("hello.txt");
    fs::write(&file, b"hi").unwrap();

    let confinement = RootConfinement::new([dir.path()]).unwrap();
    let canonical_root = dunce::canonicalize(dir.path()).unwrap();

    assert_eq!(confinement.resolve(dir.path()).unwrap(), canonical_root);
    assert_eq!(confinement.resolve(&file).unwrap(), dunce::canonicalize(&file).unwrap());
  }

  #[test]
  fn allows_nonexistent_leaf_under_allowed_root() {
    let dir = TempDir::new().unwrap();
    let confinement = RootConfinement::new([dir.path()]).unwrap();
    let canonical_root = dunce::canonicalize(dir.path()).unwrap();

    let target = dir.path().join("future").join("file.txt");
    let resolved = confinement.resolve(&target).unwrap();
    assert_eq!(resolved, canonical_root.join("future").join("file.txt"));
  }

  #[test]
  fn rejects_parent_traversal_escape() {
    let outer = TempDir::new().unwrap();
    let root = outer.path().join("workspace");
    let secret = outer.path().join("secret.txt");
    fs::create_dir_all(&root).unwrap();
    fs::write(&secret, b"top-secret").unwrap();

    let confinement = RootConfinement::new([&root]).unwrap();
    let escape = root.join("..").join("secret.txt");

    let err = confinement.resolve(&escape).unwrap_err();
    assert!(matches!(err, ConfinementError::EscapesRoot { .. }));
  }

  #[test]
  fn rejects_parent_traversal_after_nonexistent_segment() {
    let outer = TempDir::new().unwrap();
    let root = outer.path().join("workspace");
    fs::create_dir_all(&root).unwrap();

    let confinement = RootConfinement::new([&root]).unwrap();
    let escape = root.join("missing").join("..").join("..").join("secret.txt");

    let err = confinement.resolve(&escape).unwrap_err();
    assert!(matches!(err, ConfinementError::EscapesRoot { .. }));
  }

  #[cfg(unix)]
  #[test]
  fn rejects_symlink_escape() {
    use std::os::unix::fs::symlink;

    let outer = TempDir::new().unwrap();
    let root = outer.path().join("workspace");
    let outside = outer.path().join("outside.txt");
    fs::create_dir_all(&root).unwrap();
    fs::write(&outside, b"outside").unwrap();

    let link = root.join("escape_link");
    symlink(&outside, &link).unwrap();

    let confinement = RootConfinement::new([&root]).unwrap();
    let err = confinement.resolve(&link).unwrap_err();
    assert!(matches!(err, ConfinementError::EscapesRoot { .. }));
  }

  #[cfg(unix)]
  #[test]
  fn rejects_dangling_symlink_escape() {
    use std::os::unix::fs::symlink;

    let outer = TempDir::new().unwrap();
    let root = outer.path().join("workspace");
    fs::create_dir_all(&root).unwrap();

    let link = root.join("dangling");
    symlink(outer.path().join("does-not-exist"), &link).unwrap();

    let confinement = RootConfinement::new([&root]).unwrap();
    let err = confinement.resolve(&link).unwrap_err();
    assert!(matches!(err, ConfinementError::EscapesRoot { .. }));
  }

  #[test]
  fn supports_multiple_allowed_roots() {
    let root_a = TempDir::new().unwrap();
    let root_b = TempDir::new().unwrap();
    let file_b = root_b.path().join("data.bin");
    fs::write(&file_b, b"ok").unwrap();

    let confinement = RootConfinement::new([root_a.path(), root_b.path()]).unwrap();
    assert_eq!(confinement.resolve(&file_b).unwrap(), dunce::canonicalize(&file_b).unwrap());
  }
}
