//! Node.js / Bun `napi-rs` bindings for `boxide-fs`.

use std::path::Path;

use boxide_fs::{FsCapabilities, RootConfinement, probe_case_sensitivity};
use napi::Result;
use napi_derive::napi;

/// Filesystem capabilities returned to JavaScript / TypeScript.
#[napi(object)]
pub struct JsFsCapabilities {
  pub case_sensitive: bool,
  pub symlink: bool,
  pub hard_link: bool,
  pub rename_replace_open: bool,
  pub locks: bool,
  pub ownership: bool,
  pub compound: bool,
  pub prefetch_tree: bool,
  /// Canonical RBEP v1 §7 capability strings (e.g. `"fs.case-sensitive"`).
  pub rbep_capabilities: Vec<String>,
}

impl From<FsCapabilities> for JsFsCapabilities {
  fn from(caps: FsCapabilities) -> Self {
    let rbep_capabilities = caps.to_rbep_strings();
    Self {
      case_sensitive: caps.case_sensitive,
      symlink: caps.symlink,
      hard_link: caps.hard_link,
      rename_replace_open: caps.rename_replace_open,
      locks: caps.locks,
      ownership: caps.ownership,
      compound: caps.compound,
      prefetch_tree: caps.prefetch_tree,
      rbep_capabilities,
    }
  }
}

/// Probe OS and mount filesystem capabilities matching RBEP v1 §7.
///
/// Pass an optional directory path to probe mount-specific properties such as
/// case sensitivity; omit it to use host OS defaults.
#[napi]
pub fn fs_capabilities(dir: Option<String>) -> Result<JsFsCapabilities> {
  let caps = FsCapabilities::probe(dir.as_deref().map(Path::new))
    .map_err(|err| napi::Error::from_reason(format!("failed to probe fs capabilities: {err}")))?;
  Ok(caps.into())
}

/// Non-destructively probe whether the filesystem backing `dir` is
/// case-sensitive.
#[napi]
pub fn is_path_case_sensitive(dir: String) -> Result<bool> {
  probe_case_sensitivity(Path::new(&dir))
    .map_err(|err| napi::Error::from_reason(format!("case-sensitivity probe failed: {err}")))
}

/// Resolve `requested` against `allowedRoots`, canonicalizing symlinks and
/// rejecting any path that escapes the allowed roots.
#[napi]
pub fn resolve_root(allowed_roots: Vec<String>, requested: String) -> Result<String> {
  let confinement = RootConfinement::new(&allowed_roots)
    .map_err(|err| napi::Error::from_reason(err.to_string()))?;
  let resolved = confinement
    .resolve(Path::new(&requested))
    .map_err(|err| napi::Error::from_reason(err.to_string()))?;
  Ok(resolved.to_string_lossy().into_owned())
}
