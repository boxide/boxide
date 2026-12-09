//! Mount-scoped `exec_epoch` invalidation log for routed commands.
//!
//! Each routed command appends a compact `<executor>\t<cwd>\n` line to the
//! tmpfs log. Each writable FUSE3 mount tracks its own byte offset cursor and
//! only invalidates its caches when a newly recorded command ran on the **same
//! executor** and its `cwd` **overlaps** this mount's target or source path.

use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::Mutex;

use crate::sync::lock;

/// Shared tmpfs log written whenever a routed command finishes on a host.
pub const EXEC_EPOCH_PATH: &str = "/run/boxide/fs-epoch";

/// Maximum log size before `record_exec_epoch_at` rotates (truncates) it so
/// long-lived sessions never accumulate unbounded tmpfs data.
const MAX_EPOCH_LOG_BYTES: u64 = 256 * 1024;

/// Creates the epoch log file as world-writable (`0o666` on Unix) so non-root
/// guest processes can append to it after routed commands finish.
pub(crate) fn init_exec_epoch_at(path: &Path) {
  if let Some(parent) = path.parent() {
    let _ = std::fs::create_dir_all(parent);
  }
  if std::fs::write(path, b"").is_ok() {
    #[cfg(unix)]
    {
      use std::os::unix::fs::PermissionsExt;
      let _ = std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o666));
    }
  }
}

/// Appends a routed command record (`<executor>\t<cwd>\n`) to the epoch log.
/// Best-effort: never fails the command.
pub(crate) fn record_exec_epoch_at(path: &Path, executor: &str, cwd: &str) {
  let clean_exec = sanitize_field(executor);
  let clean_cwd = sanitize_field(cwd);
  let line = format!("{clean_exec}\t{clean_cwd}\n");

  let should_rotate = std::fs::metadata(path).is_ok_and(|m| m.len() >= MAX_EPOCH_LOG_BYTES);
  if should_rotate {
    let tmp = path.with_extension(format!("tmp.{}", std::process::id()));
    if std::fs::write(&tmp, line.as_bytes()).is_ok() {
      #[cfg(unix)]
      {
        use std::os::unix::fs::PermissionsExt;
        let _ = std::fs::set_permissions(&tmp, std::fs::Permissions::from_mode(0o666));
      }
      if std::fs::rename(&tmp, path).is_ok() {
        return;
      }
      let _ = std::fs::remove_file(&tmp);
    }
  }
  if let Ok(mut file) = OpenOptions::new().append(true).create(true).open(path) {
    let _ = file.write_all(line.as_bytes());
  }
}

fn sanitize_field(s: &str) -> String {
  s.chars().filter(|&c| c != '\t' && c != '\n' && c != '\r').collect()
}

/// Returns `true` when `mount_target` and `cmd_cwd` overlap in the directory
/// hierarchy (equal, or one is a directory prefix of the other).
#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
pub(crate) fn paths_overlap(mount_target: &str, cmd_cwd: &str, case_insensitive: bool) -> bool {
  let cwd_norm = normalize_sep(cmd_cwd);
  let cwd = trim_trailing_slash(&cwd_norm);
  if cwd.is_empty() {
    return true;
  }
  let target_norm = normalize_sep(mount_target);
  let target = trim_trailing_slash(&target_norm);
  if target.is_empty() || target == "/" || cwd == "/" {
    return true;
  }
  if case_insensitive {
    let t = target.to_lowercase();
    let c = cwd.to_lowercase();
    is_same_or_prefix(&t, &c) || is_same_or_prefix(&c, &t)
  } else {
    is_same_or_prefix(target, cwd) || is_same_or_prefix(cwd, target)
  }
}

#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
fn normalize_sep(p: &str) -> String {
  p.replace('\\', "/")
}

#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
fn trim_trailing_slash(p: &str) -> &str {
  if p == "/" {
    return "/";
  }
  p.trim_end_matches('/')
}

#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
fn is_same_or_prefix(prefix: &str, path: &str) -> bool {
  if prefix == path {
    return true;
  }
  path.strip_prefix(prefix).is_some_and(|rest| rest.starts_with('/'))
}

#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
#[derive(Default)]
struct CursorPos {
  #[cfg(unix)]
  ino: Option<u64>,
  offset: u64,
}

/// Per-mount cursor over the shared [`EXEC_EPOCH_PATH`] log.
#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
pub(crate) struct ExecEpochCursor {
  path: PathBuf,
  executor: String,
  mount_target: String,
  mount_source: Option<String>,
  case_insensitive: bool,
  pos: Mutex<CursorPos>,
}

#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
impl ExecEpochCursor {
  /// Creates a cursor positioned at the current end of `path`.
  #[cfg_attr(not(test), allow(dead_code))]
  pub(crate) fn new(path: impl Into<PathBuf>, executor: impl Into<String>, mount_target: impl Into<String>, case_insensitive: bool) -> Self {
    Self::with_source(path, executor, mount_target, None::<String>, case_insensitive)
  }

  /// Creates a cursor matching against both guest `mount_target` and host `mount_source`.
  pub(crate) fn with_source(
    path: impl Into<PathBuf>,
    executor: impl Into<String>,
    mount_target: impl Into<String>,
    mount_source: Option<impl Into<String>>,
    case_insensitive: bool,
  ) -> Self {
    let path = path.into();
    let meta = std::fs::metadata(&path).ok();
    let initial_len = meta.as_ref().map(|m| m.len()).unwrap_or(0);
    #[cfg(unix)]
    let initial_ino = {
      use std::os::unix::fs::MetadataExt;
      meta.as_ref().map(|m| m.ino())
    };
    Self {
      path,
      executor: executor.into(),
      mount_target: mount_target.into(),
      mount_source: mount_source.map(Into::into),
      case_insensitive,
      pos: Mutex::new(CursorPos {
        #[cfg(unix)]
        ino: initial_ino,
        offset: initial_len,
      }),
    }
  }

  /// Checks whether any routed command recorded since the last poll ran on
  /// this mount's executor with a `cwd` overlapping this mount's target or source.
  pub(crate) fn poll_should_invalidate(&self) -> bool {
    let Ok(mut file) = File::open(&self.path) else {
      return false;
    };
    let Ok(meta) = file.metadata() else {
      return false;
    };
    let len = meta.len();
    #[cfg(unix)]
    let cur_ino = {
      use std::os::unix::fs::MetadataExt;
      Some(meta.ino())
    };

    let mut pos = lock(&self.pos);
    #[cfg(unix)]
    let rotated_ino = pos.ino.is_some() && pos.ino != cur_ino;
    #[cfg(not(unix))]
    let rotated_ino = false;

    if !rotated_ino && len == pos.offset {
      return false;
    }

    let start = if rotated_ino || len < pos.offset {
      0
    } else {
      pos.offset
    };
    if file.seek(SeekFrom::Start(start)).is_err() {
      return false;
    }
    let mut buf = String::new();
    let _ = file.read_to_string(&mut buf);
    #[cfg(unix)]
    {
      pos.ino = cur_ino;
    }
    pos.offset = start + buf.len() as u64;

    for line in buf.lines() {
      if line.is_empty() {
        continue;
      }
      let Some((exec, cwd)) = line.split_once('\t') else {
        return true;
      };
      let exec_matches = exec.is_empty() || exec == self.executor;
      let path_matches = paths_overlap(&self.mount_target, cwd, self.case_insensitive)
        || self.mount_source.as_deref().is_some_and(|src| paths_overlap(src, cwd, self.case_insensitive));
      if exec_matches && path_matches {
        return true;
      }
    }
    false
  }
}
