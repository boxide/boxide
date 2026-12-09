//! Mountpoint preparation and kernel FUSE unmount/detach syscalls.

use std::ffi::CString;
use std::path::{Path, PathBuf};

use anyhow::{Context as _, Result, ensure};
use boxide_proto::rbep::v1::FsFileType;

fn create_mount_target(target: &Path, uid: u32, gid: u32) -> Result<()> {
  if target.exists() {
    return Ok(());
  }
  let mut missing = Vec::new();
  let mut cur = target.to_path_buf();
  while !cur.exists() {
    missing.push(cur.clone());
    match cur.parent() {
      Some(p) if !p.as_os_str().is_empty() && p != cur => cur = p.to_path_buf(),
      _ => break,
    }
  }
  std::fs::create_dir_all(target).with_context(|| format!("cannot create mount point {}", target.display()))?;
  for dir in missing.into_iter().rev() {
    if let Err(err) = std::os::unix::fs::chown(&dir, Some(uid), Some(gid))
      && err.kind() != std::io::ErrorKind::PermissionDenied
    {
      return Err(err).with_context(|| format!("cannot set mount point ownership on {}", PathBuf::from(&dir).display()));
    }
  }
  Ok(())
}

/// Prepare a mount point without replacing or truncating existing content.
pub(crate) fn prepare(target: &Path, kind: FsFileType, uid: u32, gid: u32) -> Result<()> {
  match kind {
    FsFileType::Directory => {
      // Fast path: when the directory mountpoint already exists (including
      // symlinks to existing directories), skip ancestor walks and a second
      // `stat` syscall.
      if std::fs::metadata(target).is_ok_and(|meta| meta.is_dir()) {
        return Ok(());
      }
      create_mount_target(target, uid, gid)?;
    }
    FsFileType::Regular => {
      if let Some(parent) = target.parent().filter(|p| !p.as_os_str().is_empty()) {
        create_mount_target(parent, uid, gid)?;
      }
      use std::os::unix::fs::OpenOptionsExt as _;
      match std::fs::OpenOptions::new().write(true).create_new(true).mode(0o600).open(target) {
        Ok(file) => {
          if let Err(err) = std::os::unix::fs::fchown(&file, Some(uid), Some(gid))
            && err.kind() != std::io::ErrorKind::PermissionDenied
          {
            return Err(err).context("cannot set mount point ownership");
          }
        }
        Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => {}
        Err(err) => return Err(err).with_context(|| format!("cannot create mount point {}", target.display())),
      }
    }
    _ => anyhow::bail!("mount source must be a directory or regular file"),
  }
  let metadata = if kind == FsFileType::Directory {
    std::fs::metadata(target)
  } else {
    std::fs::symlink_metadata(target)
  }
  .with_context(|| format!("cannot inspect mount point {}", target.display()))?;
  ensure!(
    match kind {
      FsFileType::Directory => metadata.is_dir(),
      FsFileType::Regular => metadata.is_file(),
      _ => false,
    },
    "mount point {} must be a {} (symlinks are not accepted)",
    target.display(),
    if kind == FsFileType::Regular {
      "regular file"
    } else {
      "directory"
    }
  );
  Ok(())
}

/// Detaches the FUSE mount at `target` so the kernel stops forwarding requests
/// and the serving session exits cleanly.
pub(crate) fn detach(target: &str) -> Result<()> {
  let target = target.trim_end_matches('/');
  let c_target = CString::new(target).context("mount target contains NUL")?;
  let rc = unsafe { libc::umount2(c_target.as_ptr(), libc::MNT_DETACH) };
  if rc == 0 {
    return Ok(());
  }
  let err = std::io::Error::last_os_error();
  if err.raw_os_error() == Some(libc::EPERM) {
    let status = std::process::Command::new("fusermount3").args(["-u", "-z", target]).status().context("cannot run fusermount3")?;
    ensure!(status.success(), "fusermount3 -u -z {target}: {status}");
    return Ok(());
  }
  Err(anyhow::anyhow!("cannot detach {target}: {err}"))
}
