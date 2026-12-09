//! FUSE3 mount lifecycle: mountpoint preparation, [`MountGuard`], [`spawn_mount`],
//! [`mount_with_stream`], and [`detach`].

use std::ffi::CString;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context as _, Result, ensure};
use boxide_proto::rbep::v1::{FsFileType, FsLockMode, FsMounted, FsRequest, FsResponse};
use fuser::{Config, MountOption, Session, SessionACL};
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use super::BoxideFs;
use super::bridge::FuserBridge;
use crate::client::MountConfig;
use crate::client::rpc::FsRpcClient;

/// Prepare a mount point without replacing or truncating existing content.
pub(super) mod target {
  use super::*;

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

/// Handle to a running FUSE3 mount.
pub struct MountGuard {
  target: String,
  cancel: CancellationToken,
  task: JoinHandle<()>,
}

impl MountGuard {
  /// Returns the mount target path.
  pub fn target(&self) -> &str {
    &self.target
  }

  /// Triggers an orderly unmount and waits for the FUSE session task to exit.
  pub async fn unmount(mut self) -> Result<()> {
    self.cancel.cancel();
    let _ = (&mut self.task).await;
    Ok(())
  }

  /// Waits for the FUSE session task to exit (either because the mount was
  /// detached externally or because the underlying stream was cancelled).
  pub async fn wait(mut self) {
    let _ = (&mut self.task).await;
  }
}

impl Drop for MountGuard {
  fn drop(&mut self) {
    self.cancel.cancel();
  }
}

fn build_mount_config(config: &MountConfig, allow_other: bool) -> Config {
  let mut cfg = Config::default();
  cfg.mount_options = vec![
    MountOption::FSName("boxide-fs".to_owned()),
    MountOption::DefaultPermissions,
    if config.writable {
      MountOption::RW
    } else {
      MountOption::RO
    },
  ];
  cfg.acl = if allow_other {
    SessionACL::All
  } else {
    SessionACL::Owner
  };
  cfg
}

/// Mounts a workspace over an existing [`FsRpcClient`], performing the initial
/// `FsMount` handshake and monitoring `client.cancelled()` for automatic
/// unmount on disconnect or `FsForceUnmount`.
pub async fn spawn_mount(client: Arc<FsRpcClient>, mounted: FsMounted, mut config: MountConfig) -> Result<MountGuard> {
  let root = mounted.root.as_ref().context("FsMount did not return root attributes")?;
  let kind = FsFileType::try_from(root.kind).context("FsMount returned an unknown root type")?;
  target::prepare(Path::new(&config.target), kind, config.uid, config.gid)?;
  if kind == FsFileType::Regular {
    config.attr_ttl = Duration::ZERO;
    config.entry_ttl = Duration::ZERO;
  }

  config.writable = !mounted.read_only;
  if mounted.max_io_bytes > 0 {
    config.max_io_bytes = mounted.max_io_bytes;
  }
  config.case_insensitive = !mounted.capabilities.iter().any(|c| c == crate::rbep_cap::CASE_SENSITIVE);
  config.watch_supported = mounted.capabilities.iter().any(|c| c == crate::rbep_cap::WATCH);
  if config.watch_supported && kind != FsFileType::Regular && config.attr_ttl == MountConfig::DEFAULT_ATTR_TTL {
    config.attr_ttl = MountConfig::DEFAULT_WATCHED_TTL;
    config.entry_ttl = MountConfig::DEFAULT_WATCHED_TTL;
  }
  if let Ok(mode) = FsLockMode::try_from(mounted.lock_mode)
    && mode != FsLockMode::Unspecified
  {
    config.lock_mode = mode;
  }

  let target = config.target.clone();
  let runtime = tokio::runtime::Handle::current();
  let mount_client = Arc::clone(&client);
  let mount_config = config.clone();
  let mount_target = target.clone();
  let mount_runtime = runtime.clone();

  let (fs, mut session) = tokio::task::spawn_blocking(move || -> Result<(Arc<BoxideFs>, Session<FuserBridge>)> {
    let make_fs = || {
      let mut fs = BoxideFs::new(Arc::clone(&mount_client), mount_config.clone());
      fs.file_root = kind == FsFileType::Regular;
      Arc::new(fs)
    };

    let fs = make_fs();
    let bridge = FuserBridge {
      fs: Arc::clone(&fs),
      runtime: mount_runtime.clone(),
    };
    let cfg = build_mount_config(&mount_config, true);
    match Session::new(bridge, Path::new(&mount_target), &cfg) {
      Ok(session) => Ok((fs, session)),
      Err(err) if unsafe { libc::geteuid() != 0 } => {
        tracing::warn!("unprivileged FUSE3 mount with allow_other failed at {mount_target} ({err}); retrying without allow_other");
        let fs = make_fs();
        let bridge = FuserBridge {
          fs: Arc::clone(&fs),
          runtime: mount_runtime,
        };
        let cfg = build_mount_config(&mount_config, false);
        let session = Session::new(bridge, Path::new(&mount_target), &cfg)
          .with_context(|| format!("failed to mount unprivileged FUSE3 at {mount_target}"))?;
        Ok((fs, session))
      }
      Err(err) => Err(err).with_context(|| format!("failed to mount FUSE3 at {mount_target}")),
    }
  })
  .await
  .context("FUSE3 mount task panicked")??;

  let notifier = session.notifier();
  let unmounter = session.unmount_callable();
  fs.spawn_event_consumer(&runtime, notifier);

  let (done_tx, done_rx) = oneshot::channel::<std::io::Result<()>>();
  std::thread::Builder::new()
    .name("boxide-fuser".to_owned())
    .spawn(move || {
      let res = session.run();
      let _ = done_tx.send(res);
    })
    .context("failed to spawn FUSE3 session thread")?;

  let client_cancel = client.cancelled();
  // Separate token for orderly `MountGuard::unmount()` so we unmount the kernel
  // FUSE session FIRST while `FsRpcClient` is still alive to flush dirty
  // writeback pages, and only cancel `client_cancel` afterward.
  let unmount_cancel = CancellationToken::new();
  let guard_cancel = unmount_cancel.clone();
  let target_for_task = target.clone();
  let task = tokio::spawn(async move {
    let mut done_rx = done_rx;
    let run_unmount = |mut unmounter: fuser::SessionUnmounter, target_path: String| async move {
      let umount_res = tokio::time::timeout(Duration::from_secs(5), tokio::task::spawn_blocking(move || unmounter.unmount())).await;
      let needs_detach = match umount_res {
        Ok(Ok(Ok(()))) => false,
        Ok(Ok(Err(err))) => {
          tracing::warn!("FUSE3 unmount at {target_path} failed ({err}); detaching");
          true
        }
        Ok(Err(err)) => {
          tracing::warn!("FUSE3 unmount task at {target_path} panicked ({err}); detaching");
          true
        }
        Err(_) => {
          tracing::warn!("FUSE3 unmount at {target_path} timed out; detaching");
          true
        }
      };
      if needs_detach {
        let _ = tokio::task::spawn_blocking(move || detach(&target_path)).await;
      }
    };

    tokio::select! {
      res = &mut done_rx => {
        match res {
          Ok(Ok(())) => tracing::debug!("FUSE3 session at {target_for_task} exited"),
          Ok(Err(err)) => tracing::warn!("FUSE3 session at {target_for_task} exited with error: {err}"),
          Err(_) => tracing::warn!("FUSE3 session thread at {target_for_task} terminated unexpectedly"),
        }
        client_cancel.cancel();
      }
      _ = unmount_cancel.cancelled() => {
        tracing::info!("unmounting FUSE3 at {target_for_task} (orderly unmount)");
        run_unmount(unmounter, target_for_task).await;
        let _ = tokio::time::timeout(Duration::from_secs(5), done_rx).await;
        client_cancel.cancel();
      }
      _ = client_cancel.cancelled() => {
        tracing::info!("unmounting FUSE3 at {target_for_task} after session cancellation");
        run_unmount(unmounter, target_for_task).await;
        let _ = tokio::time::timeout(Duration::from_secs(5), done_rx).await;
      }
    }
  });

  Ok(MountGuard {
    target,
    cancel: guard_cancel,
    task,
  })
}

/// Convenience entry point that reads the initial `FsMounted` handshake from a
/// raw bidirectional RBEP v1 file stream, constructs an [`FsRpcClient`], and
/// mounts it at `config.target`.
pub async fn mount_with_stream<S>(tx: mpsc::Sender<FsRequest>, rx: S, config: MountConfig) -> Result<MountGuard>
where
  S: futures_util::Stream<Item = std::result::Result<FsResponse, String>> + Unpin + Send + 'static,
{
  let (mounted, rx) =
    FsRpcClient::read_mounted(rx).await.map_err(|errno| crate::Error::backend(errno, format!("FsMount failed with errno {errno}")))?;
  let client = FsRpcClient::from_stream(tx, rx);
  spawn_mount(client, mounted, config).await
}
