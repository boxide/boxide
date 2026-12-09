//! Synchronous [`fuser::Filesystem`] bridge dispatching onto Tokio tasks.

use std::ffi::OsStr;
use std::path::Path;
use std::sync::Arc;
use std::time::SystemTime;

use boxide_proto::rbep::v1::{FsForgetItem, FsLockMode, FsLockType};
use fuser::{
  FileHandle, Filesystem, FopenFlags, Generation, INodeNo, InitFlags, KernelConfig, LockOwner, OpenFlags, Owner, RenameFlags, ReplyAttr,
  ReplyCreate, ReplyData, ReplyDirectory, ReplyDirectoryPlus, ReplyEmpty, ReplyEntry, ReplyLock, ReplyOpen, ReplyStatfs, ReplyWrite,
  Request, TimeOrNow, WriteFlags,
};

use super::hybrid_tmp::HybridTmpOverlay;
use super::{BoxideFs, CONGESTION_THRESHOLD, MAX_BACKGROUND_REQUESTS, MAX_WRITE_BYTES, spawn_metadata_prefetch, to_fuser_errno};
use crate::sync::lock;

pub(super) fn posix_lock_type_to_proto(kind: i32) -> FsLockType {
  match kind {
    libc::F_RDLCK => FsLockType::Read,
    libc::F_WRLCK => FsLockType::Write,
    _ => FsLockType::Unlock,
  }
}

pub(super) fn proto_lock_type_to_posix(kind: i32) -> i32 {
  match FsLockType::try_from(kind).unwrap_or(FsLockType::Unlock) {
    FsLockType::Read => libc::F_RDLCK,
    FsLockType::Write => libc::F_WRLCK,
    FsLockType::Unlock | FsLockType::Unspecified => libc::F_UNLCK,
  }
}

/// Thin synchronous [`fuser::Filesystem`] adapter that dispatches all requests
/// onto the Tokio runtime without blocking the `/dev/fuse` reader thread.
pub(super) struct FuserBridge {
  pub(super) fs: Arc<BoxideFs>,
  pub(super) runtime: tokio::runtime::Handle,
}

impl Filesystem for FuserBridge {
  fn init(&mut self, _req: &Request, config: &mut KernelConfig) -> std::io::Result<()> {
    let max_write = if self.fs.config.cache.max_io_bytes > 0 {
      self.fs.config.cache.max_io_bytes.clamp(4096, MAX_WRITE_BYTES)
    } else {
      MAX_WRITE_BYTES
    };
    let _ = config.set_max_write(max_write);
    let _ = config.set_max_background(MAX_BACKGROUND_REQUESTS);
    let _ = config.set_congestion_threshold(CONGESTION_THRESHOLD);

    let mut desired = InitFlags::FUSE_ASYNC_READ
      | InitFlags::FUSE_BIG_WRITES
      | InitFlags::FUSE_DO_READDIRPLUS
      | InitFlags::FUSE_READDIRPLUS_AUTO
      | InitFlags::FUSE_PARALLEL_DIROPS
      | InitFlags::FUSE_MAX_PAGES
      | InitFlags::FUSE_CACHE_SYMLINKS
      | InitFlags::FUSE_AUTO_INVAL_DATA
      | InitFlags::FUSE_ABORT_ERROR;
    if self.fs.config.writable && !self.fs.file_root {
      desired |= InitFlags::FUSE_WRITEBACK_CACHE;
    }
    if self.fs.config.lock_mode == FsLockMode::Remote {
      desired |= InitFlags::FUSE_POSIX_LOCKS;
    }
    let supported = config.capabilities();
    let _ = config.add_capabilities(desired & supported);

    if self.fs.file_root || !self.fs.config.cache.prefetch {
      self.fs.prefetch_gate.finish();
    } else {
      spawn_metadata_prefetch(
        &self.runtime,
        Arc::clone(&self.fs.client),
        Arc::clone(&self.fs.ledger),
        Arc::clone(&self.fs.dir_cache),
        Arc::clone(&self.fs.small_files),
        Arc::clone(&self.fs.meta_cache),
        Arc::clone(&self.fs.prefetch_gate),
        self.fs.config.case_insensitive,
        self.fs.config.cache.entry_ttl,
      );
    }
    Ok(())
  }

  fn destroy(&mut self) {
    self.fs.prefetch_gate.finish();
    self.fs.neg_cache.clear();
    self.fs.meta_cache.clear();
    self.fs.ledger.reset();
    lock(&self.fs.readlink_cache).clear();
    *lock(&self.fs.statfs_cache) = None;
    let fs = Arc::clone(&self.fs);
    self.runtime.spawn(async move {
      fs.prefetcher.clear().await;
      fs.dir_cache.clear_local().await;
      fs.small_files.clear_all().await;
    });
  }

  fn lookup(&self, _req: &Request, parent: INodeNo, name: &OsStr, reply: ReplyEntry) {
    let fs = Arc::clone(&self.fs);
    let name = name.to_os_string();
    self.runtime.spawn(async move {
      match fs.do_lookup(parent.0, &name).await {
        Ok(e) => {
          fs.ledger.add_kernel_ref(e.session_epoch, e.attr.ino.0);
          reply.entry(&e.ttl, &e.attr, Generation(e.generation));
        }
        Err(errno) => reply.error(to_fuser_errno(errno)),
      }
    });
  }

  fn forget(&self, _req: &Request, ino: INodeNo, nlookup: u64) {
    if HybridTmpOverlay::is_local_ino(ino.0) {
      return;
    }
    let fs = Arc::clone(&self.fs);
    self.runtime.spawn(async move {
      let current_epoch = fs.client.session_epoch();
      if let Some(server_refs) = fs.ledger.on_kernel_forget(current_epoch, ino.0, nlookup) {
        fs.meta_cache.evict_inode_everywhere(ino.0);
        let _ = fs
          .client
          .forget(vec![FsForgetItem {
            ino: ino.0,
            nlookup: server_refs,
          }])
          .await;
      }
    });
  }

  fn getattr(&self, _req: &Request, ino: INodeNo, fh: Option<FileHandle>, reply: ReplyAttr) {
    let fs = Arc::clone(&self.fs);
    self.runtime.spawn(async move {
      match fs.do_getattr(ino.0, fh.map(|h| h.0)).await {
        Ok((ttl, attr)) => reply.attr(&ttl, &attr),
        Err(errno) => reply.error(to_fuser_errno(errno)),
      }
    });
  }

  fn setattr(
    &self,
    _req: &Request,
    ino: INodeNo,
    mode: Option<u32>,
    _uid: Option<u32>,
    _gid: Option<u32>,
    size: Option<u64>,
    atime: Option<TimeOrNow>,
    mtime: Option<TimeOrNow>,
    _ctime: Option<SystemTime>,
    fh: Option<FileHandle>,
    _crtime: Option<SystemTime>,
    _chgtime: Option<SystemTime>,
    _bkuptime: Option<SystemTime>,
    _flags: Option<fuser::BsdFileFlags>,
    _kill_suid_gid: bool,
    reply: ReplyAttr,
  ) {
    let fs = Arc::clone(&self.fs);
    self.runtime.spawn(async move {
      match fs.do_setattr(ino.0, fh.map(|h| h.0), mode, size, atime, mtime).await {
        Ok((ttl, attr)) => reply.attr(&ttl, &attr),
        Err(errno) => reply.error(to_fuser_errno(errno)),
      }
    });
  }

  fn opendir(&self, _req: &Request, ino: INodeNo, _flags: OpenFlags, reply: ReplyOpen) {
    let flags = if !HybridTmpOverlay::is_local_ino(ino.0) && (!self.fs.config.writable || self.fs.config.watch_supported) {
      // Linux FUSE requires BOTH `FOPEN_CACHE_DIR` and `FOPEN_KEEP_CACHE` to
      // retain cached directory pages across subsequent `opendir(3)` calls.
      FopenFlags::FOPEN_CACHE_DIR | FopenFlags::FOPEN_KEEP_CACHE
    } else {
      FopenFlags::empty()
    };
    reply.opened(FileHandle(ino.0), flags);
  }

  fn readdir(&self, _req: &Request, ino: INodeNo, _fh: FileHandle, offset: u64, mut reply: ReplyDirectory) {
    let fs = Arc::clone(&self.fs);
    self.runtime.spawn(async move {
      match fs.load_dir_items(ino.0, offset).await {
        Ok(items) => {
          for item in items {
            if reply.add(INodeNo(item.ino), item.offset, item.attr.kind, &item.name) {
              break;
            }
          }
          reply.ok();
        }
        Err(errno) => reply.error(to_fuser_errno(errno)),
      }
    });
  }

  fn readdirplus(&self, _req: &Request, ino: INodeNo, _fh: FileHandle, offset: u64, mut reply: ReplyDirectoryPlus) {
    let fs = Arc::clone(&self.fs);
    self.runtime.spawn(async move {
      let ttl = fs.config.cache.entry_ttl;
      match fs.load_dir_items(ino.0, offset).await {
        Ok(items) => {
          for item in items {
            if reply.add(INodeNo(item.ino), item.offset, &item.name, &ttl, &item.attr, Generation(item.generation)) {
              break;
            }
            fs.ledger.add_kernel_ref(item.session_epoch, item.ino);
          }
          reply.ok();
        }
        Err(errno) => reply.error(to_fuser_errno(errno)),
      }
    });
  }

  fn releasedir(&self, _req: &Request, ino: INodeNo, _fh: FileHandle, _flags: OpenFlags, reply: ReplyEmpty) {
    if HybridTmpOverlay::is_local_ino(ino.0) {
      reply.ok();
      return;
    }
    let fs = Arc::clone(&self.fs);
    self.runtime.spawn(async move {
      fs.dir_cache.release_dir(ino.0).await;
      reply.ok();
    });
  }

  fn open(&self, _req: &Request, ino: INodeNo, flags: OpenFlags, _kill_suid_gid: bool, reply: ReplyOpen) {
    let fs = Arc::clone(&self.fs);
    self.runtime.spawn(async move {
      match fs.do_open(ino.0, flags).await {
        Ok(o) => reply.opened(FileHandle(o.fh), o.flags),
        Err(errno) => reply.error(to_fuser_errno(errno)),
      }
    });
  }

  fn read(
    &self,
    _req: &Request,
    ino: INodeNo,
    fh: FileHandle,
    offset: u64,
    size: u32,
    _flags: OpenFlags,
    _lock_owner: Option<LockOwner>,
    reply: ReplyData,
  ) {
    let fs = Arc::clone(&self.fs);
    self.runtime.spawn(async move {
      match fs.do_read(ino.0, fh.0, offset, size).await {
        Ok(data) => reply.data(&data),
        Err(errno) => reply.error(to_fuser_errno(errno)),
      }
    });
  }

  fn write(
    &self,
    _req: &Request,
    ino: INodeNo,
    fh: FileHandle,
    offset: u64,
    data: &[u8],
    _write_flags: WriteFlags,
    _flags: OpenFlags,
    _lock_owner: Option<LockOwner>,
    reply: ReplyWrite,
  ) {
    let fs = Arc::clone(&self.fs);
    let data = data.to_vec();
    self.runtime.spawn(async move {
      match fs.do_write(ino.0, fh.0, offset, data).await {
        Ok(written) => reply.written(written),
        Err(errno) => reply.error(to_fuser_errno(errno)),
      }
    });
  }

  fn flush(&self, _req: &Request, ino: INodeNo, fh: FileHandle, lock_owner: LockOwner, reply: ReplyEmpty) {
    let fs = Arc::clone(&self.fs);
    self.runtime.spawn(async move {
      match fs.do_flush(ino.0, fh.0, lock_owner.0).await {
        Ok(()) => reply.ok(),
        Err(errno) => reply.error(to_fuser_errno(errno)),
      }
    });
  }

  fn fsync(&self, _req: &Request, ino: INodeNo, fh: FileHandle, datasync: bool, reply: ReplyEmpty) {
    let fs = Arc::clone(&self.fs);
    self.runtime.spawn(async move {
      match fs.do_fsync(ino.0, fh.0, datasync).await {
        Ok(()) => reply.ok(),
        Err(errno) => reply.error(to_fuser_errno(errno)),
      }
    });
  }

  fn release(
    &self,
    _req: &Request,
    ino: INodeNo,
    fh: FileHandle,
    _flags: OpenFlags,
    lock_owner: Option<LockOwner>,
    _flush: bool,
    reply: ReplyEmpty,
  ) {
    let fs = Arc::clone(&self.fs);
    let owner = lock_owner.map_or(0, |o| o.0);
    self.runtime.spawn(async move {
      match fs.do_release(ino.0, fh.0, owner).await {
        Ok(()) => reply.ok(),
        Err(errno) => reply.error(to_fuser_errno(errno)),
      }
    });
  }

  fn mknod(&self, _req: &Request, parent: INodeNo, name: &OsStr, mode: u32, _umask: u32, _rdev: u32, _owner: Owner, reply: ReplyEntry) {
    let fs = Arc::clone(&self.fs);
    let name = name.to_os_string();
    self.runtime.spawn(async move {
      match fs.do_mknod(parent.0, &name, mode).await {
        Ok(e) => reply.entry(&e.ttl, &e.attr, Generation(e.generation)),
        Err(errno) => reply.error(to_fuser_errno(errno)),
      }
    });
  }

  fn create(
    &self,
    _req: &Request,
    parent: INodeNo,
    name: &OsStr,
    mode: u32,
    _umask: u32,
    flags: i32,
    _kill_suid_gid: bool,
    _owner: Owner,
    reply: ReplyCreate,
  ) {
    let fs = Arc::clone(&self.fs);
    let name = name.to_os_string();
    self.runtime.spawn(async move {
      match fs.do_create(parent.0, &name, mode, flags).await {
        Ok(c) => {
          fs.ledger.add_kernel_ref(c.session_epoch, c.attr.ino.0);
          reply.created(&c.ttl, &c.attr, Generation(c.generation), FileHandle(c.fh), c.flags);
        }
        Err(errno) => reply.error(to_fuser_errno(errno)),
      }
    });
  }

  fn mkdir(&self, _req: &Request, parent: INodeNo, name: &OsStr, mode: u32, _umask: u32, _owner: Owner, reply: ReplyEntry) {
    let fs = Arc::clone(&self.fs);
    let name = name.to_os_string();
    self.runtime.spawn(async move {
      match fs.do_mkdir(parent.0, &name, mode).await {
        Ok(e) => {
          fs.ledger.add_kernel_ref(e.session_epoch, e.attr.ino.0);
          reply.entry(&e.ttl, &e.attr, Generation(e.generation));
        }
        Err(errno) => reply.error(to_fuser_errno(errno)),
      }
    });
  }

  fn unlink(&self, _req: &Request, parent: INodeNo, name: &OsStr, reply: ReplyEmpty) {
    let fs = Arc::clone(&self.fs);
    let name = name.to_os_string();
    self.runtime.spawn(async move {
      match fs.do_unlink(parent.0, &name).await {
        Ok(()) => reply.ok(),
        Err(errno) => reply.error(to_fuser_errno(errno)),
      }
    });
  }

  fn rmdir(&self, _req: &Request, parent: INodeNo, name: &OsStr, reply: ReplyEmpty) {
    let fs = Arc::clone(&self.fs);
    let name = name.to_os_string();
    self.runtime.spawn(async move {
      match fs.do_rmdir(parent.0, &name).await {
        Ok(()) => reply.ok(),
        Err(errno) => reply.error(to_fuser_errno(errno)),
      }
    });
  }

  fn rename(
    &self,
    _req: &Request,
    parent: INodeNo,
    name: &OsStr,
    newparent: INodeNo,
    newname: &OsStr,
    flags: RenameFlags,
    _owner: Option<Owner>,
    reply: ReplyEmpty,
  ) {
    let fs = Arc::clone(&self.fs);
    let name = name.to_os_string();
    let newname = newname.to_os_string();
    self.runtime.spawn(async move {
      match fs.do_rename(parent.0, &name, newparent.0, &newname, flags).await {
        Ok(()) => reply.ok(),
        Err(errno) => reply.error(to_fuser_errno(errno)),
      }
    });
  }

  fn symlink(&self, _req: &Request, parent: INodeNo, link_name: &OsStr, target: &Path, _owner: Owner, reply: ReplyEntry) {
    let fs = Arc::clone(&self.fs);
    let link_name = link_name.to_os_string();
    let target = target.as_os_str().to_os_string();
    self.runtime.spawn(async move {
      match fs.do_symlink(parent.0, &link_name, &target).await {
        Ok(e) => {
          fs.ledger.add_kernel_ref(e.session_epoch, e.attr.ino.0);
          reply.entry(&e.ttl, &e.attr, Generation(e.generation));
        }
        Err(errno) => reply.error(to_fuser_errno(errno)),
      }
    });
  }

  fn readlink(&self, _req: &Request, ino: INodeNo, reply: ReplyData) {
    let fs = Arc::clone(&self.fs);
    self.runtime.spawn(async move {
      match fs.do_readlink(ino.0).await {
        Ok(data) => reply.data(&data),
        Err(errno) => reply.error(to_fuser_errno(errno)),
      }
    });
  }

  fn link(&self, _req: &Request, ino: INodeNo, newparent: INodeNo, newname: &OsStr, reply: ReplyEntry) {
    let fs = Arc::clone(&self.fs);
    let newname = newname.to_os_string();
    self.runtime.spawn(async move {
      match fs.do_link(ino.0, newparent.0, &newname).await {
        Ok(e) => {
          fs.ledger.add_kernel_ref(e.session_epoch, e.attr.ino.0);
          reply.entry(&e.ttl, &e.attr, Generation(e.generation));
        }
        Err(errno) => reply.error(to_fuser_errno(errno)),
      }
    });
  }

  fn statfs(&self, _req: &Request, ino: INodeNo, reply: ReplyStatfs) {
    let fs = Arc::clone(&self.fs);
    self.runtime.spawn(async move {
      match fs.do_statfs(ino.0).await {
        Ok(st) => reply.statfs(st.blocks, st.bfree, st.bavail, st.files, st.ffree, st.bsize, st.namelen, st.frsize),
        Err(errno) => reply.error(to_fuser_errno(errno)),
      }
    });
  }

  fn getlk(
    &self,
    _req: &Request,
    ino: INodeNo,
    fh: FileHandle,
    lock_owner: LockOwner,
    start: u64,
    end: u64,
    typ: i32,
    pid: u32,
    reply: ReplyLock,
  ) {
    let fs = Arc::clone(&self.fs);
    self.runtime.spawn(async move {
      match fs.do_getlk(ino.0, fh.0, lock_owner.0, start, end, typ, pid).await {
        Ok(lock) => reply.locked(lock.start, lock.end, lock.typ, lock.pid),
        Err(errno) => reply.error(to_fuser_errno(errno)),
      }
    });
  }

  fn setlk(
    &self,
    _req: &Request,
    ino: INodeNo,
    fh: FileHandle,
    lock_owner: LockOwner,
    start: u64,
    end: u64,
    typ: i32,
    pid: u32,
    sleep: bool,
    reply: ReplyEmpty,
  ) {
    let fs = Arc::clone(&self.fs);
    self.runtime.spawn(async move {
      match fs.do_setlk(ino.0, fh.0, lock_owner.0, start, end, typ, pid, sleep).await {
        Ok(()) => reply.ok(),
        Err(errno) => reply.error(to_fuser_errno(errno)),
      }
    });
  }
}
