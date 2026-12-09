//! FUSE3 attribute, timestamp, errno, and reply conversions.

use std::ffi::OsString;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use boxide_proto::rbep::v1::{FsAttr, FsFileType};
use fuser::{Errno, FileAttr, FileType, FopenFlags, INodeNo, TimeOrNow};

use super::hybrid_tmp::{LocalAttr, LocalKind};

#[derive(Debug, Clone, Copy)]
pub(super) struct LockInfo {
  pub(super) start: u64,
  pub(super) end: u64,
  pub(super) typ: i32,
  pub(super) pid: u32,
}

#[derive(Debug, Clone, Copy)]
pub(super) struct StatFsInfo {
  pub(super) blocks: u64,
  pub(super) bfree: u64,
  pub(super) bavail: u64,
  pub(super) files: u64,
  pub(super) ffree: u64,
  pub(super) bsize: u32,
  pub(super) namelen: u32,
  pub(super) frsize: u32,
}

#[derive(Debug, Clone, Copy)]
pub(super) struct EntryReply {
  pub(super) ttl: Duration,
  pub(super) attr: FileAttr,
  pub(super) generation: u64,
  pub(super) session_epoch: u64,
}

#[derive(Debug, Clone, Copy)]
pub(super) struct OpenReply {
  pub(super) fh: u64,
  pub(super) flags: FopenFlags,
}

#[derive(Debug, Clone, Copy)]
pub(super) struct CreateReply {
  pub(super) ttl: Duration,
  pub(super) attr: FileAttr,
  pub(super) generation: u64,
  pub(super) fh: u64,
  pub(super) flags: FopenFlags,
  pub(super) session_epoch: u64,
}

pub(super) struct DirItem {
  pub(super) ino: u64,
  pub(super) generation: u64,
  pub(super) offset: u64,
  pub(super) name: OsString,
  pub(super) attr: FileAttr,
  pub(super) session_epoch: u64,
}

pub(super) fn to_fuser_errno(code: i32) -> Errno {
  if code > 0 {
    Errno::from_i32(code)
  } else {
    Errno::EIO
  }
}

pub(super) fn system_time_from_unix(sec: i64, nsec: u32) -> SystemTime {
  if sec >= 0 {
    UNIX_EPOCH.checked_add(Duration::new(sec as u64, nsec)).unwrap_or(UNIX_EPOCH)
  } else {
    UNIX_EPOCH
      .checked_sub(Duration::new(sec.unsigned_abs(), 0))
      .and_then(|t| t.checked_add(Duration::from_nanos(u64::from(nsec))))
      .unwrap_or(UNIX_EPOCH)
  }
}

pub(super) fn system_time_to_unix(time: SystemTime) -> (i64, u32) {
  match time.duration_since(UNIX_EPOCH) {
    Ok(d) => (d.as_secs().min(i64::MAX as u64) as i64, d.subsec_nanos()),
    Err(e) => {
      let d = e.duration();
      let secs = d.as_secs().min(i64::MAX as u64) as i64;
      let nanos = d.subsec_nanos();
      if nanos == 0 {
        (-secs, 0)
      } else {
        (-secs - 1, 1_000_000_000 - nanos)
      }
    }
  }
}

pub(super) fn time_or_now_to_unix(t: TimeOrNow) -> (i64, u32) {
  match t {
    TimeOrNow::SpecificTime(st) => system_time_to_unix(st),
    TimeOrNow::Now => system_time_to_unix(SystemTime::now()),
  }
}

pub(super) fn to_file_attr(attr: &FsAttr, uid: u32, gid: u32) -> FileAttr {
  let kind = match FsFileType::try_from(attr.kind).unwrap_or(FsFileType::Regular) {
    FsFileType::Directory => FileType::Directory,
    FsFileType::Symlink => FileType::Symlink,
    FsFileType::Regular | FsFileType::Unspecified => FileType::RegularFile,
  };
  let atime = system_time_from_unix(attr.atime_sec, attr.atime_nsec);
  let mtime = system_time_from_unix(attr.mtime_sec, attr.mtime_nsec);
  let ctime = system_time_from_unix(attr.ctime_sec, attr.ctime_nsec);
  FileAttr {
    ino: INodeNo(attr.ino),
    size: attr.size,
    blocks: attr.blocks,
    atime,
    mtime,
    ctime,
    crtime: ctime,
    kind,
    perm: (attr.perm & 0o7777) as u16,
    nlink: attr.nlink,
    uid,
    gid,
    rdev: 0,
    blksize: if attr.blksize != 0 {
      attr.blksize
    } else {
      4096
    },
    flags: 0,
  }
}

pub(super) fn local_to_file_attr(attr: &LocalAttr) -> FileAttr {
  let kind = match attr.kind {
    LocalKind::Regular => FileType::RegularFile,
    LocalKind::Directory => FileType::Directory,
    LocalKind::Symlink => FileType::Symlink,
    LocalKind::Socket => FileType::Socket,
    LocalKind::NamedPipe => FileType::NamedPipe,
  };
  let atime = system_time_from_unix(attr.atime_sec, attr.atime_nsec);
  let mtime = system_time_from_unix(attr.mtime_sec, attr.mtime_nsec);
  let ctime = system_time_from_unix(attr.ctime_sec, attr.ctime_nsec);
  FileAttr {
    ino: INodeNo(attr.ino),
    size: attr.size,
    blocks: attr.blocks,
    atime,
    mtime,
    ctime,
    crtime: ctime,
    kind,
    perm: attr.perm,
    nlink: attr.nlink,
    uid: attr.uid,
    gid: attr.gid,
    rdev: 0,
    blksize: attr.blksize,
    flags: 0,
  }
}
