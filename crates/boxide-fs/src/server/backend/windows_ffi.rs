//! Win32 FFI handle wrapper, NTFS inode store, and attribute/time conversion
//! helpers for [`super::windows::WindowsFs`].

use std::collections::HashMap;
use std::ffi::OsString;
use std::os::windows::ffi::{OsStrExt, OsStringExt};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use boxide_proto::rbep::v1;
use windows_sys::Win32::Foundation::{CloseHandle, FILETIME, GetLastError, HANDLE, INVALID_HANDLE_VALUE};
use windows_sys::Win32::Storage::FileSystem::{
  CreateFileW, FILE_ATTRIBUTE_DIRECTORY, FILE_ATTRIBUTE_READONLY, FILE_ATTRIBUTE_REPARSE_POINT, FILE_BASIC_INFO, FILE_END_OF_FILE_INFO,
  FILE_FLAG_BACKUP_SEMANTICS, FILE_FLAG_OPEN_REPARSE_POINT, FILE_ID_INFO, FILE_NAME_NORMALIZED, FILE_READ_ATTRIBUTES, FILE_SHARE_DELETE,
  FILE_SHARE_READ, FILE_SHARE_WRITE, FILE_STANDARD_INFO, FileBasicInfo, FileEndOfFileInfo, FileIdInfo, FileStandardInfo,
  GetFileInformationByHandleEx, GetFinalPathNameByHandleW, OPEN_EXISTING, SetFileInformationByHandle, WriteFile,
};
use windows_sys::Win32::System::IO::OVERLAPPED;

use crate::wire::{errno, fs_err, win32_to_linux_errno};

pub(super) const SHARE_ALL: u32 = FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE;

/// `FILE_RENAME_INFO::Flags` bits from Windows SDK `<winbase.h>` (not yet
/// exposed in `windows-sys` 0.59 `Win32::Storage::FileSystem`).
pub(super) const FILE_RENAME_FLAG_REPLACE_IF_EXISTS: u32 = 0x0000_0001;
pub(super) const FILE_RENAME_FLAG_POSIX_SEMANTICS: u32 = 0x0000_0002;

/// Windows epoch (1601-01-01) to Unix epoch (1970-01-01) in 100-ns ticks.
const WINDOWS_TO_UNIX_EPOCH_TICKS: i64 = 116_444_736_000_000_000;
const TICKS_PER_SEC: i64 = 10_000_000;

pub(super) type FileIdKey = (u64, [u8; 16]);

pub(super) struct OwnedHandle(pub(super) HANDLE);

// SAFETY: Win32 file handles are kernel objects safe to move/share across threads
// when accessed with positional `OVERLAPPED` I/O or synchronized syscalls.
unsafe impl Send for OwnedHandle {}
unsafe impl Sync for OwnedHandle {}

impl OwnedHandle {
  pub(super) fn raw(&self) -> HANDLE {
    self.0
  }
}

impl Drop for OwnedHandle {
  fn drop(&mut self) {
    if !self.0.is_null() && self.0 != INVALID_HANDLE_VALUE {
      unsafe { CloseHandle(self.0) };
    }
  }
}

pub(super) struct InodeData {
  pub(super) key: FileIdKey,
  pub(super) kind: v1::FsFileType,
  pub(super) path: Mutex<PathBuf>,
  pub(super) refcount: AtomicU64,
}

impl InodeData {
  pub(super) fn try_inc_ref(&self) -> bool {
    let mut cur = self.refcount.load(Ordering::Acquire);
    while cur > 0 {
      let Some(next) = cur.checked_add(1) else {
        return false;
      };
      match self.refcount.compare_exchange_weak(cur, next, Ordering::AcqRel, Ordering::Acquire) {
        Ok(_) => return true,
        Err(actual) => cur = actual,
      }
    }
    false
  }

  pub(super) fn dec_ref(&self, n: u64) -> u64 {
    let mut cur = self.refcount.load(Ordering::Acquire);
    loop {
      let next = cur.saturating_sub(n);
      match self.refcount.compare_exchange_weak(cur, next, Ordering::AcqRel, Ordering::Acquire) {
        Ok(prev) => return prev,
        Err(actual) => cur = actual,
      }
    }
  }
}

pub(super) struct InodeStore {
  pub(super) by_ino: HashMap<u64, Arc<InodeData>>,
  pub(super) by_key: HashMap<FileIdKey, u64>,
}

pub(super) struct HandleData {
  pub(super) ino: u64,
  pub(super) handle: OwnedHandle,
}

pub(super) fn to_wide(path: &Path) -> Vec<u16> {
  path.as_os_str().encode_wide().chain(std::iter::once(0)).collect()
}

pub(super) fn last_win32_err() -> v1::FsError {
  let code = unsafe { GetLastError() };
  fs_err(win32_to_linux_errno(code), format!("win32 error {code}"))
}

pub(super) fn open_win32(path: &Path, access: u32, disposition: u32, flags: u32) -> Result<OwnedHandle, v1::FsError> {
  let wide = to_wide(path);
  let handle = unsafe { CreateFileW(wide.as_ptr(), access, SHARE_ALL, std::ptr::null(), disposition, flags, std::ptr::null_mut()) };
  if handle == INVALID_HANDLE_VALUE || handle.is_null() {
    return Err(last_win32_err());
  }
  Ok(OwnedHandle(handle))
}

pub(super) fn open_handle_attrs(path: &Path, nofollow: bool) -> Result<OwnedHandle, v1::FsError> {
  let mut flags = FILE_FLAG_BACKUP_SEMANTICS;
  if nofollow {
    flags |= FILE_FLAG_OPEN_REPARSE_POINT;
  }
  open_win32(path, FILE_READ_ATTRIBUTES, OPEN_EXISTING, flags)
}

/// Verify an opened handle (obtained with `FILE_FLAG_OPEN_REPARSE_POINT`) is
/// not a symlink/junction reparse point, returning `ELOOP` if it is. When
/// `reject_dir` is true, also reject plain directories with `EISDIR`.
pub(super) fn reject_reparse_point(handle: &OwnedHandle, reject_dir: bool) -> Result<(), v1::FsError> {
  let mut basic: FILE_BASIC_INFO = unsafe { std::mem::zeroed() };
  let ok = unsafe {
    GetFileInformationByHandleEx(
      handle.raw(),
      FileBasicInfo,
      (&mut basic as *mut FILE_BASIC_INFO).cast(),
      std::mem::size_of::<FILE_BASIC_INFO>() as u32,
    )
  };
  if ok == 0 {
    return Err(last_win32_err());
  }
  if (basic.FileAttributes & FILE_ATTRIBUTE_REPARSE_POINT) != 0 {
    return Err(fs_err(errno::ELOOP, "cannot open symlink or reparse point directly"));
  }
  if reject_dir && (basic.FileAttributes & FILE_ATTRIBUTE_DIRECTORY) != 0 {
    return Err(fs_err(errno::EISDIR, "is a directory"));
  }
  Ok(())
}

/// Set the end-of-file size of an already-verified handle via
/// `SetFileInformationByHandle(FileEndOfFileInfo)`.
pub(super) fn truncate_handle(handle: &OwnedHandle, size: u64) -> Result<(), v1::FsError> {
  let info = FILE_END_OF_FILE_INFO {
    EndOfFile: size as i64,
  };
  let ok = unsafe {
    SetFileInformationByHandle(
      handle.raw(),
      FileEndOfFileInfo,
      (&info as *const FILE_END_OF_FILE_INFO).cast(),
      std::mem::size_of::<FILE_END_OF_FILE_INFO>() as u32,
    )
  };
  if ok == 0 {
    return Err(last_win32_err());
  }
  Ok(())
}

pub(super) fn query_handle_id_and_attr(handle: &OwnedHandle, ino: u64) -> Result<(FileIdKey, v1::FsAttr), v1::FsError> {
  let mut id_info: FILE_ID_INFO = unsafe { std::mem::zeroed() };
  let ok = unsafe {
    GetFileInformationByHandleEx(
      handle.raw(),
      FileIdInfo,
      (&mut id_info as *mut FILE_ID_INFO).cast(),
      std::mem::size_of::<FILE_ID_INFO>() as u32,
    )
  };
  if ok == 0 {
    return Err(last_win32_err());
  }
  let mut basic: FILE_BASIC_INFO = unsafe { std::mem::zeroed() };
  let ok = unsafe {
    GetFileInformationByHandleEx(
      handle.raw(),
      FileBasicInfo,
      (&mut basic as *mut FILE_BASIC_INFO).cast(),
      std::mem::size_of::<FILE_BASIC_INFO>() as u32,
    )
  };
  if ok == 0 {
    return Err(last_win32_err());
  }
  let mut standard: FILE_STANDARD_INFO = unsafe { std::mem::zeroed() };
  let ok = unsafe {
    GetFileInformationByHandleEx(
      handle.raw(),
      FileStandardInfo,
      (&mut standard as *mut FILE_STANDARD_INFO).cast(),
      std::mem::size_of::<FILE_STANDARD_INFO>() as u32,
    )
  };
  if ok == 0 {
    return Err(last_win32_err());
  }

  let attrs = basic.FileAttributes;
  let kind = if (attrs & FILE_ATTRIBUTE_REPARSE_POINT) != 0 {
    v1::FsFileType::Symlink
  } else if (attrs & FILE_ATTRIBUTE_DIRECTORY) != 0 {
    v1::FsFileType::Directory
  } else {
    v1::FsFileType::Regular
  };

  let perm = match kind {
    v1::FsFileType::Directory => 0o755,
    v1::FsFileType::Symlink => 0o777,
    _ => {
      if (attrs & FILE_ATTRIBUTE_READONLY) != 0 {
        0o444
      } else {
        0o644
      }
    }
  };

  let (atime_sec, atime_nsec) = windows_ticks_to_unix(basic.LastAccessTime);
  let (mtime_sec, mtime_nsec) = windows_ticks_to_unix(basic.LastWriteTime);
  let (ctime_sec, ctime_nsec) = windows_ticks_to_unix(basic.ChangeTime);
  let size = standard.EndOfFile.max(0) as u64;
  let blocks = standard.AllocationSize.max(0) as u64 / 512;

  let key = (id_info.VolumeSerialNumber, id_info.FileId.Identifier);
  let attr = v1::FsAttr {
    ino,
    size,
    blocks,
    atime_sec,
    atime_nsec,
    mtime_sec,
    mtime_nsec,
    ctime_sec,
    ctime_nsec,
    kind: kind as i32,
    perm,
    nlink: standard.NumberOfLinks.max(1),
    uid: 0,
    gid: 0,
    blksize: 4096,
    valid_ms: 1000,
  };
  Ok((key, attr))
}

pub(super) fn final_path_or_fallback(handle: &OwnedHandle, fallback: &Path) -> PathBuf {
  let len = unsafe { GetFinalPathNameByHandleW(handle.raw(), std::ptr::null_mut(), 0, FILE_NAME_NORMALIZED) };
  if len == 0 {
    return dunce::simplified(fallback).to_path_buf();
  }
  let mut buf = vec![0u16; len as usize];
  let written = unsafe { GetFinalPathNameByHandleW(handle.raw(), buf.as_mut_ptr(), len, FILE_NAME_NORMALIZED) };
  if written == 0 || written >= len {
    return dunce::simplified(fallback).to_path_buf();
  }
  buf.truncate(written as usize);
  let raw = PathBuf::from(OsString::from_wide(&buf));
  dunce::simplified(&raw).to_path_buf()
}

pub(super) fn write_all_at(handle: &OwnedHandle, mut data: &[u8], mut offset: u64) -> Result<usize, v1::FsError> {
  let mut total = 0usize;
  while !data.is_empty() {
    let mut overlapped: OVERLAPPED = unsafe { std::mem::zeroed() };
    overlapped.Anonymous.Anonymous.Offset = offset as u32;
    overlapped.Anonymous.Anonymous.OffsetHigh = (offset >> 32) as u32;
    let mut written: u32 = 0;
    let chunk = data.len().min(u32::MAX as usize) as u32;
    let ok = unsafe { WriteFile(handle.raw(), data.as_ptr(), chunk, &mut written, &mut overlapped) };
    if ok == 0 {
      return Err(last_win32_err());
    }
    let n = written as usize;
    total += n;
    offset += n as u64;
    data = &data[n..];
  }
  Ok(total)
}

pub(super) fn windows_ticks_to_unix(ticks: i64) -> (i64, u32) {
  let delta = ticks.saturating_sub(WINDOWS_TO_UNIX_EPOCH_TICKS);
  let sec = delta.div_euclid(TICKS_PER_SEC);
  let rem = delta.rem_euclid(TICKS_PER_SEC);
  (sec, (rem * 100) as u32)
}

pub(super) fn unix_to_windows_ticks(sec: i64, nsec: u32) -> i64 {
  sec.saturating_mul(TICKS_PER_SEC).saturating_add((nsec / 100) as i64).saturating_add(WINDOWS_TO_UNIX_EPOCH_TICKS)
}

#[allow(dead_code)]
const _: Option<FILETIME> = None;
