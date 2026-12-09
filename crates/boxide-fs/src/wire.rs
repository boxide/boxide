//! Linux/POSIX wire constants, errno mapping, and filename validation shared
//! between the RBEP v1 filesystem server and FUSE3 client.

use boxide_proto::rbep::v1;

/// Root inode number in FUSE / RBEP `FsService`.
pub const ROOT_INO: u64 = 1;

/// Default maximum I/O payload size advertised in `FsMounted.max_io_bytes`
/// (1 MiB, matching the RBEP minimum frame budget).
pub const DEFAULT_MAX_IO_BYTES: u32 = 1024 * 1024;

/// Standard Linux/POSIX errno values carried on the RBEP v1 file stream wire protocol.
#[allow(dead_code)]
pub mod errno {
  pub const EPERM: i32 = 1;
  pub const ENOENT: i32 = 2;
  pub const ESRCH: i32 = 3;
  pub const EINTR: i32 = 4;
  pub const EIO: i32 = 5;
  pub const ENXIO: i32 = 6;
  pub const EBADF: i32 = 9;
  pub const EAGAIN: i32 = 11;
  pub const ENOMEM: i32 = 12;
  pub const EACCES: i32 = 13;
  pub const EFAULT: i32 = 14;
  pub const EBUSY: i32 = 16;
  pub const EEXIST: i32 = 17;
  pub const EXDEV: i32 = 18;
  pub const ENODEV: i32 = 19;
  pub const ENOTDIR: i32 = 20;
  pub const EISDIR: i32 = 21;
  pub const EINVAL: i32 = 22;
  pub const ENFILE: i32 = 23;
  pub const EMFILE: i32 = 24;
  pub const EFBIG: i32 = 27;
  pub const ENOSPC: i32 = 28;
  pub const ESPIPE: i32 = 29;
  pub const EROFS: i32 = 30;
  pub const EMLINK: i32 = 31;
  pub const EPIPE: i32 = 32;
  pub const ERANGE: i32 = 34;
  pub const EDEADLK: i32 = 35;
  pub const ENAMETOOLONG: i32 = 36;
  pub const ENOLCK: i32 = 37;
  pub const ENOSYS: i32 = 38;
  pub const ENOTEMPTY: i32 = 39;
  pub const ELOOP: i32 = 40;
  pub const EPROTO: i32 = 71;
  pub const EOVERFLOW: i32 = 75;
  pub const EOPNOTSUPP: i32 = 95;
  pub const ESTALE: i32 = 116;
}

/// Linux `open(2)` and `renameat2(2)` flag constants carried on the wire.
#[allow(dead_code)]
pub mod linux_flags {
  pub const O_ACCMODE: u32 = 0o3;
  pub const O_RDONLY: u32 = 0o0;
  pub const O_WRONLY: u32 = 0o1;
  pub const O_RDWR: u32 = 0o2;
  pub const O_CREAT: u32 = 0o100;
  pub const O_EXCL: u32 = 0o200;
  pub const O_TRUNC: u32 = 0o1000;
  pub const O_APPEND: u32 = 0o2000;
  pub const O_NONBLOCK: u32 = 0o4000;
  pub const O_DSYNC: u32 = 0o10000;
  pub const O_SYNC: u32 = 0o4010000;

  pub const RENAME_NOREPLACE: u32 = 1 << 0;
  pub const RENAME_EXCHANGE: u32 = 1 << 1;
}

/// POSIX file-mode type bits (`st_mode & S_IFMT`).
#[allow(dead_code)]
pub(crate) mod mode_bits {
  pub(crate) const S_IFMT: u32 = 0o170000;
  pub(crate) const S_IFSOCK: u32 = 0o140000;
  pub(crate) const S_IFREG: u32 = 0o100000;
  pub(crate) const S_IFIFO: u32 = 0o010000;
}

/// Validated single-component filename (no separators, traversal, or NUL).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct FileName<'a>(&'a str);

impl<'a> FileName<'a> {
  /// Validate a single path component.
  ///
  /// Rejects empty names, `.`, `..`, `/` and NUL on all platforms; on Windows
  /// also rejects `\`, `:`, `?`, `*`, `<`, `>`, `|`, and `"` with `EINVAL`.
  pub(crate) fn parse(name: &'a str) -> Result<Self, v1::FsError> {
    if name.is_empty() || name == "." || name == ".." {
      return Err(fs_err(errno::EINVAL, format!("invalid filename: {name:?}")));
    }
    if name.contains('/') || name.contains('\0') {
      return Err(fs_err(errno::EINVAL, format!("invalid filename: {name:?}")));
    }
    #[cfg(windows)]
    if name.chars().any(|c| matches!(c, '\\' | ':' | '?' | '*' | '<' | '>' | '|' | '"')) {
      return Err(fs_err(errno::EINVAL, format!("invalid windows filename: {name:?}")));
    }
    Ok(Self(name))
  }

  /// Validate a single path component encoded as UTF-8 bytes on the wire.
  pub(crate) fn parse_bytes(bytes: &'a [u8]) -> Result<Self, v1::FsError> {
    let name = std::str::from_utf8(bytes).map_err(|_| fs_err(errno::EINVAL, "non-UTF-8 filename"))?;
    Self::parse(name)
  }

  /// Borrow the validated filename string.
  pub(crate) fn as_str(&self) -> &'a str {
    self.0
  }
}

/// Construct a wire `FsError`.
pub(crate) fn fs_err(code: i32, message: impl Into<String>) -> v1::FsError {
  v1::FsError {
    errno: code,
    message: message.into(),
  }
}

/// Returns true if the Linux open flags request write access or truncation.
pub(crate) fn open_flags_request_write(flags: u32) -> bool {
  let acc = flags & linux_flags::O_ACCMODE;
  acc == linux_flags::O_WRONLY
    || acc == linux_flags::O_RDWR
    || (flags & (linux_flags::O_TRUNC | linux_flags::O_APPEND | linux_flags::O_CREAT)) != 0
}

/// Apply `FUSE_WRITEBACK_CACHE` open-flag adjustments: promote `O_WRONLY` to
/// `O_RDWR` (the kernel may read back partial pages) and strip `O_APPEND`
/// (the kernel owns writeback offsets).
pub(crate) fn adjust_writeback_flags(flags: u32, writeback: bool) -> u32 {
  if !writeback {
    return flags;
  }
  let mut adjusted = flags & !linux_flags::O_APPEND;
  if (adjusted & linux_flags::O_ACCMODE) == linux_flags::O_WRONLY {
    adjusted = (adjusted & !linux_flags::O_ACCMODE) | linux_flags::O_RDWR;
  }
  adjusted
}

/// Convert a `std::io::Error` into a wire `FsError` with Linux POSIX errno.
pub(crate) fn io_to_fs_err(err: std::io::Error) -> v1::FsError {
  let code = io_error_to_linux_errno(&err);
  v1::FsError {
    errno: code,
    message: err.to_string(),
  }
}

#[cfg(target_os = "linux")]
pub(crate) fn os_errno_to_linux(raw: i32) -> i32 {
  if raw > 0 { raw } else { errno::EIO }
}

#[cfg(all(unix, not(target_os = "linux")))]
pub(crate) fn os_errno_to_linux(raw: i32) -> i32 {
  match raw {
    libc::EPERM => errno::EPERM,
    libc::ENOENT => errno::ENOENT,
    libc::ESRCH => errno::ESRCH,
    libc::EINTR => errno::EINTR,
    libc::EIO => errno::EIO,
    libc::ENXIO => errno::ENXIO,
    libc::EBADF => errno::EBADF,
    libc::EAGAIN => errno::EAGAIN,
    libc::ENOMEM => errno::ENOMEM,
    libc::EACCES => errno::EACCES,
    libc::EFAULT => errno::EFAULT,
    libc::EBUSY => errno::EBUSY,
    libc::EEXIST => errno::EEXIST,
    libc::EXDEV => errno::EXDEV,
    libc::ENODEV => errno::ENODEV,
    libc::ENOTDIR => errno::ENOTDIR,
    libc::EISDIR => errno::EISDIR,
    libc::EINVAL => errno::EINVAL,
    libc::ENFILE => errno::ENFILE,
    libc::EMFILE => errno::EMFILE,
    libc::EFBIG => errno::EFBIG,
    libc::ENOSPC => errno::ENOSPC,
    libc::ESPIPE => errno::ESPIPE,
    libc::EROFS => errno::EROFS,
    libc::EMLINK => errno::EMLINK,
    libc::EPIPE => errno::EPIPE,
    libc::ERANGE => errno::ERANGE,
    libc::EDEADLK => errno::EDEADLK,
    libc::ENAMETOOLONG => errno::ENAMETOOLONG,
    libc::ENOLCK => errno::ENOLCK,
    libc::ENOSYS => errno::ENOSYS,
    libc::ENOTEMPTY => errno::ENOTEMPTY,
    libc::ELOOP => errno::ELOOP,
    libc::EOVERFLOW => errno::EOVERFLOW,
    libc::EOPNOTSUPP | libc::ENOTSUP => errno::EOPNOTSUPP,
    libc::ESTALE => errno::ESTALE,
    _ => errno::EIO,
  }
}

#[cfg(windows)]
pub(crate) fn win32_to_linux_errno(code: u32) -> i32 {
  use windows_sys::Win32::Foundation::{
    ERROR_ACCESS_DENIED, ERROR_ALREADY_EXISTS, ERROR_BAD_NETPATH, ERROR_BROKEN_PIPE, ERROR_CANT_RESOLVE_FILENAME, ERROR_DIR_NOT_EMPTY,
    ERROR_DIRECTORY, ERROR_DISK_FULL, ERROR_FILE_EXISTS, ERROR_FILE_NOT_FOUND, ERROR_FILENAME_EXCED_RANGE, ERROR_HANDLE_DISK_FULL,
    ERROR_INVALID_DRIVE, ERROR_INVALID_FUNCTION, ERROR_INVALID_HANDLE, ERROR_INVALID_NAME, ERROR_INVALID_PARAMETER, ERROR_LOCK_VIOLATION,
    ERROR_NOT_ENOUGH_MEMORY, ERROR_NOT_SAME_DEVICE, ERROR_NOT_SUPPORTED, ERROR_OUTOFMEMORY, ERROR_PATH_NOT_FOUND, ERROR_PRIVILEGE_NOT_HELD,
    ERROR_SHARING_VIOLATION, ERROR_TOO_MANY_OPEN_FILES, ERROR_WRITE_PROTECT,
  };
  match code {
    ERROR_FILE_NOT_FOUND | ERROR_PATH_NOT_FOUND | ERROR_BAD_NETPATH | ERROR_INVALID_DRIVE => errno::ENOENT,
    ERROR_ACCESS_DENIED => errno::EACCES,
    ERROR_PRIVILEGE_NOT_HELD => errno::EPERM,
    ERROR_INVALID_HANDLE => errno::EBADF,
    ERROR_NOT_ENOUGH_MEMORY | ERROR_OUTOFMEMORY => errno::ENOMEM,
    ERROR_TOO_MANY_OPEN_FILES => errno::EMFILE,
    ERROR_WRITE_PROTECT => errno::EROFS,
    ERROR_NOT_SAME_DEVICE => errno::EXDEV,
    ERROR_SHARING_VIOLATION | ERROR_LOCK_VIOLATION => errno::EAGAIN,
    ERROR_FILE_EXISTS | ERROR_ALREADY_EXISTS => errno::EEXIST,
    ERROR_DIR_NOT_EMPTY => errno::ENOTEMPTY,
    ERROR_DIRECTORY => errno::ENOTDIR,
    ERROR_INVALID_PARAMETER | ERROR_INVALID_NAME => errno::EINVAL,
    ERROR_FILENAME_EXCED_RANGE => errno::ENAMETOOLONG,
    ERROR_DISK_FULL | ERROR_HANDLE_DISK_FULL => errno::ENOSPC,
    ERROR_BROKEN_PIPE => errno::EPIPE,
    ERROR_CANT_RESOLVE_FILENAME => errno::ELOOP,
    ERROR_INVALID_FUNCTION | ERROR_NOT_SUPPORTED => errno::EOPNOTSUPP,
    _ => errno::EIO,
  }
}

/// Translate a `std::io::Error` into a Linux wire errno value.
pub(crate) fn io_error_to_linux_errno(err: &std::io::Error) -> i32 {
  if let Some(raw) = err.raw_os_error() {
    #[cfg(unix)]
    return os_errno_to_linux(raw);
    #[cfg(windows)]
    if raw >= 0 {
      return win32_to_linux_errno(raw as u32);
    }
  }
  use std::io::ErrorKind;
  match err.kind() {
    ErrorKind::NotFound => errno::ENOENT,
    ErrorKind::PermissionDenied => errno::EACCES,
    ErrorKind::AlreadyExists => errno::EEXIST,
    ErrorKind::WouldBlock => errno::EAGAIN,
    ErrorKind::InvalidInput => errno::EINVAL,
    ErrorKind::Interrupted => errno::EINTR,
    ErrorKind::BrokenPipe => errno::EPIPE,
    ErrorKind::NotADirectory => errno::ENOTDIR,
    ErrorKind::IsADirectory => errno::EISDIR,
    ErrorKind::DirectoryNotEmpty => errno::ENOTEMPTY,
    ErrorKind::ReadOnlyFilesystem => errno::EROFS,
    ErrorKind::Unsupported => errno::EOPNOTSUPP,
    ErrorKind::OutOfMemory => errno::ENOMEM,
    _ => errno::EIO,
  }
}

#[cfg(test)]
mod tests {
  use super::*;

  #[test]
  fn filename_validation_rejects_escapes_and_nul() {
    for bad in ["", ".", "..", "a/b", "/abs", "bad\0name"] {
      let err = FileName::parse(bad).expect_err(&format!("should reject {bad:?}"));
      assert_eq!(err.errno, errno::EINVAL);
    }
    assert_eq!(FileName::parse("hello.txt").unwrap().as_str(), "hello.txt");
    assert_eq!(FileName::parse(".hidden").unwrap().as_str(), ".hidden");
    assert_eq!(FileName::parse("..dots").unwrap().as_str(), "..dots");
  }
}
