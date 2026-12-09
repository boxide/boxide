//! Platform-specific filesystem server backends.

#[cfg(target_os = "linux")]
mod linux;
#[cfg(unix)]
mod posix_table;
#[cfg(all(unix, not(target_os = "linux")))]
mod unix;
#[cfg(windows)]
mod windows;
#[cfg(windows)]
mod windows_ffi;

#[cfg(target_os = "linux")]
pub(crate) type PlatformFs = linux::LinuxFs;
#[cfg(all(unix, not(target_os = "linux")))]
pub(crate) type PlatformFs = unix::UnixFs;
#[cfg(windows)]
pub(crate) type PlatformFs = windows::WindowsFs;
