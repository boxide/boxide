//! Unified error types for `boxide-fs`.

use std::path::PathBuf;

use boxide_proto::rbep::v1;
use thiserror::Error;

use crate::confinement::ConfinementError;
use crate::wire::errno;

/// Crate-wide result alias for `boxide-fs`.
pub type Result<T, E = Error> = std::result::Result<T, E>;

/// Stable, coarse error classification for `boxide-fs` operations.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum ErrorKind {
  NotFound,
  PermissionDenied,
  AlreadyExists,
  NotADirectory,
  IsADirectory,
  InvalidInput,
  ReadOnly,
  Unsupported,
  Confinement,
  Protocol,
  Io,
}

/// Errors returned by `boxide-fs` server and client operations.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum Error {
  #[error(transparent)]
  Confinement(#[from] ConfinementError),

  #[error("failed to probe filesystem capabilities for {path:?}: {source}")]
  CapabilityProbe {
    path: PathBuf,
    #[source]
    source: std::io::Error,
  },

  #[error("filesystem backend error (errno {errno}): {message}")]
  Backend { errno: i32, message: String },

  #[error("protocol error: {0}")]
  Protocol(String),

  #[error(transparent)]
  Io(#[from] std::io::Error),
}

/// Backward-compatible alias for [`Error`].
pub type HostFsError = Error;

impl Error {
  /// Construct a backend error from a Linux wire errno and message.
  pub fn backend(code: i32, message: impl Into<String>) -> Self {
    Self::Backend {
      errno: code,
      message: message.into(),
    }
  }

  /// Coarse classification of this error.
  pub fn kind(&self) -> ErrorKind {
    match self {
      Self::Confinement(_) => ErrorKind::Confinement,
      Self::CapabilityProbe { source, .. } | Self::Io(source) => kind_from_errno(crate::wire::io_error_to_linux_errno(source)),
      Self::Backend { errno: code, .. } => kind_from_errno(*code),
      Self::Protocol(_) => ErrorKind::Protocol,
    }
  }

  /// Corresponding Linux wire errno for this error.
  pub(crate) fn wire_errno(&self) -> i32 {
    match self {
      Self::Confinement(_) => errno::EACCES,
      Self::CapabilityProbe { source, .. } | Self::Io(source) => crate::wire::io_error_to_linux_errno(source),
      Self::Backend { errno: code, .. } => *code,
      Self::Protocol(_) => errno::EPROTO,
    }
  }

  /// Convert this error into a wire `rbep.v1.FsError` without consuming `self`.
  pub(crate) fn to_fs_error(&self) -> v1::FsError {
    match self {
      Self::Backend {
        errno: code,
        message,
      } => v1::FsError {
        errno: *code,
        message: message.clone(),
      },
      other => v1::FsError {
        errno: other.wire_errno(),
        message: other.to_string(),
      },
    }
  }

  /// Convert this error into a wire `rbep.v1.FsError`.
  #[allow(dead_code)]
  pub(crate) fn into_fs_error(self) -> v1::FsError {
    match self {
      Self::Backend {
        errno: code,
        message,
      } => v1::FsError {
        errno: code,
        message,
      },
      other => v1::FsError {
        errno: other.wire_errno(),
        message: other.to_string(),
      },
    }
  }
}

impl From<v1::FsError> for Error {
  fn from(err: v1::FsError) -> Self {
    Self::Backend {
      errno: err.errno,
      message: err.message,
    }
  }
}

fn kind_from_errno(code: i32) -> ErrorKind {
  match code {
    errno::ENOENT => ErrorKind::NotFound,
    errno::EACCES | errno::EPERM => ErrorKind::PermissionDenied,
    errno::EEXIST => ErrorKind::AlreadyExists,
    errno::ENOTDIR => ErrorKind::NotADirectory,
    errno::EISDIR => ErrorKind::IsADirectory,
    errno::EINVAL | errno::ENAMETOOLONG => ErrorKind::InvalidInput,
    errno::EROFS => ErrorKind::ReadOnly,
    errno::ENOSYS | errno::EOPNOTSUPP => ErrorKind::Unsupported,
    errno::EPROTO => ErrorKind::Protocol,
    _ => ErrorKind::Io,
  }
}
