//! Error types and internal session-termination tracking.

use boxide_proto::rbep::v1 as rbep;

/// Errors returned by RBEP v1 handshake, stream, and session operations.
#[non_exhaustive]
#[derive(Debug, thiserror::Error)]
pub enum SessionError {
  #[error("endpoint transport: {0}")]
  Io(#[from] std::io::Error),
  #[error("endpoint frame: {0}")]
  Decode(#[from] prost::DecodeError),
  #[error("the endpoint refused the session ({code:?}): {message}")]
  Refused {
    code: rbep::StatusCode,
    message: String,
  },
  #[error("the endpoint session ended: {0}")]
  Ended(String),
  #[error("endpoint protocol: {0}")]
  Protocol(String),
}

/// Internal classification of why a session terminated.
#[derive(Debug, Clone)]
pub(crate) enum EndCause {
  /// Clean local or remote `StatusCode::Ok` session shutdown.
  Clean(String),
  /// Protocol violation detected during session operation.
  Protocol(String),
  /// Transport failure, missed liveness pings, or non-`Ok` shutdown.
  Ended(String),
}

impl EndCause {
  pub(crate) fn reason(&self) -> &str {
    match self {
      Self::Clean(msg) | Self::Protocol(msg) | Self::Ended(msg) => msg,
    }
  }

  pub(crate) fn is_clean(&self) -> bool {
    matches!(self, Self::Clean(_))
  }

  pub(crate) fn into_ended_result(self) -> Result<String, SessionError> {
    match self {
      Self::Clean(msg) => Ok(msg),
      Self::Protocol(msg) => Err(SessionError::Protocol(msg)),
      Self::Ended(msg) => Err(SessionError::Ended(msg)),
    }
  }

  pub(crate) fn into_error(self) -> SessionError {
    match self {
      Self::Clean(msg) | Self::Ended(msg) => SessionError::Ended(msg),
      Self::Protocol(msg) => SessionError::Protocol(msg),
    }
  }
}
