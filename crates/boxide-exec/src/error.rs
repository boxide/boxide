//! Error types and pre-spawn path/working-directory validation helpers.

/// Errors returned when validating, admitting, or spawning a process on a [`Host`](crate::Host).
#[non_exhaustive]
#[derive(Debug, thiserror::Error)]
pub enum Error {
  #[error("empty command")]
  EmptyCommand,
  /// The cause is part of the message, which becomes the status a client
  /// prints, so it is not also a `source`.
  #[error("cannot start {program}: {error}")]
  Start {
    program: String,
    error: std::io::Error,
  },
  /// portable-pty reports its errors as `anyhow` values; they are kept as text.
  #[error("cannot start {program}: {message}")]
  StartTerminal { program: String, message: String },
  /// The working directory is missing or not a directory. It is checked
  /// before the spawn, whose `chdir` failure reads like a missing program.
  #[error("cannot start {program}: working directory {cwd} {problem}")]
  WorkingDirectory {
    program: String,
    cwd: String,
    problem: String,
  },
  #[error("cannot open a terminal: {0}")]
  Terminal(String),
  #[error("the host is shutting down")]
  ShuttingDown,
  #[error("the invocation ended; command was not started")]
  RunEnded,
  #[error("the process has already ended")]
  ProcessEnded,
  #[error("executor is full")]
  Full,
  #[error("executor capacity key is empty or its limit is unsupported")]
  InvalidCapacity,
  #[error("executor capacity changed while its processes or admissions are still active")]
  CapacityChanged,
}

impl Error {
  /// The error with `program` as the program that could not start.
  pub(crate) fn naming(self, program: String) -> Self {
    match self {
      Self::Start { error, .. } => Self::Start { program, error },
      Self::StartTerminal { message, .. } => Self::StartTerminal { program, message },
      other => other,
    }
  }
}

/// The basename to search `PATH` for when `program` is an absolute path that
/// does not exist here; `None` when the path exists or is not absolute.
pub(crate) fn path_fallback(program: &str) -> Option<String> {
  let path = std::path::Path::new(program);
  if !path.has_root() || path.exists() {
    return None;
  }
  path.file_name().map(|name| name.to_string_lossy().into_owned())
}

/// What is wrong with the working directory `cwd`, worded to follow it;
/// `None` when it is a directory or empty (the host's own).
pub(crate) fn cwd_problem(cwd: &str) -> Option<String> {
  if cwd.is_empty() {
    return None;
  }
  match std::fs::metadata(cwd) {
    Ok(meta) if meta.is_dir() => None,
    Ok(_) => Some("is not a directory".into()),
    Err(e) if e.kind() == std::io::ErrorKind::NotFound => Some("does not exist".into()),
    Err(e) => Some(format!("cannot be used: {e}")),
  }
}
