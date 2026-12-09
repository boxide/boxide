//! Cross-platform PTY and pipe process host with replay, detach, terminal-state
//! modeling, and capacity limits.
//!
//! A process belongs to the [`Host`], not to the stream that started it.
//! Output is fanned out to attached clients and kept in a bounded replay
//! buffer ([`Proc`]), so a client may disconnect and attach again. A finished
//! process stays listed for the host's retention period, then expires.

pub mod capacity;
pub mod exit;
mod pipes;
mod proc;
mod pty;
pub mod screen;
pub mod signals;

#[cfg(unix)]
#[path = "platform/unix.rs"]
mod platform;
#[cfg(windows)]
#[path = "platform/windows.rs"]
mod platform;

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use boxide_proto::rbep::v1 as rbep;
use bytes::Bytes;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

pub use capacity::{Capacity, OnFull};
pub use exit::Exit;
pub use proc::{Client, Live, Proc, Subscriber, Subscription};
pub use screen::Screen;

/// How long a finished process stays in [`Host::list`] and can be attached.
/// Each finished process keeps at most its replay buffer (256 KiB).
pub const RETENTION: Duration = Duration::from_secs(10 * 60);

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
  #[error("executor is full")]
  Full,
  #[error("executor capacity key is empty or its limit is unsupported")]
  InvalidCapacity,
  #[error("executor capacity changed while its processes or admissions are still active")]
  CapacityChanged,
}

impl Error {
  /// The error with `program` as the program that could not start.
  fn naming(self, program: String) -> Self {
    match self {
      Self::Start { error, .. } => Self::Start { program, error },
      Self::StartTerminal { message, .. } => Self::StartTerminal { program, message },
      other => other,
    }
  }
}

/// The basename to search `PATH` for when `program` is an absolute path that
/// does not exist here; `None` when the path exists or is not absolute.
fn path_fallback(program: &str) -> Option<String> {
  let path = std::path::Path::new(program);
  if !path.has_root() || path.exists() {
    return None;
  }
  path.file_name().map(|name| name.to_string_lossy().into_owned())
}

/// What is wrong with the working directory `cwd`, worded to follow it;
/// `None` when it is a directory or empty (the host's own).
fn cwd_problem(cwd: &str) -> Option<String> {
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

/// A terminal type the executor replaced: it has no terminfo entry for the
/// one the client asked for.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TermFallback {
  pub requested: String,
  pub used: String,
}

/// The terminal type used when the client's has no terminfo entry here.
pub const FALLBACK_TERM: &str = "xterm-256color";

#[derive(Debug, Clone)]
pub enum Output {
  Stdout(Bytes),
  Stderr(Bytes),
  Exit(Exit),
}

/// Alias for [`Output`] for callers using event-oriented naming.
pub type Event = Output;

#[derive(Debug)]
pub enum Input {
  Stdin(Vec<u8>),
  Eof,
  /// Signal name, for example `SIGINT`.
  Signal(String),
  Resize(u16, u16),
}

impl TryFrom<rbep::ExecInput> for Input {
  type Error = ();

  fn try_from(input: rbep::ExecInput) -> Result<Self, Self::Error> {
    match input.body {
      Some(rbep::exec_input::Body::Stdin(bytes)) => Ok(Self::Stdin(bytes)),
      Some(rbep::exec_input::Body::StdinEof(true)) => Ok(Self::Eof),
      Some(rbep::exec_input::Body::Signal(sig)) => {
        let name = if sig.starts_with("SIG") {
          sig
        } else {
          format!("SIG{sig}")
        };
        Ok(Self::Signal(name))
      }
      Some(rbep::exec_input::Body::Resize(win)) => {
        let rows = u16::try_from(win.rows).unwrap_or(u16::MAX).max(1);
        let cols = u16::try_from(win.cols).unwrap_or(u16::MAX).max(1);
        Ok(Self::Resize(rows, cols))
      }
      Some(rbep::exec_input::Body::StdinEof(false)) | None => Err(()),
    }
  }
}

#[derive(Debug, Clone, Default)]
pub struct Spec {
  pub argv: Vec<String>,
  pub cwd: String,
  pub env: Vec<(String, String)>,
  pub clear_env: bool,
  /// Rows and columns of a terminal; pipes when `None`.
  pub tty: Option<(u16, u16)>,
  pub no_stdin: bool,
  pub run_id: String,
  /// When `argv[0]` is an absolute path that does not exist here, run the
  /// program of the same name on `PATH` instead.
  pub search_path_if_missing: bool,
}

impl From<rbep::ExecStart> for Spec {
  fn from(start: rbep::ExecStart) -> Self {
    let tty = start.tty.map(|win| {
      let rows = u16::try_from(win.rows).unwrap_or(u16::MAX).max(1);
      let cols = u16::try_from(win.cols).unwrap_or(u16::MAX).max(1);
      (rows, cols)
    });
    Self {
      argv: start.argv,
      cwd: start.cwd,
      env: start.env.into_iter().collect(),
      clear_env: start.clear_env,
      tty,
      no_stdin: start.no_stdin,
      run_id: String::new(),
      search_path_if_missing: false,
    }
  }
}

/// The process table of one machine. Clones share the table.
#[derive(Clone)]
pub struct Host {
  inner: Arc<Inner>,
}

struct Inner {
  procs: Mutex<HashMap<String, Arc<Proc>>>,
  /// Held through spawn+table insertion and through end_run's snapshot.
  /// Tombstones live as long as the host: a delayed task must never revive a
  /// finished invocation even after its process replay records expired.
  ended_runs: Mutex<HashSet<String>>,
  capacity: capacity::Limits,
  retention: Duration,
  /// Every task the host's processes and streams run on.
  tasks: TaskTracker,
  cancel: CancellationToken,
}

impl Default for Host {
  fn default() -> Self {
    Self::new(RETENTION)
  }
}

impl Host {
  /// A host whose finished processes expire after `retention`.
  pub fn new(retention: Duration) -> Self {
    Self {
      inner: Arc::new(Inner {
        procs: Mutex::new(HashMap::new()),
        ended_runs: Mutex::new(HashSet::new()),
        capacity: Default::default(),
        retention,
        tasks: TaskTracker::new(),
        cancel: CancellationToken::new(),
      }),
    }
  }

  pub fn get(&self, id: &str) -> Option<Arc<Proc>> {
    self.table().get(id).cloned()
  }

  /// Running processes and those that finished within the retention period,
  /// oldest first.
  pub fn list(&self) -> Vec<Arc<Proc>> {
    let mut all: Vec<_> = self.table().values().cloned().collect();
    all.sort_by_key(|p| p.started_at_ms);
    all
  }

  /// Admission and its permit belong to this host. Dropping a pending
  /// admission starts nothing; spawn rechecks invocation termination atomically.
  pub async fn spawn_with_capacity(&self, spec: Spec, capacity: Option<Capacity>) -> Result<Arc<Proc>, Error> {
    let permit = match capacity {
      Some(policy) => Some(tokio::select! {
        biased;
        () = self.inner.cancel.cancelled() => return Err(Error::ShuttingDown),
        permit = self.inner.capacity.reserve(policy) => permit?,
      }),
      None => None,
    };
    let process = self.spawn(spec)?;
    if let Some(permit) = permit {
      let process = process.clone();
      self.inner.tasks.spawn(async move {
        process.wait().await;
        drop(permit);
      });
    }
    Ok(process)
  }

  /// Starts a process. Its tasks belong to the host, not to the caller.
  pub fn spawn(&self, mut spec: Spec) -> Result<Arc<Proc>, Error> {
    let ended = self.inner.ended_runs.lock().unwrap_or_else(|e| e.into_inner());
    if !spec.run_id.is_empty() && ended.contains(&spec.run_id) {
      return Err(Error::RunEnded);
    }
    let Some(asked) = spec.argv.first().filter(|program| !program.is_empty()).cloned() else {
      return Err(Error::EmptyCommand);
    };
    if self.inner.cancel.is_cancelled() {
      return Err(Error::ShuttingDown);
    }
    if let Some(problem) = cwd_problem(&spec.cwd) {
      return Err(Error::WorkingDirectory {
        program: asked,
        cwd: spec.cwd,
        problem,
      });
    }
    if spec.search_path_if_missing
      && let Some(name) = path_fallback(&asked)
    {
      spec.argv[0] = name;
    }
    let spawned = match spec.tty {
      Some(size) => pty::spawn(&spec, size, &self.inner.tasks, &self.inner.cancel),
      None => pipes::spawn(&spec, &self.inner.tasks, &self.inner.cancel),
    };
    // A program found on neither its path nor `PATH` is reported by the
    // path the caller asked for.
    let proc = spawned.map_err(|error| error.naming(asked))?;
    self.table().insert(proc.id.clone(), proc.clone());
    drop(ended);
    Ok(proc)
  }

  /// Seals an invocation against late starts and returns its running
  /// processes under the same admission lock as spawn. The caller sends the
  /// stop signal and waits for these processes according to its stop policy.
  pub fn end_run(&self, run: &str) -> Vec<Arc<Proc>> {
    let mut ended = self.inner.ended_runs.lock().unwrap_or_else(|e| e.into_inner());
    ended.insert(run.to_owned());
    self.list().into_iter().filter(|p| p.run_id == run && p.exit().is_none()).collect()
  }

  /// Kills every running process and waits for the host's tasks to end.
  pub async fn shutdown(&self) {
    self.inner.cancel.cancel();
    for proc in self.list() {
      if proc.exit().is_none() {
        proc.send(Input::Signal("SIGKILL".into()));
      }
    }
    self.inner.tasks.close();
    self.inner.tasks.wait().await;
  }

  /// The tracker and token stream tasks of this host's processes run under.
  pub fn tasks(&self) -> (&TaskTracker, &CancellationToken) {
    (&self.inner.tasks, &self.inner.cancel)
  }

  /// The table after dropping processes whose retention ran out. Expiry is
  /// checked on access, so no timer task is needed per process.
  fn table(&self) -> std::sync::MutexGuard<'_, HashMap<String, Arc<Proc>>> {
    let mut procs = self.inner.procs.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    let retention = self.inner.retention;
    procs.retain(|_, proc| proc.finished_for().is_none_or(|age| age < retention));
    procs
  }
}

#[cfg(test)]
#[path = "mod_test.rs"]
mod tests;
