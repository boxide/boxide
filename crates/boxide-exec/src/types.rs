//! Public process specification, input/output events, and terminal fallback types.

use bytes::Bytes;

use crate::Exit;

/// A terminal type the executor replaced: it has no terminfo entry for the
/// one the client asked for.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TermFallback {
  pub requested: String,
  pub used: String,
}

/// The terminal type used when the client's has no terminfo entry here.
pub const FALLBACK_TERM: &str = "xterm-256color";

/// Environment variable carrying the per-PTY OSC 7577 resume token.
///
/// Reference: <https://www.superlogical.com/rex/docs/build/program-resume>
pub(crate) const OSC7577_TOKEN_ENV: &str = "OSC7577_TOKEN";

/// An output event emitted by a running or finished process.
#[non_exhaustive]
#[derive(Debug, Clone)]
pub enum Output {
  Stdout(Bytes),
  Stderr(Bytes),
  Exit(Exit),
}

/// Alias for [`Output`] for callers using event-oriented naming.
pub type Event = Output;

/// An input or control message delivered to a running process.
#[non_exhaustive]
#[derive(Debug)]
pub enum Input {
  Stdin(Vec<u8>),
  Eof,
  /// Signal name, for example `SIGINT`.
  Signal(String),
  Resize(u16, u16),
}

/// Specification for spawning a process on a [`Host`](crate::Host).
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

impl Spec {
  /// Creates a process specification for `argv` with default pipe settings.
  pub fn new<I, S>(argv: I) -> Self
  where
    I: IntoIterator<Item = S>,
    S: Into<String>,
  {
    Self {
      argv: argv.into_iter().map(Into::into).collect(),
      ..Self::default()
    }
  }

  /// Sets the working directory for the process.
  pub fn cwd(mut self, cwd: impl Into<String>) -> Self {
    self.cwd = cwd.into();
    self
  }

  /// Appends a single environment variable to the process environment.
  pub fn env(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
    self.env.push((key.into(), value.into()));
    self
  }

  /// Appends multiple environment variables to the process environment.
  pub fn envs<I, K, V>(mut self, vars: I) -> Self
  where
    I: IntoIterator<Item = (K, V)>,
    K: Into<String>,
    V: Into<String>,
  {
    self.env.extend(vars.into_iter().map(|(k, v)| (k.into(), v.into())));
    self
  }

  /// Clears the inherited environment before applying [`Spec::env`].
  pub fn clear_env(mut self, clear: bool) -> Self {
    self.clear_env = clear;
    self
  }

  /// Runs the process attached to a pseudo-terminal of `(rows, cols)`.
  pub fn tty(mut self, rows: u16, cols: u16) -> Self {
    self.tty = Some((rows, cols));
    self
  }

  /// Connects stdin to the null device instead of a writable pipe.
  pub fn no_stdin(mut self, no_stdin: bool) -> Self {
    self.no_stdin = no_stdin;
    self
  }

  /// Associates the process with an invocation identifier for [`Host::end_run`](crate::Host::end_run).
  pub fn run_id(mut self, run_id: impl Into<String>) -> Self {
    self.run_id = run_id.into();
    self
  }

  /// Enables falling back to `PATH` lookup when an absolute `argv[0]` does not exist.
  pub fn search_path_if_missing(mut self, enabled: bool) -> Self {
    self.search_path_if_missing = enabled;
    self
  }
}
