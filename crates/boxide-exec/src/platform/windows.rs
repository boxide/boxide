//! Windows processes: no POSIX signals or process groups; any signal ends the
//! process tree.

use process_wrap::tokio::JobObjectHandle;

use crate::Exit;

/// Ends a Windows process tree: piped children use a Win32 Job Object from
/// `process-wrap`; terminal children spawned by `portable-pty` fall back to
/// `taskkill`.
pub(crate) enum Signaler {
  Job { pid: i64, handle: JobObjectHandle },
  Pid(i64),
}

impl Signaler {
  pub(crate) fn job(pid: i64, handle: JobObjectHandle) -> Self {
    Self::Job { pid, handle }
  }

  pub(crate) fn pid(pid: i64) -> Self {
    Self::Pid(pid)
  }

  pub(crate) fn signal(&self, name: &str) {
    match self {
      Self::Job { pid, handle } => {
        if let Err(e) = handle.terminate(1) {
          tracing::debug!("process {pid}: {name}: terminate job: {e}");
        }
      }
      Self::Pid(pid) => signal_group(*pid, name),
    }
  }
}

/// Windows has no inherited signal dispositions to reset.
pub(crate) fn default_signals(_command: &mut tokio::process::Command) {}

pub(crate) fn exit_from_std(status: std::process::ExitStatus) -> Exit {
  Exit {
    code: status.code(),
    signal: String::new(),
  }
}

pub(crate) fn wait_terminal(child: &mut Box<dyn portable_pty::Child + Send + Sync>, pid: i64) -> Exit {
  match child.wait() {
    Ok(status) => Exit {
      code: Some(status.exit_code() as i32),
      signal: String::new(),
    },
    Err(e) => {
      tracing::warn!("process {pid}: wait: {e}");
      crate::exit::lost()
    }
  }
}

/// Ends the process tree of `pid`, whatever the signal.
fn signal_group(pid: i64, name: &str) {
  if pid <= 0 {
    return;
  }
  match std::process::Command::new("taskkill").args(["/T", "/F", "/PID", &pid.to_string()]).output() {
    Ok(output) if !output.status.success() => {
      tracing::debug!("process {pid}: {name}: taskkill: {}", String::from_utf8_lossy(&output.stderr).trim());
    }
    Ok(_) => {}
    Err(e) => tracing::warn!("process {pid}: {name}: cannot run taskkill: {e}"),
  }
}

/// The bytes that end input on a pseudo console.
pub(crate) fn end_of_input(_master: &dyn portable_pty::MasterPty) -> Vec<u8> {
  vec![4]
}

/// Windows has no terminfo; a terminal type is kept as the client sent it.
pub(crate) fn has_terminfo(_name: &str) -> bool {
  true
}

/// A pseudo console's reader ends when the pseudo console closes; it never
/// needs to stop earlier.
#[must_use]
pub(crate) struct Readable;

impl Readable {
  pub(crate) fn new(_master: &dyn portable_pty::MasterPty) -> std::io::Result<Self> {
    Ok(Self)
  }

  pub(crate) fn wait(&self, _stop: &std::sync::atomic::AtomicBool) -> bool {
    true
  }
}
