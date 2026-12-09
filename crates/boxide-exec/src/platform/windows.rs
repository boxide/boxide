//! Windows processes: no POSIX signals or process groups; any signal ends the
//! process tree.

use crate::Exit;

/// Windows has no process groups; `signal_group` ends the tree instead.
pub fn own_group(_command: &mut tokio::process::Command) {}

/// Windows has no inherited signal dispositions to reset.
pub fn default_signals(_command: &mut tokio::process::Command) {}

pub fn exit_from_std(status: std::process::ExitStatus) -> Exit {
  Exit {
    code: status.code(),
    signal: String::new(),
  }
}

pub fn wait_terminal(child: &mut Box<dyn portable_pty::Child + Send + Sync>, pid: i64) -> Exit {
  match child.wait() {
    Ok(status) => Exit {
      code: Some(status.exit_code() as i32),
      signal: String::new(),
    },
    Err(e) => {
      tracing::warn!("process {pid}: wait: {e}");
      crate::proc::lost()
    }
  }
}

/// Ends the process tree of `pid`, whatever the signal.
pub fn signal_group(pid: i64, name: &str) {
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
pub fn end_of_input(_master: &dyn portable_pty::MasterPty) -> Vec<u8> {
  vec![4]
}

/// Windows has no terminfo; a terminal type is kept as the client sent it.
pub fn has_terminfo(_name: &str) -> bool {
  true
}

/// A pseudo console's reader ends when the pseudo console closes; it never
/// needs to stop earlier.
pub struct Readable;

impl Readable {
  pub fn new(_master: &dyn portable_pty::MasterPty) -> std::io::Result<Self> {
    Ok(Self)
  }

  pub fn wait(&self, _stop: &std::sync::atomic::AtomicBool) -> bool {
    true
  }
}
