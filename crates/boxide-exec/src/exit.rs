//! Process exit status, shared by every platform. Signals travel by name, for
//! example `SIGTERM`, because their numbers differ between platforms.

use boxide_proto::rbep::v1 as rbep;

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Exit {
  /// Present when the process exited normally.
  pub code: Option<i32>,
  /// Signal name when a signal ended the process.
  pub signal: String,
}

impl std::fmt::Display for Exit {
  fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
    match self.code {
      Some(code) => write!(f, "exit {code}"),
      None if !self.signal.is_empty() => write!(f, "signal {}", self.signal),
      None => f.write_str("unknown"),
    }
  }
}

impl From<Exit> for rbep::ExecExited {
  fn from(exit: Exit) -> Self {
    let status = match exit.code {
      Some(code) => Some(rbep::exec_exited::Status::Code(code)),
      None if !exit.signal.is_empty() => {
        let bare = exit.signal.strip_prefix("SIG").unwrap_or(&exit.signal);
        Some(rbep::exec_exited::Status::Signal(bare.to_string()))
      }
      None => None,
    };
    Self { status }
  }
}

impl From<rbep::ExecExited> for Exit {
  fn from(exited: rbep::ExecExited) -> Self {
    match exited.status {
      Some(rbep::exec_exited::Status::Code(code)) => Self {
        code: Some(code),
        signal: String::new(),
      },
      Some(rbep::exec_exited::Status::Signal(sig)) => {
        let signal = if sig.starts_with("SIG") {
          sig
        } else {
          format!("SIG{sig}")
        };
        Self { code: None, signal }
      }
      None => Self::default(),
    }
  }
}

/// The exit to report for a process that exited with `exit` after the host
/// sent it `signalled`. Where signals terminate the process instead of being
/// delivered (`terminate`, Windows), the termination is reported as the
/// signal that asked for it, as on Unix, not as the program's own exit code.
pub(crate) fn ended(exit: Exit, signalled: Option<&str>, terminate: bool) -> Exit {
  match signalled {
    Some(signal) if terminate && exit.code == Some(1) && exit.signal.is_empty() => Exit {
      code: None,
      signal: signal.to_string(),
    },
    _ => exit,
  }
}

/// The exit reported when the process's exit could not be observed.
pub(crate) fn lost() -> Exit {
  Exit {
    code: None,
    signal: "SIGKILL".into(),
  }
}

#[cfg(test)]
mod tests {
  use super::*;

  #[test]
  fn exit_display_and_default() {
    assert_eq!(
      Exit::default(),
      Exit {
        code: None,
        signal: String::new()
      }
    );
    assert_eq!(Exit::default().to_string(), "unknown");
    assert_eq!(
      Exit {
        code: Some(0),
        signal: String::new(),
      }
      .to_string(),
      "exit 0"
    );
    assert_eq!(
      Exit {
        code: None,
        signal: "SIGTERM".into(),
      }
      .to_string(),
      "signal SIGTERM"
    );
  }

  #[test]
  fn exit_roundtrips_with_rbep_proto() {
    let code_exit = Exit {
      code: Some(42),
      signal: String::new(),
    };
    let proto: rbep::ExecExited = code_exit.clone().into();
    assert_eq!(Exit::from(proto), code_exit);

    let sig_exit = Exit {
      code: None,
      signal: "SIGTERM".into(),
    };
    let proto: rbep::ExecExited = sig_exit.clone().into();
    assert_eq!(proto.status, Some(rbep::exec_exited::Status::Signal("TERM".into())));
    assert_eq!(Exit::from(proto), sig_exit);
  }
}
