//! Conversions between RBEP v1 protobuf messages and `boxide-exec` types.

use boxide_proto::rbep::v1 as rbep;

use crate::{Input, Spec};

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
