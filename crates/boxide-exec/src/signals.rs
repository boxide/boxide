//! Signal names and this platform's signal numbers. Names travel between
//! machines; numbers never do, because they differ between platforms.

use crate::Exit;

/// This platform's number for a signal name such as `SIGTERM`.
#[cfg(unix)]
pub fn number(name: &str) -> Option<i32> {
  name.parse::<nix::sys::signal::Signal>().ok().map(|s| s as i32)
}

/// The name of one of this platform's signal numbers.
#[cfg(unix)]
pub fn name(number: i32) -> String {
  nix::sys::signal::Signal::try_from(number).map(|s| s.as_str().to_string()).unwrap_or_else(|_| format!("SIG{number}"))
}

/// Windows has no POSIX signals. These numbers produce the conventional
/// `128 + n` shell status for a process that ended by a signal elsewhere.
// Source: https://pubs.opengroup.org/onlinepubs/9799919799/utilities/kill.html#tag_20_64_04
// (POSIX.1-2024, XSI: 1 SIGHUP, 2 SIGINT, 3 SIGQUIT, 9 SIGKILL, 15 SIGTERM).
#[cfg(not(unix))]
const PORTABLE: [(&str, i32); 5] = [
  ("SIGHUP", 1),
  ("SIGINT", 2),
  ("SIGQUIT", 3),
  ("SIGKILL", 9),
  ("SIGTERM", 15),
];

#[cfg(not(unix))]
pub fn number(name: &str) -> Option<i32> {
  PORTABLE.iter().find(|(n, _)| *n == name).map(|(_, number)| *number)
}

/// The name of one of the [`PORTABLE`] numbers; another is `SIG<n>`, which
/// names no signal anywhere.
#[cfg(not(unix))]
pub fn name(number: i32) -> String {
  PORTABLE.iter().find(|(_, n)| *n == number).map_or_else(|| format!("SIG{number}"), |(name, _)| name.to_string())
}

/// Shell-style status a client on this machine exits with for `exit`: the
/// exit code, or 128 plus the signal number. A code this machine's exit
/// status cannot carry, such as a Windows code above 255 seen on Unix, is
/// [`OUT_OF_RANGE`]; [`unrepresentable`] names it for the client's message.
pub fn shell_code(exit: &Exit) -> i32 {
  match exit.code {
    Some(code) if fits(code) => code,
    Some(_) => OUT_OF_RANGE,
    None => 128 + number(&exit.signal).unwrap_or(1),
  }
}

/// The status for an exit code outside what an exit status carries here: a
/// failure, never the code's low bits, which may be 0.
pub const OUT_OF_RANGE: i32 = 1;

/// The code of `exit` when [`shell_code`] cannot pass it on unchanged.
pub fn unrepresentable(exit: &Exit) -> Option<i32> {
  exit.code.filter(|code| !fits(*code))
}

/// What a client prints when [`unrepresentable`] names a code.
pub fn out_of_range_message(code: i32) -> String {
  format!("the command exited with code {code}, which an exit status here cannot carry; exiting with {OUT_OF_RANGE}")
}

/// Whether an exit status on this machine carries `code` whole.
#[cfg(unix)]
fn fits(code: i32) -> bool {
  (0..=255).contains(&code)
}

#[cfg(not(unix))]
fn fits(_code: i32) -> bool {
  true
}

/// The status a client reports when an exec stream ended before the command
/// exited, so the command's own status is unknown.
pub const ENDED: i32 = 255;

/// Accepts `SIGTERM`, `TERM` or a number, and returns the signal name.
pub fn parse(text: &str) -> Option<String> {
  if let Ok(n) = text.parse::<i32>() {
    return Some(name(n));
  }
  let name = if text.starts_with("SIG") {
    text.to_string()
  } else {
    format!("SIG{text}")
  };
  number(&name).map(|_| name)
}

#[cfg(test)]
mod tests {
  use super::*;

  #[test]
  fn names_and_numbers() {
    assert_eq!(number("SIGTERM"), Some(15));
    assert_eq!(name(9), "SIGKILL");
    assert_eq!(parse("TERM").as_deref(), Some("SIGTERM"));
    assert_eq!(parse("2").as_deref(), Some("SIGINT"));
    assert_eq!(parse("NOPE"), None);
    let exit = Exit {
      code: None,
      signal: "SIGTERM".into(),
    };
    assert_eq!(shell_code(&exit), 143);
  }

  #[cfg(unix)]
  #[test]
  fn platform_numbers_differ() {
    // SIGUSR1 is 10 on Linux and 30 on macOS; names are what travel.
    let usr1 = number("SIGUSR1").unwrap();
    assert_eq!(name(usr1), "SIGUSR1");
  }

  #[cfg(unix)]
  #[test]
  fn a_code_outside_an_exit_status_is_a_failure_not_its_low_bits() {
    let exit = |code| Exit {
      code: Some(code),
      signal: String::new(),
    };
    assert_eq!(shell_code(&exit(0)), 0);
    assert_eq!(shell_code(&exit(255)), 255);
    assert_eq!(unrepresentable(&exit(255)), None);
    for code in [256, 300, 512, -1, -1_073_741_510] {
      assert_eq!(shell_code(&exit(code)), OUT_OF_RANGE, "{code}");
      assert_eq!(unrepresentable(&exit(code)), Some(code));
    }
  }
}
