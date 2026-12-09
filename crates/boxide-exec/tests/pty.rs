mod common;

use std::time::Duration;

use boxide_exec::{Host, Spec};
#[cfg(unix)]
use boxide_exec::{Input, Output, Subscriber, TermFallback};

use common::collect;
#[cfg(unix)]
use common::read_until;

#[cfg(unix)]
#[tokio::test]
async fn a_terminal_process_sees_a_terminal_and_its_signal_death() {
  let host = Host::default();
  let terminal = Spec::new(["sh", "-c", "test -t 0 && test -t 1 && echo tty; kill -INT $$"]).tty(24, 80);
  let proc = host.spawn(terminal).unwrap();

  let (stdout, _, exit) = collect(&proc).await;

  assert!(proc.tty());
  assert!(String::from_utf8_lossy(&stdout).contains("tty"), "{stdout:?}");
  assert_eq!(exit.signal, "SIGINT");
}

#[cfg(unix)]
#[tokio::test]
async fn end_of_input_reaches_a_raw_mode_program_as_nothing() {
  let host = Host::default();
  let raw = Spec::new([
    "sh",
    "-c",
    "stty raw -echo; echo ready; dd bs=1 count=1 2>/dev/null | od -An -tx1; echo read",
  ])
  .tty(24, 80);
  let proc = host.spawn(raw).unwrap();
  let mut owner = proc.subscribe(true, Subscriber::Owner);
  let mut text: String = owner
    .past
    .iter()
    .filter_map(|o| {
      if let Output::Stdout(b) = o {
        Some(String::from_utf8_lossy(b).into_owned())
      } else {
        None
      }
    })
    .collect();
  if !text.contains("ready") {
    text.push_str(&read_until(&mut owner.live, "ready").await);
  }

  proc.send(Input::Eof);
  let after = tokio::time::timeout(Duration::from_millis(700), read_until(&mut owner.live, "read"))
    .await
    .unwrap_or_default();
  proc.send(Input::Signal("SIGKILL".into()));

  assert!(!after.contains("04"), "the program read a Ctrl-D: {after:?}");
}

#[cfg(unix)]
#[tokio::test]
async fn end_of_input_ends_a_line_reading_program_on_a_terminal() {
  let host = Host::default();
  let cat = Spec::new(["cat"]).tty(24, 80);
  let proc = host.spawn(cat).unwrap();

  proc.send(Input::Eof);
  let exit = tokio::time::timeout(Duration::from_secs(10), proc.wait())
    .await
    .expect("cat did not see the end of input")
    .expect("wait succeeds");

  assert_eq!(exit.code, Some(0));
}

#[cfg(unix)]
async fn term_seen(term: &str) -> (String, Option<TermFallback>) {
  let host = Host::default();
  let probe = Spec::new(["sh", "-c", "echo \"[$TERM]\""]).tty(24, 80).env("TERM", term);
  let proc = host.spawn(probe).unwrap();
  let (stdout, _, _) = collect(&proc).await;
  (String::from_utf8_lossy(&stdout).trim().to_string(), proc.term_fallback().cloned())
}

#[cfg(unix)]
#[tokio::test]
async fn an_unknown_terminal_type_falls_back_to_xterm_256color() {
  let (seen, fallback) = term_seen("boxide-no-such-terminal").await;

  assert_eq!(seen, "[xterm-256color]");
  assert_eq!(
    fallback,
    Some(TermFallback {
      requested: "boxide-no-such-terminal".into(),
      used: "xterm-256color".into(),
    })
  );
}

#[cfg(unix)]
#[tokio::test]
async fn a_known_terminal_type_is_kept() {
  let (seen, fallback) = term_seen("vt100").await;

  assert_eq!(seen, "[vt100]");
  assert_eq!(fallback, None);
}

#[cfg(unix)]
#[tokio::test]
async fn a_terminal_process_exits_while_a_descendant_in_its_own_session_keeps_the_terminal() {
  let dir = tempfile::tempdir().unwrap();
  let pid_file = dir.path().join("descendant.pid");
  let script = dir.path().join("leave-a-descendant.sh");
  // `setsid(1)` is missing on macOS; perl's POSIX module has setsid(2).
  std::fs::write(
    &script,
    format!(
      "perl -MPOSIX -e 'setsid(); open(my $f, \">\", \"{}\"); print $f $$; close $f; exec \"sleep\", \"600\"' &\nwhile [ ! -s {} ]; do sleep 0.05; done\nexit 3\n",
      pid_file.display(),
      pid_file.display()
    ),
  )
  .unwrap();
  let host = Host::default();
  let leaves = Spec::new(["sh", script.to_str().unwrap()]).tty(24, 80);
  let proc = host.spawn(leaves).unwrap();

  let exit = tokio::time::timeout(Duration::from_secs(5), collect(&proc)).await;
  let descendant: i32 = std::fs::read_to_string(&pid_file).unwrap().trim().parse().unwrap();
  // The descendant is this test's to end; one that is gone already is fine.
  let _ = nix::sys::signal::kill(nix::unistd::Pid::from_raw(descendant), nix::sys::signal::Signal::SIGKILL);

  let (_, _, exit) = exit.expect("the exit was not reported while the descendant held the terminal");
  assert_eq!(exit.code, Some(3));
}

#[cfg(windows)]
#[tokio::test]
async fn windows_conpty_runs_and_exits() {
  let host = Host::new(Duration::from_secs(60));
  let tty = Spec::new(["cmd", "/C", "echo pty-ok"]).tty(24, 80);
  let proc = host.spawn(tty).unwrap();
  let (out, _err, exit) = tokio::time::timeout(Duration::from_secs(10), collect(&proc))
    .await
    .expect("ConPTY process must exit cleanly");
  assert!(
    String::from_utf8_lossy(&out).contains("pty-ok"),
    "pty out: {:?}",
    String::from_utf8_lossy(&out)
  );
  assert_eq!(exit.code, Some(0));
  host.shutdown().await;
}
