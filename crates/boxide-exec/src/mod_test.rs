// Most tests here run Unix programs and are `cfg(unix)`; on Windows the
// helpers only they use are left unused.
#![cfg_attr(not(unix), allow(dead_code, unused_imports))]

use std::collections::{BTreeSet, VecDeque};
use std::time::Duration;

use super::*;

fn spec(argv: &[&str]) -> Spec {
  Spec {
    argv: argv.iter().map(|a| a.to_string()).collect(),
    ..Spec::default()
  }
}

/// Every output event of `proc`, replayed, until its exit.
async fn collect(proc: &Proc) -> (Vec<u8>, Vec<u8>, Exit) {
  let Subscription { past, mut live, .. } = proc.subscribe(true, Subscriber::Owner);
  let mut stdout = Vec::new();
  let mut stderr = Vec::new();
  let mut events = past.into_iter().collect::<VecDeque<_>>();
  loop {
    let event = match events.pop_front() {
      Some(event) => event,
      None => live.recv().await.expect("the process exits"),
    };
    match event {
      Output::Stdout(b) => stdout.extend_from_slice(&b),
      Output::Stderr(b) => stderr.extend_from_slice(&b),
      Output::Exit(exit) => return (stdout, stderr, exit),
    }
  }
}

#[cfg(unix)]
#[tokio::test]
async fn pipes_keep_stdout_and_stderr_apart_and_return_the_exit_code() {
  let host = Host::default();
  let proc = host.spawn(spec(&["sh", "-c", "echo out; echo err >&2; exit 3"])).unwrap();

  let (stdout, stderr, exit) = collect(&proc).await;

  assert_eq!(stdout, b"out\n");
  assert_eq!(stderr, b"err\n");
  assert_eq!(
    exit,
    Exit {
      code: Some(3),
      signal: String::new()
    }
  );
  assert!(!proc.tty);
}

#[cfg(unix)]
#[tokio::test]
async fn a_client_attaching_after_the_exit_gets_the_output_replayed() {
  let host = Host::default();
  let proc = host.spawn(spec(&["sh", "-c", "echo one; echo two"])).unwrap();
  proc.wait().await;

  let attached = host.get(&proc.id).expect("a finished process can be attached");
  let (stdout, _, exit) = collect(&attached).await;

  assert_eq!(stdout, b"one\ntwo\n");
  assert_eq!(exit.code, Some(0));
}

#[cfg(unix)]
#[tokio::test]
async fn stdin_reaches_the_process_and_eof_closes_it() {
  let host = Host::default();
  let proc = host.spawn(spec(&["cat"])).unwrap();

  proc.send(Input::Stdin(b"hello\n".to_vec()));
  proc.send(Input::Eof);
  let (stdout, _, exit) = collect(&proc).await;

  assert_eq!(stdout, b"hello\n");
  assert_eq!(exit.code, Some(0));
}

#[cfg(unix)]
#[tokio::test]
async fn a_signal_by_name_ends_the_process_with_that_signal() {
  let host = Host::default();
  let proc = host.spawn(spec(&["sleep", "30"])).unwrap();

  proc.send(Input::Signal("SIGTERM".into()));
  let exit = proc.wait().await;

  assert_eq!(
    exit,
    Exit {
      code: None,
      signal: "SIGTERM".into()
    }
  );
}

#[cfg(unix)]
#[tokio::test]
async fn a_piped_child_dies_of_sigint_although_the_host_ignores_it() {
  use nix::sys::signal::{SigHandler, Signal, signal};
  // SAFETY: installs `SIG_IGN`, no handler code runs. It is process-wide, so
  // the previous disposition is restored before the test asserts.
  let previous = unsafe { signal(Signal::SIGINT, SigHandler::SigIgn) }.unwrap();
  let host = Host::default();
  let spawned = host.spawn(spec(&["sleep", "30"]));
  // SAFETY: restores the disposition saved above.
  unsafe { signal(Signal::SIGINT, previous) }.unwrap();
  let proc = spawned.unwrap();

  proc.send(Input::Signal("SIGINT".into()));
  let exit = tokio::time::timeout(Duration::from_secs(5), proc.wait()).await;
  if exit.is_err() {
    proc.send(Input::Signal("SIGKILL".into()));
  }

  assert_eq!(
    exit.expect("the child ends on SIGINT"),
    Exit {
      code: None,
      signal: "SIGINT".into()
    }
  );
}

#[cfg(unix)]
#[tokio::test]
async fn a_terminal_process_sees_a_terminal_and_its_signal_death() {
  let host = Host::default();
  let mut terminal = spec(&[
    "sh",
    "-c",
    "test -t 0 && test -t 1 && echo tty; kill -INT $$",
  ]);
  terminal.tty = Some((24, 80));
  let proc = host.spawn(terminal).unwrap();

  let (stdout, _, exit) = collect(&proc).await;

  assert!(proc.tty);
  assert!(String::from_utf8_lossy(&stdout).contains("tty"), "{stdout:?}");
  assert_eq!(exit.signal, "SIGINT");
}

#[tokio::test]
async fn a_missing_program_cannot_start() {
  let host = Host::default();

  let error = host.spawn(spec(&["/nonexistent/boxide-test-command"])).err().expect("the program is missing");

  assert!(matches!(error, Error::Start { .. }), "{error:?}");
  assert!(error.to_string().starts_with("cannot start /nonexistent/boxide-test-command"), "{error}");
  assert!(host.list().is_empty());
}

fn exit(code: Option<i32>, signal: &str) -> Exit {
  Exit {
    code,
    signal: signal.into(),
  }
}

#[test]
fn a_process_terminated_where_signals_terminate_reports_the_signal() {
  assert_eq!(proc::ended(exit(Some(1), ""), Some("SIGTERM"), true), exit(None, "SIGTERM"));
}

#[test]
fn a_terminated_exit_is_kept_as_it_is_where_signals_are_delivered() {
  assert_eq!(proc::ended(exit(None, "SIGTERM"), Some("SIGTERM"), false), exit(None, "SIGTERM"));
  assert_eq!(proc::ended(exit(Some(1), ""), Some("SIGTERM"), false), exit(Some(1), ""));
}

#[test]
fn an_exit_other_than_terminations_is_the_programs_own() {
  // The program exited on its own before the termination took effect.
  assert_eq!(proc::ended(exit(Some(0), ""), Some("SIGTERM"), true), exit(Some(0), ""));
  assert_eq!(proc::ended(exit(Some(1), ""), None, true), exit(Some(1), ""));
}

#[tokio::test]
async fn a_missing_working_directory_is_named_instead_of_the_program() {
  let host = Host::default();
  let dir = tempfile::tempdir().unwrap();
  let missing = dir.path().join("boxide-missing-dir");
  let mut command = spec(&["sh", "-c", "true"]);
  command.cwd = missing.display().to_string();

  let error = host.spawn(command).err().expect("the directory is missing");

  assert!(matches!(error, Error::WorkingDirectory { .. }), "{error:?}");
  assert_eq!(error.to_string(), format!("cannot start sh: working directory {} does not exist", missing.display()));
  assert!(host.list().is_empty());
}

#[tokio::test]
async fn a_working_directory_that_is_a_file_is_named_on_a_terminal_too() {
  let host = Host::default();
  let file = tempfile::NamedTempFile::new().unwrap();
  let mut command = spec(&["sh", "-c", "true"]);
  command.cwd = file.path().display().to_string();
  command.tty = Some((24, 80));

  let error = host.spawn(command).err().expect("the directory is a file");

  assert_eq!(error.to_string(), format!("cannot start sh: working directory {} is not a directory", file.path().display()));
}

#[cfg(unix)]
#[tokio::test]
async fn a_finished_process_is_listed_until_its_retention_runs_out() {
  let host = Host::new(Duration::from_millis(300));
  let finished = host.spawn(spec(&["true"])).unwrap();
  let running = host.spawn(spec(&["sleep", "30"])).unwrap();
  finished.wait().await;

  let listed: BTreeSet<_> = host.list().iter().map(|p| p.id.clone()).collect();
  assert_eq!(listed, BTreeSet::from([finished.id.clone(), running.id.clone()]), "a process that just finished is still listed");

  tokio::time::sleep(Duration::from_millis(400)).await;
  let listed: BTreeSet<_> = host.list().iter().map(|p| p.id.clone()).collect();
  assert_eq!(listed, BTreeSet::from([running.id.clone()]), "the finished process expired; the running one stays");
  assert!(host.get(&finished.id).is_none());

  running.send(Input::Signal("SIGKILL".into()));
}

#[cfg(unix)]
#[tokio::test]
async fn shutdown_kills_running_processes_and_refuses_new_ones() {
  let host = Host::default();
  let proc = host.spawn(spec(&["sleep", "30"])).unwrap();

  tokio::time::timeout(Duration::from_secs(10), host.shutdown()).await.expect("shutdown waits for the host's tasks");

  assert_eq!(proc.exit().map(|e| e.signal), Some("SIGKILL".into()));
  assert!(matches!(host.spawn(spec(&["true"])), Err(Error::ShuttingDown)));
}

#[cfg(unix)]
#[tokio::test]
async fn capacity_reject_and_release_on_exit() {
  let host = Host::default();
  let cap = Capacity {
    key: "pool-1".into(),
    max_procs: 1,
    on_full: OnFull::Reject,
  };
  let first = host.spawn_with_capacity(spec(&["sleep", "30"]), Some(cap.clone())).await.unwrap();
  let rejected = host.spawn_with_capacity(spec(&["true"]), Some(cap.clone())).await;
  assert!(matches!(rejected, Err(Error::Full)));

  first.send(Input::Signal("SIGKILL".into()));
  first.wait().await;
  // Wait briefly for the permit-reaping task to drop the permit.
  tokio::time::sleep(Duration::from_millis(50)).await;

  let second = host.spawn_with_capacity(spec(&["true"]), Some(cap)).await.expect("slot freed after first process exited");
  second.wait().await;
}

#[tokio::test]
async fn a_viewer_that_stops_reading_holds_back_neither_the_process_nor_its_owner() {
  use futures_util::FutureExt;
  const EVENTS: usize = 200;
  let (proc, ends) = Proc::new(&spec(&["writer"]), -1, false, None);
  let mut owner = proc.subscribe(true, Subscriber::Owner);
  let idle = proc.subscribe(true, Subscriber::Viewer);

  for i in 0..EVENTS {
    let line = format!("line {i}\n");
    tokio::task::coop::unconstrained(proc.emit(Output::Stdout(Bytes::from(line.clone()))))
      .now_or_never()
      .unwrap_or_else(|| panic!("a viewer that stopped reading held the process back at event {i}"));
    match owner.live.try_recv() {
      Ok(Output::Stdout(bytes)) => assert_eq!(bytes, line.as_bytes(), "the owner's event {i}"),
      other => panic!("the owner did not get event {i}: {other:?}"),
    }
  }
  let exit = Exit {
    code: Some(0),
    signal: String::new(),
  };
  tokio::task::coop::unconstrained(proc.finish(&ends.exit, exit.clone()))
    .now_or_never()
    .expect("a viewer that stopped reading held the exit back");

  match owner.live.try_recv() {
    Ok(Output::Exit(got)) => assert_eq!(got, exit),
    other => panic!("the owner did not get the exit: {other:?}"),
  }
  assert!(idle.fell_behind());
}

/// Reads `live` until its text contains `marker`, and returns all of it.
async fn read_until(live: &mut Live, marker: &str) -> String {
  let mut text = String::new();
  while !text.contains(marker) {
    match live.recv().await {
      Some(Output::Stdout(bytes)) => text.push_str(&String::from_utf8_lossy(&bytes)),
      Some(_) => {}
      None => break,
    }
  }
  text
}

#[cfg(unix)]
#[tokio::test]
async fn end_of_input_reaches_a_raw_mode_program_as_nothing() {
  let host = Host::default();
  let mut raw = spec(&[
    "sh",
    "-c",
    "stty raw -echo; echo ready; dd bs=1 count=1 2>/dev/null | od -An -tx1; echo read",
  ]);
  raw.tty = Some((24, 80));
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
  let after = tokio::time::timeout(Duration::from_millis(700), read_until(&mut owner.live, "read")).await.unwrap_or_default();
  proc.send(Input::Signal("SIGKILL".into()));

  assert!(!after.contains("04"), "the program read a Ctrl-D: {after:?}");
}

#[cfg(unix)]
#[tokio::test]
async fn end_of_input_ends_a_line_reading_program_on_a_terminal() {
  let host = Host::default();
  let mut cat = spec(&["cat"]);
  cat.tty = Some((24, 80));
  let proc = host.spawn(cat).unwrap();

  proc.send(Input::Eof);
  let exit = tokio::time::timeout(Duration::from_secs(10), proc.wait()).await.expect("cat did not see the end of input");

  assert_eq!(exit.code, Some(0));
}

/// The `TERM` a terminal process with `term` in its environment sees, and
/// what the process records about it.
#[cfg(unix)]
async fn term_seen(term: &str) -> (String, Option<TermFallback>) {
  let host = Host::default();
  let mut probe = spec(&["sh", "-c", "echo \"[$TERM]\""]);
  probe.tty = Some((24, 80));
  probe.env = vec![("TERM".into(), term.into())];
  let proc = host.spawn(probe).unwrap();
  let (stdout, _, _) = collect(&proc).await;
  (String::from_utf8_lossy(&stdout).trim().to_string(), proc.term_fallback.clone())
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
      used: "xterm-256color".into()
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
  let mut leaves = spec(&["sh", script.to_str().unwrap()]);
  leaves.tty = Some((24, 80));
  let proc = host.spawn(leaves).unwrap();

  let exit = tokio::time::timeout(Duration::from_secs(5), collect(&proc)).await;
  let descendant: i32 = std::fs::read_to_string(&pid_file).unwrap().trim().parse().unwrap();
  // The descendant is this test's to end; one that is gone already is fine.
  let _ = nix::sys::signal::kill(nix::unistd::Pid::from_raw(descendant), nix::sys::signal::Signal::SIGKILL);

  let (_, _, exit) = exit.expect("the exit was not reported while the descendant held the terminal");
  assert_eq!(exit.code, Some(3));
}

/// A terminal of `rows` by `cols` that shows what a client receives.
fn terminal(rows: u16, cols: u16) -> vt100::Parser {
  vt100::Parser::new(std::num::NonZeroU16::new(rows).unwrap(), std::num::NonZeroU16::new(cols).unwrap(), 0)
}

/// Feeds `live` into `screen` until its contents include `marker`.
async fn render_until(live: &mut Live, screen: &mut vt100::Parser, marker: &str) {
  while !screen.screen().contents().contains(marker) {
    match live.recv().await {
      Some(Output::Stdout(bytes)) => screen.process(&bytes),
      Some(_) => {}
      None => panic!("the subscription ended before {marker:?} was drawn"),
    }
  }
}

/// A program that enters the alternate screen, then draws more than the
/// replay buffer holds with cursor moves, and waits.
const FULL_SCREEN: &str = r#"printf '\033[?1049h\033[2J\033[1;1HTITLE\033[?2004h'
yes "$(printf '\033[5;1Hfiller')" | head -c 400000
printf '\033[5;1Hframe drawn\033[3;7H'
sleep 30"#;

#[cfg(unix)]
#[tokio::test]
async fn a_client_attaching_to_a_full_screen_program_sees_the_programs_screen() {
  let host = Host::default();
  let mut tty = spec(&["sh", "-c", FULL_SCREEN]);
  tty.tty = Some((12, 50));
  let proc = host.spawn(tty).unwrap();
  let mut owner = proc.subscribe(true, Subscriber::Owner);
  let mut program = terminal(12, 50);
  for event in std::mem::take(&mut owner.past) {
    if let Output::Stdout(bytes) = event {
      program.process(&bytes);
    }
  }
  tokio::time::timeout(Duration::from_secs(20), render_until(&mut owner.live, &mut program, "frame drawn")).await.unwrap();

  let attached = proc.subscribe(true, Subscriber::Viewer);
  let mut client = terminal(12, 50);
  client.process(b"the client's own prompt$ ");
  for event in attached.past {
    if let Output::Stdout(bytes) = event {
      client.process(&bytes);
    }
  }

  assert_eq!(client.screen().contents(), program.screen().contents());
  assert!(client.screen().alternate_screen());
  assert!(client.screen().bracketed_paste());
  assert_eq!(client.screen().cursor_position(), program.screen().cursor_position());
  proc.send(Input::Signal("SIGKILL".into()));
}

#[tokio::test]
async fn a_client_attaching_before_the_program_writes_keeps_its_screen() {
  let (proc, _ends) = terminal_proc(6, 30);
  let mut attached = proc.subscribe(true, Subscriber::Viewer);
  let mut client = terminal(6, 30);
  client.process(b"the client's own prompt$ ");
  for event in std::mem::take(&mut attached.past) {
    if let Output::Stdout(bytes) = event {
      client.process(&bytes);
    }
  }
  assert_eq!(client.screen().contents(), "the client's own prompt$ ");

  emit_now(&proc, "hello");
  assert_eq!(next_now(&mut attached).expect("the program's output"), "hello".as_bytes());

  // Once the program has written, a client that attaches gets its screen.
  let later = proc.subscribe(true, Subscriber::Viewer);
  let mut other = terminal(6, 30);
  other.process(b"another prompt$ ");
  for event in later.past {
    if let Output::Stdout(bytes) = event {
      other.process(&bytes);
    }
  }
  assert_eq!(other.screen().contents(), "hello");
}

#[tokio::test]
async fn a_terminal_viewer_that_falls_behind_is_redrawn_not_dropped() {
  use futures_util::FutureExt;
  const BURST: usize = 200;
  let mut tty = spec(&["writer"]);
  tty.tty = Some((6, 30));
  let (proc, _ends) = Proc::new(&tty, -1, true, None);
  let mut owner = proc.subscribe(true, Subscriber::Owner);
  let mut viewer = proc.subscribe(true, Subscriber::Viewer);
  let mut program = terminal(6, 30);
  let mut write = |text: &str| {
    tokio::task::coop::unconstrained(proc.emit(Output::Stdout(Bytes::from(text.to_string()))))
      .now_or_never()
      .unwrap_or_else(|| panic!("the viewer held the program back at {text:?}"));
    match owner.live.try_recv() {
      Ok(Output::Stdout(bytes)) => program.process(&bytes),
      other => panic!("the owner did not get {text:?}: {other:?}"),
    }
  };
  let mut client = terminal(6, 30);
  let mut read = |client: &mut vt100::Parser, limit: usize| {
    for _ in 0..limit {
      match viewer.live.try_recv() {
        Ok(Output::Stdout(bytes)) => client.process(&bytes),
        Ok(other) => panic!("the viewer got {other:?}"),
        Err(tokio::sync::mpsc::error::TryRecvError::Empty) => break,
        Err(tokio::sync::mpsc::error::TryRecvError::Disconnected) => panic!("the viewer was dropped"),
      }
    }
  };

  for i in 0..BURST {
    write(&format!("\x1b[2;1Hburst {i}"));
  }
  write("\x1b[3;1Hburst done");
  // The viewer reads one event, which makes room in its queue, so the next
  // output finds room for the pending redraw before the queue is empty.
  read(&mut client, 1);
  // The viewer skipped output it had no room for.
  assert!(!client.screen().contents().contains("burst done"), "{}", client.screen().contents());
  write("\x1b[4;1Hfinal");
  read(&mut client, usize::MAX);

  assert!(!viewer.fell_behind());
  assert_eq!(client.screen().contents(), program.screen().contents());
}

/// A terminal process with no process behind it, whose output a test feeds
/// to the fan-out itself.
fn terminal_proc(rows: u16, cols: u16) -> (Arc<Proc>, proc::Ends) {
  let mut tty = spec(&["writer"]);
  tty.tty = Some((rows, cols));
  Proc::new(&tty, -1, true, None)
}

/// Writes `text` as the program would, through the fan-out, and fails if
/// anything holds the program back.
fn emit_now(proc: &Proc, text: &str) {
  use futures_util::FutureExt;
  tokio::task::coop::unconstrained(proc.emit(Output::Stdout(Bytes::from(text.to_string()))))
    .now_or_never()
    .unwrap_or_else(|| panic!("a subscriber held the program back at {text:?}"));
}

/// The next output of `subscription` that `recv` gives without waiting; `None`
/// when it would wait.
fn next_now(subscription: &mut Subscription) -> Option<Bytes> {
  use futures_util::FutureExt;
  match tokio::task::coop::unconstrained(subscription.live.recv()).now_or_never() {
    None => None,
    Some(Some(Output::Stdout(bytes))) => Some(bytes),
    Some(other) => panic!("the subscriber got {other:?}"),
  }
}

#[tokio::test]
async fn a_lagging_viewer_is_redrawn_when_it_catches_up_although_the_program_stays_quiet() {
  const BURST: usize = 200;
  let (proc, _ends) = terminal_proc(6, 30);
  let mut owner = proc.subscribe(true, Subscriber::Owner);
  let mut reading = proc.subscribe(true, Subscriber::Viewer);
  let mut lagging = proc.subscribe(true, Subscriber::Viewer);
  let mut program = terminal(6, 30);
  let mut beside = terminal(6, 30);

  for i in 0..BURST {
    let text = format!("\x1b[2;1Hburst {i}\x1b[{};1Hrow {i}", 3 + i % 3);
    emit_now(&proc, &text);
    // The starting client and a viewer that keeps up get every event, in
    // order, while the lagging viewer reads nothing.
    match owner.live.try_recv() {
      Ok(Output::Stdout(bytes)) => {
        assert_eq!(bytes, text.as_bytes(), "the owner's event {i}");
        program.process(&bytes);
      }
      other => panic!("the owner did not get event {i}: {other:?}"),
    }
    let bytes = next_now(&mut reading).unwrap_or_else(|| panic!("the reading viewer did not get event {i}"));
    assert_eq!(bytes, text.as_bytes(), "the reading viewer's event {i}");
    beside.process(&bytes);
  }

  // The program stays quiet; the lagging viewer reads what it has.
  let mut client = terminal(6, 30);
  let mut received = 0;
  while let Some(bytes) = next_now(&mut lagging) {
    client.process(&bytes);
    received += 1;
    assert!(received <= BURST, "the lagging viewer kept receiving");
  }

  assert!(received < BURST, "the viewer did not fall behind: it got {received} events");
  assert!(!lagging.fell_behind());
  assert_eq!(client.screen().contents(), program.screen().contents());
  assert_eq!(client.screen().cursor_position(), program.screen().cursor_position());
  assert_eq!(beside.screen().contents(), program.screen().contents());
  // One redraw: after it the viewer waits for output again, and gets it.
  assert!(next_now(&mut lagging).is_none());
  emit_now(&proc, "\x1b[6;1Hafter");
  assert_eq!(next_now(&mut lagging).expect("live output follows the redraw"), "\x1b[6;1Hafter".as_bytes());
}

#[tokio::test]
async fn a_lagging_viewer_is_redrawn_although_the_skipped_output_left_the_text_unchanged() {
  const BURST: usize = 200;
  let (proc, _ends) = terminal_proc(6, 30);
  let mut lagging = proc.subscribe(true, Subscriber::Viewer);
  let mut program = terminal(6, 30);
  for _ in 0..BURST {
    emit_now(&proc, "\x1b[1;1Hsame");
    program.process(b"\x1b[1;1Hsame");
  }
  emit_now(&proc, "\x1b[?2004h");
  program.process(b"\x1b[?2004h");

  let mut client = terminal(6, 30);
  loop {
    match lagging.live.try_recv() {
      Ok(Output::Stdout(bytes)) => client.process(&bytes),
      Ok(other) => panic!("the viewer got {other:?}"),
      Err(tokio::sync::mpsc::error::TryRecvError::Empty) => break,
      Err(tokio::sync::mpsc::error::TryRecvError::Disconnected) => panic!("the viewer was dropped"),
    }
  }

  assert_eq!(client.screen().contents(), program.screen().contents());
  assert!(client.screen().bracketed_paste(), "the viewer missed the mode the skipped output turned on");
}

#[tokio::test]
async fn bounded_input_queue_applies_backpressure_until_drained() {
  let (proc, mut ends) = terminal_proc(24, 80);
  // Fill all 64 slots of the bounded input channel.
  for i in 0..64u8 {
    proc.send_input(Input::Stdin(vec![i])).await;
  }
  // The 65th send must wait instead of growing unboundedly in memory.
  let blocked = tokio::time::timeout(Duration::from_millis(50), proc.send_input(Input::Stdin(vec![64]))).await;
  assert!(blocked.is_err(), "send_input must apply backpressure when the 64-item queue is full");

  // Draining one item frees room for the next send to complete.
  let first = ends.input.recv().await.expect("first queued input");
  assert!(matches!(first, Input::Stdin(ref b) if b == &[0]));
  tokio::time::timeout(Duration::from_millis(50), proc.send_input(Input::Stdin(vec![64])))
    .await
    .expect("send_input must resume once capacity is freed");
}

#[cfg(windows)]
#[tokio::test]
async fn windows_pipes_capture_stdout_and_stderr() {
  let host = Host::new(Duration::from_secs(60));
  let proc = host.spawn(spec(&["cmd", "/C", "echo hello-out& echo hello-err 1>&2"])).unwrap();
  let (out, err, exit) = collect(&proc).await;
  assert!(String::from_utf8_lossy(&out).contains("hello-out"), "stdout: {:?}", String::from_utf8_lossy(&out));
  assert!(String::from_utf8_lossy(&err).contains("hello-err"), "stderr: {:?}", String::from_utf8_lossy(&err));
  assert_eq!(
    exit,
    Exit {
      code: Some(0),
      signal: String::new(),
    }
  );
  host.shutdown().await;
}

#[cfg(windows)]
#[tokio::test]
async fn windows_job_object_terminates_process_tree() {
  let host = Host::new(Duration::from_secs(60));
  // Spawns a child `ping.exe` under `cmd.exe`; terminating the JobObject must
  // kill both promptly without waiting 30 seconds for `ping.exe`.
  let proc = host.spawn(spec(&["cmd", "/C", "ping -n 30 127.0.0.1 >nul"])).unwrap();
  tokio::time::sleep(Duration::from_millis(200)).await;
  proc.send(Input::Signal("SIGTERM".into()));
  let exit = tokio::time::timeout(Duration::from_secs(5), proc.wait())
    .await
    .expect("JobObject termination must end the entire process tree promptly");
  assert_eq!(exit.signal, "SIGTERM");
  host.shutdown().await;
}

#[cfg(windows)]
#[tokio::test]
async fn windows_conpty_runs_and_exits() {
  let host = Host::new(Duration::from_secs(60));
  let mut tty = spec(&["cmd", "/C", "echo pty-ok"]);
  tty.tty = Some((24, 80));
  let proc = host.spawn(tty).unwrap();
  let (out, _err, exit) = tokio::time::timeout(Duration::from_secs(10), collect(&proc))
    .await
    .expect("ConPTY process must exit cleanly");
  assert!(String::from_utf8_lossy(&out).contains("pty-ok"), "pty out: {:?}", String::from_utf8_lossy(&out));
  assert_eq!(exit.code, Some(0));
  host.shutdown().await;
}
