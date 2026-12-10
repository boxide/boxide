use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use futures_util::FutureExt;

use super::*;
use crate::exit::ended;

fn exit(code: Option<i32>, signal: &str) -> Exit {
  Exit {
    code,
    signal: signal.into(),
  }
}

fn terminal(rows: u16, cols: u16) -> vt100::Parser {
  vt100::Parser::new(std::num::NonZeroU16::new(rows).unwrap(), std::num::NonZeroU16::new(cols).unwrap(), 0)
}

fn terminal_proc(rows: u16, cols: u16) -> (Arc<Proc>, Ends) {
  let tty = Spec::new(["writer"]).tty(rows, cols);
  Proc::new(&tty, -1, true, None)
}

fn emit_now(proc: &Proc, text: &str) {
  tokio::task::coop::unconstrained(proc.emit(Output::Stdout(Bytes::from(text.to_string()))))
    .now_or_never()
    .unwrap_or_else(|| panic!("a subscriber held the program back at {text:?}"));
}

fn next_now(subscription: &mut Subscription) -> Option<Bytes> {
  match tokio::task::coop::unconstrained(subscription.live.recv()).now_or_never() {
    None => None,
    Some(Ok(Output::Stdout(bytes))) => Some(bytes),
    Some(other) => panic!("the subscriber got {other:?}"),
  }
}

#[test]
fn a_process_terminated_where_signals_terminate_reports_the_signal() {
  assert_eq!(ended(exit(Some(1), ""), Some("SIGTERM"), true), exit(None, "SIGTERM"));
}

#[test]
fn a_terminated_exit_is_kept_as_it_is_where_signals_are_delivered() {
  assert_eq!(ended(exit(None, "SIGTERM"), Some("SIGTERM"), false), exit(None, "SIGTERM"));
  assert_eq!(ended(exit(Some(1), ""), Some("SIGTERM"), false), exit(Some(1), ""));
}

#[test]
fn an_exit_other_than_terminations_is_the_programs_own() {
  assert_eq!(ended(exit(Some(0), ""), Some("SIGTERM"), true), exit(Some(0), ""));
  assert_eq!(ended(exit(Some(1), ""), None, true), exit(Some(1), ""));
}

#[tokio::test]
async fn a_viewer_that_stops_reading_holds_back_neither_the_process_nor_its_owner() {
  const EVENTS: usize = 200;
  let (proc, ends) = Proc::new(&Spec::new(["writer"]), -1, false, None);
  let mut owner = proc.subscribe(true, Subscriber::Owner);
  let mut idle = proc.subscribe(true, Subscriber::Viewer);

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
  let exit_status = exit(Some(0), "");
  tokio::task::coop::unconstrained(proc.finish(&ends.exit, exit_status.clone()))
    .now_or_never()
    .expect("a viewer that stopped reading held the exit back");

  match owner.live.try_recv() {
    Ok(Output::Exit(got)) => assert_eq!(got, exit_status),
    other => panic!("the owner did not get the exit: {other:?}"),
  }
  assert!(idle.fell_behind());
  loop {
    match idle.live.try_recv() {
      Ok(_) => {}
      Err(TryRecvError::FellBehind) => break,
      Err(other) => panic!("expected FellBehind, got {other:?}"),
    }
  }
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
  const BURST: usize = 200;
  let (proc, _ends) = terminal_proc(6, 30);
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
        Err(TryRecvError::Empty) => break,
        Err(TryRecvError::Closed | TryRecvError::FellBehind) => panic!("the viewer was dropped"),
      }
    }
  };

  for i in 0..BURST {
    write(&format!("\x1b[2;1Hburst {i}"));
  }
  write("\x1b[3;1Hburst done");
  read(&mut client, 1);
  assert!(!client.screen().contents().contains("burst done"), "{}", client.screen().contents());
  write("\x1b[4;1Hfinal");
  read(&mut client, usize::MAX);

  assert!(!viewer.fell_behind());
  assert_eq!(client.screen().contents(), program.screen().contents());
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
      Err(TryRecvError::Empty) => break,
      Err(TryRecvError::Closed | TryRecvError::FellBehind) => panic!("the viewer was dropped"),
    }
  }

  assert_eq!(client.screen().contents(), program.screen().contents());
  assert!(client.screen().bracketed_paste(), "the viewer missed the mode the skipped output turned on");
}

#[tokio::test]
async fn bounded_input_queue_applies_backpressure_until_drained() {
  let (proc, mut ends) = terminal_proc(24, 80);
  for i in 0..64u8 {
    proc.send_input(Input::Stdin(vec![i])).await.expect("enqueue within capacity");
  }
  let blocked = tokio::time::timeout(Duration::from_millis(50), proc.send_input(Input::Stdin(vec![64]))).await;
  assert!(blocked.is_err(), "send_input must apply backpressure when the 64-item queue is full");

  let first = ends.input.recv().await.expect("first queued input");
  assert!(matches!(first, Input::Stdin(ref b) if b == &[0]));
  tokio::time::timeout(Duration::from_millis(50), proc.send_input(Input::Stdin(vec![64])))
    .await
    .expect("send_input must resume once capacity is freed")
    .expect("enqueue after drain");
}

#[tokio::test]
async fn proc_title_and_program_status_track_osc_and_prune_on_exit() {
  use crate::program_status::{BlockedKind, ProgramState};

  let (proc, ends) = terminal_proc(24, 80);
  assert_eq!(proc.title(), None);
  assert!(proc.program_status().is_empty());

  emit_now(&proc, "\x1b]2;my-editor\x07\x1b]7501;state=blocked:kind=auth:id=login:app=cli\x1b\\\x1b]7501;state=done:id=init\x1b\\");
  assert_eq!(proc.title().as_deref(), Some("my-editor"));
  let statuses = proc.program_status();
  assert_eq!(statuses.len(), 2);
  assert_eq!(statuses[0].state, ProgramState::Blocked);
  assert_eq!(statuses[0].kind, Some(BlockedKind::Auth));
  assert_eq!(statuses[1].state, ProgramState::Done);

  // Process exit prunes Working and Blocked while keeping Done and Error.
  proc.finish(&ends.exit, exit(Some(0), "")).await;
  let after_exit = proc.program_status();
  assert_eq!(after_exit.len(), 1);
  assert_eq!(after_exit[0].id.as_deref(), Some("init"));
  assert_eq!(after_exit[0].state, ProgramState::Done);

  // Pipe processes have no terminal model and return None / empty.
  let (pipe_proc, _pipe_ends) = Proc::new(&Spec::new(["cat"]), -1, false, None);
  assert_eq!(pipe_proc.title(), None);
  assert!(pipe_proc.program_status().is_empty());
}

#[tokio::test]
async fn osc_7501_query_response_is_sent_only_when_detached() {
  use crate::program_status::QUERY_RESPONSE;

  let (proc, mut ends) = terminal_proc(24, 80);

  // Detached (no interactive client): host answers OSC 7501;? immediately.
  emit_now(&proc, "\x1b]7501;?\x1b\\");
  let reply = ends.input.try_recv().expect("detached query response");
  assert!(matches!(reply, Input::Stdin(ref b) if b == QUERY_RESPONSE));

  // Attached writable client: host holds the answer while the client is present.
  let client = proc.join(Some((24, 80)), false);
  emit_now(&proc, "\x1b]7501;?\x1b\\");
  assert!(ends.input.try_recv().is_err(), "attached client should answer queries itself");

  // Dropping the client before it types flushes the buffered answer.
  drop(client);
  let flushed = ends.input.try_recv().expect("flushed query response after detach");
  assert!(matches!(flushed, Input::Stdin(ref b) if b == QUERY_RESPONSE));
}

#[tokio::test]
async fn last_activity_ms_updates_on_output_and_stdin() {
  let (proc, mut ends) = terminal_proc(24, 80);
  let started = proc.started_at_ms();
  assert_eq!(proc.last_activity_ms(), started);

  tokio::time::sleep(Duration::from_millis(5)).await;
  proc.emit(Output::Stdout(Bytes::from_static(b"out"))).await;
  let after_stdout = proc.last_activity_ms();
  assert!(after_stdout > started, "expected stdout to advance last_activity_ms");

  tokio::time::sleep(Duration::from_millis(5)).await;
  proc.send(Input::Stdin(b"a".to_vec()));
  let after_send = proc.last_activity_ms();
  assert!(after_send > after_stdout, "expected Proc::send stdin to advance last_activity_ms");

  tokio::time::sleep(Duration::from_millis(5)).await;
  proc.send_input(Input::Stdin(b"b".to_vec())).await.unwrap();
  let after_send_input = proc.last_activity_ms();
  assert!(after_send_input > after_send, "expected Proc::send_input stdin to advance last_activity_ms");

  let client = proc.join(Some((24, 80)), false);
  tokio::time::sleep(Duration::from_millis(5)).await;
  client.send(Input::Stdin(b"c".to_vec())).await.unwrap();
  let after_client_send = proc.last_activity_ms();
  assert!(after_client_send > after_send_input, "expected Client::send stdin to advance last_activity_ms");

  // Drain input channel so `ends` is exercised cleanly.
  while ends.input.try_recv().is_ok() {}
}
