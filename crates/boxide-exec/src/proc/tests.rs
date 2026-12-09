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
  vt100::Parser::new(
    std::num::NonZeroU16::new(rows).unwrap(),
    std::num::NonZeroU16::new(cols).unwrap(),
    0,
  )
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
