mod common;

#[cfg(unix)]
use std::time::Duration;

#[cfg(unix)]
use boxide_exec::{Host, Input, Live, Output, Spec, Subscriber};

#[cfg(unix)]
use common::terminal;

/// Feeds `live` into `screen` until its contents include `marker`.
#[cfg(unix)]
async fn render_until(live: &mut Live, screen: &mut vt100::Parser, marker: &str) {
  while !screen.screen().contents().contains(marker) {
    match live.recv().await {
      Ok(Output::Stdout(bytes)) => screen.process(&bytes),
      Ok(_) => {}
      Err(err) => panic!("the subscription ended before {marker:?} was drawn: {err}"),
    }
  }
}

/// A program that enters the alternate screen, then draws more than the
/// replay buffer holds with cursor moves, and waits.
#[cfg(unix)]
const FULL_SCREEN: &str = r#"printf '\033[?1049h\033[2J\033[1;1HTITLE\033[?2004h'
yes "$(printf '\033[5;1Hfiller')" | head -c 400000
printf '\033[5;1Hframe drawn\033[3;7H'
sleep 30"#;

#[cfg(unix)]
#[tokio::test]
async fn a_client_attaching_to_a_full_screen_program_sees_the_programs_screen() {
  let host = Host::default();
  let tty = Spec::new(["sh", "-c", FULL_SCREEN]).tty(12, 50);
  let proc = host.spawn(tty).unwrap();
  let mut owner = proc.subscribe(true, Subscriber::Owner);
  let mut program = terminal(12, 50);
  for event in std::mem::take(&mut owner.past) {
    if let Output::Stdout(bytes) = event {
      program.process(&bytes);
    }
  }
  tokio::time::timeout(Duration::from_secs(20), render_until(&mut owner.live, &mut program, "frame drawn"))
    .await
    .expect("full screen program rendered frame");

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
