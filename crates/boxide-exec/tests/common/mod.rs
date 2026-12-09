#![allow(dead_code)]

use std::collections::VecDeque;

use boxide_exec::{Exit, Live, Output, Proc, Subscriber, Subscription};

/// Every output event of `proc`, replayed, until its exit.
pub async fn collect(proc: &Proc) -> (Vec<u8>, Vec<u8>, Exit) {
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
      _ => {}
    }
  }
}

/// Reads `live` until its text contains `marker`, and returns all of it.
///
/// Panics if the subscription ends before `marker` is observed.
pub async fn read_until(live: &mut Live, marker: &str) -> String {
  let mut text = String::new();
  while !text.contains(marker) {
    match live.recv().await {
      Ok(Output::Stdout(bytes)) => text.push_str(&String::from_utf8_lossy(&bytes)),
      Ok(_) => {}
      Err(err) => panic!("subscription ended before {marker:?} was observed: {err}"),
    }
  }
  text
}

/// A terminal of `rows` by `cols` that shows what a client receives.
pub fn terminal(rows: u16, cols: u16) -> vt100::Parser {
  vt100::Parser::new(
    std::num::NonZeroU16::new(rows).expect("rows > 0"),
    std::num::NonZeroU16::new(cols).expect("cols > 0"),
    0,
  )
}
