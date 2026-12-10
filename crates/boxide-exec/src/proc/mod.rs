//! One process: input, output fan-out to attached clients, the replay buffer,
//! the terminal-state model of a process on a terminal, and the exit.

mod fanout;
mod seats;

use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use tokio::sync::mpsc::error::TrySendError;
use tokio::sync::{mpsc, watch};

use crate::exit::ended;
use crate::program_status::ProgramStatus;
use crate::screen::Screen;
use crate::{Error, Exit, Input, Output, Spec, TermFallback, platform};

pub use fanout::{Live, RecvError, Subscriber, Subscription, TryRecvError};
pub use seats::Client;

use fanout::{Fanout, lock_fanout};
use seats::{Seat, Seats};

/// Input messages queued for a process before callers experience backpressure.
const INPUT_QUEUE: usize = 64;

fn now_ms() -> i64 {
  SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_millis() as i64).unwrap_or(0)
}

/// A managed process owned by a [`Host`](crate::Host).
pub struct Proc {
  id: String,
  argv: Vec<String>,
  pid: i64,
  tty: bool,
  started_at_ms: i64,
  /// Monotonically non-decreasing Unix timestamp in milliseconds of the last
  /// observed stdout/stderr output or stdin input.
  last_activity_ms: AtomicI64,
  run_id: String,
  /// The terminal type the executor set instead of the client's.
  term_fallback: Option<TermFallback>,
  input: mpsc::Sender<Input>,
  /// The replay buffer, the terminal model and the subscribers, under one
  /// lock so a new subscriber's snapshot and its first live event never
  /// overlap. Shared with each terminal viewer's [`Live`], which takes its
  /// pending redraw from it.
  fanout: Arc<Mutex<Fanout>>,
  /// Orders each event's delivery to the owner; held across the owner's
  /// send, never across a viewer's.
  owner_order: tokio::sync::Mutex<()>,
  exited: watch::Receiver<Option<Exit>>,
  finished_at: OnceLock<Instant>,
  /// The first signal a client sent the process.
  signalled: OnceLock<String>,
  /// Handle used to signal or terminate the process tree; cleared on exit.
  signaler: Mutex<Option<platform::Signaler>>,
  /// Who may type and whose window size the terminal has.
  seats: Mutex<Seats>,
}

/// The parts of a new process its tasks own: the input queue and the exit.
pub(crate) struct Ends {
  pub(crate) input: mpsc::Receiver<Input>,
  pub(crate) exit: watch::Sender<Option<Exit>>,
}

impl Proc {
  /// Returns the unique host-assigned identifier for this process.
  pub fn id(&self) -> &str {
    &self.id
  }

  /// Returns the command and arguments used to spawn this process.
  pub fn argv(&self) -> &[String] {
    &self.argv
  }

  /// Returns the OS process identifier (or `-1` if unavailable).
  pub fn pid(&self) -> i64 {
    self.pid
  }

  /// Returns `true` if this process runs on a pseudo-terminal rather than pipes.
  pub fn tty(&self) -> bool {
    self.tty
  }

  /// Returns the Unix timestamp in milliseconds when this process started.
  pub fn started_at_ms(&self) -> i64 {
    self.started_at_ms
  }

  /// Returns the Unix timestamp in milliseconds of the last observed stdout,
  /// stderr, or stdin activity (initialized to [`Proc::started_at_ms`]).
  pub fn last_activity_ms(&self) -> i64 {
    self.last_activity_ms.load(Ordering::Relaxed)
  }

  /// Returns the sanitized terminal window title (`OSC 0` / `OSC 2`), or
  /// `None` for pipe processes or when no title has been set.
  pub fn title(&self) -> Option<String> {
    lock_fanout(&self.fanout).screen.as_ref().and_then(Screen::title)
  }

  /// Returns active OSC 7501 program status records in recency order (oldest
  /// to newest), or an empty vector for pipe processes.
  pub fn program_status(&self) -> Vec<ProgramStatus> {
    lock_fanout(&self.fanout).screen.as_ref().map(Screen::program_status).unwrap_or_default()
  }

  fn touch_activity(&self) {
    self.last_activity_ms.fetch_max(now_ms(), Ordering::Relaxed);
  }

  /// Returns the invocation identifier associated with this process, if any.
  pub fn run_id(&self) -> &str {
    &self.run_id
  }

  /// Returns the terminal fallback applied if the requested `TERM` lacked terminfo.
  pub fn term_fallback(&self) -> Option<&TermFallback> {
    self.term_fallback.as_ref()
  }

  pub(crate) fn new(spec: &Spec, pid: i64, tty: bool, term_fallback: Option<TermFallback>) -> (Arc<Self>, Ends) {
    Self::with_signaler(spec, pid, tty, term_fallback, platform::Signaler::pid(pid))
  }

  pub(crate) fn with_signaler(
    spec: &Spec,
    pid: i64,
    tty: bool,
    term_fallback: Option<TermFallback>,
    signaler: platform::Signaler,
  ) -> (Arc<Self>, Ends) {
    let screen = spec.tty.filter(|_| tty).map(Screen::new);
    let (input, input_rx) = mpsc::channel(INPUT_QUEUE);
    let (exit_tx, exited) = watch::channel(None);
    let started_at_ms = now_ms();
    let proc = Arc::new(Self {
      id: uuid::Uuid::new_v4().simple().to_string()[..12].to_string(),
      argv: spec.argv.clone(),
      pid,
      tty,
      started_at_ms,
      last_activity_ms: AtomicI64::new(started_at_ms),
      run_id: spec.run_id.clone(),
      term_fallback,
      input,
      fanout: Arc::new(Mutex::new(Fanout::new(screen))),
      owner_order: tokio::sync::Mutex::new(()),
      exited,
      finished_at: OnceLock::new(),
      signalled: OnceLock::new(),
      signaler: Mutex::new(Some(signaler)),
      seats: Mutex::new(Seats::new(spec.tty.filter(|_| tty))),
    });
    let ends = Ends {
      input: input_rx,
      exit: exit_tx,
    };
    (proc, ends)
  }

  fn signal_process(&self, name: &str) {
    if let Some(signaler) = self.signaler.lock().unwrap_or_else(|p| p.into_inner()).as_ref() {
      signaler.signal(name);
    }
  }

  /// Sends stdin, end of input or a resize to the process without blocking,
  /// or delivers a signal to its process group immediately. Use
  /// [`Proc::send_input`] when streaming stdin so backpressure applies.
  pub fn send(&self, input: Input) {
    if let Input::Signal(name) = &input {
      // The first signal is the one that ends the process where signals
      // terminate; see `ended`.
      self.signalled.get_or_init(|| name.clone());
      self.signal_process(name);
      return;
    }
    let is_stdin = matches!(input, Input::Stdin(_));
    match self.input.try_send(input) {
      Ok(()) => {
        if is_stdin {
          self.touch_activity();
        }
      }
      Err(TrySendError::Closed(_)) => {
        // The input task ends with the process; late input has nowhere to go.
        tracing::debug!("process {}: input after the process ended", self.id);
      }
      Err(TrySendError::Full(_)) => {
        tracing::debug!("process {}: non-blocking input dropped because the queue is full", self.id);
      }
    }
  }

  /// Sends stdin, end of input or a resize to the process, waiting for room
  /// in the bounded input queue so callers feel backpressure; signals are
  /// delivered to the process group immediately.
  ///
  /// Returns [`Error::ProcessEnded`] if the process's input loop has already
  /// closed.
  pub async fn send_input(&self, input: Input) -> Result<(), Error> {
    if let Input::Signal(name) = &input {
      self.signalled.get_or_init(|| name.clone());
      self.signal_process(name);
      return Ok(());
    }
    let is_stdin = matches!(input, Input::Stdin(_));
    self.input.send(input).await.map_err(|_| Error::ProcessEnded)?;
    if is_stdin {
      self.touch_activity();
    }
    Ok(())
  }

  /// Returns the process's exit status if it has already exited.
  pub fn exit(&self) -> Option<Exit> {
    self.exited.borrow().clone()
  }

  /// Waits for the process to exit and returns its exit status, or
  /// [`Error::ShuttingDown`] if the host's waiter task terminated before an
  /// exit could be observed.
  pub async fn wait(&self) -> Result<Exit, Error> {
    let mut exited = self.exited.clone();
    match exited.wait_for(Option::is_some).await {
      Ok(exit) => exit.clone().ok_or(Error::ShuttingDown),
      Err(_) => Err(Error::ShuttingDown),
    }
  }

  /// How long ago the process finished.
  pub(crate) fn finished_for(&self) -> Option<Duration> {
    self.finished_at.get().map(Instant::elapsed)
  }

  /// Subscribes to output. With `replay`, what came before comes first: for
  /// a viewer of a terminal, the screen drawn from the model once the
  /// program has written something; otherwise the buffered output, which the
  /// owner, subscribing as the process starts, gets whole. A process has one
  /// [`Subscriber::Owner`]; a later one replaces it.
  pub fn subscribe(&self, replay: bool, subscriber: Subscriber) -> Subscription {
    Fanout::subscribe(&self.fanout, replay, subscriber)
  }

  /// Records `event` and fans it out: to each viewer without waiting, and to
  /// the owner, whom the process waits for. No lock is held while it waits.
  pub(crate) async fn emit(&self, event: Output) {
    if matches!(event, Output::Stdout(_) | Output::Stderr(_)) {
      self.touch_activity();
    }
    let _order = self.owner_order.lock().await;
    let (owner, answers) = lock_fanout(&self.fanout).deliver(&event);
    if !answers.is_empty() {
      self.answer(answers);
    }
    if let Some(owner) = owner
      && owner.send(event).await.is_err()
    {
      // The owner left; the process no longer waits for anyone.
      let mut fanout = lock_fanout(&self.fanout);
      if fanout.owner.as_ref().is_some_and(|current| current.same_channel(&owner)) {
        fanout.owner = None;
      }
    }
  }

  /// Answers the program's terminal queries the model can answer (`answers`),
  /// unless a client terminal that can type is attached: that terminal shows
  /// the program and answers them itself. The host answers only for a program
  /// nobody watches, or one only read-only viewers watch, whose input is
  /// dropped.
  fn answer(&self, answers: Vec<u8>) {
    {
      let mut seats = self.lock_seats();
      if seats.answering() {
        seats.unanswered.extend_from_slice(&answers);
        return;
      }
    }
    self.send(Input::Stdin(answers));
  }

  /// Publishes the exit to subscribers, then to waiters; from then on the
  /// retention period runs.
  pub(crate) async fn finish(&self, ends: &watch::Sender<Option<Exit>>, exit: Exit) {
    self.signaler.lock().unwrap_or_else(|p| p.into_inner()).take();
    let exit = ended(exit, self.signalled.get().map(String::as_str), cfg!(windows));
    self.emit(Output::Exit(exit.clone())).await;
    self.finished_at.get_or_init(Instant::now);
    // `send_replace` stores the exit even when no waiter is subscribed.
    ends.send_replace(Some(exit));
  }

  /// Joins the process as a client with its terminal's `window`, which it
  /// then owns unless it is `read_only`.
  pub fn join(self: &Arc<Self>, window: Option<(u16, u16)>, read_only: bool) -> Client {
    let (id, resize) = {
      let mut seats = self.lock_seats();
      seats.next += 1;
      seats.clock += 1;
      let (id, active) = (seats.next, seats.clock);
      seats.clients.push(Seat {
        id,
        window: window.map(|(rows, cols)| (rows.max(1), cols.max(1))),
        active,
        read_only,
      });
      (id, seats.resize())
    };
    if let Some((rows, cols)) = resize {
      self.send(Input::Resize(rows, cols));
    }
    Client {
      proc: self.clone(),
      id,
      read_only,
    }
  }

  pub(crate) fn lock_seats(&self) -> std::sync::MutexGuard<'_, Seats> {
    // Every change under the lock is a push, a remove or a field store, so a
    // panic elsewhere leaves the seats whole.
    self.seats.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
  }

  /// Follows a window size change in the terminal model.
  pub(crate) fn resize_screen(&self, rows: u16, cols: u16) {
    if let Some(screen) = lock_fanout(&self.fanout).screen.as_mut() {
      screen.resize(rows, cols);
    }
  }
}

#[cfg(test)]
mod tests;
