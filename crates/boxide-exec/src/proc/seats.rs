//! Client seat arbitration for interactive processes: window size ownership,
//! read-only clients, and terminal query answering.

use std::sync::Arc;

use crate::{Error, Input, Proc};

/// The clients of a process, for arbitration: the client that last attached
/// or sent input owns the terminal's size; when it leaves, the next most
/// recent takes over. A read-only client never owns it and cannot type.
pub(crate) struct Seats {
  pub(crate) next: u64,
  /// Advances at each attach and input, ordering the clients by activity.
  pub(crate) clock: u64,
  /// The size the terminal has now; `None` for pipes.
  pub(crate) window: Option<(u16, u16)>,
  pub(crate) clients: Vec<Seat>,
  /// The answers to queries the program sent while a client terminal could
  /// answer them, if no client typed since: the executor's own answers,
  /// which it sends if the last such client leaves first.
  pub(crate) unanswered: Vec<u8>,
}

pub(crate) struct Seat {
  pub(crate) id: u64,
  pub(crate) window: Option<(u16, u16)>,
  pub(crate) active: u64,
  pub(crate) read_only: bool,
}

impl Seats {
  pub(crate) fn new(window: Option<(u16, u16)>) -> Self {
    Self {
      next: 0,
      clock: 0,
      window,
      clients: Vec::new(),
      unanswered: Vec::new(),
    }
  }

  /// The size the terminal should have now, when it differs from the one it
  /// has: that of the most recently active client that has one.
  pub(crate) fn resize(&mut self) -> Option<(u16, u16)> {
    self.window?;
    let owner = self.clients.iter().filter(|c| !c.read_only && c.window.is_some()).max_by_key(|c| c.active)?;
    let window = owner.window.filter(|w| Some(*w) != self.window)?;
    self.window = Some(window);
    Some(window)
  }

  /// Whether a client terminal that can type, and so answers the program's
  /// terminal queries, is attached.
  pub(crate) fn answering(&self) -> bool {
    self.clients.iter().any(|c| !c.read_only && c.window.is_some())
  }
}

/// One client of a process: its input goes through [`Client::send`], which
/// arbitrates the window size. Dropping it leaves the process to the other
/// clients.
#[must_use]
pub struct Client {
  pub(crate) proc: Arc<Proc>,
  pub(crate) id: u64,
  pub(crate) read_only: bool,
}

impl Client {
  /// Sends input as this client: typing makes it the size's owner; a resize
  /// is kept as its size and applied while it owns the size. A read-only
  /// client's input is dropped. Awaits capacity on the bounded input queue
  /// so upstream streams feel backpressure.
  pub async fn send(&self, input: Input) -> Result<(), Error> {
    if self.read_only {
      tracing::debug!("process {}: input from a read-only client refused", self.proc.id());
      return Ok(());
    }
    let resize = {
      let mut seats = self.proc.lock_seats();
      let clock = seats.clock + 1;
      let Some(seat) = seats.clients.iter_mut().find(|c| c.id == self.id) else {
        return Ok(());
      };
      match &input {
        Input::Stdin(_) => seat.active = clock,
        Input::Resize(rows, cols) => seat.window = Some(((*rows).max(1), (*cols).max(1))),
        Input::Eof | Input::Signal(_) => {}
      }
      if matches!(input, Input::Stdin(_)) {
        seats.clock = clock;
        // A terminal answers a query at once, before anything typed after.
        seats.unanswered.clear();
      }
      seats.resize()
    };
    if let Some((rows, cols)) = resize {
      self.proc.send_input(Input::Resize(rows, cols)).await?;
    }
    if !matches!(input, Input::Resize(..)) {
      self.proc.send_input(input).await?;
    }
    Ok(())
  }
}

impl Drop for Client {
  fn drop(&mut self) {
    let (resize, answers) = {
      let mut seats = self.proc.lock_seats();
      seats.clients.retain(|c| c.id != self.id);
      let answers = if seats.answering() {
        Vec::new()
      } else {
        std::mem::take(&mut seats.unanswered)
      };
      (seats.resize(), answers)
    };
    if let Some((rows, cols)) = resize {
      self.proc.send(Input::Resize(rows, cols));
    }
    // The program still waits for the answers this client did not send.
    if !answers.is_empty() {
      self.proc.send(Input::Stdin(answers));
    }
  }
}
