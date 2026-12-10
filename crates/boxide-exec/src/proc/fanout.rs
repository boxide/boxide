//! Output fan-out, replay buffering, and subscriber handles (`Subscription`, `Live`).

use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, Weak};

use bytes::Bytes;
use tokio::sync::mpsc;
use tokio::sync::mpsc::error::TrySendError;

use crate::screen::Screen;
use crate::{Exit, Output};

/// Output kept per process for clients that attach later (256 KiB).
const REPLAY_BYTES: usize = 256 * 1024;

/// Output events queued per subscriber: the owner's before the process
/// waits for it, a viewer's before it skips output (a terminal) or is
/// dropped (pipes).
pub(crate) const SUBSCRIBER_QUEUE: usize = 64;

/// Error returned by [`Live::recv`] when a subscription ends.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum RecvError {
  #[error("subscription closed")]
  Closed,
  #[error("subscriber fell behind and was dropped")]
  FellBehind,
}

/// Error returned by [`Live::try_recv`] when no event is immediately available
/// or the subscription has ended.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum TryRecvError {
  #[error("no output event is currently available")]
  Empty,
  #[error("subscription closed")]
  Closed,
  #[error("subscriber fell behind and was dropped")]
  FellBehind,
}

pub(crate) struct Fanout {
  pub(crate) events: VecDeque<Output>,
  pub(crate) bytes: usize,
  /// What a process on a terminal shows, fed with the replay buffer's
  /// bytes; `None` for pipes.
  pub(crate) screen: Option<Screen>,
  pub(crate) finished: Option<Exit>,
  /// The client that started the process; it alone may hold the process
  /// back.
  pub(crate) owner: Option<mpsc::Sender<Output>>,
  pub(crate) viewers: Vec<Viewer>,
  pub(crate) next_viewer: u64,
}

pub(crate) struct Viewer {
  pub(crate) id: u64,
  pub(crate) tx: mpsc::Sender<Output>,
  pub(crate) behind: Arc<AtomicBool>,
  /// A terminal viewer whose queue filled: it skips output and has one
  /// redraw pending, which it gets as soon as it can take it, from
  /// [`Live`] once it has read its queue or from [`Proc::emit`](crate::Proc::emit)
  /// at the next output that finds room, whichever comes first.
  pub(crate) stale: bool,
}

impl Fanout {
  pub(crate) fn new(screen: Option<Screen>) -> Self {
    Self {
      events: VecDeque::new(),
      bytes: 0,
      screen,
      finished: None,
      owner: None,
      viewers: Vec::new(),
      next_viewer: 0,
    }
  }

  /// Records `event`, delivers it to all non-blocking viewers (marking stale
  /// terminal viewers or dropping lagging pipe viewers), and returns the
  /// current owner sender (if any) plus any terminal query answers.
  pub(crate) fn deliver(&mut self, event: &Output) -> (Option<mpsc::Sender<Output>>, Vec<u8>) {
    let answers = self.record(event);
    let last = matches!(event, Output::Exit(_));
    let Self {
      screen, viewers, ..
    } = self;
    // Drawn once per event, for every stale viewer that has room again.
    let mut redraw: Option<Bytes> = None;
    viewers.retain_mut(|viewer| {
      if viewer.stale {
        // A stale viewer whose queue has room again by the next output
        // gets its pending redraw here, before that output; one whose
        // queue empties first gets it from `Live`. The exit needs room for
        // the redraw and itself.
        let room = viewer.tx.capacity();
        if room < if last { 2 } else { 1 } {
          if last {
            viewer.behind.store(true, Ordering::SeqCst);
          }
          return !last;
        }
        if let Some(screen) = screen.as_ref() {
          let bytes = redraw.get_or_insert_with(|| Bytes::from(screen.redraw()));
          if viewer.tx.try_send(Output::Stdout(bytes.clone())).is_err() {
            return false;
          }
        }
        viewer.stale = false;
        // The redraw already shows this output.
        if !last {
          return true;
        }
      }
      match viewer.tx.try_send(event.clone()) {
        Ok(()) => !last,
        Err(TrySendError::Full(_)) if screen.is_some() && !last => {
          viewer.stale = true;
          true
        }
        Err(TrySendError::Full(_)) => {
          viewer.behind.store(true, Ordering::SeqCst);
          false
        }
        Err(TrySendError::Closed(_)) => false,
      }
    });
    let owner = if last {
      self.owner.take()
    } else {
      self.owner.clone()
    };
    (owner, answers)
  }

  /// Registers a new subscriber and builds its initial replay snapshot and
  /// live receiver under the fan-out lock.
  pub(crate) fn subscribe(fanout: &Arc<Mutex<Self>>, replay: bool, subscriber: Subscriber) -> Subscription {
    let (tx, rx) = mpsc::channel(SUBSCRIBER_QUEUE);
    let behind = Arc::new(AtomicBool::new(false));
    let mut catch_up = None;
    let mut guard = lock_fanout(fanout);
    let mut past: Vec<Output> = match (&guard.screen, replay, subscriber) {
      (_, false, _) => Vec::new(),
      // A program that has written nothing has no screen to draw, and its
      // redraw would only erase the client's own screen.
      (Some(screen), true, Subscriber::Viewer) if screen.written() => vec![Output::Stdout(Bytes::from(screen.redraw()))],
      (_, true, _) => guard.events.iter().cloned().collect(),
    };
    if let Some(exit) = &guard.finished {
      past.push(Output::Exit(exit.clone()));
    } else {
      match subscriber {
        Subscriber::Owner => guard.owner = Some(tx),
        Subscriber::Viewer => {
          guard.next_viewer += 1;
          let id = guard.next_viewer;
          if guard.screen.is_some() {
            catch_up = Some((Arc::downgrade(fanout), id));
          }
          guard.viewers.push(Viewer {
            id,
            tx,
            behind: behind.clone(),
            stale: false,
          });
        }
      }
    }
    Subscription::new(past, Live::new(rx, behind.clone(), catch_up), behind)
  }

  /// Records `event`; returns the answers to the cursor position queries in
  /// it.
  fn record(&mut self, event: &Output) -> Vec<u8> {
    let mut answers = Vec::new();
    match event {
      Output::Stdout(b) | Output::Stderr(b) => {
        if let Some(screen) = self.screen.as_mut() {
          answers = screen.process(b);
        }
        self.bytes += b.len();
        self.events.push_back(event.clone());
        while self.bytes > REPLAY_BYTES {
          match self.events.pop_front() {
            Some(Output::Stdout(b) | Output::Stderr(b)) => self.bytes -= b.len(),
            Some(_) => {}
            None => break,
          }
        }
      }
      Output::Exit(exit) => {
        if let Some(screen) = self.screen.as_mut() {
          screen.on_exit();
        }
        self.finished = Some(exit.clone());
      }
    }
    answers
  }
}

pub(crate) fn lock_fanout(fanout: &Mutex<Fanout>) -> std::sync::MutexGuard<'_, Fanout> {
  fanout.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// Who subscribes to a process's output.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Subscriber {
  /// The client that started the process. A slow owner slows the process
  /// down instead of losing output.
  Owner,
  /// Any other client, such as one that attached. A viewer never holds back
  /// the process or another client. On a terminal, a viewer that cannot
  /// keep up skips output and gets the screen drawn again from the model as
  /// soon as it has read what was queued, whether or not the program writes
  /// again; on pipes it is dropped, [`Subscription::fell_behind`].
  Viewer,
}

/// A subscriber's output: what happened before it subscribed, then what
/// happens after. The two never overlap.
#[must_use]
pub struct Subscription {
  pub past: Vec<Output>,
  pub live: Live,
  behind: Arc<AtomicBool>,
}

impl Subscription {
  pub(crate) fn new(past: Vec<Output>, live: Live, behind: Arc<AtomicBool>) -> Self {
    Self { past, live, behind }
  }

  /// Whether `live` ended because this viewer could not keep up.
  pub fn fell_behind(&self) -> bool {
    self.behind.load(Ordering::SeqCst)
  }
}

/// A subscriber's live output. A terminal viewer that skipped output gets
/// its pending redraw here once its queue is empty, so it shows the
/// program's screen again although the program writes nothing more.
#[must_use]
pub struct Live {
  rx: mpsc::Receiver<Output>,
  behind: Arc<AtomicBool>,
  /// For a terminal viewer: the fan-out and the viewer's id in it.
  catch_up: Option<(Weak<Mutex<Fanout>>, u64)>,
}

impl Live {
  pub(crate) fn new(rx: mpsc::Receiver<Output>, behind: Arc<AtomicBool>, catch_up: Option<(Weak<Mutex<Fanout>>, u64)>) -> Self {
    Self {
      rx,
      behind,
      catch_up,
    }
  }

  /// Waits for the next output event.
  ///
  /// Returns `Err(RecvError::Closed)` after the process finishes or the
  /// subscription closes cleanly, or `Err(RecvError::FellBehind)` if a pipe
  /// viewer was dropped for falling behind.
  // Cancel safe, as `mpsc::Receiver::recv` is: a pending redraw is taken
  // only in the poll that returns it.
  pub async fn recv(&mut self) -> Result<Output, RecvError> {
    match self.try_recv() {
      Ok(event) => Ok(event),
      Err(TryRecvError::Closed) => Err(RecvError::Closed),
      Err(TryRecvError::FellBehind) => Err(RecvError::FellBehind),
      Err(TryRecvError::Empty) => match self.rx.recv().await {
        Some(event) => Ok(event),
        None => {
          if self.behind.load(Ordering::SeqCst) {
            Err(RecvError::FellBehind)
          } else {
            Err(RecvError::Closed)
          }
        }
      },
    }
  }

  /// Returns the next output event if one is immediately available.
  pub fn try_recv(&mut self) -> Result<Output, TryRecvError> {
    match self.rx.try_recv() {
      Ok(event) => Ok(event),
      Err(mpsc::error::TryRecvError::Empty) => self.redraw().ok_or(TryRecvError::Empty),
      Err(mpsc::error::TryRecvError::Disconnected) => {
        if self.behind.load(Ordering::SeqCst) {
          Err(TryRecvError::FellBehind)
        } else {
          Err(TryRecvError::Closed)
        }
      }
    }
  }

  /// The pending redraw of a viewer that skipped output and has read its
  /// queue. Taken under the fan-out's lock, so no output is queued between
  /// the check and the redraw, and what the program writes next follows it.
  fn redraw(&self) -> Option<Output> {
    let (fanout, id) = self.catch_up.as_ref()?;
    let fanout = fanout.upgrade()?;
    let mut fanout = lock_fanout(&fanout);
    let Fanout {
      screen, viewers, ..
    } = &mut *fanout;
    let screen = screen.as_ref()?;
    // A queue that is not empty here filled again since `try_recv` found
    // it empty: what it holds is older than a redraw, so it is read first.
    let viewer = viewers.iter_mut().find(|v| v.id == *id && v.stale && v.tx.capacity() == v.tx.max_capacity())?;
    viewer.stale = false;
    Some(Output::Stdout(Bytes::from(screen.redraw())))
  }
}
