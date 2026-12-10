//! Cross-platform PTY and pipe process host with replay, detach, terminal-state
//! modeling, and capacity limits.
//!
//! A process belongs to the [`Host`], not to the stream that started it.
//! Output is fanned out to attached clients and kept in a bounded replay
//! buffer ([`Proc`]), so a client may disconnect and attach again. A finished
//! process stays listed for the host's retention period ([`RETENTION`]), then
//! expires.
//!
//! # Primary Entry Points
//!
//! - [`Host`]: process table and lifecycle manager (`spawn`, `spawn_with_capacity`,
//!   `get`, `list`, `end_run`, `shutdown`).
//! - [`Spec`]: process launch specification with [`Spec::new`] and chainable
//!   builders (`cwd`, `env`, `envs`, `clear_env`, `tty`, `no_stdin`, `run_id`,
//!   `search_path_if_missing`).
//! - [`Proc`]: managed process handle (`subscribe`, `join`, `send`, `send_input`,
//!   `wait`, `exit`).
//! - [`Subscription`] / [`Live`]: replayed plus live [`Output`] stream with
//!   structured [`RecvError`] and [`TryRecvError`].
//! - [`Client`]: interactive client seat arbitrating terminal window size.
//! - [`Capacity`] / [`OnFull`]: named pool concurrency limits (`Capacity::reject`,
//!   `Capacity::wait`).
//! - [`signals`]: platform-independent signal name parsing and shell exit-code
//!   mapping.
//!
//! # Example
//!
//! ```rust,no_run
//! use boxide_exec::{Error, Host, Output, Spec, Subscriber};
//!
//! # async fn run() -> Result<(), Error> {
//! let host = Host::default();
//! let spec = Spec::new(["echo", "hello"]).env("LC_ALL", "C");
//! let proc = host.spawn(spec)?;
//!
//! let mut sub = proc.subscribe(true, Subscriber::Owner);
//! for event in sub.past {
//!   if let Output::Exit(exit) = event {
//!     println!("exited: {exit}");
//!     return Ok(());
//!   }
//! }
//! while let Ok(event) = sub.live.recv().await {
//!   if let Output::Exit(exit) = event {
//!     println!("exited: {exit}");
//!     break;
//!   }
//! }
//! host.shutdown().await;
//! # Ok(())
//! # }
//! ```

#![warn(unreachable_pub)]

mod capacity;
mod error;
mod exit;
mod host;
mod pipes;
#[cfg(unix)]
#[path = "platform/unix.rs"]
mod platform;
#[cfg(windows)]
#[path = "platform/windows.rs"]
mod platform;
mod proc;
mod program_status;
mod proto;
mod pty;
mod screen;
pub mod signals;
mod types;

pub use capacity::{Capacity, OnFull};
pub use error::Error;
pub use exit::Exit;
pub use host::{Host, RETENTION};
pub use proc::{Client, Live, Proc, RecvError, Subscriber, Subscription, TryRecvError};
pub use program_status::{BlockedKind, ProgramState, ProgramStatus};
pub use types::{Event, FALLBACK_TERM, Input, Output, Spec, TermFallback};
