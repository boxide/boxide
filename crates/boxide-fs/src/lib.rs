//! Cross-platform host filesystem server (`HostFs`), root confinement,
//! capability reporting, and Linux FUSE3 client for RBEP v1 file streams.

#![warn(unreachable_pub)]

mod capabilities;
mod case_sensitivity;
mod confinement;
mod error;
mod lock_table;
mod sync;

pub mod client;
pub mod server;
pub mod wire;

pub use capabilities::{FsCapabilities, rbep_cap};
pub use case_sensitivity::probe_case_sensitivity;
pub use confinement::{ConfinementError, RootConfinement};
pub use error::{Error, ErrorKind, HostFsError, Result};
pub use server::{HostFs, HostFsBuilder, PathPolicy};
pub use wire::{DEFAULT_MAX_IO_BYTES, ROOT_INO};
