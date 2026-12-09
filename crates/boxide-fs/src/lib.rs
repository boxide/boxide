//! Cross-platform host filesystem server, root confinement, capability probing,
//! and Linux FUSE3 client for RBEP v1 file streams.
//!
//! # Architecture & Entry Points
//!
//! - [`server`]: Host-side RBEP v1 filesystem server ([`server::HostFs`],
//!   [`server::HostFsBuilder`], [`server::PathPolicy`]) backed by platform-native
//!   implementations on Linux, macOS/BSD, and Windows, plus debounced host
//!   filesystem watching.
//! - [`client`]: Platform-neutral multiplexed async RPC client
//!   ([`client::FsRpcClient`]), mount configuration ([`client::MountConfig`]),
//!   caching, and the Linux FUSE3 mount adapter (`MountGuard`, `spawn_mount`,
//!   `mount_with_stream` on `target_os = "linux"`).
//! - [`wire`]: Linux wire errno constants, open/lock flags, filename validation,
//!   and protocol constants ([`wire::ROOT_INO`], [`wire::DEFAULT_MAX_IO_BYTES`]).
//! - Crate-root utilities: [`RootConfinement`] for canonical realpath
//!   confinement, [`FsCapabilities`] and [`probe_case_sensitivity`] for mount
//!   capability discovery, and [`Error`] / [`ErrorKind`] / [`Result`].
//!
//! # Quick Start
//!
//! ```rust,no_run
//! use boxide_fs::{RootConfinement, server::HostFs};
//!
//! # fn main() -> boxide_fs::Result<()> {
//! let root = std::path::Path::new("/tmp/workspace");
//! let confinement = RootConfinement::new([root])?;
//! let host_fs = HostFs::builder(root)
//!   .confinement(confinement)
//!   .read_only(false)
//!   .build()?;
//!
//! let caps = host_fs.capabilities().to_rbep_strings();
//! assert!(caps.iter().any(|c| c == boxide_fs::rbep_cap::COMPOUND));
//! # Ok(())
//! # }
//! ```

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
