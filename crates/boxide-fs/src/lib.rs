//! Cross-platform host filesystem server, composable service/layer traits,
//! symmetric framed transports, root confinement, capability probing, and
//! Linux FUSE3 client for RBEP v1 file streams.
//!
//! # Architecture & Entry Points
//!
//! - Crate-root traits & transports: [`FsBackend`], [`FsLayer`],
//!   [`FsBackendExt`], [`FsTransport`], [`ChannelTransport`],
//!   [`StreamTransport`], [`ClientTransport`], and [`ServerTransport`].
//! - [`server`]: Host-side RBEP v1 filesystem server ([`server::HostFs`],
//!   [`server::HostFsBuilder`], [`server::PathPolicy`],
//!   [`server::PathPolicyBuilder`]) backed by platform-native implementations
//!   on Linux, macOS/BSD, and Windows, plus debounced host filesystem watching.
//! - [`client`]: Platform-neutral multiplexed async RPC client
//!   ([`client::FsClient`]), layered mount configuration
//!   ([`client::MountOptions`], [`client::CacheConfig`]), caching, and the
//!   Linux FUSE3 mount adapter (`MountGuard`, `spawn_mount`,
//!   `MountOptions::mount_fuse` on `target_os = "linux"`).
//! - [`wire`]: Linux wire errno constants, open/lock flags, filename
//!   validation, and protocol constants ([`wire::ROOT_INO`],
//!   [`wire::DEFAULT_MAX_IO_BYTES`]).
//! - Crate-root utilities: [`RootConfinement`] for canonical realpath
//!   confinement, [`FsCapabilities`] and [`probe_case_sensitivity`] for mount
//!   capability discovery, and [`Error`] / [`ErrorKind`] / [`Result`].
//!
//! # Quick Start
//!
//! ```rust
//! use std::time::Duration;
//! use boxide_fs::client::{CacheConfig, FsClient, MountOptions};
//! use boxide_fs::server::{HostFs, PathPolicy};
//! use boxide_fs::{ChannelTransport, FsBackend, FsBackendExt, FsCapabilities, FsLayer, RootConfinement};
//! use boxide_proto::rbep::v1;
//!
//! struct PassThroughLayer;
//! struct Wrapped<B>(B);
//!
//! impl<B: FsBackend> FsLayer<B> for PassThroughLayer {
//!   type Backend = Wrapped<B>;
//!
//!   fn layer(&self, inner: B) -> Self::Backend {
//!     Wrapped(inner)
//!   }
//! }
//!
//! impl<B: FsBackend> FsBackend for Wrapped<B> {
//!   fn capabilities(&self) -> FsCapabilities {
//!     self.0.capabilities()
//!   }
//!
//!   async fn handle(&self, req: v1::FsRequest) -> v1::FsResponse {
//!     self.0.handle(req).await
//!   }
//! }
//!
//! # fn main() -> boxide_fs::Result<()> {
//! let dir = tempfile::tempdir()?;
//! let confinement = RootConfinement::new([dir.path()])?;
//! let policy = PathPolicy::builder()
//!   .exclude([".ssh", "**/.env.production"])
//!   .read_only(["readonly"])
//!   .build()?;
//!
//! let host_fs = HostFs::builder(dir.path())
//!   .confinement(confinement)
//!   .policy(policy)
//!   .writable(true)
//!   .build()?;
//!
//! let layered = host_fs.layer(PassThroughLayer);
//! assert!(layered.capabilities().compound);
//!
//! let _opts = MountOptions::new("/mnt/workspace")
//!   .writable(true)
//!   .owner(1000, 1000)
//!   .cache(CacheConfig::default().attr_ttl(Duration::from_secs(30)));
//!
//! let (_client_tx, _server_tx) = ChannelTransport::<v1::FsRequest, v1::FsResponse>::pair(64);
//! let _ = std::any::type_name::<FsClient>();
//! # Ok(())
//! # }
//! ```

#![warn(unreachable_pub)]

mod capabilities;
mod case_sensitivity;
mod confinement;
mod error;
mod lock_table;
mod service;
mod sync;
mod transport;

pub mod client;
pub mod server;
pub mod wire;

pub use capabilities::{FsCapabilities, rbep_cap};
pub use case_sensitivity::probe_case_sensitivity;
pub use confinement::{ConfinementError, RootConfinement};
pub use error::{Error, ErrorKind, HostFsError, Result};
pub use service::{FsBackend, FsBackendExt, FsLayer};
pub use transport::{ChannelStream, ChannelTransport, ClientTransport, FsTransport, MappedStream, ServerTransport, StreamTransport};
