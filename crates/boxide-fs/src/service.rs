//! Composable RBEP v1 filesystem service and middleware traits.
//!
//! [`FsBackend`] abstracts any async handler capable of answering typed
//! `rbep.v1.FsRequest` RPCs and advertising [`FsCapabilities`]. [`FsLayer`]
//! wraps a backend with cross-cutting behavior (logging, metrics, quotas,
//! policy enforcement), and [`FsBackendExt::layer`] composes layers fluently:
//!
//! ```rust,no_run
//! use boxide_fs::{FsBackend, FsBackendExt, FsCapabilities, FsLayer};
//! use boxide_proto::rbep::v1;
//!
//! struct TracingLayer;
//! struct TracedBackend<B>(B);
//!
//! impl<B: FsBackend> FsLayer<B> for TracingLayer {
//!   type Backend = TracedBackend<B>;
//!
//!   fn layer(&self, inner: B) -> Self::Backend {
//!     TracedBackend(inner)
//!   }
//! }
//!
//! impl<B: FsBackend> FsBackend for TracedBackend<B> {
//!   fn capabilities(&self) -> FsCapabilities {
//!     self.0.capabilities()
//!   }
//!
//!   async fn handle(&self, req: v1::FsRequest) -> v1::FsResponse {
//!     self.0.handle(req).await
//!   }
//! }
//! ```

use std::future::Future;
use std::sync::Arc;

use boxide_proto::rbep::v1;

use crate::capabilities::FsCapabilities;

/// Core async RBEP v1 filesystem backend trait.
pub trait FsBackend: Send + Sync + 'static {
  /// Advertised capabilities for this backend.
  fn capabilities(&self) -> FsCapabilities;

  /// Handle a single `rbep.v1.FsRequest` and return its `rbep.v1.FsResponse`.
  fn handle(&self, req: v1::FsRequest) -> impl Future<Output = v1::FsResponse> + Send;
}

/// Composable middleware layer that wraps an [`FsBackend`].
pub trait FsLayer<B: FsBackend> {
  /// Wrapped backend type produced by this layer.
  type Backend: FsBackend;

  /// Wrap `inner` with this layer's behavior.
  fn layer(&self, inner: B) -> Self::Backend;
}

/// Extension methods for fluently composing [`FsLayer`]s onto any [`FsBackend`].
pub trait FsBackendExt: FsBackend + Sized {
  /// Wrap this backend with `layer`.
  fn layer<L: FsLayer<Self>>(self, layer: L) -> L::Backend {
    layer.layer(self)
  }
}

impl<B: FsBackend> FsBackendExt for B {}

impl<B: FsBackend> FsBackend for Arc<B> {
  fn capabilities(&self) -> FsCapabilities {
    (**self).capabilities()
  }

  fn handle(&self, req: v1::FsRequest) -> impl Future<Output = v1::FsResponse> + Send {
    (**self).handle(req)
  }
}
