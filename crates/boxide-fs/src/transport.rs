//! Symmetric framed transport abstraction for RBEP v1 file streams.
//!
//! [`FsTransport`] unifies in-memory Tokio channels ([`ChannelTransport`]) and
//! network/RPC streams ([`StreamTransport`]) behind one split-capable contract
//! shared by [`crate::server::HostFs::serve`], [`crate::client::FsClient::connect`],
//! and Linux FUSE3 mounting.

use std::pin::Pin;
use std::task::{Context, Poll};

use boxide_proto::rbep::v1;
use futures_util::Stream;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;

/// Bidirectional RBEP v1 message transport that splits into a cloneable
/// outbound channel sender and an inbound frame stream.
pub trait FsTransport<Out, In>: Send + 'static {
  /// Inbound stream yielding decoded frames or transport errors.
  type Stream: Stream<Item = crate::Result<In>> + Unpin + Send + 'static;

  /// Split this transport into its outbound sender and inbound frame stream.
  fn into_parts(self) -> (mpsc::Sender<Out>, Self::Stream);
}

/// In-memory Tokio `mpsc` bidirectional transport carrying `Out` frames
/// outbound and `In` frames inbound.
pub struct ChannelTransport<Out, In> {
  tx: mpsc::Sender<Out>,
  rx: mpsc::Receiver<In>,
}

/// Client-side in-memory channel transport (`FsRequest` out, `FsResponse` in).
pub type ClientTransport = ChannelTransport<v1::FsRequest, v1::FsResponse>;

/// Server-side in-memory channel transport (`FsResponse` out, `FsRequest` in).
pub type ServerTransport = ChannelTransport<v1::FsResponse, v1::FsRequest>;

impl<Out, In> ChannelTransport<Out, In> {
  /// Wrap an existing outbound sender and inbound receiver.
  pub fn new(tx: mpsc::Sender<Out>, rx: mpsc::Receiver<In>) -> Self {
    Self { tx, rx }
  }

  /// Create a connected `(client, server)` pair of in-memory transports with
  /// per-direction channel capacity `buffer`.
  pub fn pair(buffer: usize) -> (ChannelTransport<Out, In>, ChannelTransport<In, Out>) {
    let (out_tx, out_rx) = mpsc::channel(buffer);
    let (in_tx, in_rx) = mpsc::channel(buffer);
    (
      ChannelTransport::new(out_tx, in_rx),
      ChannelTransport::new(in_tx, out_rx),
    )
  }
}

/// Inbound [`Stream`] adapter for [`ChannelTransport`] yielding `Ok(item)`.
pub struct ChannelStream<In>(ReceiverStream<In>);

impl<In> Stream for ChannelStream<In> {
  type Item = crate::Result<In>;

  fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
    Pin::new(&mut self.0).poll_next(cx).map(|opt| opt.map(Ok))
  }
}

impl<Out: Send + 'static, In: Send + 'static> FsTransport<Out, In> for ChannelTransport<Out, In> {
  type Stream = ChannelStream<In>;

  fn into_parts(self) -> (mpsc::Sender<Out>, Self::Stream) {
    (self.tx, ChannelStream(ReceiverStream::new(self.rx)))
  }
}

/// Transport adapter pairing an outbound `mpsc::Sender<Out>` with any fallible
/// inbound `Stream<Item = Result<In, E>>` (e.g. a gRPC or tonic stream).
pub struct StreamTransport<Out, S> {
  tx: mpsc::Sender<Out>,
  rx: S,
}

impl<Out, S> StreamTransport<Out, S> {
  /// Wrap an outbound channel sender and a fallible inbound frame stream.
  pub fn new(tx: mpsc::Sender<Out>, rx: S) -> Self {
    Self { tx, rx }
  }
}

/// Inbound [`Stream`] adapter mapping transport errors into [`crate::Error::Protocol`].
pub struct MappedStream<S>(S);

impl<S, In, E> Stream for MappedStream<S>
where
  S: Stream<Item = Result<In, E>> + Unpin,
  E: std::fmt::Display,
{
  type Item = crate::Result<In>;

  fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
    Pin::new(&mut self.0)
      .poll_next(cx)
      .map(|opt| opt.map(|res| res.map_err(|err| crate::Error::Protocol(err.to_string()))))
  }
}

impl<Out, In, S, E> FsTransport<Out, In> for StreamTransport<Out, S>
where
  Out: Send + 'static,
  In: Send + 'static,
  E: std::fmt::Display + Send + 'static,
  S: Stream<Item = Result<In, E>> + Unpin + Send + 'static,
{
  type Stream = MappedStream<S>;

  fn into_parts(self) -> (mpsc::Sender<Out>, Self::Stream) {
    (self.tx, MappedStream(self.rx))
  }
}
