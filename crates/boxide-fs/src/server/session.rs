//! Multiplexed RBEP v1 file-stream session driver for [`HostFs`].

use std::sync::Arc;

use boxide_proto::rbep::v1;
use futures_util::{Stream, StreamExt};
use tokio::sync::mpsc;
use tokio::task::JoinSet;

use crate::wire::errno;

use super::{HostFs, err_response, watch};

impl HostFs {
  /// Serve a multiplexed RBEP v1 file stream: opens the mount described by
  /// `mount_req`, emits the initial `id = 0` `FsMounted` frame, starts the
  /// host watcher (for writable directory mounts), and dispatches incoming
  /// `FsRequest`s concurrently onto Tokio tasks.
  ///
  /// Returns `Ok(())` when the incoming stream closes cleanly, or an [`crate::Error`]
  /// if opening the mount, sending the initial handshake, or reading the
  /// incoming stream fails.
  pub async fn serve_stream<In, E, OpenFn>(
    mount_req: v1::FsMount,
    mut incoming: In,
    outbound: mpsc::Sender<v1::FsResponse>,
    open_fs: OpenFn,
  ) -> crate::Result<()>
  where
    In: Stream<Item = Result<v1::FsRequest, E>> + Unpin + Send + 'static,
    E: std::fmt::Display + Send + 'static,
    OpenFn: FnOnce(&v1::FsMount) -> Result<HostFs, v1::FsError> + Send,
  {
    let fs = match open_fs(&mount_req) {
      Ok(fs) => fs,
      Err(err) => {
        let _ = outbound.send(err_response(0, err.clone())).await;
        return Err(err.into());
      }
    };

    let watch_ready = Arc::new(tokio::sync::Notify::new());
    let watcher = if !fs.is_read_only() && !fs.is_file_root() {
      watch::start_watch(fs.clone(), outbound.clone(), Arc::clone(&watch_ready)).await
    } else {
      None
    };
    let watch_supported = watcher.is_some();

    if outbound
      .send(v1::FsResponse {
        id: 0,
        body: Some(v1::fs_response::Body::Mounted(fs.mounted_reply_with_watch(watch_supported))),
      })
      .await
      .is_err()
    {
      return Err(crate::Error::backend(errno::EIO, "outbound fs response channel closed before FsMounted"));
    }
    watch_ready.notify_one();

    let mut tasks = JoinSet::new();
    let mut stream_err: Option<crate::Error> = None;
    while let Some(item) = incoming.next().await {
      match item {
        Ok(req) => {
          if let Some(v1::fs_request::Body::WatchControl(ctrl)) = &req.body {
            if let Some(w) = &watcher {
              w.apply_control(ctrl);
            }
            if outbound
              .send(v1::FsResponse {
                id: req.id,
                body: Some(v1::fs_response::Body::Ok(v1::FsOk {})),
              })
              .await
              .is_err()
            {
              stream_err = Some(crate::Error::backend(errno::EIO, "outbound fs response channel closed"));
              break;
            }
            continue;
          }
          let fs = fs.clone();
          let tx = outbound.clone();
          tasks.spawn(async move {
            let resp = fs.handle(req).await;
            let _ = tx.send(resp).await;
          });
        }
        Err(err) => {
          tracing::debug!("fs session stream error: {err}");
          stream_err = Some(crate::Error::Protocol(format!("fs session stream error: {err}")));
          break;
        }
      }
      while tasks.try_join_next().is_some() {}
    }

    while tasks.join_next().await.is_some() {}
    match stream_err {
      Some(err) => Err(err),
      None => Ok(()),
    }
  }
}
