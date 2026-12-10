//! Compile-time trait contracts (`Send + Sync`) and public API ergonomics tests.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use boxide_fs::client::{CacheConfig, FsClient, MountOptions, init_exec_epoch_at, record_exec_epoch_at};
use boxide_fs::server::{HostFs, HostFsBuilder, PathPolicy, PathPolicyBuilder};
use boxide_fs::{
  ChannelTransport, ClientTransport, Error, ErrorKind, FsBackend, FsBackendExt, FsCapabilities, FsLayer, RootPolicy, RootPolicyError,
  ServerTransport, rbep_cap,
};
use boxide_proto::rbep::v1::{self, FsLockMode};

fn assert_send_sync<T: Send + Sync>() {}

#[test]
fn public_types_are_send_and_sync() {
  assert_send_sync::<HostFs>();
  assert_send_sync::<HostFsBuilder>();
  assert_send_sync::<PathPolicy>();
  assert_send_sync::<PathPolicyBuilder>();
  assert_send_sync::<RootPolicy>();
  assert_send_sync::<FsCapabilities>();
  assert_send_sync::<CacheConfig>();
  assert_send_sync::<MountOptions>();
  assert_send_sync::<FsClient>();
  assert_send_sync::<Error>();
  assert_send_sync::<ErrorKind>();
  assert_send_sync::<RootPolicyError>();
}

#[test]
fn mount_options_and_cache_config_defaults_and_chainable_setters() {
  let cache = CacheConfig::default()
    .attr_ttl(Duration::from_secs(60))
    .entry_ttl(Duration::from_secs(30))
    .negative_ttl(Duration::from_secs(10))
    .small_file_cache(false)
    .write_behind(false)
    .prefetch(false)
    .max_io_bytes(131_072);

  let opts = MountOptions::new("/mnt/workspace")
    .executor("remote-dev")
    .source("/srv/project")
    .writable(false)
    .lock_mode(FsLockMode::Remote)
    .owner(1000, 1000)
    .allow_other(false)
    .case_insensitive(true)
    .watch_supported(true)
    .hybrid_tmp_dir("/tmp/custom-backing")
    .hybrid_tmp_local_prefixes(["app-paste", "app-*"])
    .exec_epoch_path("/run/custom/fs-epoch")
    .fs_name("custom-fs")
    .cache(cache);

  assert_eq!(opts.target, "/mnt/workspace");
  assert_eq!(opts.executor, "remote-dev");
  assert_eq!(opts.source, "/srv/project");
  assert!(!opts.writable);
  assert_eq!(opts.lock_mode, FsLockMode::Remote);
  assert_eq!((opts.uid, opts.gid), (1000, 1000));
  assert!(!opts.allow_other);
  assert!(opts.case_insensitive);
  assert!(opts.watch_supported);
  assert_eq!(opts.hybrid_tmp.as_deref(), Some(std::path::Path::new("/tmp/custom-backing")));
  assert_eq!(opts.hybrid_tmp_local_prefixes, vec!["app-paste".to_owned(), "app-*".to_owned()]);
  assert_eq!(opts.exec_epoch_path, std::path::Path::new("/run/custom/fs-epoch"));
  assert_eq!(opts.fs_name, "custom-fs");
  assert_eq!(opts.cache.attr_ttl, Duration::from_secs(60));
  assert_eq!(opts.cache.entry_ttl, Duration::from_secs(30));
  assert_eq!(opts.cache.negative_ttl, Duration::from_secs(10));
  assert!(!opts.cache.small_file_cache);
  assert!(!opts.cache.write_behind);
  assert!(!opts.cache.prefetch);
  assert_eq!(opts.cache.max_io_bytes, 131_072);

  let dir = tempfile::tempdir().unwrap();
  let epoch_path = dir.path().join("custom-epoch");
  init_exec_epoch_at(&epoch_path);
  record_exec_epoch_at(&epoch_path, "remote-dev", "/srv/project");
  let contents = std::fs::read_to_string(&epoch_path).unwrap();
  assert_eq!(contents, "remote-dev\t/srv/project\n");
}

#[test]
fn fs_capabilities_default_and_chainable_setters() {
  let caps = FsCapabilities::default().with_case_sensitive(true).with_symlink(true).with_compound(true).with_watch(true);

  let strings = caps.to_rbep_strings();
  assert!(strings.contains(&rbep_cap::CASE_SENSITIVE.to_owned()));
  assert!(strings.contains(&rbep_cap::SYMLINK.to_owned()));
  assert!(strings.contains(&rbep_cap::COMPOUND.to_owned()));
  assert!(strings.contains(&rbep_cap::WATCH.to_owned()));
  assert!(!strings.contains(&rbep_cap::OWNERSHIP.to_owned()));
}

#[tokio::test]
async fn fs_backend_layer_composition_and_channel_transport_roundtrip() {
  struct CountingLayer(Arc<AtomicUsize>);
  struct CountingBackend<B> {
    inner: B,
    hits: Arc<AtomicUsize>,
  }

  impl<B: FsBackend> FsLayer<B> for CountingLayer {
    type Backend = CountingBackend<B>;

    fn layer(&self, inner: B) -> Self::Backend {
      CountingBackend {
        inner,
        hits: Arc::clone(&self.0),
      }
    }
  }

  impl<B: FsBackend> FsBackend for CountingBackend<B> {
    fn capabilities(&self) -> FsCapabilities {
      self.inner.capabilities()
    }

    async fn handle(&self, req: v1::FsRequest) -> v1::FsResponse {
      self.hits.fetch_add(1, Ordering::SeqCst);
      self.inner.handle(req).await
    }
  }

  let dir = tempfile::tempdir().unwrap();
  std::fs::write(dir.path().join("hello.txt"), b"hello layered world").unwrap();

  let hits = Arc::new(AtomicUsize::new(0));
  let host_fs = HostFs::builder(dir.path()).build().unwrap();
  let layered = Arc::new(host_fs.clone().layer(CountingLayer(Arc::clone(&hits))));
  assert!(layered.capabilities().compound);

  let resp = layered
    .handle(v1::FsRequest {
      id: 1,
      body: Some(v1::fs_request::Body::Statfs(v1::FsStatFs {
        ino: boxide_fs::wire::ROOT_INO,
      })),
    })
    .await;
  assert!(matches!(resp.body, Some(v1::fs_response::Body::Statfs(_))));
  assert_eq!(hits.load(Ordering::SeqCst), 1);

  // Two-line ChannelTransport::pair wiring between HostFs::serve and FsClient::connect.
  let (client_tx, server_tx): (ClientTransport, ServerTransport) = ChannelTransport::pair(32);
  let mount_req = v1::FsMount {
    root: dir.path().to_string_lossy().into_owned().into_bytes(),
    ..Default::default()
  };
  let server = tokio::spawn(HostFs::serve(mount_req, server_tx, move |_| Ok(host_fs)));
  let (mounted, client) = FsClient::connect(client_tx).await.unwrap();
  assert_eq!(mounted.root.unwrap().ino, boxide_fs::wire::ROOT_INO);

  let entry = client.lookup(boxide_fs::wire::ROOT_INO, "hello.txt".into()).await.unwrap();
  let content = client.read_all(entry.attr.unwrap().ino).await.unwrap();
  assert_eq!(content, b"hello layered world");

  drop(client);
  server.await.unwrap().unwrap();
}
