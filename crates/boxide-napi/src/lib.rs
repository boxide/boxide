//! Node.js / Bun `napi-rs` bindings for `boxide-fs`.

use std::path::Path;
use std::sync::{Arc, Mutex, MutexGuard};

use boxide_fs::server::{HostFs, PathPolicy, WatchHandle};
use boxide_fs::wire::errno;
use boxide_fs::{FsCapabilities, RootPolicy, probe_case_sensitivity};
use boxide_proto::rbep::v1;
use napi::Result;
use napi::bindgen_prelude::Buffer;
use napi_derive::napi;
use prost::Message;
use tokio::sync::mpsc;

/// Bounded capacity for debounced `FsEventBatch` frames waiting for JS to pull
/// via `nextWatchEvent`. When full, `boxide-fs`'s watcher collapses pending
/// events into `FS_EVENT_KIND_OVERFLOW`.
const WATCH_EVENT_QUEUE_CAPACITY: usize = 64;

/// Filesystem capabilities returned to JavaScript / TypeScript.
#[napi(object)]
pub struct JsFsCapabilities {
  pub case_sensitive: bool,
  pub symlink: bool,
  pub hard_link: bool,
  pub rename_replace_open: bool,
  pub locks: bool,
  pub ownership: bool,
  pub compound: bool,
  pub prefetch_tree: bool,
  pub watch: bool,
  /// Canonical RBEP v1 §7 capability strings (e.g. `"fs.case-sensitive"`).
  pub rbep_capabilities: Vec<String>,
}

impl From<FsCapabilities> for JsFsCapabilities {
  fn from(caps: FsCapabilities) -> Self {
    let rbep_capabilities = caps.to_rbep_strings();
    Self {
      case_sensitive: caps.case_sensitive,
      symlink: caps.symlink,
      hard_link: caps.hard_link,
      rename_replace_open: caps.rename_replace_open,
      locks: caps.locks,
      ownership: caps.ownership,
      compound: caps.compound,
      prefetch_tree: caps.prefetch_tree,
      watch: caps.watch,
      rbep_capabilities,
    }
  }
}

/// Probe OS and mount filesystem capabilities matching RBEP v1 §7.
///
/// Pass an optional directory path to probe mount-specific properties such as
/// case sensitivity; omit it to use host OS defaults.
#[napi]
pub fn fs_capabilities(dir: Option<String>) -> Result<JsFsCapabilities> {
  let caps = FsCapabilities::probe(dir.as_deref().map(Path::new))
    .map_err(|err| napi::Error::from_reason(format!("failed to probe fs capabilities: {err}")))?;
  Ok(caps.into())
}

/// Non-destructively probe whether the filesystem backing `dir` is
/// case-sensitive.
#[napi]
pub fn is_path_case_sensitive(dir: String) -> Result<bool> {
  probe_case_sensitivity(Path::new(&dir)).map_err(|err| napi::Error::from_reason(format!("case-sensitivity probe failed: {err}")))
}

/// Resolve `requested` against `allowedRoots`, canonicalizing symlinks and
/// rejecting any path that escapes the allowed roots.
#[napi]
pub fn resolve_root(allowed_roots: Vec<String>, requested: String) -> Result<String> {
  let root_policy = RootPolicy::new(&allowed_roots).map_err(|err| napi::Error::from_reason(err.to_string()))?;
  let resolved = root_policy.resolve(Path::new(&requested)).map_err(|err| napi::Error::from_reason(err.to_string()))?;
  Ok(resolved.to_string_lossy().into_owned())
}

/// Configuration options for opening a [`NativeHostFs`] mount.
#[napi(object)]
#[derive(Debug, Default, Clone)]
pub struct NativeHostFsOptions {
  /// When true, reject all mutating operations with `EROFS`.
  pub read_only: Option<bool>,
  /// Negotiated advisory lock mode: `"local"` (default) or `"remote"`.
  pub lock_mode: Option<String>,
  /// Path rules to hide from lookup, directory listing, and tree prefetch.
  pub exclude: Option<Vec<String>>,
  /// Path rules under which mutating operations fail with `EROFS`.
  pub read_only_paths: Option<Vec<String>>,
  /// Optional allowed root directories confining `root`.
  pub allowed_roots: Option<Vec<String>>,
}

struct WatchState {
  handle: WatchHandle,
  rx: Arc<tokio::sync::Mutex<mpsc::Receiver<v1::FsResponse>>>,
}

fn lock_watch(mutex: &Mutex<Option<WatchState>>) -> MutexGuard<'_, Option<WatchState>> {
  mutex.lock().unwrap_or_else(|err| err.into_inner())
}

/// Native RBEP v1 host filesystem engine backed by [`boxide_fs::server::HostFs`].
#[napi]
pub struct NativeHostFs {
  inner: HostFs,
  watch: Mutex<Option<WatchState>>,
}

#[napi]
impl NativeHostFs {
  /// Open a host filesystem mount rooted at `root`.
  #[napi(factory)]
  pub fn open(root: String, options: Option<NativeHostFsOptions>) -> Result<Self> {
    let fs = open_host_fs(&root, options).map_err(napi::Error::from_reason)?;
    Ok(Self {
      inner: fs,
      watch: Mutex::new(None),
    })
  }

  /// Canonical or configured root path served by this mount.
  #[napi]
  pub fn root(&self) -> String {
    self.inner.root().to_string_lossy().into_owned()
  }

  /// Whether this mount rejects mutating operations with `EROFS`.
  #[napi]
  pub fn is_read_only(&self) -> bool {
    self.inner.is_read_only()
  }

  /// True when the backing workspace filesystem is case-sensitive.
  #[napi]
  pub fn is_case_sensitive(&self) -> bool {
    self.inner.is_case_sensitive()
  }

  /// True when a host filesystem watcher is currently active on this mount.
  #[napi]
  pub fn is_watching(&self) -> bool {
    lock_watch(&self.watch).is_some()
  }

  /// Probed filesystem capabilities for this mount.
  ///
  /// `watch` (`fs.watch`) is reported `true` only while a host watcher is
  /// actively running via [`NativeHostFs::start_watch`].
  #[napi]
  pub fn capabilities(&self) -> JsFsCapabilities {
    let mut caps = self.inner.capabilities().clone();
    caps.watch = self.is_watching();
    caps.into()
  }

  /// Start the host filesystem watcher for this mount.
  ///
  /// Returns `true` when the watcher is active and `false` if this mount is
  /// read-only, a single-file root, or the OS watcher could not be initialized.
  #[napi]
  pub async fn start_watch(&self) -> Result<bool> {
    Ok(start_watch_state(&self.inner, &self.watch).await)
  }

  /// Stop the active host filesystem watcher (if any) and close the event
  /// queue so any pending `nextWatchEvent()` call resolves to `null`.
  #[napi]
  pub fn stop_watch(&self) {
    let old = lock_watch(&self.watch).take();
    drop(old);
  }

  /// Await the next debounced `rbep.v1.FsResponse` (`id = 0`, `FsEvents`)
  /// frame from the active host watcher, encoded as a Protobuf `Buffer`.
  ///
  /// Resolves to `null` when no watcher is active or after `stopWatch()` stops
  /// the watcher.
  #[napi]
  pub async fn next_watch_event(&self) -> Result<Option<Buffer>> {
    let bytes = next_watch_event_bytes(&self.watch).await;
    Ok(bytes.map(Buffer::from))
  }

  /// Encode the initial `rbep.v1.FsMounted` reply as a Protobuf `Buffer`.
  #[napi]
  pub fn mounted_reply(&self, lock_mode: Option<String>) -> Result<Buffer> {
    let bytes = encode_mounted_reply(&self.inner, lock_mode.as_deref(), self.is_watching()).map_err(napi::Error::from_reason)?;
    Ok(Buffer::from(bytes))
  }

  /// Synchronously decode an `rbep.v1.FsRequest`, dispatch it against `HostFs`,
  /// and return the encoded `rbep.v1.FsResponse`.
  #[napi]
  pub fn handle_request_sync(&self, request_bytes: Buffer) -> Result<Buffer> {
    let bytes = dispatch_request_bytes(&self.inner, &self.watch, &request_bytes).map_err(napi::Error::from_reason)?;
    Ok(Buffer::from(bytes))
  }

  /// Asynchronously decode an `rbep.v1.FsRequest`, dispatch it via
  /// `HostFs::handle` on the Tokio runtime, and return the encoded
  /// `rbep.v1.FsResponse`.
  #[napi]
  pub async fn handle_request(&self, request_bytes: Buffer) -> Result<Buffer> {
    let bytes = dispatch_request_bytes_async(&self.inner, &self.watch, &request_bytes).await.map_err(napi::Error::from_reason)?;
    Ok(Buffer::from(bytes))
  }
}

fn parse_lock_mode(raw: &str) -> std::result::Result<v1::FsLockMode, String> {
  match raw {
    "local" => Ok(v1::FsLockMode::Local),
    "remote" => Ok(v1::FsLockMode::Remote),
    other => Err(format!("invalid lock_mode {other:?}: expected \"local\" or \"remote\"")),
  }
}

fn open_host_fs(root: &str, options: Option<NativeHostFsOptions>) -> std::result::Result<HostFs, String> {
  let opts = options.unwrap_or_default();
  let mut builder = HostFs::builder(root);

  if let Some(read_only) = opts.read_only {
    builder = builder.read_only(read_only);
  }
  if let Some(lock_mode) = opts.lock_mode.as_deref() {
    builder = builder.lock_mode(parse_lock_mode(lock_mode)?);
  }
  if let Some(allowed_roots) = opts.allowed_roots {
    let root_policy = RootPolicy::new(&allowed_roots).map_err(|err| err.to_string())?;
    builder = builder.root_policy(root_policy);
  }

  let exclude = opts.exclude.unwrap_or_default();
  let read_only_paths = opts.read_only_paths.unwrap_or_default();
  if !exclude.is_empty() || !read_only_paths.is_empty() {
    let policy =
      PathPolicy::builder().root(Path::new(root)).exclude(exclude).read_only(read_only_paths).build().map_err(|err| err.to_string())?;
    builder = builder.policy(policy);
  }

  builder.build().map_err(|err| err.to_string())
}

async fn start_watch_state(fs: &HostFs, watch: &Mutex<Option<WatchState>>) -> bool {
  if lock_watch(watch).is_some() {
    return true;
  }
  let (tx, rx) = mpsc::channel(WATCH_EVENT_QUEUE_CAPACITY);
  let Some(handle) = fs.start_watch(tx).await else {
    return false;
  };
  let mut guard = lock_watch(watch);
  if guard.is_none() {
    *guard = Some(WatchState {
      handle,
      rx: Arc::new(tokio::sync::Mutex::new(rx)),
    });
  }
  true
}

async fn next_watch_event_bytes(watch: &Mutex<Option<WatchState>>) -> Option<Vec<u8>> {
  let rx = {
    let guard = lock_watch(watch);
    guard.as_ref().map(|state| Arc::clone(&state.rx))
  }?;
  let mut rx_guard = rx.lock().await;
  rx_guard.recv().await.map(|resp| resp.encode_to_vec())
}

fn handle_watch_control(watch: &Mutex<Option<WatchState>>, id: u64, ctrl: &v1::FsWatchControl) -> v1::FsResponse {
  let guard = lock_watch(watch);
  if let Some(state) = guard.as_ref() {
    state.handle.apply_control(ctrl);
    v1::FsResponse {
      id,
      body: Some(v1::fs_response::Body::Ok(v1::FsOk {})),
    }
  } else {
    v1::FsResponse {
      id,
      body: Some(v1::fs_response::Body::Error(v1::FsError {
        errno: errno::ENOSYS,
        message: "fs.watch is not active".into(),
      })),
    }
  }
}

fn encode_mounted_reply(fs: &HostFs, lock_mode: Option<&str>, watch_active: bool) -> std::result::Result<Vec<u8>, String> {
  let mode = match lock_mode {
    Some(raw) => parse_lock_mode(raw)?,
    None => fs.lock_mode(),
  };
  let mounted = fs.mounted_reply_with_watch(mode, watch_active);
  Ok(mounted.encode_to_vec())
}

fn dispatch_request_bytes(fs: &HostFs, watch: &Mutex<Option<WatchState>>, request_bytes: &[u8]) -> std::result::Result<Vec<u8>, String> {
  let req = v1::FsRequest::decode(request_bytes).map_err(|err| format!("failed to decode rbep.v1.FsRequest: {err}"))?;
  let resp = if let Some(v1::fs_request::Body::WatchControl(ctrl)) = &req.body {
    handle_watch_control(watch, req.id, ctrl)
  } else {
    fs.handle_request(&req)
  };
  Ok(resp.encode_to_vec())
}

async fn dispatch_request_bytes_async(
  fs: &HostFs,
  watch: &Mutex<Option<WatchState>>,
  request_bytes: &[u8],
) -> std::result::Result<Vec<u8>, String> {
  let req = v1::FsRequest::decode(request_bytes).map_err(|err| format!("failed to decode rbep.v1.FsRequest: {err}"))?;
  let resp = if let Some(v1::fs_request::Body::WatchControl(ctrl)) = &req.body {
    handle_watch_control(watch, req.id, ctrl)
  } else {
    fs.handle(req).await
  };
  Ok(resp.encode_to_vec())
}

#[cfg(test)]
mod tests {
  use std::fs;
  use std::sync::Mutex;

  use boxide_fs::wire::{DEFAULT_MAX_IO_BYTES, ROOT_INO};
  use boxide_fs::wire::{errno, linux_flags};
  use boxide_proto::rbep::v1;
  use prost::Message;
  use tempfile::TempDir;

  use super::{
    NativeHostFsOptions, WatchState, dispatch_request_bytes, dispatch_request_bytes_async, encode_mounted_reply, next_watch_event_bytes,
    open_host_fs, start_watch_state,
  };

  fn encode_req(id: u64, body: v1::fs_request::Body) -> Vec<u8> {
    v1::FsRequest {
      id,
      body: Some(body),
    }
    .encode_to_vec()
  }

  fn decode_resp(bytes: &[u8]) -> v1::FsResponse {
    v1::FsResponse::decode(bytes).expect("decode FsResponse")
  }

  #[test]
  fn open_respects_options_and_allowed_roots() {
    let outer = TempDir::new().unwrap();
    let workspace = outer.path().join("workspace");
    fs::create_dir_all(&workspace).unwrap();

    let fs_handle = open_host_fs(
      &workspace.to_string_lossy(),
      Some(NativeHostFsOptions {
        read_only: Some(true),
        lock_mode: Some("remote".into()),
        allowed_roots: Some(vec![outer.path().to_string_lossy().into_owned()]),
        ..Default::default()
      }),
    )
    .expect("open confined workspace");

    assert!(fs_handle.is_read_only());
    assert_eq!(fs_handle.lock_mode(), v1::FsLockMode::Remote);
    assert_eq!(fs_handle.root(), dunce::canonicalize(&workspace).unwrap());

    // Escaping allowed_roots must fail.
    let outside = TempDir::new().unwrap();
    let err = open_host_fs(
      &outside.path().to_string_lossy(),
      Some(NativeHostFsOptions {
        allowed_roots: Some(vec![outer.path().to_string_lossy().into_owned()]),
        ..Default::default()
      }),
    )
    .err()
    .expect("outside root should be rejected");
    assert!(err.contains("escapes allowed roots"), "unexpected error: {err}");

    // Invalid lock_mode must fail.
    let err = open_host_fs(
      &workspace.to_string_lossy(),
      Some(NativeHostFsOptions {
        lock_mode: Some("invalid".into()),
        ..Default::default()
      }),
    )
    .err()
    .expect("invalid lock_mode should be rejected");
    assert!(err.contains("invalid lock_mode"), "unexpected error: {err}");
  }

  #[test]
  fn mounted_reply_encodes_capabilities_and_lock_mode() {
    let dir = TempDir::new().unwrap();
    let host_fs = open_host_fs(
      &dir.path().to_string_lossy(),
      Some(NativeHostFsOptions {
        read_only: Some(true),
        ..Default::default()
      }),
    )
    .unwrap();

    let default_bytes = encode_mounted_reply(&host_fs, None, false).unwrap();
    let mounted = v1::FsMounted::decode(default_bytes.as_slice()).unwrap();
    assert_eq!(mounted.root.as_ref().unwrap().ino, ROOT_INO);
    assert_eq!(mounted.lock_mode, v1::FsLockMode::Local as i32);
    assert!(mounted.read_only);
    assert_eq!(mounted.max_io_bytes, DEFAULT_MAX_IO_BYTES);
    assert!(mounted.capabilities.contains(&"fs.compound".to_owned()));
    assert!(!mounted.capabilities.contains(&"fs.watch".to_owned()));

    let watch_bytes = encode_mounted_reply(&host_fs, None, true).unwrap();
    let mounted_watch = v1::FsMounted::decode(watch_bytes.as_slice()).unwrap();
    assert!(mounted_watch.capabilities.contains(&"fs.watch".to_owned()));

    let remote_bytes = encode_mounted_reply(&host_fs, Some("remote"), false).unwrap();
    let mounted_remote = v1::FsMounted::decode(remote_bytes.as_slice()).unwrap();
    assert_eq!(mounted_remote.lock_mode, v1::FsLockMode::Remote as i32);

    assert!(encode_mounted_reply(&host_fs, Some("bogus"), false).is_err());
  }

  #[test]
  fn dispatch_statfs_and_lookup_over_protobuf_bytes() {
    let dir = TempDir::new().unwrap();
    fs::write(dir.path().join("hello.txt"), b"hello world").unwrap();
    let host_fs = open_host_fs(&dir.path().to_string_lossy(), None).unwrap();

    let watch: Mutex<Option<WatchState>> = Mutex::new(None);

    // Statfs
    let statfs_req = encode_req(10, v1::fs_request::Body::Statfs(v1::FsStatFs { ino: ROOT_INO }));
    let statfs_resp = decode_resp(&dispatch_request_bytes(&host_fs, &watch, &statfs_req).unwrap());
    assert_eq!(statfs_resp.id, 10);
    match statfs_resp.body {
      Some(v1::fs_response::Body::Statfs(stat)) => assert!(stat.bsize > 0),
      other => panic!("expected Statfs response, got {other:?}"),
    }

    // Lookup existing file
    let lookup_req = encode_req(
      11,
      v1::fs_request::Body::Lookup(v1::FsLookup {
        parent: ROOT_INO,
        name: b"hello.txt".to_vec(),
      }),
    );
    let lookup_resp = decode_resp(&dispatch_request_bytes(&host_fs, &watch, &lookup_req).unwrap());
    assert_eq!(lookup_resp.id, 11);
    match lookup_resp.body {
      Some(v1::fs_response::Body::Entry(entry)) => {
        let attr = entry.attr.expect("entry attr");
        assert_eq!(attr.size, 11);
      }
      other => panic!("expected Entry response, got {other:?}"),
    }

    // Lookup missing file -> ENOENT
    let missing_req = encode_req(
      12,
      v1::fs_request::Body::Lookup(v1::FsLookup {
        parent: ROOT_INO,
        name: b"missing.txt".to_vec(),
      }),
    );
    let missing_resp = decode_resp(&dispatch_request_bytes(&host_fs, &watch, &missing_req).unwrap());
    assert_eq!(missing_resp.id, 12);
    match missing_resp.body {
      Some(v1::fs_response::Body::Error(err)) => assert_eq!(err.errno, errno::ENOENT),
      other => panic!("expected ENOENT error, got {other:?}"),
    }
  }

  #[tokio::test]
  async fn dispatch_open_and_read_sync_and_async() {
    let dir = TempDir::new().unwrap();
    fs::write(dir.path().join("notes.txt"), b"native host fs payload").unwrap();
    let host_fs = open_host_fs(&dir.path().to_string_lossy(), None).unwrap();

    let watch: Mutex<Option<WatchState>> = Mutex::new(None);

    // Lookup -> ino
    let lookup_req = encode_req(
      1,
      v1::fs_request::Body::Lookup(v1::FsLookup {
        parent: ROOT_INO,
        name: b"notes.txt".to_vec(),
      }),
    );
    let lookup_resp = decode_resp(&dispatch_request_bytes(&host_fs, &watch, &lookup_req).unwrap());
    let ino = match lookup_resp.body {
      Some(v1::fs_response::Body::Entry(entry)) => entry.attr.unwrap().ino,
      other => panic!("expected Entry, got {other:?}"),
    };

    // Open (sync)
    let open_req = encode_req(
      2,
      v1::fs_request::Body::Open(v1::FsOpen {
        ino,
        flags: linux_flags::O_RDONLY,
        ..Default::default()
      }),
    );
    let open_resp = decode_resp(&dispatch_request_bytes(&host_fs, &watch, &open_req).unwrap());
    let fh = match open_resp.body {
      Some(v1::fs_response::Body::Opened(opened)) => opened.fh,
      other => panic!("expected Opened, got {other:?}"),
    };

    // Read (sync)
    let read_req = encode_req(
      3,
      v1::fs_request::Body::Read(v1::FsRead {
        ino,
        fh,
        offset: 0,
        size: 64,
      }),
    );
    let read_resp = decode_resp(&dispatch_request_bytes(&host_fs, &watch, &read_req).unwrap());
    assert_eq!(read_resp.id, 3);
    match read_resp.body {
      Some(v1::fs_response::Body::Data(data)) => assert_eq!(data.data, b"native host fs payload"),
      other => panic!("expected Data, got {other:?}"),
    }

    // Read (async via HostFs::handle)
    let read_req_async = encode_req(
      4,
      v1::fs_request::Body::Read(v1::FsRead {
        ino,
        fh,
        offset: 7,
        size: 7,
      }),
    );
    let read_resp_async = decode_resp(&dispatch_request_bytes_async(&host_fs, &watch, &read_req_async).await.unwrap());
    assert_eq!(read_resp_async.id, 4);
    match read_resp_async.body {
      Some(v1::fs_response::Body::Data(data)) => assert_eq!(data.data, b"host fs"),
      other => panic!("expected Data, got {other:?}"),
    }
  }

  #[test]
  fn dispatch_enforces_path_policy_exclude() {
    let dir = TempDir::new().unwrap();
    fs::write(dir.path().join("secret.env"), b"API_KEY=123").unwrap();
    fs::write(dir.path().join("public.txt"), b"visible").unwrap();

    let host_fs = open_host_fs(
      &dir.path().to_string_lossy(),
      Some(NativeHostFsOptions {
        exclude: Some(vec!["secret.env".into()]),
        ..Default::default()
      }),
    )
    .unwrap();

    let watch: Mutex<Option<WatchState>> = Mutex::new(None);
    let excluded_req = encode_req(
      20,
      v1::fs_request::Body::Lookup(v1::FsLookup {
        parent: ROOT_INO,
        name: b"secret.env".to_vec(),
      }),
    );
    let excluded_resp = decode_resp(&dispatch_request_bytes(&host_fs, &watch, &excluded_req).unwrap());
    match excluded_resp.body {
      Some(v1::fs_response::Body::Error(err)) => assert_eq!(err.errno, errno::ENOENT),
      other => panic!("expected excluded path to return ENOENT, got {other:?}"),
    }

    let visible_req = encode_req(
      21,
      v1::fs_request::Body::Lookup(v1::FsLookup {
        parent: ROOT_INO,
        name: b"public.txt".to_vec(),
      }),
    );
    let visible_resp = decode_resp(&dispatch_request_bytes(&host_fs, &watch, &visible_req).unwrap());
    match visible_resp.body {
      Some(v1::fs_response::Body::Entry(entry)) => {
        assert_eq!(entry.attr.unwrap().size, 7);
      }
      other => panic!("expected visible path to resolve, got {other:?}"),
    }
  }

  #[tokio::test]
  async fn watch_lifecycle_streams_events_and_handles_control() {
    let dir = TempDir::new().unwrap();
    let tracked = dir.path().join("watched.txt");
    fs::write(&tracked, b"v1").unwrap();

    let host_fs = open_host_fs(&dir.path().to_string_lossy(), None).unwrap();
    let watch: Mutex<Option<WatchState>> = Mutex::new(None);

    // Before start_watch, WatchControl returns ENOSYS.
    let ctrl_req = encode_req(
      30,
      v1::fs_request::Body::WatchControl(v1::FsWatchControl {
        enabled: true,
        debounce_ms: 25,
      }),
    );
    let ctrl_before = decode_resp(&dispatch_request_bytes_async(&host_fs, &watch, &ctrl_req).await.unwrap());
    match ctrl_before.body {
      Some(v1::fs_response::Body::Error(err)) => assert_eq!(err.errno, errno::ENOSYS),
      other => panic!("expected ENOSYS before start_watch, got {other:?}"),
    }
    assert!(next_watch_event_bytes(&watch).await.is_none());

    // Start watch and lookup the file so its session inode is tracked.
    assert!(start_watch_state(&host_fs, &watch).await);
    let lookup_req = encode_req(
      31,
      v1::fs_request::Body::Lookup(v1::FsLookup {
        parent: ROOT_INO,
        name: b"watched.txt".to_vec(),
      }),
    );
    let lookup_resp = decode_resp(&dispatch_request_bytes_async(&host_fs, &watch, &lookup_req).await.unwrap());
    let tracked_ino = match lookup_resp.body {
      Some(v1::fs_response::Body::Entry(entry)) => entry.attr.unwrap().ino,
      other => panic!("expected Entry, got {other:?}"),
    };

    // WatchControl succeeds once watcher is active.
    let ctrl_after = decode_resp(&dispatch_request_bytes_async(&host_fs, &watch, &ctrl_req).await.unwrap());
    assert!(matches!(ctrl_after.body, Some(v1::fs_response::Body::Ok(_))));

    // Give the OS watcher a brief moment to arm on macOS FSEvents / Linux inotify.
    tokio::time::sleep(std::time::Duration::from_millis(80)).await;
    fs::write(&tracked, b"v2-external").unwrap();

    let event = tokio::time::timeout(std::time::Duration::from_secs(5), async {
      loop {
        let raw = next_watch_event_bytes(&watch).await.expect("watch event batch");
        let resp = decode_resp(&raw);
        assert_eq!(resp.id, 0);
        if let Some(v1::fs_response::Body::FsEvents(batch)) = resp.body
          && let Some(ev) = batch.events.into_iter().find(|e| e.path == b"watched.txt")
        {
          return (batch.seq, ev);
        }
      }
    })
    .await
    .expect("expected FsEventBatch within 5s after external host write");

    assert!(event.0 >= 1);
    assert_eq!(event.1.ino, tracked_ino);
    assert_eq!(event.1.parent_ino, ROOT_INO);

    // Stopping the watcher closes the queue cleanly.
    drop(watch.lock().unwrap().take());
    assert!(next_watch_event_bytes(&watch).await.is_none());
  }

  #[tokio::test]
  async fn read_only_mount_does_not_start_watch() {
    let dir = TempDir::new().unwrap();
    let host_fs = open_host_fs(
      &dir.path().to_string_lossy(),
      Some(NativeHostFsOptions {
        read_only: Some(true),
        ..Default::default()
      }),
    )
    .unwrap();
    let watch: Mutex<Option<WatchState>> = Mutex::new(None);
    assert!(!start_watch_state(&host_fs, &watch).await);
  }
}
