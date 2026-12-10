//! Layered mount and cache configuration types ([`MountOptions`], [`CacheConfig`]).

use std::path::PathBuf;
use std::time::Duration;

use boxide_proto::rbep::v1::FsLockMode;

/// Default local backing directory for hybrid `/tmp` overlay mounts.
const DEFAULT_HYBRID_TMP_DIR: &str = "/run/boxide/tmp-local";

/// Default FUSE filesystem name reported to the kernel (`MountOption::FSName`).
const DEFAULT_FS_NAME: &str = "boxide-fs";

/// Cache and I/O tuning options for a FUSE3 mount.
#[derive(Debug, Clone, PartialEq, Eq)]
#[must_use]
pub struct CacheConfig {
  /// Kernel attribute cache TTL.
  pub attr_ttl: Duration,
  /// Kernel directory entry cache TTL.
  pub entry_ttl: Duration,
  /// Negative (`ENOENT`) lookup cache TTL.
  pub negative_ttl: Duration,
  /// Enable local read-through caching for small files.
  pub small_file_cache: bool,
  /// Enable asynchronous write-behind buffering.
  pub write_behind: bool,
  /// Enable eager background `PrefetchTree` warming on mount.
  pub prefetch: bool,
  /// Maximum single read/write payload size in bytes (`0` uses server/prefetcher default).
  pub max_io_bytes: u32,
}

impl CacheConfig {
  /// Default kernel attribute cache TTL for writable mounts.
  pub const DEFAULT_ATTR_TTL: Duration = Duration::from_secs(15);
  /// Default kernel directory entry cache TTL for writable mounts.
  pub const DEFAULT_ENTRY_TTL: Duration = Duration::from_secs(15);
  /// Default negative-lookup cache TTL for writable mounts.
  pub const DEFAULT_NEGATIVE_TTL: Duration = Duration::from_secs(15);
  /// Default kernel attribute and entry cache TTL for writable mounts backed
  /// by active host-side `FsEventBatch` push invalidation (`fs.watch`).
  pub const DEFAULT_WATCHED_TTL: Duration = Duration::from_secs(300);
  /// Default kernel attribute and entry cache TTL for read-only mounts.
  pub const DEFAULT_READONLY_TTL: Duration = Duration::from_secs(300);

  /// Configure the kernel attribute cache TTL.
  pub fn attr_ttl(mut self, ttl: Duration) -> Self {
    self.attr_ttl = ttl;
    self
  }

  /// Configure the kernel directory entry cache TTL.
  pub fn entry_ttl(mut self, ttl: Duration) -> Self {
    self.entry_ttl = ttl;
    self
  }

  /// Configure the negative (`ENOENT`) lookup cache TTL.
  pub fn negative_ttl(mut self, ttl: Duration) -> Self {
    self.negative_ttl = ttl;
    self
  }

  /// Enable or disable local read-through caching for small files.
  pub fn small_file_cache(mut self, enabled: bool) -> Self {
    self.small_file_cache = enabled;
    self
  }

  /// Enable or disable asynchronous write-behind buffering.
  pub fn write_behind(mut self, enabled: bool) -> Self {
    self.write_behind = enabled;
    self
  }

  /// Enable or disable eager background `PrefetchTree` warming on mount.
  pub fn prefetch(mut self, enabled: bool) -> Self {
    self.prefetch = enabled;
    self
  }

  /// Configure the maximum single read/write payload size in bytes.
  pub fn max_io_bytes(mut self, bytes: u32) -> Self {
    self.max_io_bytes = bytes;
    self
  }
}

impl Default for CacheConfig {
  fn default() -> Self {
    Self {
      attr_ttl: Self::DEFAULT_ATTR_TTL,
      entry_ttl: Self::DEFAULT_ENTRY_TTL,
      negative_ttl: Self::DEFAULT_NEGATIVE_TTL,
      small_file_cache: true,
      write_behind: true,
      prefetch: true,
      max_io_bytes: 0,
    }
  }
}

/// Options for mounting a host directory or regular file via RBEP v1.
#[derive(Debug, Clone, PartialEq, Eq)]
#[must_use]
pub struct MountOptions {
  /// Mount target path on this machine.
  pub target: String,
  /// Logical host/executor identifier used for scoped `exec_epoch` invalidation.
  pub executor: String,
  /// Directory or regular file path on the host.
  pub source: String,
  /// Whether the mount permits writes.
  pub writable: bool,
  /// POSIX file lock enforcement mode (`Local` or `Remote`).
  pub lock_mode: FsLockMode,
  /// Owner UID reported for mounted files and applied to newly created mount dirs.
  pub uid: u32,
  /// Owner GID reported for mounted files and applied to newly created mount dirs.
  pub gid: u32,
  /// Whether to request `allow_other` (`SessionACL::All`) when mounting.
  pub allow_other: bool,
  /// Cache and I/O tuning options.
  pub cache: CacheConfig,
  /// Optional local backing directory for hybrid `/tmp` overlay mode.
  pub hybrid_tmp: Option<PathBuf>,
  /// Additional top-level entry patterns under `/tmp` that stay on the local
  /// backing directory in hybrid `/tmp` mode.
  ///
  /// Each pattern matches a top-level entry name under `/tmp`:
  /// - Patterns ending with `*` (for example `"app-*"`) match any entry name
  ///   starting with the substring before the trailing `*`.
  /// - Any other non-empty pattern (for example `"app-paste"`) matches that
  ///   exact entry name.
  /// - Empty patterns (`""`) and a bare `"*"` are ignored.
  pub hybrid_tmp_local_prefixes: Vec<String>,
  /// Path to the shared `exec_epoch` invalidation log polled by writable mounts.
  ///
  /// Defaults to [`super::EXEC_EPOCH_PATH`].
  pub exec_epoch_path: PathBuf,
  /// FUSE filesystem name reported to the kernel (`MountOption::FSName`).
  ///
  /// Defaults to `"boxide-fs"`.
  pub fs_name: String,
  /// Whether the remote host filesystem is case-insensitive (negotiated from `FsMounted`).
  pub case_insensitive: bool,
  /// Whether the remote host pushes `FsEventBatch` invalidations (negotiated from `FsMounted`).
  pub watch_supported: bool,
}

impl MountOptions {
  /// Create mount options targeting `target` (writable, local locks, default caches).
  pub fn new(target: impl Into<String>) -> Self {
    Self {
      target: target.into(),
      executor: String::new(),
      source: String::new(),
      writable: true,
      lock_mode: FsLockMode::Local,
      uid: 0,
      gid: 0,
      allow_other: true,
      cache: CacheConfig::default(),
      hybrid_tmp: None,
      hybrid_tmp_local_prefixes: Vec::new(),
      exec_epoch_path: PathBuf::from(super::EXEC_EPOCH_PATH),
      fs_name: DEFAULT_FS_NAME.to_owned(),
      case_insensitive: false,
      watch_supported: false,
    }
  }

  /// Configure the logical host/executor identifier used for `exec_epoch` scoping.
  pub fn executor(mut self, executor: impl Into<String>) -> Self {
    self.executor = executor.into();
    self
  }

  /// Configure the host source path corresponding to this mount.
  pub fn source(mut self, source: impl Into<String>) -> Self {
    self.source = source.into();
    self
  }

  /// Configure whether the mount permits writes.
  pub fn writable(mut self, writable: bool) -> Self {
    self.writable = writable;
    if !writable && self.cache.attr_ttl == CacheConfig::DEFAULT_ATTR_TTL && self.cache.entry_ttl == CacheConfig::DEFAULT_ENTRY_TTL {
      self.cache.attr_ttl = CacheConfig::DEFAULT_READONLY_TTL;
      self.cache.entry_ttl = CacheConfig::DEFAULT_READONLY_TTL;
    }
    self
  }

  /// Configure the POSIX file lock enforcement mode.
  pub fn lock_mode(mut self, lock_mode: FsLockMode) -> Self {
    self.lock_mode = lock_mode;
    self
  }

  /// Configure the owner UID and GID reported for mounted files.
  pub fn owner(mut self, uid: u32, gid: u32) -> Self {
    self.uid = uid;
    self.gid = gid;
    self
  }

  /// Configure whether `allow_other` is requested on FUSE3 mount.
  pub fn allow_other(mut self, allow_other: bool) -> Self {
    self.allow_other = allow_other;
    self
  }

  /// Configure cache and I/O tuning options.
  pub fn cache(mut self, cache: CacheConfig) -> Self {
    self.cache = cache;
    self
  }

  /// Enable or disable hybrid `/tmp` local backing mode using the default
  /// local backing directory when enabled.
  pub fn hybrid_tmp(mut self, enabled: bool) -> Self {
    self.hybrid_tmp = if enabled {
      Some(self.hybrid_tmp.unwrap_or_else(|| PathBuf::from(DEFAULT_HYBRID_TMP_DIR)))
    } else {
      None
    };
    self
  }

  /// Enable hybrid `/tmp` local backing mode with an explicit backing directory.
  pub fn hybrid_tmp_dir(mut self, dir: impl Into<PathBuf>) -> Self {
    self.hybrid_tmp = Some(dir.into());
    self
  }

  /// Configure additional top-level entry patterns under `/tmp` that stay on
  /// the local backing directory in hybrid `/tmp` mode.
  ///
  /// Matching semantics for each pattern:
  /// - A pattern ending with `*` (for example `"app-*"`) matches any top-level
  ///   entry name starting with the substring before the trailing `*`.
  /// - Any other non-empty pattern (for example `"app-paste"`) matches that
  ///   exact top-level entry name.
  /// - Empty patterns (`""`) and bare `"*"` are ignored so callers cannot
  ///   accidentally capture every entry under `/tmp`.
  ///
  /// Built-in runtime rules (`cc-socks`, `.bun-*`, `*.so`, `*.so.<ver>`,
  /// `*.node`, Unix sockets, and FIFOs) always remain active regardless of this
  /// setting.
  pub fn hybrid_tmp_local_prefixes(mut self, prefixes: impl IntoIterator<Item = impl Into<String>>) -> Self {
    self.hybrid_tmp_local_prefixes = prefixes.into_iter().map(Into::into).collect();
    self
  }

  /// Configure the path to the shared `exec_epoch` invalidation log polled by
  /// writable mounts.
  pub fn exec_epoch_path(mut self, path: impl Into<PathBuf>) -> Self {
    self.exec_epoch_path = path.into();
    self
  }

  /// Configure the FUSE filesystem name (`MountOption::FSName`).
  pub fn fs_name(mut self, name: impl Into<String>) -> Self {
    self.fs_name = name.into();
    self
  }

  /// Configure whether the remote host filesystem is case-insensitive.
  pub fn case_insensitive(mut self, case_insensitive: bool) -> Self {
    self.case_insensitive = case_insensitive;
    self
  }

  /// Configure whether the remote host pushes `FsEventBatch` invalidations.
  pub fn watch_supported(mut self, watch_supported: bool) -> Self {
    self.watch_supported = watch_supported;
    self
  }

  /// Connect over `transport`, read the initial `FsMounted` handshake, and
  /// mount this FUSE3 filesystem at `self.target`.
  #[cfg(target_os = "linux")]
  pub async fn mount_fuse<T>(self, transport: T) -> anyhow::Result<super::MountGuard>
  where
    T: crate::transport::FsTransport<boxide_proto::rbep::v1::FsRequest, boxide_proto::rbep::v1::FsResponse>,
  {
    let (mounted, client) = super::FsClient::connect(transport).await?;
    super::spawn_mount(client, mounted, self).await
  }
}

impl Default for MountOptions {
  fn default() -> Self {
    Self::new("")
  }
}

/// True when `name` looks like a Linux ELF shared object or native addon
/// filename (`*.so`, `*.so.<version>` such as `libfoo.so.1.2`, or `*.node`
/// such as Bun/Node-API native addons).
#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
fn is_shared_library(name: &str) -> bool {
  if name.ends_with(".so") && name.len() > 3 {
    return true;
  }
  if name.ends_with(".node") && name.len() > 5 {
    return true;
  }
  if let Some((stem, ver)) = name.rsplit_once(".so.") {
    return !stem.is_empty() && !ver.is_empty() && ver.bytes().all(|b| b.is_ascii_digit() || b == b'.');
  }
  false
}

/// True when a top-level entry under `/tmp` matches a built-in runtime local
/// rule or one of the caller-configured `custom_prefixes`.
///
/// Built-in rules keep actor-local runtime artifacts (`cc-socks`, `.bun-*`,
/// `*.so`, `*.so.<ver>`, `*.node`) on local tmpfs. Custom patterns ending with
/// `*` match by prefix (ignoring bare `"*"`); all other non-empty patterns
/// match exact entry names.
#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
pub(crate) fn matches_hybrid_tmp_local_prefix(name: &str, custom_prefixes: &[String]) -> bool {
  if name == "cc-socks" || name.starts_with(".bun-") || is_shared_library(name) {
    return true;
  }
  custom_prefixes.iter().any(|pattern| {
    if let Some(prefix) = pattern.strip_suffix('*') {
      !prefix.is_empty() && name.starts_with(prefix)
    } else {
      !pattern.is_empty() && name == pattern
    }
  })
}

#[cfg(test)]
mod tests {
  use std::path::Path;

  use super::*;

  #[test]
  fn mount_options_customization_defaults_and_setters() {
    let defaults = MountOptions::new("/mnt/work");
    assert_eq!(defaults.fs_name, "boxide-fs");
    assert_eq!(defaults.exec_epoch_path, Path::new(crate::client::EXEC_EPOCH_PATH));
    assert!(defaults.hybrid_tmp_local_prefixes.is_empty());

    let custom = MountOptions::new("/mnt/work")
      .fs_name("custom-fs")
      .exec_epoch_path("/run/custom/fs-epoch")
      .hybrid_tmp_local_prefixes(["app-paste", "app-*"]);
    assert_eq!(custom.fs_name, "custom-fs");
    assert_eq!(custom.exec_epoch_path, Path::new("/run/custom/fs-epoch"));
    assert_eq!(custom.hybrid_tmp_local_prefixes, vec!["app-paste".to_owned(), "app-*".to_owned()]);
  }

  #[test]
  fn hybrid_tmp_local_prefix_matching_is_product_agnostic_and_supports_exact_and_wildcard() {
    // Built-in runtime rules remain active without custom patterns.
    assert!(matches_hybrid_tmp_local_prefix("cc-socks", &[]));
    assert!(matches_hybrid_tmp_local_prefix(".bun-1000-73b412e2ff3bc470.so", &[]));
    assert!(matches_hybrid_tmp_local_prefix(".bun-1000-cache", &[]));
    assert!(matches_hybrid_tmp_local_prefix("addon.node", &[]));
    assert!(matches_hybrid_tmp_local_prefix("libopentui.so", &[]));
    assert!(matches_hybrid_tmp_local_prefix("libfoo.so.1.2", &[]));

    // Product-specific prefixes are no longer hardcoded.
    assert!(!matches_hybrid_tmp_local_prefix("boxide-paste", &[]));
    assert!(!matches_hybrid_tmp_local_prefix("boxide-proxy-123", &[]));
    assert!(!matches_hybrid_tmp_local_prefix("ordinary.txt", &[]));

    // Custom exact and wildcard-prefix patterns.
    let custom = vec![
      "app-paste".to_owned(),
      "app-worker-*".to_owned(),
      String::new(),
      "*".to_owned(),
    ];
    assert!(matches_hybrid_tmp_local_prefix("app-paste", &custom));
    assert!(!matches_hybrid_tmp_local_prefix("app-paste-2", &custom));
    assert!(matches_hybrid_tmp_local_prefix("app-worker-123", &custom));
    assert!(matches_hybrid_tmp_local_prefix("app-worker-", &custom));
    assert!(!matches_hybrid_tmp_local_prefix("app-worker", &custom));
    assert!(!matches_hybrid_tmp_local_prefix("unrelated-file", &custom));
  }
}
