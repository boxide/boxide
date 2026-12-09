//! Local-socket and actor-private tmpfs overlay for hybrid `/tmp` mounts.
//!
//! When `host_fs` mounts `/tmp` in `hybrid` mode, ordinary files pass through
//! to the executor's temporary directory (`/private/tmp` on macOS, `/tmp` on
//! Linux), while:
//! - Unix domain sockets (`S_IFSOCK`) and named pipes (`S_IFIFO`) created
//!   anywhere under `/tmp` stay actor-local with stable synthetic FUSE inodes
//!   so Linux `bind(2)`/`connect(2)` resolve against the same kernel VFS inode
//!   without crossing FUSE RPCs.
//! - Actor-private top-level prefixes (`cc-socks`, `boxide-paste`, `boxide-*`,
//!   `.bun-*`) and extracted Linux shared libraries (`*.so`, `*.so.<ver>`,
//!   `*.node`) live entirely on the actor's local backing directory
//!   (`/run/boxide/tmp-local` or the driver's per-run `tmp-local`), avoiding WAN
//!   traffic and keeping actor-internal runtime state out of the user's host
//!   `/private/tmp`.

use std::collections::{BTreeMap, HashMap};
use std::fs::{self, File, OpenOptions};
use std::os::unix::fs::{FileExt as _, MetadataExt as _, OpenOptionsExt as _, PermissionsExt as _, symlink as unix_symlink};
use std::path::PathBuf;
use std::sync::Mutex;
use std::time::{SystemTime, UNIX_EPOCH};

use crate::client::cache::inode_ledger::HYBRID_LOCAL_INO_BIT;
use crate::sync::lock;
use crate::wire::{FileName, ROOT_INO, errno, io_error_to_linux_errno, linux_flags, mode_bits};

/// High bit marking open file handles owned by [`HybridTmpOverlay`].
/// Disjoint from `SmallFileCache`'s `1 << 63` handle bit and remote handles.
pub(crate) const HYBRID_LOCAL_FH_BIT: u64 = 1 << 62;

/// Default actor-local tmpfs directory backing hybrid `/tmp` entries.
pub(crate) const DEFAULT_BACKING_DIR: &str = "/run/boxide/tmp-local";

/// File kind for a local overlay inode.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum LocalKind {
  Regular,
  Directory,
  Symlink,
  Socket,
  NamedPipe,
}

/// Platform-neutral attributes returned by [`HybridTmpOverlay`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct LocalAttr {
  pub(crate) ino: u64,
  pub(crate) size: u64,
  pub(crate) blocks: u64,
  pub(crate) atime_sec: i64,
  pub(crate) atime_nsec: u32,
  pub(crate) mtime_sec: i64,
  pub(crate) mtime_nsec: u32,
  pub(crate) ctime_sec: i64,
  pub(crate) ctime_nsec: u32,
  pub(crate) kind: LocalKind,
  pub(crate) perm: u16,
  pub(crate) nlink: u32,
  pub(crate) uid: u32,
  pub(crate) gid: u32,
  pub(crate) blksize: u32,
}

/// A local child directory entry merged into `readdirplus`.
#[derive(Debug, Clone)]
pub(crate) struct LocalDirEntry {
  pub(crate) ino: u64,
  pub(crate) name: String,
  pub(crate) attr: LocalAttr,
}

/// Outcome of [`HybridTmpOverlay::rename`], telling the FUSE layer whether
/// the rename completed locally, should proceed remotely, or requires a
/// cross-layer copy-and-unlink migration for a regular file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum RenameOutcome {
  /// Completed completely inside the local overlay.
  Local,
  /// Both source and destination live on the remote filesystem.
  Remote,
  /// Source is on the remote filesystem and destination belongs in the local overlay.
  RemoteToLocal,
  /// Source is a local backing regular file and destination is on the remote filesystem.
  LocalToRemote { src_path: PathBuf, perm: u16 },
}

/// True when `name` looks like a Linux ELF shared object or native addon
/// filename (`*.so`, `*.so.<version>` such as `libfoo.so.1.2`, or `*.node`
/// such as Bun/Node-API native addons). Extracted runtime libraries in `/tmp`
/// (e.g. Bun's `libopentui` `.so` and `.node` files) are only loadable inside
/// the Linux actor and should never traverse `FsService` to the executor host.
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

/// True when a top-level entry under `/tmp` belongs exclusively to the actor
/// and should stay on local tmpfs rather than crossing `FsService`.
pub(crate) fn is_local_prefix(name: &str) -> bool {
  name == "cc-socks" || name == "boxide-paste" || name.starts_with("boxide-") || name.starts_with(".bun-") || is_shared_library(name)
}

struct LocalNode {
  ino: u64,
  parent: u64,
  name: String,
  kind: LocalKind,
  perm: u16,
  /// Backing filesystem path under `backing_root` for Regular/Directory/Symlink
  /// nodes; `None` for virtual in-memory `Socket` / `NamedPipe` nodes.
  path: Option<PathBuf>,
  atime: (i64, u32),
  mtime: (i64, u32),
  ctime: (i64, u32),
}

struct HybridState {
  backing_root: PathBuf,
  backing_ready: bool,
  uid: u32,
  gid: u32,
  next_ino: u64,
  next_fh: u64,
  nodes: HashMap<u64, LocalNode>,
  children: HashMap<u64, BTreeMap<String, u64>>,
  handles: HashMap<u64, File>,
}

/// Thread-safe local-socket and actor-prefix overlay for a hybrid `/tmp` mount.
pub(crate) struct HybridTmpOverlay {
  state: Mutex<HybridState>,
}

fn now_ts() -> (i64, u32) {
  match SystemTime::now().duration_since(UNIX_EPOCH) {
    Ok(d) => (d.as_secs() as i64, d.subsec_nanos()),
    Err(_) => (0, 0),
  }
}

fn validate_name(name: &str) -> Result<(), i32> {
  FileName::parse(name).map(|_| ()).map_err(|e| e.errno)
}

impl HybridState {
  fn ensure_backing_root(&mut self) -> Result<(), i32> {
    if self.backing_ready {
      return Ok(());
    }
    fs::create_dir_all(&self.backing_root).map_err(|e| io_error_to_linux_errno(&e))?;
    let _ = fs::set_permissions(&self.backing_root, fs::Permissions::from_mode(0o1777));
    self.backing_ready = true;
    Ok(())
  }

  fn alloc_ino(&mut self) -> u64 {
    let seq = self.next_ino;
    self.next_ino = self.next_ino.saturating_add(1);
    HYBRID_LOCAL_INO_BIT | seq
  }

  fn alloc_fh(&mut self) -> u64 {
    let seq = self.next_fh;
    self.next_fh = self.next_fh.saturating_add(1);
    HYBRID_LOCAL_FH_BIT | seq
  }

  fn parent_backing_dir(&mut self, parent: u64) -> Result<PathBuf, i32> {
    if parent == ROOT_INO {
      self.ensure_backing_root()?;
      return Ok(self.backing_root.clone());
    }
    let Some(node) = self.nodes.get(&parent) else {
      return Err(errno::ENOENT);
    };
    if node.kind != LocalKind::Directory {
      return Err(errno::ENOTDIR);
    }
    node.path.clone().ok_or(errno::EIO)
  }

  fn node_attr(&self, node: &LocalNode) -> Result<LocalAttr, i32> {
    if let Some(path) = &node.path {
      let meta = fs::symlink_metadata(path).map_err(|e| io_error_to_linux_errno(&e))?;
      let kind = if meta.file_type().is_dir() {
        LocalKind::Directory
      } else if meta.file_type().is_symlink() {
        LocalKind::Symlink
      } else {
        LocalKind::Regular
      };
      return Ok(LocalAttr {
        ino: node.ino,
        size: meta.size(),
        blocks: meta.blocks(),
        atime_sec: meta.atime(),
        atime_nsec: meta.atime_nsec().clamp(0, 999_999_999) as u32,
        mtime_sec: meta.mtime(),
        mtime_nsec: meta.mtime_nsec().clamp(0, 999_999_999) as u32,
        ctime_sec: meta.ctime(),
        ctime_nsec: meta.ctime_nsec().clamp(0, 999_999_999) as u32,
        kind,
        perm: (meta.mode() & 0o7777) as u16,
        nlink: meta.nlink() as u32,
        uid: self.uid,
        gid: self.gid,
        blksize: meta.blksize().max(4096) as u32,
      });
    }

    Ok(LocalAttr {
      ino: node.ino,
      size: 0,
      blocks: 0,
      atime_sec: node.atime.0,
      atime_nsec: node.atime.1,
      mtime_sec: node.mtime.0,
      mtime_nsec: node.mtime.1,
      ctime_sec: node.ctime.0,
      ctime_nsec: node.ctime.1,
      kind: node.kind,
      perm: node.perm,
      nlink: 1,
      uid: self.uid,
      gid: self.gid,
      blksize: 4096,
    })
  }

  fn insert_node(&mut self, node: LocalNode) -> Result<LocalAttr, i32> {
    let attr = self.node_attr(&node)?;
    let ino = node.ino;
    let parent = node.parent;
    let name = node.name.clone();
    self.nodes.insert(ino, node);
    self.children.entry(parent).or_default().insert(name, ino);
    Ok(attr)
  }

  fn rewrite_subtree_paths(&mut self, ino: u64, new_path: PathBuf) {
    if let Some(node) = self.nodes.get_mut(&ino) {
      node.path = Some(new_path.clone());
    }
    let child_list: Vec<(String, u64)> =
      self.children.get(&ino).map(|m| m.iter().map(|(k, &v)| (k.clone(), v)).collect()).unwrap_or_default();
    for (child_name, child_ino) in child_list {
      let has_path = self.nodes.get(&child_ino).is_some_and(|n| n.path.is_some());
      if has_path {
        self.rewrite_subtree_paths(child_ino, new_path.join(child_name));
      }
    }
  }
}

impl HybridTmpOverlay {
  /// Creates a new overlay backed by `backing_root` (lazily created on first
  /// local file/directory creation).
  pub(crate) fn new(backing_root: PathBuf, uid: u32, gid: u32) -> Self {
    Self {
      state: Mutex::new(HybridState {
        backing_root,
        backing_ready: false,
        uid,
        gid,
        next_ino: 1,
        next_fh: 1,
        nodes: HashMap::new(),
        children: HashMap::new(),
        handles: HashMap::new(),
      }),
    }
  }

  /// True when `ino` belongs to this local overlay.
  pub(crate) fn is_local_ino(ino: u64) -> bool {
    (ino & HYBRID_LOCAL_INO_BIT) != 0
  }

  /// True when `fh` belongs to an open local file in this overlay.
  pub(crate) fn is_local_fh(fh: u64) -> bool {
    (fh & HYBRID_LOCAL_FH_BIT) != 0
  }

  /// True when an operation targeting `(parent, name)` must stay local instead
  /// of forwarding to the executor's `FsService`.
  pub(crate) fn should_route_local(&self, parent: u64, name: &str) -> bool {
    if Self::is_local_ino(parent) || (parent == ROOT_INO && is_local_prefix(name)) {
      return true;
    }
    let state = lock(&self.state);
    state.children.get(&parent).is_some_and(|m| m.contains_key(name))
  }

  /// Looks up `(parent, name)` in the local overlay.
  ///
  /// - `Ok(Some(attr))`: found locally.
  /// - `Err(ENOENT)`: local-only namespace (`is_local_ino(parent)` or top-level
  ///   actor prefix) where the entry does not exist; do not fall through.
  /// - `Ok(None)`: not a local entry; caller should query remote `FsService`.
  pub(crate) fn lookup(&self, parent: u64, name: &str) -> Result<Option<LocalAttr>, i32> {
    validate_name(name)?;
    let state = lock(&self.state);
    if let Some(&ino) = state.children.get(&parent).and_then(|m| m.get(name))
      && let Some(node) = state.nodes.get(&ino)
    {
      return state.node_attr(node).map(Some);
    }
    if Self::is_local_ino(parent) || (parent == ROOT_INO && is_local_prefix(name)) {
      return Err(errno::ENOENT);
    }
    Ok(None)
  }

  /// Returns attributes for a local inode (`is_local_ino(ino) == true`).
  pub(crate) fn getattr(&self, ino: u64) -> Result<LocalAttr, i32> {
    let state = lock(&self.state);
    let node = state.nodes.get(&ino).ok_or(errno::ENOENT)?;
    state.node_attr(node)
  }

  /// Applies `chmod`, `truncate`, or timestamp updates to a local inode.
  pub(crate) fn setattr(
    &self,
    ino: u64,
    mode: Option<u32>,
    size: Option<u64>,
    atime: Option<(i64, u32)>,
    mtime: Option<(i64, u32)>,
  ) -> Result<LocalAttr, i32> {
    let mut state = lock(&self.state);
    let path_opt = state.nodes.get(&ino).ok_or(errno::ENOENT)?.path.clone();
    if let Some(path) = path_opt {
      if let Some(m) = mode {
        fs::set_permissions(&path, fs::Permissions::from_mode(m & 0o7777)).map_err(|e| io_error_to_linux_errno(&e))?;
      }
      if let Some(new_size) = size {
        let file = OpenOptions::new().write(true).open(&path).map_err(|e| io_error_to_linux_errno(&e))?;
        file.set_len(new_size).map_err(|e| io_error_to_linux_errno(&e))?;
      }
      let node = state.nodes.get(&ino).ok_or(errno::ENOENT)?;
      return state.node_attr(node);
    }

    let now = now_ts();
    let node = state.nodes.get_mut(&ino).ok_or(errno::ENOENT)?;
    if let Some(m) = mode {
      node.perm = (m & 0o7777) as u16;
    }
    if let Some(at) = atime {
      node.atime = at;
    }
    if let Some(mt) = mtime {
      node.mtime = mt;
    }
    node.ctime = now;
    let node = state.nodes.get(&ino).ok_or(errno::ENOENT)?;
    state.node_attr(node)
  }

  /// Creates a local special node (`S_IFSOCK` or `S_IFIFO`) under any parent
  /// (including remote subdirectories of `/tmp`), or a regular file under a
  /// local parent/prefix.
  pub(crate) fn mknod(&self, parent: u64, name: &str, mode: u32) -> Result<LocalAttr, i32> {
    validate_name(name)?;
    let ftype = mode & mode_bits::S_IFMT;
    let perm = (mode & 0o7777) as u16;
    let mut state = lock(&self.state);
    if state.children.get(&parent).is_some_and(|m| m.contains_key(name)) {
      return Err(errno::EEXIST);
    }

    let kind = if ftype == mode_bits::S_IFSOCK {
      LocalKind::Socket
    } else if ftype == mode_bits::S_IFIFO {
      LocalKind::NamedPipe
    } else if ftype == mode_bits::S_IFREG || ftype == 0 {
      if !(Self::is_local_ino(parent) || (parent == ROOT_INO && is_local_prefix(name))) {
        return Err(errno::ENOSYS);
      }
      let dir = state.parent_backing_dir(parent)?;
      let path = dir.join(name);
      OpenOptions::new().write(true).create_new(true).mode(perm as u32).open(&path).map_err(|e| io_error_to_linux_errno(&e))?;
      let now = now_ts();
      let ino = state.alloc_ino();
      return state.insert_node(LocalNode {
        ino,
        parent,
        name: name.to_string(),
        kind: LocalKind::Regular,
        perm,
        path: Some(path),
        atime: now,
        mtime: now,
        ctime: now,
      });
    } else {
      return Err(errno::EPERM);
    };

    let now = now_ts();
    let ino = state.alloc_ino();
    state.insert_node(LocalNode {
      ino,
      parent,
      name: name.to_string(),
      kind,
      perm,
      path: None,
      atime: now,
      mtime: now,
      ctime: now,
    })
  }

  /// Creates a local directory under an actor-private prefix or local parent.
  pub(crate) fn mkdir(&self, parent: u64, name: &str, mode: u32) -> Result<LocalAttr, i32> {
    validate_name(name)?;
    let mut state = lock(&self.state);
    if state.children.get(&parent).is_some_and(|m| m.contains_key(name)) {
      return Err(errno::EEXIST);
    }
    let dir = state.parent_backing_dir(parent)?;
    let path = dir.join(name);
    fs::create_dir(&path).map_err(|e| io_error_to_linux_errno(&e))?;
    let _ = fs::set_permissions(&path, fs::Permissions::from_mode(mode & 0o7777));
    let now = now_ts();
    let ino = state.alloc_ino();
    state.insert_node(LocalNode {
      ino,
      parent,
      name: name.to_string(),
      kind: LocalKind::Directory,
      perm: (mode & 0o7777) as u16,
      path: Some(path),
      atime: now,
      mtime: now,
      ctime: now,
    })
  }

  /// Creates and opens a local regular file under an actor-private prefix or
  /// local parent.
  pub(crate) fn create(&self, parent: u64, name: &str, mode: u32, flags: u32) -> Result<(LocalAttr, u64), i32> {
    validate_name(name)?;
    let mut state = lock(&self.state);
    let dir = state.parent_backing_dir(parent)?;
    let path = dir.join(name);
    let existing_ino = state.children.get(&parent).and_then(|m| m.get(name).copied());
    let excl = (flags & linux_flags::O_EXCL) != 0;
    if excl && existing_ino.is_some() {
      return Err(errno::EEXIST);
    }

    let mut opts = OpenOptions::new();
    apply_open_flags(&mut opts, flags, true);
    opts.mode(mode & 0o7777);
    let file = opts.open(&path).map_err(|e| io_error_to_linux_errno(&e))?;

    let attr = if let Some(ino) = existing_ino {
      let node = state.nodes.get(&ino).ok_or(errno::ENOENT)?;
      state.node_attr(node)?
    } else {
      let now = now_ts();
      let ino = state.alloc_ino();
      state.insert_node(LocalNode {
        ino,
        parent,
        name: name.to_string(),
        kind: LocalKind::Regular,
        perm: (mode & 0o7777) as u16,
        path: Some(path),
        atime: now,
        mtime: now,
        ctime: now,
      })?
    };

    let fh = state.alloc_fh();
    state.handles.insert(fh, file);
    Ok((attr, fh))
  }

  /// Opens an existing local regular file.
  pub(crate) fn open(&self, ino: u64, flags: u32) -> Result<u64, i32> {
    let mut state = lock(&self.state);
    let node = state.nodes.get(&ino).ok_or(errno::ENOENT)?;
    if node.kind == LocalKind::Directory {
      return Err(errno::EISDIR);
    }
    let path = node.path.clone().ok_or(errno::ENXIO)?;
    let mut opts = OpenOptions::new();
    apply_open_flags(&mut opts, flags, false);
    let file = opts.open(&path).map_err(|e| io_error_to_linux_errno(&e))?;
    let fh = state.alloc_fh();
    state.handles.insert(fh, file);
    Ok(fh)
  }

  /// Reads up to `size` bytes at `offset` from an open local file handle.
  pub(crate) fn read(&self, fh: u64, offset: u64, size: u32) -> Result<Vec<u8>, i32> {
    let state = lock(&self.state);
    let file = state.handles.get(&fh).ok_or(errno::EBADF)?;
    let mut buf = vec![0u8; size as usize];
    let n = file.read_at(&mut buf, offset).map_err(|e| io_error_to_linux_errno(&e))?;
    buf.truncate(n);
    Ok(buf)
  }

  /// Writes `data` at `offset` to an open local file handle.
  pub(crate) fn write(&self, fh: u64, offset: u64, data: &[u8]) -> Result<u32, i32> {
    let state = lock(&self.state);
    let file = state.handles.get(&fh).ok_or(errno::EBADF)?;
    let n = file.write_at(data, offset).map_err(|e| io_error_to_linux_errno(&e))?;
    Ok(n as u32)
  }

  /// Closes an open local file handle.
  pub(crate) fn release(&self, fh: u64) {
    let mut state = lock(&self.state);
    state.handles.remove(&fh);
  }

  /// Creates a local symlink under an actor-private prefix or local parent.
  pub(crate) fn symlink(&self, parent: u64, name: &str, target: &str) -> Result<LocalAttr, i32> {
    validate_name(name)?;
    let mut state = lock(&self.state);
    if state.children.get(&parent).is_some_and(|m| m.contains_key(name)) {
      return Err(errno::EEXIST);
    }
    let dir = state.parent_backing_dir(parent)?;
    let path = dir.join(name);
    unix_symlink(target, &path).map_err(|e| io_error_to_linux_errno(&e))?;
    let now = now_ts();
    let ino = state.alloc_ino();
    state.insert_node(LocalNode {
      ino,
      parent,
      name: name.to_string(),
      kind: LocalKind::Symlink,
      perm: 0o777,
      path: Some(path),
      atime: now,
      mtime: now,
      ctime: now,
    })
  }

  /// Reads the target of a local symlink.
  pub(crate) fn readlink(&self, ino: u64) -> Result<Vec<u8>, i32> {
    let state = lock(&self.state);
    let node = state.nodes.get(&ino).ok_or(errno::ENOENT)?;
    if node.kind != LocalKind::Symlink {
      return Err(errno::EINVAL);
    }
    let path = node.path.as_ref().ok_or(errno::EIO)?;
    let target = fs::read_link(path).map_err(|e| io_error_to_linux_errno(&e))?;
    Ok(target.into_os_string().into_encoded_bytes())
  }

  /// Unlinks a local non-directory entry.
  ///
  /// Returns `Ok(true)` if handled locally, `Ok(false)` if not a local entry
  /// (caller should forward to remote `FsService`).
  pub(crate) fn unlink(&self, parent: u64, name: &str) -> Result<bool, i32> {
    validate_name(name)?;
    let mut state = lock(&self.state);
    let Some(&ino) = state.children.get(&parent).and_then(|m| m.get(name)) else {
      if Self::is_local_ino(parent) || (parent == ROOT_INO && is_local_prefix(name)) {
        return Err(errno::ENOENT);
      }
      return Ok(false);
    };
    let kind = state.nodes.get(&ino).map(|n| n.kind);
    if kind == Some(LocalKind::Directory) {
      return Err(errno::EISDIR);
    }
    if let Some(node) = state.nodes.remove(&ino)
      && let Some(path) = node.path
    {
      let _ = fs::remove_file(&path);
    }
    if let Some(siblings) = state.children.get_mut(&parent) {
      siblings.remove(name);
      if siblings.is_empty() {
        state.children.remove(&parent);
      }
    }
    Ok(true)
  }

  /// Removes an empty local directory.
  ///
  /// Returns `Ok(true)` if handled locally, `Ok(false)` if not a local entry.
  pub(crate) fn rmdir(&self, parent: u64, name: &str) -> Result<bool, i32> {
    validate_name(name)?;
    let mut state = lock(&self.state);
    let Some(&ino) = state.children.get(&parent).and_then(|m| m.get(name)) else {
      if Self::is_local_ino(parent) || (parent == ROOT_INO && is_local_prefix(name)) {
        return Err(errno::ENOENT);
      }
      return Ok(false);
    };
    let kind = state.nodes.get(&ino).map(|n| n.kind);
    if kind != Some(LocalKind::Directory) {
      return Err(errno::ENOTDIR);
    }
    if state.children.get(&ino).is_some_and(|m| !m.is_empty()) {
      return Err(errno::ENOTEMPTY);
    }
    if let Some(node) = state.nodes.get(&ino)
      && let Some(path) = &node.path
    {
      fs::remove_dir(path).map_err(|e| io_error_to_linux_errno(&e))?;
    }
    state.nodes.remove(&ino);
    state.children.remove(&ino);
    if let Some(siblings) = state.children.get_mut(&parent) {
      siblings.remove(name);
      if siblings.is_empty() {
        state.children.remove(&parent);
      }
    }
    Ok(true)
  }

  /// Renames a local entry or classifies a cross-layer rename so the FUSE
  /// layer can transparently copy-and-unlink regular files instead of failing
  /// with `EXDEV`.
  pub(crate) fn rename(&self, parent: u64, name: &str, new_parent: u64, new_name: &str) -> Result<RenameOutcome, i32> {
    validate_name(name)?;
    validate_name(new_name)?;
    let mut state = lock(&self.state);
    let src_local = state.children.get(&parent).and_then(|m| m.get(name).copied());
    let src_in_local_ns = Self::is_local_ino(parent) || (parent == ROOT_INO && is_local_prefix(name));
    let dst_in_local_ns = Self::is_local_ino(new_parent) || (new_parent == ROOT_INO && is_local_prefix(new_name));

    let Some(src_ino) = src_local else {
      if src_in_local_ns {
        return Err(errno::ENOENT);
      }
      if dst_in_local_ns || state.children.get(&new_parent).is_some_and(|m| m.contains_key(new_name)) {
        return Ok(RenameOutcome::RemoteToLocal);
      }
      return Ok(RenameOutcome::Remote);
    };

    let src_node = state.nodes.get(&src_ino).ok_or(errno::ENOENT)?;
    let src_has_backing = src_node.path.is_some();
    if src_has_backing && !dst_in_local_ns {
      // TODO(hybrid-tmp-rename): cross-layer directory and symlink renames stay
      // `EXDEV`; only regular files are migrated transparently.
      if src_node.kind != LocalKind::Regular {
        return Err(errno::EXDEV);
      }
      let src_path = src_node.path.clone().ok_or(errno::EIO)?;
      let perm = state.node_attr(src_node).map(|a| a.perm).unwrap_or(src_node.perm);
      return Ok(RenameOutcome::LocalToRemote { src_path, perm });
    }

    if src_has_backing {
      let dst_dir = state.parent_backing_dir(new_parent)?;
      let dst_path = dst_dir.join(new_name);
      let src_path = state.nodes.get(&src_ino).and_then(|n| n.path.clone()).ok_or(errno::EIO)?;
      fs::rename(&src_path, &dst_path).map_err(|e| io_error_to_linux_errno(&e))?;
      state.rewrite_subtree_paths(src_ino, dst_path);
    } else if let Some(old_dst_ino) = state.children.get(&new_parent).and_then(|m| m.get(new_name).copied())
      && old_dst_ino != src_ino
      && let Some(old_dst) = state.nodes.get(&old_dst_ino)
    {
      // A virtual non-directory (socket/FIFO) cannot overwrite a directory,
      // and overwriting a backed file must remove its backing file on disk.
      if old_dst.kind == LocalKind::Directory {
        return Err(errno::EISDIR);
      }
      if let Some(old_path) = &old_dst.path {
        fs::remove_file(old_path).map_err(|e| io_error_to_linux_errno(&e))?;
      }
    }

    // Remove any replaced local destination node.
    if let Some(old_dst_ino) = state.children.get_mut(&new_parent).and_then(|m| m.remove(new_name))
      && old_dst_ino != src_ino
    {
      state.nodes.remove(&old_dst_ino);
    }
    if let Some(siblings) = state.children.get_mut(&parent) {
      siblings.remove(name);
      if siblings.is_empty() {
        state.children.remove(&parent);
      }
    }
    if let Some(node) = state.nodes.get_mut(&src_ino) {
      node.parent = new_parent;
      node.name = new_name.to_string();
    }
    state.children.entry(new_parent).or_default().insert(new_name.to_string(), src_ino);
    Ok(RenameOutcome::Local)
  }

  /// Atomically imports a regular file's bytes into the local backing store
  /// at `(parent, name)` during a remote-to-local cross-layer rename.
  pub(crate) fn import_regular(&self, parent: u64, name: &str, perm: u16, data: &[u8], noreplace: bool) -> Result<LocalAttr, i32> {
    validate_name(name)?;
    let mut state = lock(&self.state);
    if noreplace && state.children.get(&parent).is_some_and(|m| m.contains_key(name)) {
      return Err(errno::EEXIST);
    }
    let dir = state.parent_backing_dir(parent)?;
    let ino = state.alloc_ino();
    let dst_path = dir.join(name);
    let tmp_path = dir.join(format!(".boxide-migrate-{ino:x}"));
    let write_res = (|| -> std::io::Result<()> {
      let mut file = OpenOptions::new().create_new(true).write(true).mode(u32::from(perm & 0o7777)).open(&tmp_path)?;
      use std::io::Write as _;
      file.write_all(data)?;
      file.flush()?;
      drop(file);
      let _ = fs::set_permissions(&tmp_path, fs::Permissions::from_mode(u32::from(perm & 0o7777)));
      fs::rename(&tmp_path, &dst_path)?;
      Ok(())
    })();
    if let Err(err) = write_res {
      let _ = fs::remove_file(&tmp_path);
      return Err(io_error_to_linux_errno(&err));
    }
    if let Some(old_ino) = state.children.get_mut(&parent).and_then(|m| m.remove(name)) {
      state.nodes.remove(&old_ino);
    }
    let now = now_ts();
    let node = LocalNode {
      ino,
      parent,
      name: name.to_string(),
      kind: LocalKind::Regular,
      perm: perm & 0o7777,
      path: Some(dst_path),
      atime: now,
      mtime: now,
      ctime: now,
    };
    let attr = state.node_attr(&node)?;
    state.nodes.insert(ino, node);
    state.children.entry(parent).or_default().insert(name.to_string(), ino);
    Ok(attr)
  }

  /// Returns all local children of `parent` for `readdirplus` serving or merge.
  pub(crate) fn local_children(&self, parent: u64) -> Vec<LocalDirEntry> {
    let state = lock(&self.state);
    let Some(map) = state.children.get(&parent) else {
      return Vec::new();
    };
    let mut out = Vec::with_capacity(map.len());
    for (name, &ino) in map {
      if let Some(node) = state.nodes.get(&ino)
        && let Ok(attr) = state.node_attr(node)
      {
        out.push(LocalDirEntry {
          ino,
          name: name.clone(),
          attr,
        });
      }
    }
    out
  }

  /// Returns the backing directory path (for diagnostics/tests).
  #[cfg(test)]
  pub(crate) fn backing_root(&self) -> PathBuf {
    lock(&self.state).backing_root.clone()
  }
}

fn apply_open_flags(opts: &mut OpenOptions, flags: u32, create: bool) {
  match flags & linux_flags::O_ACCMODE {
    linux_flags::O_WRONLY => {
      // Promote O_WRONLY -> O_RDWR so partial-page read-modify-write under
      // FUSE_WRITEBACK_CACHE succeeds instead of failing with EBADF.
      opts.read(true).write(true);
    }
    linux_flags::O_RDWR => {
      opts.read(true).write(true);
    }
    _ => {
      if create {
        opts.read(true).write(true);
      } else {
        opts.read(true);
      }
    }
  }
  if create {
    if (flags & linux_flags::O_EXCL) != 0 {
      opts.create_new(true);
    } else {
      opts.create(true);
    }
  }
  if (flags & linux_flags::O_TRUNC) != 0 {
    opts.truncate(true);
  }
  // Do NOT set `opts.append(true)`: under FUSE_WRITEBACK_CACHE, the kernel
  // computes write offsets itself and `pwrite` at explicit offsets must honor
  // them rather than forcing every write to EOF.
}

#[cfg(test)]
mod tests {
  use super::*;
  use crate::wire::mode_bits::{S_IFIFO, S_IFSOCK};

  // ROOT CAUSE:
  //
  // Single-file Linux runtimes (such as Bun-bundled `opencode`) extract multi-MB
  // shared libraries (`.bun-1000-*.so`, `.<hash>-0.so`) into `/tmp` before
  // `dlopen(3)`. Forwarding those actor-only ELF binaries across WAN `FsService`
  // polluted the executor's `/private/tmp` and stalled or failed TUI startup.
  //
  // Before the fix, `is_local_prefix` only kept `cc-socks`, `boxide-paste`, and
  // `boxide-*` local.
  // The fix also keeps `.bun-*` entries and `*.so` / `*.so.<ver>` shared
  // libraries on the actor's local backing directory.
  #[test]
  fn local_prefix_classification_matches_actor_private_names() {
    assert!(is_local_prefix("cc-socks"));
    assert!(is_local_prefix("boxide-paste"));
    assert!(is_local_prefix("boxide-proxy-123"));
    assert!(is_local_prefix(".bun-1000-73b412e2ff3bc470.so"));
    assert!(is_local_prefix(".bun-1000-71b650bef1b3e52c.node"));
    assert!(is_local_prefix(".bun-1000-cache"));
    assert!(is_local_prefix(".6b5a044e09bfc2f0-0.so"));
    assert!(is_local_prefix(".6958303271f94817-2.node"));
    assert!(is_local_prefix("addon.node"));
    assert!(is_local_prefix("libopentui.so"));
    assert!(is_local_prefix("libfoo.so.1.2"));
    assert!(!is_local_prefix(".so"));
    assert!(!is_local_prefix(".node"));
    assert!(!is_local_prefix("notes.so.txt"));
    assert!(!is_local_prefix("notes.node.txt"));
    assert!(!is_local_prefix("foo.socket"));
    assert!(!is_local_prefix("ordinary.txt"));
    assert!(!is_local_prefix("claude-1000"));
    assert!(!is_local_prefix("tmp-work"));
  }

  #[test]
  fn socket_and_fifo_mknod_keep_stable_local_inodes_under_root_and_remote_dirs() {
    let dir = tempfile::tempdir().unwrap();
    let overlay = HybridTmpOverlay::new(dir.path().to_path_buf(), 1000, 1000);

    // Top-level Unix domain socket under `/tmp`.
    let sock = overlay.mknod(ROOT_INO, "app.sock", S_IFSOCK | 0o755).unwrap();
    assert!(HybridTmpOverlay::is_local_ino(sock.ino));
    assert_eq!(sock.kind, LocalKind::Socket);
    assert_eq!(sock.perm, 0o755);

    // Repeated lookup returns the exact same synthetic inode (required so
    // Linux VFS `connect(2)` finds the same `struct inode` bound by `bind(2)`).
    let looked = overlay.lookup(ROOT_INO, "app.sock").unwrap().expect("socket found");
    assert_eq!(looked.ino, sock.ino);
    assert_eq!(looked.kind, LocalKind::Socket);

    // Duplicate mknod fails with EEXIST.
    assert_eq!(overlay.mknod(ROOT_INO, "app.sock", S_IFSOCK | 0o755), Err(errno::EEXIST));

    // Socket inside a remote subdirectory (e.g. remote inode 42) also works.
    let remote_dir_ino = 42u64;
    let nested_sock = overlay.mknod(remote_dir_ino, "ipc.sock", S_IFSOCK | 0o600).unwrap();
    assert!(HybridTmpOverlay::is_local_ino(nested_sock.ino));
    assert_eq!(overlay.lookup(remote_dir_ino, "ipc.sock").unwrap().unwrap().ino, nested_sock.ino);
    assert_eq!(overlay.lookup(remote_dir_ino, "other.txt").unwrap(), None);

    // Named pipe (FIFO) works identically.
    let fifo = overlay.mknod(ROOT_INO, "pipe.fifo", S_IFIFO | 0o644).unwrap();
    assert_eq!(fifo.kind, LocalKind::NamedPipe);

    // `local_children` returns merged entries for both root and remote dir.
    let root_entries = overlay.local_children(ROOT_INO);
    let root_names: Vec<String> = root_entries.iter().map(|e| e.name.clone()).collect();
    assert_eq!(root_names, vec!["app.sock".to_string(), "pipe.fifo".to_string()]);
    assert_eq!(root_entries[0].ino, sock.ino);
    assert_eq!(root_entries[0].attr.kind, LocalKind::Socket);
    assert_eq!(overlay.local_children(remote_dir_ino).len(), 1);

    // `getattr` and `setattr` work on virtual socket inodes.
    assert_eq!(overlay.getattr(sock.ino).unwrap().perm, 0o755);
    let chmod = overlay.setattr(sock.ino, Some(0o600), None, Some((10, 0)), Some((20, 0))).unwrap();
    assert_eq!(chmod.perm, 0o600);
    assert_eq!(chmod.mtime_sec, 20);
    assert!(DEFAULT_BACKING_DIR.starts_with("/run/boxide/"));

    // Unlink removes the local socket; subsequent lookup falls through (`Ok(None)`).
    assert_eq!(overlay.unlink(ROOT_INO, "app.sock"), Ok(true));
    assert_eq!(overlay.lookup(ROOT_INO, "app.sock"), Ok(None));
    assert_eq!(overlay.unlink(ROOT_INO, "ordinary-remote.txt"), Ok(false));
  }

  #[test]
  fn actor_private_prefix_subtree_stays_local_with_full_file_io() {
    let dir = tempfile::tempdir().unwrap();
    let overlay = HybridTmpOverlay::new(dir.path().to_path_buf(), 1000, 1000);

    // Missing actor-private prefix returns ENOENT directly (never queries remote).
    assert_eq!(overlay.lookup(ROOT_INO, "cc-socks"), Err(errno::ENOENT));
    assert!(overlay.should_route_local(ROOT_INO, "cc-socks"));
    assert!(!overlay.should_route_local(ROOT_INO, "user-file.txt"));

    // Create `/tmp/cc-socks` and a socket + regular file inside it.
    let cc_dir = overlay.mkdir(ROOT_INO, "cc-socks", 0o700).unwrap();
    assert!(HybridTmpOverlay::is_local_ino(cc_dir.ino));
    assert_eq!(cc_dir.kind, LocalKind::Directory);
    assert!(overlay.backing_root().join("cc-socks").is_dir());

    let sock = overlay.mknod(cc_dir.ino, "worker.sock", S_IFSOCK | 0o600).unwrap();
    assert_eq!(sock.kind, LocalKind::Socket);

    let (file_attr, fh) = overlay.create(cc_dir.ino, "token.txt", 0o600, linux_flags::O_RDWR).unwrap();
    assert!(HybridTmpOverlay::is_local_fh(fh));
    assert_eq!(overlay.write(fh, 0, b"hello-local").unwrap(), 11);
    assert_eq!(overlay.read(fh, 0, 32).unwrap(), b"hello-local");
    overlay.release(fh);

    // Reopen and read back, plus symlink/readlink and truncate via setattr.
    let fh2 = overlay.open(file_attr.ino, linux_flags::O_RDONLY).unwrap();
    assert_eq!(overlay.read(fh2, 6, 16).unwrap(), b"local");
    overlay.release(fh2);

    let truncated = overlay.setattr(file_attr.ino, Some(0o640), Some(5), None, None).unwrap();
    assert_eq!(truncated.size, 5);
    assert_eq!(truncated.perm, 0o640);

    let link = overlay.symlink(cc_dir.ino, "latest", "renamed.txt").unwrap();
    assert_eq!(link.kind, LocalKind::Symlink);
    assert_eq!(overlay.readlink(link.ino).unwrap(), b"renamed.txt");

    // Rename inside local subtree works; regular file local -> remote returns
    // `LocalToRemote` for FUSE migration, while symlink/dir stays `EXDEV`.
    assert_eq!(overlay.rename(cc_dir.ino, "token.txt", cc_dir.ino, "renamed.txt"), Ok(RenameOutcome::Local));
    assert_eq!(overlay.lookup(cc_dir.ino, "token.txt"), Err(errno::ENOENT));
    assert!(overlay.lookup(cc_dir.ino, "renamed.txt").unwrap().is_some());
    assert!(matches!(
      overlay.rename(cc_dir.ino, "renamed.txt", ROOT_INO, "escape.txt"),
      Ok(RenameOutcome::LocalToRemote { perm: 0o640, .. })
    ));
    assert_eq!(overlay.rename(cc_dir.ino, "latest", ROOT_INO, "escape-link"), Err(errno::EXDEV));
    assert_eq!(overlay.rename(ROOT_INO, "cc-socks", ROOT_INO, "escape-dir"), Err(errno::EXDEV));

    // Non-empty rmdir fails with ENOTEMPTY; emptying then rmdir succeeds.
    assert_eq!(overlay.rmdir(ROOT_INO, "cc-socks"), Err(errno::ENOTEMPTY));
    assert_eq!(overlay.unlink(cc_dir.ino, "latest"), Ok(true));
    assert_eq!(overlay.unlink(cc_dir.ino, "worker.sock"), Ok(true));
    assert_eq!(overlay.unlink(cc_dir.ino, "renamed.txt"), Ok(true));
    assert_eq!(overlay.rmdir(ROOT_INO, "cc-socks"), Ok(true));
    assert_eq!(overlay.lookup(ROOT_INO, "cc-socks"), Err(errno::ENOENT));
  }

  // ROOT CAUSE:
  //
  // Bun extracts native `.node` addons by writing a temp file `.<hex>-2.node`
  // under `/tmp` and calling `rename("/tmp/.<hex>-2.node", "/tmp/.bun-<uid>-<hash>.node")`.
  // When the source temp name landed on the remote filesystem and the target
  // landed in the local prefix namespace, `hybrid_tmp::rename` returned `EXDEV`,
  // stalling `opencode` startup with a blank TUI screen.
  //
  // Before the fix, `*.node` was not in `is_shared_library` and cross-layer
  // renames always returned `EXDEV`.
  // The fix keeps `*.node` local (same-layer atomic rename) and classifies
  // arbitrary remote <-> local regular-file renames for transparent FUSE migration.
  #[test]
  fn cross_layer_rename_classification_and_import_regular() {
    let dir = tempfile::tempdir().unwrap();
    let overlay = HybridTmpOverlay::new(dir.path().to_path_buf(), 1000, 1000);

    // Bun-style `.node` temp -> `.bun-*` rename stays completely local.
    let (_attr, fh) = overlay.create(ROOT_INO, ".6958303271f94817-2.node", 0o600, linux_flags::O_RDWR).unwrap();
    overlay.write(fh, 0, b"elf-addon").unwrap();
    overlay.release(fh);
    assert_eq!(overlay.rename(ROOT_INO, ".6958303271f94817-2.node", ROOT_INO, ".bun-1000-71b650bef1b3e52c.node"), Ok(RenameOutcome::Local));
    let moved = overlay.lookup(ROOT_INO, ".bun-1000-71b650bef1b3e52c.node").unwrap().expect("moved .node");
    assert_eq!(moved.size, 9);

    // Remote temp file -> local prefix classifies as `RemoteToLocal`.
    assert_eq!(overlay.rename(ROOT_INO, "temp-1234.part", ROOT_INO, ".bun-1000-imported"), Ok(RenameOutcome::RemoteToLocal));
    // Both remote -> `Remote`.
    assert_eq!(overlay.rename(ROOT_INO, "a.txt", ROOT_INO, "b.txt"), Ok(RenameOutcome::Remote));

    // `import_regular` writes atomically, honors `noreplace`, and allows overwrite.
    let imported = overlay.import_regular(ROOT_INO, ".bun-1000-imported", 0o640, b"migrated", true).unwrap();
    assert_eq!(imported.size, 8);
    assert_eq!(imported.perm, 0o640);
    assert_eq!(overlay.import_regular(ROOT_INO, ".bun-1000-imported", 0o640, b"dup", true), Err(errno::EEXIST));
    let replaced = overlay.import_regular(ROOT_INO, ".bun-1000-imported", 0o600, b"replaced-body", false).unwrap();
    assert_eq!(replaced.size, 13);
    assert_eq!(replaced.perm, 0o600);
    let fh = overlay.open(replaced.ino, linux_flags::O_RDONLY).unwrap();
    assert_eq!(overlay.read(fh, 0, 64).unwrap(), b"replaced-body");
    overlay.release(fh);
  }
}
