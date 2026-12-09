//! Client `Hello` parameters, `ServerConfig`, and default capability constants.

use boxide_proto::rbep::v1 as rbep;

use crate::wire::OWN_FRAME_BYTES;

/// Default bounded queue depth for remote-opened [`IncomingStream`](crate::IncomingStream)s.
pub const DEFAULT_INCOMING_STREAM_BUFFER: usize = 64;

/// Standard RBEP v1 capabilities covering exec and writable host filesystem mounts.
pub const DEFAULT_CAPABILITIES: &[&str] = &[
  "exec",
  "exec.pty",
  "exec.pgroup",
  "exec.signals.posix",
  "fs",
  "fs.write",
  "fs.symlink",
  "fs.symlink-dangling",
  "fs.link",
  "fs.prefetch-tree",
  "fs.mode-bits",
  "fs.case-sensitive",
  "fs.unlink-open",
  "fs.rename-replace-open",
  "fs.watch",
];

/// Parameters sent in the client's `Hello` frame during [`Session::connect`](crate::Session::connect).
#[derive(Debug, Clone, Default)]
pub struct Hello {
  pub capabilities: Vec<String>,
  pub extensions: Vec<String>,
  pub token: Vec<u8>,
  /// Optional client implementation metadata; defaults to `boxide` and crate version.
  pub implementation: Option<rbep::Implementation>,
  /// Optional largest encoded frame size accepted by this client; defaults to 16 MiB.
  pub max_frame_bytes: Option<usize>,
}

impl Hello {
  /// Creates an empty `Hello` request.
  pub fn new() -> Self {
    Self::default()
  }

  pub fn with_capabilities(mut self, capabilities: Vec<String>) -> Self {
    self.capabilities = capabilities;
    self
  }

  pub fn with_extensions(mut self, extensions: Vec<String>) -> Self {
    self.extensions = extensions;
    self
  }

  pub fn with_token(mut self, token: Vec<u8>) -> Self {
    self.token = token;
    self
  }

  pub fn with_implementation(mut self, implementation: rbep::Implementation) -> Self {
    self.implementation = Some(implementation);
    self
  }

  pub fn with_max_frame_bytes(mut self, max_frame_bytes: usize) -> Self {
    self.max_frame_bytes = Some(max_frame_bytes);
    self
  }
}

/// Configuration for accepting an RBEP v1 session via [`Session::accept`](crate::Session::accept).
#[derive(Debug, Clone)]
pub struct ServerConfig {
  /// Optional server implementation metadata; defaults to `boxide` and crate version.
  pub implementation: Option<rbep::Implementation>,
  /// Capabilities offered by this server; intersecting client capabilities are granted.
  pub capabilities: Vec<String>,
  /// Extension keys supported by this server; intersecting client extensions are granted.
  pub extensions: Vec<String>,
  /// Optional expected session token; if set, mismatches are refused with `Permission`.
  pub expected_token: Option<Vec<u8>>,
  /// Largest encoded frame size accepted by this server (`0` means the 1 MiB minimum).
  pub max_frame_bytes: u32,
  /// Grace period (ms) after `TERM` before ending a process tree.
  pub term_grace_ms: u32,
  /// How long (ms) a held process outlives its session (`exec.hold`).
  pub hold_ms: u32,
  /// Maximum buffered output bytes kept for replay (`exec.hold`).
  pub hold_buffer_bytes: u64,
}

impl Default for ServerConfig {
  fn default() -> Self {
    Self {
      implementation: None,
      capabilities: DEFAULT_CAPABILITIES.iter().map(|cap| (*cap).to_owned()).collect(),
      extensions: Vec::new(),
      expected_token: None,
      max_frame_bytes: OWN_FRAME_BYTES as u32,
      term_grace_ms: 5_000,
      hold_ms: 0,
      hold_buffer_bytes: 0,
    }
  }
}

impl ServerConfig {
  /// Creates a `ServerConfig` populated with [`DEFAULT_CAPABILITIES`] and standard limits.
  pub fn new() -> Self {
    Self::default()
  }

  pub fn with_implementation(mut self, implementation: rbep::Implementation) -> Self {
    self.implementation = Some(implementation);
    self
  }

  pub fn with_capabilities(mut self, capabilities: Vec<String>) -> Self {
    self.capabilities = capabilities;
    self
  }

  pub fn with_extensions(mut self, extensions: Vec<String>) -> Self {
    self.extensions = extensions;
    self
  }

  pub fn with_expected_token(mut self, token: Vec<u8>) -> Self {
    self.expected_token = Some(token);
    self
  }

  pub fn with_max_frame_bytes(mut self, max_frame_bytes: u32) -> Self {
    self.max_frame_bytes = max_frame_bytes;
    self
  }

  pub fn with_term_grace_ms(mut self, term_grace_ms: u32) -> Self {
    self.term_grace_ms = term_grace_ms;
    self
  }

  pub fn with_hold_ms(mut self, hold_ms: u32) -> Self {
    self.hold_ms = hold_ms;
    self
  }

  pub fn with_hold_buffer_bytes(mut self, hold_buffer_bytes: u64) -> Self {
    self.hold_buffer_bytes = hold_buffer_bytes;
    self
  }
}
