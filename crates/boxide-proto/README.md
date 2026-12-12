# `boxide-proto`

Generated `prost` wire types for **RBEP v1** (`rbep.v1`), compiled from [`proto/rbep/v1/`](../../proto/rbep/v1/).

Do not edit generated files by hand; modify the `.proto` schemas in `proto/rbep/v1/` and validate with `just proto-lint && just proto-gen`.

## Public API

- `boxide_proto::RBEP_PROTOCOL_VERSION: (u32, u32)` — Wire protocol version `(1, 0)`.
- `boxide_proto::rbep::v1::*` — Generated Protobuf messages and enums:
  - Session: `Frame`, `Hello`, `Welcome`, `StreamOpen`, `Credit`, `StreamClose`, `Ping`, `Pong`, `StatusCode`
  - Exec: `ExecStart`, `ExecAttach`, `ExecInput`, `ExecOutput`, `ExecStarted`, `ExecExited`, `ExecGap`, `WindowSize`
  - Filesystem: `FsMount`, `FsMounted`, `FsRequest`, `FsResponse`, `FsAttr`, `FsDirEntry`, `FsFileType`, `FsLockMode`, `FsEventBatch`, `FsEvent`, `FsEventKind`, `FsWatchControl`

## Usage

```rust
use boxide_proto::rbep::v1;
use prost::Message;

let frame = v1::Frame {
  stream: 0,
  body: Some(v1::frame::Body::Ping(v1::Ping { seq: 1 })),
  extensions: Default::default(),
};
let bytes = frame.encode_to_vec();
let decoded = v1::Frame::decode(bytes.as_slice())?;
assert_eq!(decoded, frame);
```

See [RBEP v1 Protocol Reference](../../docs/protocol-rbep.md) and [Rust API Reference](../../docs/api/rust.md).
