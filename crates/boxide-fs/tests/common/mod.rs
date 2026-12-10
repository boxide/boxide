//! Shared RPC test helpers for `boxide-fs` integration tests.

#![allow(dead_code)]

use boxide_fs::server::HostFs;
use boxide_proto::rbep::v1;

pub fn req(body: v1::fs_request::Body) -> v1::FsRequest {
  v1::FsRequest {
    id: 1,
    body: Some(body),
  }
}

pub async fn call(fs: &HostFs, body: v1::fs_request::Body) -> v1::fs_response::Body {
  fs.handle(req(body)).await.body.expect("response body")
}

pub fn expect_err(body: v1::fs_response::Body, expected_errno: i32) {
  match body {
    v1::fs_response::Body::Error(e) => {
      assert_eq!(e.errno, expected_errno, "unexpected error message: {}", e.message);
    }
    other => panic!("expected error {expected_errno}, got {other:?}"),
  }
}
