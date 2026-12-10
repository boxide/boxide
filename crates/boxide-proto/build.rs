use std::path::PathBuf;

fn main() -> Result<(), Box<dyn std::error::Error>> {
  let manifest_dir = PathBuf::from(std::env::var("CARGO_MANIFEST_DIR")?);
  let local_proto = manifest_dir.join("proto");
  let proto_root = if local_proto.join("rbep").exists() {
    local_proto
  } else {
    manifest_dir.join("..").join("..").join("proto")
  };

  let protos = [
    proto_root.join("rbep").join("v1").join("session.proto"),
    proto_root.join("rbep").join("v1").join("exec.proto"),
    proto_root.join("rbep").join("v1").join("fs.proto"),
    proto_root.join("rbep").join("v1").join("fs_event.proto"),
  ];

  for proto in &protos {
    println!("cargo:rerun-if-changed={}", proto.display());
  }

  let mut config = prost_build::Config::new();
  if std::env::var_os("PROTOC").is_none() {
    let protoc_path = protoc_bin_vendored::protoc_bin_path()?;
    config.protoc_executable(protoc_path);
  }

  config.compile_protos(&protos, &[proto_root])?;
  Ok(())
}
