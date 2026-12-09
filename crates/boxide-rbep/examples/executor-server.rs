//! Native Rust RBEP v1 executor server example with full cross-platform PTY
//! (`boxide-exec`) and host filesystem (`boxide-fs`) support.
//!
//! NOTE: This example intentionally uses a minimal sequential `FsRequest` loop
//! without attaching `HostFsWatcher` (`fs.watch` is stripped from `FsMounted`).
//! Without `fs.watch`, FUSE3 clients keep `SmallFileCache` TTL at 5s and pay
//! remote `open`/`release` RTTs once expired. For production throughput
//! (concurrent `FsRequest` dispatch + `HostFsWatcher` `FsEventBatch` pushing
//! 300s TTL and zero-RTT warm small-file reads), use `HostFs::serve_stream`.
//!
//! Usage:
//!   cargo run -p boxide-rbep --example executor-server -- --root /tmp/boxide-dir --listen 127.0.0.1:17788

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;

use boxide_exec::{Host, Input, Output, Spec, Subscriber};
use boxide_fs::{FsCapabilities, HostFs};
use boxide_proto::rbep::v1::{self as rbep, frame};
use boxide_rbep::{IncomingStream, OWN_FRAME_BYTES, ServerConfig, Session};
use tokio::net::TcpListener;

const ENOENT: i32 = 2;
const EIO: i32 = 5;

struct Args {
  listen: String,
  roots: Vec<PathBuf>,
}

fn parse_args() -> Args {
  let mut listen = "127.0.0.1:17788".to_string();
  let mut roots = Vec::new();
  let mut iter = std::env::args().skip(1);
  while let Some(arg) = iter.next() {
    match arg.as_str() {
      "--listen" => {
        if let Some(v) = iter.next() {
          listen = v;
        }
      }
      "--root" => {
        if let Some(v) = iter.next() {
          roots.push(PathBuf::from(v));
        }
      }
      other => {
        eprintln!("unknown argument: {other}");
        eprintln!("usage: executor-server [--listen HOST:PORT] [--root DIR]...");
        std::process::exit(2);
      }
    }
  }
  if roots.is_empty() {
    roots.push(PathBuf::from("/tmp/boxide-mac-dir"));
  }
  Args { listen, roots }
}

fn build_root_map(roots: &[PathBuf]) -> HashMap<String, PathBuf> {
  let mut map = HashMap::new();
  for dir in roots {
    std::fs::create_dir_all(dir).expect("create root directory");
    let canonical = std::fs::canonicalize(dir).expect("canonicalize root directory");
    map.insert(dir.to_string_lossy().into_owned(), canonical.clone());
    map.insert(canonical.to_string_lossy().into_owned(), canonical);
  }
  map
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
  let args = parse_args();
  let root_map = Arc::new(build_root_map(&args.roots));
  let exec_host = Arc::new(Host::default());

  let mut capabilities = vec![
    "exec".to_string(),
    "exec.pty".to_string(),
    "exec.signal".to_string(),
    "exec.resize".to_string(),
    "fs".to_string(),
  ];
  capabilities.extend(FsCapabilities::probe(args.roots.first().map(PathBuf::as_path))?.to_rbep_strings());

  let listener = TcpListener::bind(&args.listen).await?;
  eprintln!("[boxide-rust] listening on {}", args.listen);
  eprintln!("[boxide-rust] exposed roots: {:?}", args.roots);
  eprintln!("[boxide-rust] capabilities: {}", capabilities.join(", "));

  loop {
    let (stream, peer) = listener.accept().await?;
    eprintln!("[boxide-rust] accepted connection from {peer}");
    let root_map = Arc::clone(&root_map);
    let exec_host = Arc::clone(&exec_host);
    let capabilities = capabilities.clone();

    tokio::spawn(async move {
      let config = ServerConfig {
        implementation: Some(rbep::Implementation {
          name: "boxide-rust-example".into(),
          version: env!("CARGO_PKG_VERSION").into(),
        }),
        capabilities,
        max_frame_bytes: OWN_FRAME_BYTES as u32,
        term_grace_ms: 3_000,
        ..ServerConfig::default()
      };

      let session = match Session::accept(stream, config).await {
        Ok(s) => s,
        Err(err) => {
          eprintln!("[boxide-rust] handshake failed ({peer}): {err}");
          return;
        }
      };
      eprintln!("[boxide-rust] session ready ({peer}), exec.pty={}", session.granted("exec.pty"));

      let Some(mut incoming) = session.take_incoming_streams() else {
        return;
      };

      while let Some(inc) = incoming.recv().await {
        let root_map = Arc::clone(&root_map);
        let exec_host = Arc::clone(&exec_host);
        tokio::spawn(async move {
          handle_stream(inc, root_map, exec_host).await;
        });
      }
      eprintln!("[boxide-rust] session ended ({peer})");
    });
  }
}

async fn handle_stream(inc: IncomingStream, root_map: Arc<HashMap<String, PathBuf>>, exec_host: Arc<Host>) {
  match inc.open {
    rbep::stream_open::Kind::Exec(start) => handle_exec(inc.stream, start, exec_host).await,
    rbep::stream_open::Kind::Fs(mount) => handle_fs(inc.stream, mount, root_map).await,
    _ => {
      inc.stream.sender.close(rbep::StatusCode::Unsupported, "unsupported stream kind");
    }
  }
}

async fn handle_exec(stream: boxide_rbep::Stream, start: rbep::ExecStart, exec_host: Arc<Host>) {
  let sender = stream.sender;
  let mut receiver = stream.receiver;

  let tty = start.tty.map(|w| {
    let rows = u16::try_from(w.rows).unwrap_or(24).max(1);
    let cols = u16::try_from(w.cols).unwrap_or(80).max(1);
    (rows, cols)
  });

  let env = start.env.into_iter().collect();

  let spec = Spec {
    argv: start.argv,
    cwd: start.cwd,
    env,
    clear_env: start.clear_env,
    tty,
    no_stdin: false,
    run_id: String::new(),
    search_path_if_missing: true,
  };

  let proc = match exec_host.spawn(spec) {
    Ok(p) => p,
    Err(err) => {
      sender.close(rbep::StatusCode::NotFound, &err.to_string());
      return;
    }
  };

  let mut sub = proc.subscribe(true, Subscriber::Owner);

  let started = frame::Body::ExecOutput(rbep::ExecOutput {
    offset: 0,
    body: Some(rbep::exec_output::Body::Started(rbep::ExecStarted {
      pid: proc.pid,
      process: proc.id.clone(),
    })),
  });
  if sender.send(started).await.is_err() {
    return;
  }

  let input_proc = Arc::clone(&proc);
  let input_task = tokio::spawn(async move {
    while let Some(frame) = receiver.recv().await {
      match frame.body {
        Some(frame::Body::ExecInput(exec_in)) => {
          if let Ok(input) = Input::try_from(exec_in) {
            input_proc.send(input);
          }
        }
        Some(frame::Body::Close(_)) => {
          input_proc.send(Input::Signal("SIGTERM".into()));
          break;
        }
        _ => {}
      }
    }
  });

  for out in sub.past {
    if send_output(&sender, out).await {
      break;
    }
  }
  while let Some(out) = sub.live.recv().await {
    if send_output(&sender, out).await {
      break;
    }
  }

  input_task.abort();
  sender.close(rbep::StatusCode::Ok, "");
}

async fn send_output(sender: &boxide_rbep::StreamSender, out: Output) -> bool {
  match out {
    Output::Stdout(bytes) => {
      let body = frame::Body::ExecOutput(rbep::ExecOutput {
        offset: 0,
        body: Some(rbep::exec_output::Body::Stdout(bytes.to_vec())),
      });
      sender.send(body).await.is_err()
    }
    Output::Stderr(bytes) => {
      let body = frame::Body::ExecOutput(rbep::ExecOutput {
        offset: 0,
        body: Some(rbep::exec_output::Body::Stderr(bytes.to_vec())),
      });
      sender.send(body).await.is_err()
    }
    Output::Exit(exit) => {
      let body = frame::Body::ExecOutput(rbep::ExecOutput {
        offset: 0,
        body: Some(rbep::exec_output::Body::Exited(exit.into())),
      });
      let _ = sender.send(body).await;
      true
    }
  }
}

async fn handle_fs(stream: boxide_rbep::Stream, mount: rbep::FsMount, root_map: Arc<HashMap<String, PathBuf>>) {
  let sender = stream.sender;
  let mut receiver = stream.receiver;

  let req_root = String::from_utf8_lossy(&mount.root).into_owned();
  let Some(host_root) = root_map.get(&req_root).cloned() else {
    eprintln!("[boxide-rust] FsMount not exposed: {req_root}");
    let err = frame::Body::FsResponse(rbep::FsResponse {
      id: 0,
      body: Some(rbep::fs_response::Body::Error(rbep::FsError {
        errno: ENOENT,
        message: format!("mount root not exposed: {req_root}"),
      })),
    });
    let _ = sender.send(err).await;
    sender.close(rbep::StatusCode::NotFound, "mount root not exposed");
    return;
  };

  let lock_mode = rbep::FsLockMode::try_from(mount.lock_mode).unwrap_or(rbep::FsLockMode::Local);
  let fs = match HostFs::open(host_root.clone(), !mount.read_only, lock_mode) {
    Ok(fs) => Arc::new(fs),
    Err(err) => {
      let msg = err.message.clone();
      let resp = frame::Body::FsResponse(rbep::FsResponse {
        id: 0,
        body: Some(rbep::fs_response::Body::Error(err)),
      });
      let _ = sender.send(resp).await;
      sender.close(rbep::StatusCode::Internal, &msg);
      return;
    }
  };

  eprintln!("[boxide-rust] FsMount OK: {req_root} -> {}", host_root.display());

  let mut mounted_reply = fs.mounted_reply(lock_mode);
  // This minimal example does not run `HostFsWatcher` (`HostFs::serve_stream`),
  // so do not advertise `fs.watch` to FUSE clients.
  mounted_reply.capabilities.retain(|c| c != boxide_fs::rbep_cap::WATCH);
  let mounted = frame::Body::FsResponse(rbep::FsResponse {
    id: 0,
    body: Some(rbep::fs_response::Body::Mounted(mounted_reply)),
  });
  if sender.send(mounted).await.is_err() {
    return;
  }

  while let Some(frame) = receiver.recv().await {
    match frame.body {
      Some(frame::Body::FsRequest(req)) => {
        let fs = Arc::clone(&fs);
        let resp = tokio::task::spawn_blocking(move || fs.handle_request(&req)).await.unwrap_or_else(|e| rbep::FsResponse {
          id: 0,
          body: Some(rbep::fs_response::Body::Error(rbep::FsError {
            errno: EIO,
            message: e.to_string(),
          })),
        });
        if sender.send(frame::Body::FsResponse(resp)).await.is_err() {
          break;
        }
      }
      Some(frame::Body::Close(_)) => break,
      _ => {}
    }
  }
}
