//! Native Rust RBEP v1 executor server example combining:
//! - `boxide-rbep` for framed, flow-controlled session multiplexing
//! - `boxide-exec` for cross-platform PTY and pipe process hosting
//! - `boxide-fs` (`RootPolicy` + `HostFs::serve`) for concurrent `FsRequest`
//!   dispatch and cross-platform `HostFsWatcher` (`fs.watch`) push invalidation
//!
//! Usage:
//!   cargo run -p boxide-rbep --example executor-server -- \
//!     --root /tmp/boxide-dir \
//!     --listen 127.0.0.1:17788

use std::path::PathBuf;
use std::sync::Arc;

use boxide_exec::{Host, Input, Output, Spec, Subscriber};
use boxide_fs::server::HostFs;
use boxide_fs::{ChannelTransport, FsCapabilities, RootPolicy};
use boxide_proto::rbep::v1::{self as rbep, frame};
use boxide_rbep::{IncomingStream, ServerConfig, Session};
use tokio::net::TcpListener;
use tokio::sync::mpsc;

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
    roots.push(PathBuf::from("/tmp/boxide-dir"));
  }
  Args { listen, roots }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
  let args = parse_args();
  for dir in &args.roots {
    std::fs::create_dir_all(dir)?;
  }
  let root_policy = RootPolicy::new(&args.roots)?;
  let exec_host = Arc::new(Host::default());

  let mut capabilities = vec![
    "exec".to_string(),
    "exec.pty".to_string(),
    "fs".to_string(),
    "fs.write".to_string(),
  ];
  #[cfg(unix)]
  {
    capabilities.push("exec.pgroup".to_string());
    capabilities.push("exec.signals.posix".to_string());
  }
  capabilities.extend(FsCapabilities::probe(args.roots.first().map(PathBuf::as_path))?.to_rbep_strings());

  let listener = TcpListener::bind(&args.listen).await?;
  eprintln!("[boxide-rust] listening on {}", args.listen);
  eprintln!("[boxide-rust] exposed roots: {:?}", args.roots);
  eprintln!("[boxide-rust] capabilities: {}", capabilities.join(", "));

  loop {
    let (stream, peer) = listener.accept().await?;
    eprintln!("[boxide-rust] accepted connection from {peer}");
    let root_policy = root_policy.clone();
    let exec_host = Arc::clone(&exec_host);
    let capabilities = capabilities.clone();

    tokio::spawn(async move {
      let config = ServerConfig::default()
        .with_implementation(rbep::Implementation {
          name: "boxide-rust-example".into(),
          version: env!("CARGO_PKG_VERSION").into(),
        })
        .with_capabilities(capabilities)
        .with_term_grace_ms(3_000);

      let session = match Session::accept(stream, config).await {
        Ok(s) => s,
        Err(err) => {
          eprintln!("[boxide-rust] handshake failed ({peer}): {err}");
          return;
        }
      };
      eprintln!("[boxide-rust] session ready ({peer}), exec.pty={}", session.granted("exec.pty"));

      while let Ok(inc) = session.accept_stream().await {
        let root_policy = root_policy.clone();
        let exec_host = Arc::clone(&exec_host);
        tokio::spawn(async move {
          handle_stream(inc, root_policy, exec_host).await;
        });
      }
      eprintln!("[boxide-rust] session ended ({peer})");
    });
  }
}

async fn handle_stream(inc: IncomingStream, root_policy: RootPolicy, exec_host: Arc<Host>) {
  match inc.open {
    rbep::stream_open::Kind::Exec(start) => handle_exec(inc.stream, start, exec_host).await,
    rbep::stream_open::Kind::Fs(mount) => handle_fs(inc.stream, mount, root_policy).await,
    _ => {
      inc.stream.sender.close(rbep::StatusCode::Unsupported, "unsupported stream kind");
    }
  }
}

async fn handle_exec(stream: boxide_rbep::Stream, start: rbep::ExecStart, exec_host: Arc<Host>) {
  let (sender, mut receiver) = stream.into_split();

  let tty = start.tty.map(|w| {
    let rows = u16::try_from(w.rows).unwrap_or(24).max(1);
    let cols = u16::try_from(w.cols).unwrap_or(80).max(1);
    (rows, cols)
  });

  let spec = Spec {
    argv: start.argv,
    cwd: start.cwd,
    env: start.env.into_iter().collect(),
    clear_env: start.clear_env,
    tty,
    no_stdin: start.no_stdin,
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
      pid: proc.pid(),
      process: proc.id().to_owned(),
    })),
  });
  if sender.send(started).await.is_err() {
    return;
  }

  let input_proc = Arc::clone(&proc);
  let input_task = tokio::spawn(async move {
    while let Ok(Some(frame)) = receiver.recv().await {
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
  while let Ok(out) = sub.live.recv().await {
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
    _ => false,
  }
}

async fn handle_fs(stream: boxide_rbep::Stream, mount: rbep::FsMount, root_policy: RootPolicy) {
  let (sender, mut receiver) = stream.into_split();
  let (req_tx, req_rx) = mpsc::channel::<rbep::FsRequest>(64);
  let (resp_tx, mut resp_rx) = mpsc::channel::<rbep::FsResponse>(64);

  // Bridge RBEP frames into a bounded `ChannelTransport` for `HostFs::serve`.
  let read_pump = tokio::spawn(async move {
    while let Ok(Some(frame)) = receiver.recv().await {
      match frame.body {
        Some(frame::Body::FsRequest(req)) => {
          if req_tx.send(req).await.is_err() {
            break;
          }
        }
        Some(frame::Body::Close(_)) => break,
        _ => {}
      }
    }
  });

  let write_sender = sender.clone();
  let write_pump = tokio::spawn(async move {
    while let Some(resp) = resp_rx.recv().await {
      if write_sender.send(frame::Body::FsResponse(resp)).await.is_err() {
        break;
      }
    }
  });

  let transport = ChannelTransport::new(resp_tx, req_rx);
  let serve_res = HostFs::serve(mount, transport, move |req| {
    let requested = PathBuf::from(String::from_utf8_lossy(&req.root).into_owned());
    let lock_mode = rbep::FsLockMode::try_from(req.lock_mode).unwrap_or(rbep::FsLockMode::Local);
    let host_fs = HostFs::builder(&requested).root_policy(root_policy).writable(!req.read_only).lock_mode(lock_mode).build()?;
    eprintln!("[boxide-rust] FsMount OK: {} -> {}", requested.display(), host_fs.root().display());
    Ok(host_fs)
  })
  .await;

  read_pump.abort();
  let _ = write_pump.await;

  if let Err(err) = serve_res {
    eprintln!("[boxide-rust] FsMount ended with error: {err}");
    sender.close(rbep::StatusCode::NotFound, &err.to_string());
  } else {
    sender.close(rbep::StatusCode::Ok, "");
  }
}
