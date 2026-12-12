//! Native Rust RBEP v1 client example demonstrating:
//! - Connecting to an RBEP v1 server (`Session::connect`)
//! - Executing a remote command (`Session::open_exec`) and streaming stdout/exit status
//! - Mounting a remote directory (`Session::open_fs` + `FsClient::connect`) and
//!   performing `create_and_write`, `lookup`, `open`/`read`/`release`, and `readdirplus`
//!
//! Runs self-contained against an in-process duplex server by default, or pass
//! `--connect HOST:PORT --root DIR` to talk to an external Rust or Node.js
//! executor server.
//!
//! Usage:
//!   cargo run -p boxide-rbep --example client-exec-fs
//!   cargo run -p boxide-rbep --example client-exec-fs -- --connect 127.0.0.1:17788 --root /tmp/boxide-dir

use std::path::PathBuf;
use std::sync::Arc;

use boxide_exec::{Host, Output, Spec, Subscriber};
use boxide_fs::client::FsClient;
use boxide_fs::server::HostFs;
use boxide_fs::wire::{ROOT_INO, linux_flags};
use boxide_fs::{ChannelTransport, FsCapabilities, RootPolicy};
use boxide_proto::rbep::v1::{self as rbep, frame};
use boxide_rbep::{Hello, ServerConfig, Session};
use tokio::net::TcpStream;
use tokio::sync::mpsc;

struct Args {
  connect: Option<String>,
  root: Option<PathBuf>,
}

fn parse_args() -> Args {
  let mut connect = None;
  let mut root = None;
  let mut iter = std::env::args().skip(1);
  while let Some(arg) = iter.next() {
    match arg.as_str() {
      "--connect" => connect = iter.next(),
      "--root" => root = iter.next().map(PathBuf::from),
      other => {
        eprintln!("unknown argument: {other}");
        eprintln!("usage: client-exec-fs [--connect HOST:PORT --root DIR]");
        std::process::exit(2);
      }
    }
  }
  Args { connect, root }
}

async fn run_client(session: Session, root: &str) -> Result<(), Box<dyn std::error::Error>> {
  println!("[client] connected, negotiated capabilities: {:?}", session.welcome().capabilities);

  // 1. Run a remote command over an exec stream
  let exec_stream = session.open_exec(rbep::ExecStart {
    argv: vec!["echo".into(), "hello from rust rbep client".into()],
    cwd: root.to_string(),
    no_stdin: true,
    ..Default::default()
  })?;
  let (_exec_tx, mut exec_rx) = exec_stream.into_split();
  let mut stdout = Vec::new();
  while let Some(frame) = exec_rx.recv().await? {
    if let Some(frame::Body::ExecOutput(out)) = frame.body {
      match out.body {
        Some(rbep::exec_output::Body::Started(s)) => println!("[exec] started pid={}", s.pid),
        Some(rbep::exec_output::Body::Stdout(bytes)) => stdout.extend_from_slice(&bytes),
        Some(rbep::exec_output::Body::Exited(ex)) => {
          println!("[exec] stdout: {}", String::from_utf8_lossy(&stdout).trim());
          println!("[exec] exited: {:?}", ex.status);
          break;
        }
        _ => {}
      }
    }
  }

  // 2. Mount the remote root over an fs stream and drive it with `FsClient`
  let fs_stream = session.open_fs(rbep::FsMount {
    root: root.as_bytes().to_vec(),
    read_only: false,
    lock_mode: rbep::FsLockMode::Local as i32,
    ..Default::default()
  })?;
  let (fs_sender, mut fs_receiver) = fs_stream.into_split();
  let (req_tx, mut req_rx) = mpsc::channel::<rbep::FsRequest>(64);
  let (resp_tx, resp_rx) = mpsc::channel::<rbep::FsResponse>(64);

  let write_task = tokio::spawn(async move {
    while let Some(req) = req_rx.recv().await {
      if fs_sender.send(frame::Body::FsRequest(req)).await.is_err() {
        break;
      }
    }
    fs_sender.close(rbep::StatusCode::Ok, "");
  });
  let read_task = tokio::spawn(async move {
    while let Ok(Some(frame)) = fs_receiver.recv().await {
      if let Some(frame::Body::FsResponse(resp)) = frame.body
        && resp_tx.send(resp).await.is_err()
      {
        break;
      }
    }
  });

  let (mounted, client) = FsClient::connect(ChannelTransport::new(req_tx, resp_rx)).await?;
  println!(
    "[fs] mounted root ino={}, max_io_bytes={}, watch={}",
    mounted.root.as_ref().map(|a| a.ino).unwrap_or(ROOT_INO),
    mounted.max_io_bytes,
    mounted.capabilities.iter().any(|c| c == boxide_fs::rbep_cap::WATCH)
  );

  // Create & write a file in one compound RPC
  let file_name = "rust-client-demo.txt";
  let payload = b"hello from boxide-fs FsClient!\n";
  let _ = client.unlink(ROOT_INO, file_name.to_string()).await;
  let created = client
    .create_and_write(rbep::FsCreateAndWrite {
      parent: ROOT_INO,
      name: file_name.as_bytes().to_vec(),
      mode: 0o644,
      data: payload.to_vec(),
    })
    .await
    .map_err(|e| format!("create_and_write errno={e}"))?;
  let ino = created.attr.as_ref().map(|a| a.ino).ok_or("missing FsAttr on created file")?;

  // Open, read back, and release
  let opened = client.open(ino, linux_flags::O_RDONLY, false).await.map_err(|e| format!("open errno={e}"))?;
  let data = client.read(ino, opened.fh, 0, 4096).await.map_err(|e| format!("read errno={e}"))?;
  let _ = client.release(ino, opened.fh, 0).await;
  println!("[fs] read back: {}", String::from_utf8_lossy(&data.data).trim());

  // List root directory entries
  let listing = client.readdirplus(ROOT_INO, 0, 32).await.map_err(|e| format!("readdirplus errno={e}"))?;
  let names: Vec<String> = listing.entries.iter().map(|e| String::from_utf8_lossy(&e.name).into_owned()).collect();
  println!("[fs] root entries: {:?}", names);

  // Cleanup
  let _ = client.unlink(ROOT_INO, file_name.to_string()).await;
  drop(client);
  let _ = write_task.await;
  read_task.abort();

  session.close(rbep::StatusCode::Ok, "bye");
  Ok(())
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
  let args = parse_args();
  let hello = Hello::new().with_capabilities(vec![
    "exec".into(),
    "fs".into(),
    "fs.write".into(),
    "fs.compound".into(),
    "fs.watch".into(),
  ]);

  if let Some(addr) = args.connect {
    let root = args.root.ok_or("--root DIR is required when using --connect")?;
    let tcp = TcpStream::connect(&addr).await?;
    let session = Session::connect(tcp, hello).await?;
    run_client(session, &root.to_string_lossy()).await
  } else {
    // Self-contained mode: spin up an in-process duplex server backed by a temp dir.
    let tmp = tempfile::tempdir()?;
    let root_path = tmp.path().to_path_buf();
    let root_policy = RootPolicy::new([&root_path])?;
    let exec_host = Arc::new(Host::default());
    let (client_io, server_io) = tokio::io::duplex(256 * 1024);

    let mut caps = vec!["exec".into(), "fs".into(), "fs.write".into()];
    caps.extend(FsCapabilities::probe(Some(&root_path))?.to_rbep_strings());

    let server_task = tokio::spawn(async move {
      let server = Session::accept(server_io, ServerConfig::new().with_capabilities(caps)).await.expect("accept");
      while let Ok(inc) = server.accept_stream().await {
        let root_policy = root_policy.clone();
        let exec_host = Arc::clone(&exec_host);
        tokio::spawn(async move {
          match inc.open {
            rbep::stream_open::Kind::Exec(start) => {
              let (sender, _receiver) = inc.stream.into_split();
              let spec = Spec::new(start.argv).cwd(start.cwd).no_stdin(start.no_stdin);
              if let Ok(proc) = exec_host.spawn(spec) {
                let mut sub = proc.subscribe(true, Subscriber::Owner);
                let _ = sender
                  .send(frame::Body::ExecOutput(rbep::ExecOutput {
                    offset: 0,
                    body: Some(rbep::exec_output::Body::Started(rbep::ExecStarted {
                      pid: proc.pid(),
                      process: proc.id().to_owned(),
                    })),
                  }))
                  .await;
                let mut done = false;
                for out in sub.past {
                  if forward_exec(&sender, out).await {
                    done = true;
                    break;
                  }
                }
                if !done {
                  while let Ok(out) = sub.live.recv().await {
                    if forward_exec(&sender, out).await {
                      break;
                    }
                  }
                }
              }
              sender.close(rbep::StatusCode::Ok, "");
            }
            rbep::stream_open::Kind::Fs(mount) => {
              let (sender, mut receiver) = inc.stream.into_split();
              let (req_tx, req_rx) = mpsc::channel::<rbep::FsRequest>(64);
              let (resp_tx, mut resp_rx) = mpsc::channel::<rbep::FsResponse>(64);
              let read_pump = tokio::spawn(async move {
                while let Ok(Some(f)) = receiver.recv().await {
                  if let Some(frame::Body::FsRequest(req)) = f.body
                    && req_tx.send(req).await.is_err()
                  {
                    break;
                  }
                }
              });
              let ws = sender.clone();
              let write_pump = tokio::spawn(async move {
                while let Some(resp) = resp_rx.recv().await {
                  if ws.send(frame::Body::FsResponse(resp)).await.is_err() {
                    break;
                  }
                }
              });
              let _ = HostFs::serve(mount, ChannelTransport::new(resp_tx, req_rx), move |m| {
                let p = PathBuf::from(String::from_utf8_lossy(&m.root).into_owned());
                HostFs::builder(&p).root_policy(root_policy).writable(!m.read_only).build()
              })
              .await;
              read_pump.abort();
              let _ = write_pump.await;
              sender.close(rbep::StatusCode::Ok, "");
            }
            _ => inc.stream.sender.close(rbep::StatusCode::Unsupported, "unsupported"),
          }
        });
      }
    });

    let session = Session::connect(client_io, hello).await?;
    let res = run_client(session, &root_path.to_string_lossy()).await;
    server_task.abort();
    res
  }
}

async fn forward_exec(sender: &boxide_rbep::StreamSender, out: Output) -> bool {
  match out {
    Output::Stdout(b) => sender
      .send(frame::Body::ExecOutput(rbep::ExecOutput {
        offset: 0,
        body: Some(rbep::exec_output::Body::Stdout(b.to_vec())),
      }))
      .await
      .is_err(),
    Output::Stderr(b) => sender
      .send(frame::Body::ExecOutput(rbep::ExecOutput {
        offset: 0,
        body: Some(rbep::exec_output::Body::Stderr(b.to_vec())),
      }))
      .await
      .is_err(),
    Output::Exit(exit) => {
      let _ = sender
        .send(frame::Body::ExecOutput(rbep::ExecOutput {
          offset: 0,
          body: Some(rbep::exec_output::Body::Exited(exit.into())),
        }))
        .await;
      true
    }
    _ => false,
  }
}
