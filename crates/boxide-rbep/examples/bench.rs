//! Self-contained performance benchmark for `boxide-rbep`, `boxide-exec`, and `boxide-fs`
//! (including real Linux FUSE3 mounts via `HostFs::serve_stream` when `/dev/fuse` is available).
//!
//! Usage:
//!   cargo run --release -p boxide-rbep --example bench
//!   cargo run --release -p boxide-rbep --example bench -- --json

use std::path::Path;
use std::sync::Arc;
use std::time::Instant;

use boxide_exec::{Host, Input, Output, Spec, Subscriber};
use boxide_fs::HostFs;
use boxide_proto::rbep::v1::{self as rbep, frame};
use boxide_rbep::{OWN_FRAME_BYTES, ServerConfig, Session};

#[derive(Debug)]
struct BenchEntry {
  name: &'static str,
  unit: &'static str,
  value: f64,
  higher_is_better: bool,
}

fn median(mut values: Vec<f64>) -> f64 {
  values.sort_by(|a, b| a.total_cmp(b));
  let mid = values.len() / 2;
  if values.len().is_multiple_of(2) {
    (values[mid - 1] + values[mid]) / 2.0
  } else {
    values[mid]
  }
}

fn populate_fixture(root: &Path) -> std::io::Result<()> {
  let small_dir = root.join("small");
  std::fs::create_dir_all(&small_dir)?;
  let small_payload = vec![b'A'; 4096];
  for i in 0..200 {
    std::fs::write(small_dir.join(format!("f_{i:03}.txt")), &small_payload)?;
  }
  let big_payload = vec![b'X'; 16 * 1024 * 1024];
  std::fs::write(root.join("big16m.bin"), &big_payload)?;
  Ok(())
}

async fn bench_rbep_and_exec() -> Vec<BenchEntry> {
  let (client_io, server_io) = tokio::io::duplex(4 * 1024 * 1024);
  let exec_host = Arc::new(Host::default());

  let server_task = tokio::spawn({
    let exec_host = Arc::clone(&exec_host);
    async move {
      let config = ServerConfig {
        capabilities: vec!["exec".into()],
        max_frame_bytes: OWN_FRAME_BYTES as u32,
        ..ServerConfig::default()
      };
      let session = Session::accept(server_io, config).await.expect("accept");
      let mut incoming = session.take_incoming_streams().expect("incoming");
      while let Some(inc) = incoming.recv().await {
        let exec_host = Arc::clone(&exec_host);
        tokio::spawn(async move {
          let rbep::stream_open::Kind::Exec(start) = inc.open else {
            inc.stream.sender.close(rbep::StatusCode::Unsupported, "unsupported");
            return;
          };
          let spec = Spec {
            argv: start.argv,
            cwd: start.cwd,
            env: start.env.into_iter().collect(),
            clear_env: start.clear_env,
            tty: None,
            no_stdin: true,
            run_id: String::new(),
            search_path_if_missing: true,
          };
          let Ok(proc) = exec_host.spawn(spec) else {
            inc.stream.sender.close(rbep::StatusCode::NotFound, "spawn failed");
            return;
          };
          let mut sub = proc.subscribe(true, Subscriber::Owner);
          let started = frame::Body::ExecOutput(rbep::ExecOutput {
            offset: 0,
            body: Some(rbep::exec_output::Body::Started(rbep::ExecStarted {
              pid: proc.pid,
              process: proc.id.clone(),
            })),
          });
          if inc.stream.sender.send(started).await.is_err() {
            return;
          }
          for out in sub.past {
            if send_exec_out(&inc.stream.sender, out).await {
              break;
            }
          }
          while let Some(out) = sub.live.recv().await {
            if send_exec_out(&inc.stream.sender, out).await {
              break;
            }
          }
          let _ = Input::Eof;
          inc.stream.sender.close(rbep::StatusCode::Ok, "");
        });
      }
    }
  });

  let client = Session::connect(
    client_io,
    boxide_rbep::Hello {
      capabilities: vec!["exec".into()],
      ..boxide_rbep::Hello::default()
    },
  )
  .await
  .expect("connect");

  // Warmup
  run_exec_once(&client).await;

  let mut rtts_ms = Vec::with_capacity(20);
  for _ in 0..20 {
    let t0 = Instant::now();
    run_exec_once(&client).await;
    rtts_ms.push(t0.elapsed().as_secs_f64() * 1000.0);
  }

  drop(client);
  server_task.abort();

  vec![BenchEntry {
    name: "rbep_exec_rtt_median",
    unit: "ms",
    value: median(rtts_ms),
    higher_is_better: false,
  }]
}

async fn run_exec_once(client: &Session) {
  let mut stream = client
    .open(rbep::stream_open::Kind::Exec(rbep::ExecStart {
      argv: vec!["/bin/sh".into(), "-c".into(), "echo ok".into()],
      ..Default::default()
    }))
    .expect("open exec");
  while let Some(frame) = stream.receiver.recv().await {
    if matches!(
      frame.body,
      Some(frame::Body::ExecOutput(rbep::ExecOutput {
        body: Some(rbep::exec_output::Body::Exited(_)),
        ..
      }))
        | Some(frame::Body::Close(_))
    ) {
      break;
    }
  }
}

async fn send_exec_out(sender: &boxide_rbep::StreamSender, out: Output) -> bool {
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
  }
}

fn bench_hostfs(root: &Path) -> Vec<BenchEntry> {
  let fs = HostFs::open(root, true, rbep::FsLockMode::Local).expect("open HostFs");

  // Lookup "small" dir
  let small_ino = match fs
    .handle_request(&rbep::FsRequest {
      id: 1,
      body: Some(rbep::fs_request::Body::Lookup(rbep::FsLookup {
        parent: boxide_fs::ROOT_INO,
        name: b"small".to_vec(),
      })),
    })
    .body
  {
    Some(rbep::fs_response::Body::Entry(e)) => e.attr.expect("attr").ino,
    other => panic!("unexpected lookup response: {other:?}"),
  };

  // 1. 200x Lookup + Getattr
  let mut file_inos = Vec::with_capacity(200);
  let t0 = Instant::now();
  for i in 0..200 {
    let name = format!("f_{i:03}.txt");
    match fs
      .handle_request(&rbep::FsRequest {
        id: 2 + i as u64,
        body: Some(rbep::fs_request::Body::Lookup(rbep::FsLookup {
          parent: small_ino,
          name: name.into_bytes(),
        })),
      })
      .body
    {
      Some(rbep::fs_response::Body::Entry(e)) => file_inos.push(e.attr.expect("attr").ino),
      other => panic!("unexpected lookup response: {other:?}"),
    }
  }
  let lookup_us_per_file = t0.elapsed().as_secs_f64() * 1e6 / 200.0;

  // 2. 200 x 4 KiB open + read + release
  let t0 = Instant::now();
  for (idx, &ino) in file_inos.iter().enumerate() {
    let fh = match fs
      .handle_request(&rbep::FsRequest {
        id: 1000 + idx as u64,
        body: Some(rbep::fs_request::Body::Open(rbep::FsOpen {
          ino,
          flags: 0,
          ..Default::default()
        })),
      })
      .body
    {
      Some(rbep::fs_response::Body::Opened(o)) => o.fh,
      other => panic!("unexpected open: {other:?}"),
    };
    let _ = fs.handle_request(&rbep::FsRequest {
      id: 2000 + idx as u64,
      body: Some(rbep::fs_request::Body::Read(rbep::FsRead {
        ino,
        fh,
        offset: 0,
        size: 4096,
      })),
    });
    let _ = fs.handle_request(&rbep::FsRequest {
      id: 3000 + idx as u64,
      body: Some(rbep::fs_request::Body::Release(rbep::FsRelease {
        ino,
        fh,
        ..Default::default()
      })),
    });
  }
  let read_small_ms = t0.elapsed().as_secs_f64() * 1000.0;

  // 3. 16 MiB sequential read via 1 MiB chunks
  let big_ino = match fs
    .handle_request(&rbep::FsRequest {
      id: 4000,
      body: Some(rbep::fs_request::Body::Lookup(rbep::FsLookup {
        parent: boxide_fs::ROOT_INO,
        name: b"big16m.bin".to_vec(),
      })),
    })
    .body
  {
    Some(rbep::fs_response::Body::Entry(e)) => e.attr.expect("attr").ino,
    other => panic!("unexpected lookup big16m: {other:?}"),
  };
  let big_fh = match fs
    .handle_request(&rbep::FsRequest {
      id: 4001,
      body: Some(rbep::fs_request::Body::Open(rbep::FsOpen {
        ino: big_ino,
        flags: 0,
        ..Default::default()
      })),
    })
    .body
  {
    Some(rbep::fs_response::Body::Opened(o)) => o.fh,
    other => panic!("unexpected open big16m: {other:?}"),
  };

  let chunk = 1024 * 1024u32;
  let t0 = Instant::now();
  let mut offset = 0u64;
  let mut total = 0usize;
  loop {
    match fs
      .handle_request(&rbep::FsRequest {
        id: 4002 + offset,
        body: Some(rbep::fs_request::Body::Read(rbep::FsRead {
          ino: big_ino,
          fh: big_fh,
          offset,
          size: chunk,
        })),
      })
      .body
    {
      Some(rbep::fs_response::Body::Data(d)) => {
        total += d.data.len();
        offset += d.data.len() as u64;
        if d.eof || d.data.is_empty() {
          break;
        }
      }
      other => panic!("unexpected read: {other:?}"),
    }
  }
  let read16m_mbs = (total as f64 / (1024.0 * 1024.0)) / t0.elapsed().as_secs_f64();
  let _ = fs.handle_request(&rbep::FsRequest {
    id: 5000,
    body: Some(rbep::fs_request::Body::Release(rbep::FsRelease {
      ino: big_ino,
      fh: big_fh,
      ..Default::default()
    })),
  });

  // 4. 8 MiB sequential write
  let (write_ino, write_fh) = match fs
    .handle_request(&rbep::FsRequest {
      id: 5001,
      body: Some(rbep::fs_request::Body::Create(rbep::FsCreate {
        parent: boxide_fs::ROOT_INO,
        name: b"write8m.bin".to_vec(),
        mode: 0o644,
        flags: 0,
        ..Default::default()
      })),
    })
    .body
  {
    Some(rbep::fs_response::Body::Created(c)) => (c.attr.expect("attr").ino, c.fh),
    other => panic!("unexpected create: {other:?}"),
  };
  let wbuf = vec![b'W'; 1024 * 1024];
  let t0 = Instant::now();
  for i in 0..8u64 {
    let _ = fs.handle_request(&rbep::FsRequest {
      id: 5100 + i,
      body: Some(rbep::fs_request::Body::Write(rbep::FsWrite {
        ino: write_ino,
        fh: write_fh,
        offset: i * 1024 * 1024,
        data: wbuf.clone(),
      })),
    });
  }
  let write8m_mbs = 8.0 / t0.elapsed().as_secs_f64();
  let _ = fs.handle_request(&rbep::FsRequest {
    id: 5200,
    body: Some(rbep::fs_request::Body::Release(rbep::FsRelease {
      ino: write_ino,
      fh: write_fh,
      ..Default::default()
    })),
  });

  vec![
    BenchEntry {
      name: "hostfs_lookup_200_avg",
      unit: "us",
      value: lookup_us_per_file,
      higher_is_better: false,
    },
    BenchEntry {
      name: "hostfs_read_200x4k",
      unit: "ms",
      value: read_small_ms,
      higher_is_better: false,
    },
    BenchEntry {
      name: "hostfs_seq_read_16m",
      unit: "MB/s",
      value: read16m_mbs,
      higher_is_better: true,
    },
    BenchEntry {
      name: "hostfs_seq_write_8m",
      unit: "MB/s",
      value: write8m_mbs,
      higher_is_better: true,
    },
  ]
}

#[cfg(target_os = "linux")]
async fn bench_fuse3_linux(root: &Path) -> Vec<BenchEntry> {
  use boxide_fs::client::fuse::{MountConfig, spawn_mount};
  use futures_util::StreamExt;
  use tokio::sync::mpsc;
  use tokio_stream::wrappers::ReceiverStream;

  if std::fs::OpenOptions::new().read(true).write(true).open("/dev/fuse").is_err() {
    eprintln!("[bench] /dev/fuse not accessible; skipping Linux FUSE3 benchmarks");
    return Vec::new();
  }

  let mountpoint = tempfile::tempdir().expect("mountpoint tempdir");
  let (req_tx, req_rx) = mpsc::channel::<Result<rbep::FsRequest, std::io::Error>>(256);
  let (resp_tx, resp_rx) = mpsc::channel::<rbep::FsResponse>(256);

  let root_owned = root.to_path_buf();
  let mount_req = rbep::FsMount {
    root: root_owned.to_string_lossy().as_bytes().to_vec(),
    read_only: false,
    lock_mode: rbep::FsLockMode::Local as i32,
    resume: Vec::new(),
    extensions: Default::default(),
  };

  let server_task = tokio::spawn(async move {
    HostFs::serve_stream(mount_req, ReceiverStream::new(req_rx), resp_tx, move |m| {
      HostFs::open(&root_owned, !m.read_only, rbep::FsLockMode::Local)
    })
    .await;
  });

  // Bridge mpsc into an RBEP duplex session for spawn_mount
  let (client_io, server_io) = tokio::io::duplex(4 * 1024 * 1024);
  let relay_server = tokio::spawn(async move {
    let config = ServerConfig {
      capabilities: vec!["fs".into(), "fs.watch".into()],
      max_frame_bytes: OWN_FRAME_BYTES as u32,
      ..ServerConfig::default()
    };
    let session = Session::accept(server_io, config).await.expect("accept");
    let mut incoming = session.take_incoming_streams().expect("incoming");
    if let Some(inc) = incoming.recv().await {
      let sender = inc.stream.sender;
      let mut receiver = inc.stream.receiver;
      let mut resp_stream = ReceiverStream::new(resp_rx);
      let forward_out = tokio::spawn(async move {
        while let Some(resp) = resp_stream.next().await {
          if sender.send(frame::Body::FsResponse(resp)).await.is_err() {
            break;
          }
        }
      });
      while let Some(frame) = receiver.recv().await {
        if let Some(frame::Body::FsRequest(req)) = frame.body {
          if req_tx.send(Ok(req)).await.is_err() {
            break;
          }
        }
      }
      drop(req_tx);
      let _ = forward_out.await;
    }
  });

  let client = Session::connect(
    client_io,
    boxide_rbep::Hello {
      capabilities: vec!["fs".into(), "fs.watch".into()],
      ..boxide_rbep::Hello::default()
    },
  )
  .await
  .expect("connect");

  let mnt_path = mountpoint.path().to_path_buf();
  let handle =
    spawn_mount(client, mnt_path.clone(), root.to_string_lossy().into_owned(), MountConfig::default()).await.expect("spawn_mount");

  let entries = tokio::task::spawn_blocking(move || {
    let small_dir = mnt_path.join("small");
    let t0 = Instant::now();
    let names: Vec<_> = std::fs::read_dir(&small_dir).expect("readdir cold").map(|e| e.unwrap().file_name()).collect();
    let readdir_cold_ms = t0.elapsed().as_secs_f64() * 1000.0;

    let t0 = Instant::now();
    for _ in 0..20 {
      let _ = std::fs::read_dir(&small_dir).expect("readdir warm").count();
    }
    let readdir_warm_ms = t0.elapsed().as_secs_f64() * 1000.0 / 20.0;

    let paths: Vec<_> = names.iter().map(|n| small_dir.join(n)).collect();
    for p in &paths {
      let _ = std::fs::metadata(p).expect("stat cold");
    }
    let t0 = Instant::now();
    for p in &paths {
      let _ = std::fs::metadata(p).expect("stat warm");
    }
    let stat_warm_us = t0.elapsed().as_secs_f64() * 1e6 / paths.len() as f64;

    let t0 = Instant::now();
    for p in &paths {
      let _ = std::fs::read(p).expect("read cold");
    }
    let read_small_cold_ms = t0.elapsed().as_secs_f64() * 1000.0;

    let t0 = Instant::now();
    for p in &paths {
      let _ = std::fs::read(p).expect("read warm");
    }
    let read_small_warm_ms = t0.elapsed().as_secs_f64() * 1000.0;

    let big_path = mnt_path.join("big16m.bin");
    let t0 = Instant::now();
    let data = std::fs::read(&big_path).expect("read16m cold");
    let read16m_cold_mbs = (data.len() as f64 / (1024.0 * 1024.0)) / t0.elapsed().as_secs_f64();

    let t0 = Instant::now();
    let data = std::fs::read(&big_path).expect("read16m warm");
    let read16m_warm_mbs = (data.len() as f64 / (1024.0 * 1024.0)) / t0.elapsed().as_secs_f64();

    vec![
      BenchEntry {
        name: "fuse3_readdir_200_cold",
        unit: "ms",
        value: readdir_cold_ms,
        higher_is_better: false,
      },
      BenchEntry {
        name: "fuse3_readdir_200_warm",
        unit: "ms",
        value: readdir_warm_ms,
        higher_is_better: false,
      },
      BenchEntry {
        name: "fuse3_stat_200_warm_avg",
        unit: "us",
        value: stat_warm_us,
        higher_is_better: false,
      },
      BenchEntry {
        name: "fuse3_read_200x4k_cold",
        unit: "ms",
        value: read_small_cold_ms,
        higher_is_better: false,
      },
      BenchEntry {
        name: "fuse3_read_200x4k_warm",
        unit: "ms",
        value: read_small_warm_ms,
        higher_is_better: false,
      },
      BenchEntry {
        name: "fuse3_seq_read_16m_cold",
        unit: "MB/s",
        value: read16m_cold_mbs,
        higher_is_better: true,
      },
      BenchEntry {
        name: "fuse3_seq_read_16m_warm",
        unit: "MB/s",
        value: read16m_warm_mbs,
        higher_is_better: true,
      },
    ]
  })
  .await
  .expect("blocking fuse bench");

  handle.unmount().await;
  relay_server.abort();
  server_task.abort();
  entries
}

#[cfg(not(target_os = "linux"))]
async fn bench_fuse3_linux(_root: &Path) -> Vec<BenchEntry> {
  Vec::new()
}

#[tokio::main]
async fn main() {
  let json_mode = std::env::args().any(|a| a == "--json");
  let fixture = tempfile::tempdir().expect("fixture tempdir");
  populate_fixture(fixture.path()).expect("populate fixture");

  let mut results = Vec::new();
  results.extend(bench_rbep_and_exec().await);
  results.extend(bench_hostfs(fixture.path()));
  results.extend(bench_fuse3_linux(fixture.path()).await);

  if json_mode {
    println!("[");
    for (i, e) in results.iter().enumerate() {
      let comma = if i + 1 < results.len() { "," } else { "" };
      println!(
        "  {{\"name\":\"{}\",\"unit\":\"{}\",\"value\":{:.3},\"higherIsBetter\":{}}}{}",
        e.name, e.unit, e.value, e.higher_is_better, comma
      );
    }
    println!("]");
  } else {
    for e in &results {
      println!("{:<28} {:>10.3} {}", e.name, e.value, e.unit);
    }
  }
}
