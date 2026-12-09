# boxide-exec

Cross-platform PTY and pipe process host with replay buffering, client detach/reattach, terminal-state modeling, and named capacity limits.

## Overview

`boxide-exec` decouples process lifetimes from individual client connections:

- Processes belong to a `Host` with configurable post-exit retention (`RETENTION`)
- Supports both piped (`stdout`/`stderr` separation, stdin half-close) and PTY processes (window resize, canonical/raw EOF handling, terminfo fallback)
- Maintains a bounded replay buffer and a `vt100`-backed terminal screen model so late-attaching or lagging viewers receive a clean redraw without blocking the process
- Arbitrates terminal window ownership across multiple attached `Client`s
- Enforces named concurrency limits (`Capacity::reject`, `Capacity::wait`) and clean process-group / Windows Job Object teardown

## Public API

| Item | Role |
| --- | --- |
| `Host`, `RETENTION` | Process table, `spawn`, `spawn_with_capacity`, `get`, `list`, `end_run`, `shutdown` |
| `Spec` | Process launch specification (`Spec::new`, `.cwd()`, `.env()`, `.envs()`, `.clear_env()`, `.tty()`, `.no_stdin()`, `.run_id()`, `.search_path_if_missing()`) |
| `Proc` | Managed process handle (`subscribe`, `join`, `send`, `send_input`, `wait`, `exit`) |
| `Subscription`, `Live`, `Subscriber` | Replayed + live `Output` stream with `RecvError` / `TryRecvError` |
| `Client` | Interactive client seat arbitrating terminal window size |
| `Capacity`, `OnFull` | Named concurrency pool policy (`Capacity::reject`, `Capacity::wait`) |
| `Input`, `Output`, `Event`, `Exit`, `TermFallback`, `FALLBACK_TERM` | Process I/O, exit status, and terminal fallback types |
| `Error` | `#[non_exhaustive]` validation, admission, and spawn error enum |
| `signals` | Platform-independent signal name parsing and shell exit-code mapping |

## Usage

```rust
use boxide_exec::{Error, Host, Output, Spec, Subscriber};

async fn run() -> Result<(), Error> {
  let host = Host::default();
  let proc = host.spawn(Spec::new(["echo", "hello"]).env("LC_ALL", "C"))?;

  let mut sub = proc.subscribe(true, Subscriber::Owner);
  for event in sub.past {
    if let Output::Exit(exit) = event {
      println!("exited: {exit}");
      return Ok(());
    }
  }
  while let Ok(event) = sub.live.recv().await {
    if let Output::Exit(exit) = event {
      println!("exited: {exit}");
      break;
    }
  }
  host.shutdown().await;
  Ok(())
}
```
