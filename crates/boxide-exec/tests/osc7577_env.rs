//! Verifies that `OSC7577_TOKEN` is scrubbed from the inherited environment of
//! spawned child processes (both pipe and PTY), while still allowing callers to
//! pass it explicitly via [`boxide_exec::Spec::env`].
//!
//! Reference: <https://www.superlogical.com/rex/docs/build/program-resume>

#[cfg(unix)]
mod unix {
  use boxide_exec::{Host, Output, Spec, Subscriber};

  async fn collect_stdout(proc: &boxide_exec::Proc) -> String {
    let mut sub = proc.subscribe(true, Subscriber::Owner);
    let mut out = Vec::new();
    for event in sub.past {
      match event {
        Output::Stdout(b) => out.extend_from_slice(&b),
        Output::Exit(_) => return String::from_utf8_lossy(&out).into_owned(),
        Output::Stderr(_) => {}
        _ => {}
      }
    }
    while let Ok(event) = sub.live.recv().await {
      match event {
        Output::Stdout(b) => out.extend_from_slice(&b),
        Output::Exit(_) => break,
        Output::Stderr(_) => {}
        _ => {}
      }
    }
    String::from_utf8_lossy(&out).into_owned()
  }

  #[tokio::test]
  async fn osc7577_token_is_scrubbed_from_inherited_env_for_pipes_and_pty() {
    // Dedicated integration test binary (single test): mutating this test
    // process's environment cannot race with other tests.
    // SAFETY: No other threads in this test binary read or mutate OSC7577_TOKEN
    // before the host spawns children below.
    unsafe {
      std::env::set_var("OSC7577_TOKEN", "host-secret-token");
    }

    let host = Host::default();

    // Pipe child must not inherit OSC7577_TOKEN.
    let pipe_proc = host.spawn(Spec::new(["sh", "-c", "printf 'PIPE=%s' \"${OSC7577_TOKEN:-UNSET}\""])).expect("spawn pipe child");
    let pipe_out = collect_stdout(&pipe_proc).await;
    assert_eq!(pipe_out, "PIPE=UNSET");

    // PTY child must not inherit OSC7577_TOKEN.
    let pty_proc = host.spawn(Spec::new(["sh", "-c", "printf 'PTY=%s' \"${OSC7577_TOKEN:-UNSET}\""]).tty(24, 80)).expect("spawn pty child");
    let pty_out = collect_stdout(&pty_proc).await;
    assert!(pty_out.contains("PTY=UNSET"), "unexpected PTY output: {pty_out:?}");
    assert!(!pty_out.contains("host-secret-token"), "host token leaked into PTY: {pty_out:?}");

    // Explicit Spec::env("OSC7577_TOKEN", ...) is preserved.
    let explicit_proc = host
      .spawn(
        Spec::new([
          "sh",
          "-c",
          "printf 'EXPLICIT=%s' \"${OSC7577_TOKEN:-UNSET}\"",
        ])
        .env("OSC7577_TOKEN", "explicit-child-token"),
      )
      .expect("spawn explicit child");
    let explicit_out = collect_stdout(&explicit_proc).await;
    assert_eq!(explicit_out, "EXPLICIT=explicit-child-token");

    host.shutdown().await;
  }
}
