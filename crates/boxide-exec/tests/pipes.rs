mod common;

use std::time::Duration;

use boxide_exec::{Exit, Host, Input, Spec};

use common::collect;

#[cfg(unix)]
#[tokio::test]
async fn pipes_keep_stdout_and_stderr_apart_and_return_the_exit_code() {
  let host = Host::default();
  let proc = host.spawn(Spec::new(["sh", "-c", "echo out; echo err >&2; exit 3"])).unwrap();

  let (stdout, stderr, exit) = collect(&proc).await;

  assert_eq!(stdout, b"out\n");
  assert_eq!(stderr, b"err\n");
  assert_eq!(
    exit,
    Exit {
      code: Some(3),
      signal: String::new(),
    }
  );
  assert!(!proc.tty());
}

#[cfg(unix)]
#[tokio::test]
async fn a_client_attaching_after_the_exit_gets_the_output_replayed() {
  let host = Host::default();
  let proc = host.spawn(Spec::new(["sh", "-c", "echo one; echo two"])).unwrap();
  proc.wait().await.expect("process exits");

  let attached = host.get(proc.id()).expect("a finished process can be attached");
  let (stdout, _, exit) = collect(&attached).await;

  assert_eq!(stdout, b"one\ntwo\n");
  assert_eq!(exit.code, Some(0));
}

#[cfg(unix)]
#[tokio::test]
async fn stdin_reaches_the_process_and_eof_closes_it() {
  let host = Host::default();
  let proc = host.spawn(Spec::new(["cat"])).unwrap();

  proc.send(Input::Stdin(b"hello\n".to_vec()));
  proc.send(Input::Eof);
  let (stdout, _, exit) = collect(&proc).await;

  assert_eq!(stdout, b"hello\n");
  assert_eq!(exit.code, Some(0));
}

#[cfg(unix)]
#[tokio::test]
async fn a_signal_by_name_ends_the_process_with_that_signal() {
  let host = Host::default();
  let proc = host.spawn(Spec::new(["sleep", "30"])).unwrap();

  proc.send(Input::Signal("SIGTERM".into()));
  let exit = proc.wait().await.expect("process exits");

  assert_eq!(
    exit,
    Exit {
      code: None,
      signal: "SIGTERM".into(),
    }
  );
}

#[cfg(unix)]
#[tokio::test]
async fn a_piped_child_dies_of_sigint_although_the_host_ignores_it() {
  use nix::sys::signal::{SigHandler, Signal, signal};
  // SAFETY: installs `SIG_IGN`, no handler code runs. It is process-wide, so
  // the previous disposition is restored before the test asserts.
  let previous = unsafe { signal(Signal::SIGINT, SigHandler::SigIgn) }.unwrap();
  let host = Host::default();
  let spawned = host.spawn(Spec::new(["sleep", "30"]));
  // SAFETY: restores the disposition saved above.
  unsafe { signal(Signal::SIGINT, previous) }.unwrap();
  let proc = spawned.unwrap();

  proc.send(Input::Signal("SIGINT".into()));
  let exit = tokio::time::timeout(Duration::from_secs(5), proc.wait()).await;
  if exit.is_err() {
    proc.send(Input::Signal("SIGKILL".into()));
  }

  assert_eq!(
    exit.expect("the child ends on SIGINT").expect("wait succeeds"),
    Exit {
      code: None,
      signal: "SIGINT".into(),
    }
  );
}

#[cfg(windows)]
#[tokio::test]
async fn windows_pipes_capture_stdout_and_stderr() {
  let host = Host::new(Duration::from_secs(60));
  let proc = host.spawn(Spec::new(["cmd", "/C", "echo hello-out& echo hello-err 1>&2"])).unwrap();
  let (out, err, exit) = collect(&proc).await;
  assert!(
    String::from_utf8_lossy(&out).contains("hello-out"),
    "stdout: {:?}",
    String::from_utf8_lossy(&out)
  );
  assert!(
    String::from_utf8_lossy(&err).contains("hello-err"),
    "stderr: {:?}",
    String::from_utf8_lossy(&err)
  );
  assert_eq!(
    exit,
    Exit {
      code: Some(0),
      signal: String::new(),
    }
  );
  host.shutdown().await;
}

#[cfg(windows)]
#[tokio::test]
async fn windows_job_object_terminates_process_tree() {
  let host = Host::new(Duration::from_secs(60));
  // Spawns a child `ping.exe` under `cmd.exe`; terminating the JobObject must
  // kill both promptly without waiting 30 seconds for `ping.exe`.
  let proc = host.spawn(Spec::new(["cmd", "/C", "ping -n 30 127.0.0.1 >nul"])).unwrap();
  tokio::time::sleep(Duration::from_millis(200)).await;
  proc.send(Input::Signal("SIGTERM".into()));
  let exit = tokio::time::timeout(Duration::from_secs(5), proc.wait())
    .await
    .expect("JobObject termination must end the entire process tree promptly")
    .expect("wait succeeds");
  assert_eq!(exit.signal, "SIGTERM");
  host.shutdown().await;
}
