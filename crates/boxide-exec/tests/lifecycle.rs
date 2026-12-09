#[cfg(unix)]
use std::collections::BTreeSet;
#[cfg(unix)]
use std::time::Duration;

#[cfg(unix)]
use boxide_exec::{Capacity, Input};
use boxide_exec::{Error, Host, Spec};

#[tokio::test]
async fn a_missing_program_cannot_start() {
  let host = Host::default();

  let error = host
    .spawn(Spec::new(["/nonexistent/boxide-test-command"]))
    .err()
    .expect("the program is missing");

  assert!(matches!(error, Error::Start { .. }), "{error:?}");
  assert!(error.to_string().starts_with("cannot start /nonexistent/boxide-test-command"), "{error}");
  assert!(host.list().is_empty());
}

#[tokio::test]
async fn a_missing_working_directory_is_named_instead_of_the_program() {
  let host = Host::default();
  let dir = tempfile::tempdir().unwrap();
  let missing = dir.path().join("boxide-missing-dir");
  let command = Spec::new(["sh", "-c", "true"]).cwd(missing.display().to_string());

  let error = host.spawn(command).err().expect("the directory is missing");

  assert!(matches!(error, Error::WorkingDirectory { .. }), "{error:?}");
  assert_eq!(
    error.to_string(),
    format!("cannot start sh: working directory {} does not exist", missing.display())
  );
  assert!(host.list().is_empty());
}

#[tokio::test]
async fn a_working_directory_that_is_a_file_is_named_on_a_terminal_too() {
  let host = Host::default();
  let file = tempfile::NamedTempFile::new().unwrap();
  let command = Spec::new(["sh", "-c", "true"]).cwd(file.path().display().to_string()).tty(24, 80);

  let error = host.spawn(command).err().expect("the directory is a file");

  assert_eq!(
    error.to_string(),
    format!("cannot start sh: working directory {} is not a directory", file.path().display())
  );
}

#[cfg(unix)]
#[tokio::test]
async fn a_finished_process_is_listed_until_its_retention_runs_out() {
  let host = Host::new(Duration::from_millis(300));
  let finished = host.spawn(Spec::new(["true"])).unwrap();
  let running = host.spawn(Spec::new(["sleep", "30"])).unwrap();
  finished.wait().await.expect("finished process exits");

  let listed: BTreeSet<_> = host.list().iter().map(|p| p.id().to_owned()).collect();
  assert_eq!(
    listed,
    BTreeSet::from([finished.id().to_owned(), running.id().to_owned()]),
    "a process that just finished is still listed"
  );

  tokio::time::sleep(Duration::from_millis(400)).await;
  let listed: BTreeSet<_> = host.list().iter().map(|p| p.id().to_owned()).collect();
  assert_eq!(
    listed,
    BTreeSet::from([running.id().to_owned()]),
    "the finished process expired; the running one stays"
  );
  assert!(host.get(finished.id()).is_none());

  running.send(Input::Signal("SIGKILL".into()));
}

#[cfg(unix)]
#[tokio::test]
async fn shutdown_kills_running_processes_and_refuses_new_ones() {
  let host = Host::default();
  let proc = host.spawn(Spec::new(["sleep", "30"])).unwrap();

  tokio::time::timeout(Duration::from_secs(10), host.shutdown())
    .await
    .expect("shutdown waits for the host's tasks");

  assert_eq!(proc.exit().map(|e| e.signal), Some("SIGKILL".into()));
  assert!(matches!(host.spawn(Spec::new(["true"])), Err(Error::ShuttingDown)));
}

#[cfg(unix)]
#[tokio::test]
async fn capacity_reject_and_release_on_exit() {
  let host = Host::default();
  let cap = Capacity::reject("pool-1", 1);
  let first = host.spawn_with_capacity(Spec::new(["sleep", "30"]), Some(cap.clone())).await.unwrap();
  let rejected = host.spawn_with_capacity(Spec::new(["true"]), Some(cap.clone())).await;
  assert!(matches!(rejected, Err(Error::Full)));

  first.send(Input::Signal("SIGKILL".into()));
  first.wait().await.expect("first process exits");
  tokio::time::sleep(Duration::from_millis(50)).await;

  let second = host
    .spawn_with_capacity(Spec::new(["true"]), Some(cap))
    .await
    .expect("slot freed after first process exited");
  second.wait().await.expect("second process exits");
}
