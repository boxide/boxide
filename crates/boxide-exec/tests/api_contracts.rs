use boxide_exec::{
  BlockedKind, Capacity, Client, Error, Event, Exit, Host, Input, Live, OnFull, Output, Proc, ProgramState, ProgramStatus, RecvError, Spec,
  Subscriber, Subscription, TermFallback, TryRecvError,
};

fn assert_send<T: Send>() {}
fn assert_send_sync<T: Send + Sync>() {}

#[test]
fn public_types_are_send_and_sync_as_expected() {
  assert_send_sync::<Host>();
  assert_send_sync::<Proc>();
  assert_send_sync::<Client>();
  assert_send_sync::<Spec>();
  assert_send_sync::<Capacity>();
  assert_send_sync::<OnFull>();
  assert_send_sync::<Input>();
  assert_send_sync::<Output>();
  assert_send_sync::<Event>();
  assert_send_sync::<Exit>();
  assert_send_sync::<Error>();
  assert_send_sync::<Subscriber>();
  assert_send_sync::<TermFallback>();
  assert_send_sync::<RecvError>();
  assert_send_sync::<TryRecvError>();
  assert_send_sync::<ProgramStatus>();
  assert_send_sync::<ProgramState>();
  assert_send_sync::<BlockedKind>();

  assert_send::<Subscription>();
  assert_send::<Live>();
}

#[test]
fn spec_and_capacity_builders_populate_expected_fields() {
  let spec = Spec::new(["sh", "-c", "echo hi"])
    .cwd("/tmp")
    .env("A", "1")
    .envs([("B", "2"), ("C", "3")])
    .clear_env(true)
    .tty(24, 80)
    .no_stdin(true)
    .run_id("run-42")
    .search_path_if_missing(true);

  assert_eq!(spec.argv, vec!["sh", "-c", "echo hi"]);
  assert_eq!(spec.cwd, "/tmp");
  assert_eq!(
    spec.env,
    vec![
      ("A".into(), "1".into()),
      ("B".into(), "2".into()),
      ("C".into(), "3".into())
    ]
  );
  assert!(spec.clear_env);
  assert_eq!(spec.tty, Some((24, 80)));
  assert!(spec.no_stdin);
  assert_eq!(spec.run_id, "run-42");
  assert!(spec.search_path_if_missing);

  let reject = Capacity::reject("pool-a", 4);
  assert_eq!(reject.key, "pool-a");
  assert_eq!(reject.max_procs, 4);
  assert_eq!(reject.on_full, OnFull::Reject);

  let wait = Capacity::wait("pool-b", 2);
  assert_eq!(wait.key, "pool-b");
  assert_eq!(wait.max_procs, 2);
  assert_eq!(wait.on_full, OnFull::Wait);
}
