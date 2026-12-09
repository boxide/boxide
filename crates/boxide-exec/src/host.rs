//! Process table, invocation lifecycle, and host shutdown.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

use crate::capacity::{Capacity, Limits};
use crate::error::{cwd_problem, path_fallback};
use crate::{Error, Input, Proc, Spec, pipes, pty};

/// How long a finished process stays in [`Host::list`] and can be attached.
/// Each finished process keeps at most its replay buffer (256 KiB).
pub const RETENTION: Duration = Duration::from_secs(10 * 60);

/// The process table of one machine. Clones share the table.
#[derive(Clone)]
pub struct Host {
  inner: Arc<Inner>,
}

struct Inner {
  procs: Mutex<HashMap<String, Arc<Proc>>>,
  /// Held through spawn+table insertion and through end_run's snapshot.
  /// Tombstones live as long as the host: a delayed task must never revive a
  /// finished invocation even after its process replay records expired.
  ended_runs: Mutex<HashSet<String>>,
  capacity: Limits,
  retention: Duration,
  /// Every task the host's processes and streams run on.
  tasks: TaskTracker,
  cancel: CancellationToken,
}

impl Default for Host {
  fn default() -> Self {
    Self::new(RETENTION)
  }
}

impl Host {
  /// A host whose finished processes expire after `retention`.
  pub fn new(retention: Duration) -> Self {
    Self {
      inner: Arc::new(Inner {
        procs: Mutex::new(HashMap::new()),
        ended_runs: Mutex::new(HashSet::new()),
        capacity: Limits::default(),
        retention,
        tasks: TaskTracker::new(),
        cancel: CancellationToken::new(),
      }),
    }
  }

  /// Looks up a running or recently finished process by ID.
  pub fn get(&self, id: &str) -> Option<Arc<Proc>> {
    self.table().get(id).cloned()
  }

  /// Running processes and those that finished within the retention period,
  /// oldest first.
  pub fn list(&self) -> Vec<Arc<Proc>> {
    let mut all: Vec<_> = self.table().values().cloned().collect();
    all.sort_by_key(|p| p.started_at_ms());
    all
  }

  /// Admission and its permit belong to this host. Dropping a pending
  /// admission starts nothing; spawn rechecks invocation termination atomically.
  pub async fn spawn_with_capacity(&self, spec: Spec, capacity: Option<Capacity>) -> Result<Arc<Proc>, Error> {
    let permit = match capacity {
      Some(policy) => Some(tokio::select! {
        biased;
        () = self.inner.cancel.cancelled() => return Err(Error::ShuttingDown),
        permit = self.inner.capacity.reserve(policy) => permit?,
      }),
      None => None,
    };
    let process = self.spawn(spec)?;
    if let Some(permit) = permit {
      let process = process.clone();
      self.inner.tasks.spawn(async move {
        let _ = process.wait().await;
        drop(permit);
      });
    }
    Ok(process)
  }

  /// Starts a process. Its tasks belong to the host, not to the caller.
  pub fn spawn(&self, mut spec: Spec) -> Result<Arc<Proc>, Error> {
    let ended = self.inner.ended_runs.lock().unwrap_or_else(|e| e.into_inner());
    if !spec.run_id.is_empty() && ended.contains(&spec.run_id) {
      return Err(Error::RunEnded);
    }
    let Some(asked) = spec.argv.first().filter(|program| !program.is_empty()).cloned() else {
      return Err(Error::EmptyCommand);
    };
    if self.inner.cancel.is_cancelled() {
      return Err(Error::ShuttingDown);
    }
    if let Some(problem) = cwd_problem(&spec.cwd) {
      return Err(Error::WorkingDirectory {
        program: asked,
        cwd: spec.cwd,
        problem,
      });
    }
    if spec.search_path_if_missing
      && let Some(name) = path_fallback(&asked)
    {
      spec.argv[0] = name;
    }
    let spawned = match spec.tty {
      Some(size) => pty::spawn(&spec, size, &self.inner.tasks, &self.inner.cancel),
      None => pipes::spawn(&spec, &self.inner.tasks, &self.inner.cancel),
    };
    // A program found on neither its path nor `PATH` is reported by the
    // path the caller asked for.
    let proc = spawned.map_err(|error| error.naming(asked))?;
    self.table().insert(proc.id().to_owned(), proc.clone());
    drop(ended);
    Ok(proc)
  }

  /// Seals an invocation against late starts and returns its running
  /// processes under the same admission lock as spawn. The caller sends the
  /// stop signal and waits for these processes according to its stop policy.
  pub fn end_run(&self, run: &str) -> Vec<Arc<Proc>> {
    let mut ended = self.inner.ended_runs.lock().unwrap_or_else(|e| e.into_inner());
    ended.insert(run.to_owned());
    self.list().into_iter().filter(|p| p.run_id() == run && p.exit().is_none()).collect()
  }

  /// Kills every running process and waits for the host's tasks to end.
  pub async fn shutdown(&self) {
    self.inner.cancel.cancel();
    for proc in self.list() {
      if proc.exit().is_none() {
        proc.send(Input::Signal("SIGKILL".into()));
      }
    }
    self.inner.tasks.close();
    self.inner.tasks.wait().await;
  }

  /// The table after dropping processes whose retention ran out. Expiry is
  /// checked on access, so no timer task is needed per process.
  fn table(&self) -> std::sync::MutexGuard<'_, HashMap<String, Arc<Proc>>> {
    let mut procs = self.inner.procs.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    let retention = self.inner.retention;
    procs.retain(|_, proc| proc.finished_for().is_none_or(|age| age < retention));
    procs
  }
}
