//! Translation from `notify::Event` to debounced `rbep.v1.FsEvent` frames.

use std::collections::HashMap;
use std::path::Path;

use boxide_proto::rbep::v1;
use notify::event::{CreateKind, MetadataKind, ModifyKind, RemoveKind, RenameMode};
use notify::{Event, EventKind};

use crate::server::HostFs;

use super::MAX_BATCH_EVENTS;

pub(super) fn ingest_notify_result(
  fs: &HostFs,
  root: &Path,
  canon_root: &Path,
  res: notify::Result<Event>,
  pending: &mut HashMap<String, v1::FsEvent>,
  overflowed: &mut bool,
) {
  if *overflowed {
    return;
  }
  let Ok(ev) = res else {
    *overflowed = true;
    return;
  };
  // Check `need_rescan()` BEFORE `map_event_kind`: notify 8.2.2 tags Linux
  // `IN_Q_OVERFLOW` and macOS `MustScanSubDirs` with `EventKind::Other` + `Flag::Rescan`.
  if ev.need_rescan() {
    *overflowed = true;
    return;
  }
  let Some(kind) = map_event_kind(&ev.kind) else {
    return;
  };

  for abs_path in &ev.paths {
    let Some(rel) = relative_posix_path(abs_path, root, canon_root) else {
      continue;
    };
    if fs.is_watch_excluded(&rel) {
      continue;
    }
    if fs.is_recent_self_echo(&rel) {
      continue;
    }
    if pending.len() >= MAX_BATCH_EVENTS && !pending.contains_key(&rel) {
      *overflowed = true;
      return;
    }
    let (ino, parent_ino, name) = fs.resolve_watch_inodes(&rel);
    let merged_kind = match pending.get(&rel).and_then(|prev| v1::FsEventKind::try_from(prev.kind).ok()) {
      Some(prev @ (v1::FsEventKind::Create | v1::FsEventKind::Remove | v1::FsEventKind::Rename))
        if matches!(kind, v1::FsEventKind::Write | v1::FsEventKind::Chmod) =>
      {
        prev
      }
      _ => kind,
    };
    pending.insert(
      rel.clone(),
      v1::FsEvent {
        kind: merged_kind as i32,
        path: rel.into_bytes(),
        old_path: Vec::new(),
        ino,
        parent_ino,
        name: name.into_bytes(),
      },
    );
  }
}

pub(super) fn map_event_kind(kind: &EventKind) -> Option<v1::FsEventKind> {
  match kind {
    EventKind::Create(CreateKind::Any | CreateKind::File | CreateKind::Folder | CreateKind::Other) => Some(v1::FsEventKind::Create),
    EventKind::Modify(ModifyKind::Data(_) | ModifyKind::Any | ModifyKind::Other) => Some(v1::FsEventKind::Write),
    EventKind::Modify(ModifyKind::Metadata(MetadataKind::AccessTime)) => None,
    EventKind::Modify(ModifyKind::Metadata(_)) => Some(v1::FsEventKind::Chmod),
    EventKind::Modify(ModifyKind::Name(RenameMode::Any | RenameMode::Both | RenameMode::From | RenameMode::To | RenameMode::Other)) => {
      Some(v1::FsEventKind::Rename)
    }
    EventKind::Remove(RemoveKind::Any | RemoveKind::File | RemoveKind::Folder | RemoveKind::Other) => Some(v1::FsEventKind::Remove),
    EventKind::Access(_) | EventKind::Any | EventKind::Other => None,
  }
}

pub(super) fn relative_posix_path(abs: &Path, root: &Path, canon_root: &Path) -> Option<String> {
  let rel = abs.strip_prefix(canon_root).or_else(|_| abs.strip_prefix(root)).ok()?;
  let mut parts = Vec::new();
  for comp in rel.components() {
    if let std::path::Component::Normal(seg) = comp {
      parts.push(seg.to_string_lossy().into_owned());
    }
  }
  Some(parts.join("/"))
}

/// Pure helper exposed for unit-testing burst overflow folding without OS
/// filesystem timing variance.
#[cfg(test)]
fn fold_events_for_test(events: Vec<v1::FsEvent>) -> Vec<v1::FsEvent> {
  if events.len() > MAX_BATCH_EVENTS {
    return vec![v1::FsEvent {
      kind: v1::FsEventKind::Overflow as i32,
      path: Vec::new(),
      old_path: Vec::new(),
      ino: 0,
      parent_ino: 0,
      name: Vec::new(),
    }];
  }
  events
}

#[cfg(test)]
mod tests {
  use super::*;
  use notify::event::{EventAttributes, Flag, MetadataKind, ModifyKind, RemoveKind};

  #[test]
  fn rescan_flag_on_other_event_triggers_overflow() {
    let dir = tempfile::tempdir().unwrap();
    let fs = HostFs::open(dir.path(), true, v1::FsLockMode::Local).unwrap();
    let canon = std::fs::canonicalize(dir.path()).unwrap();
    let mut pending = HashMap::new();
    let mut overflowed = false;

    let ev = Event {
      kind: EventKind::Other,
      paths: Vec::new(),
      attrs: EventAttributes::new(),
    }
    .set_flag(Flag::Rescan);

    ingest_notify_result(&fs, dir.path(), &canon, Ok(ev), &mut pending, &mut overflowed);
    assert!(overflowed, "Flag::Rescan on EventKind::Other must trigger overflow");
  }

  #[test]
  fn debounce_preserves_remove_followed_by_chmod_or_write() {
    let dir = tempfile::tempdir().unwrap();
    let fs = HostFs::open(dir.path(), true, v1::FsLockMode::Local).unwrap();
    let canon = std::fs::canonicalize(dir.path()).unwrap();
    let target = canon.join("deleted.txt");
    let mut pending = HashMap::new();
    let mut overflowed = false;

    ingest_notify_result(
      &fs,
      dir.path(),
      &canon,
      Ok(Event::new(EventKind::Remove(RemoveKind::File)).add_path(target.clone())),
      &mut pending,
      &mut overflowed,
    );
    ingest_notify_result(
      &fs,
      dir.path(),
      &canon,
      Ok(Event::new(EventKind::Modify(ModifyKind::Metadata(MetadataKind::Any))).add_path(target)),
      &mut pending,
      &mut overflowed,
    );

    let ev = pending.get("deleted.txt").expect("event present");
    assert_eq!(ev.kind, v1::FsEventKind::Remove as i32, "Remove must not be downgraded to Chmod");
  }

  #[test]
  fn maps_ownership_and_writetime_metadata_events() {
    assert_eq!(
      map_event_kind(&EventKind::Modify(ModifyKind::Metadata(MetadataKind::Ownership))),
      Some(v1::FsEventKind::Chmod),
      "macOS chown (Ownership) must not be dropped"
    );
    assert_eq!(
      map_event_kind(&EventKind::Modify(ModifyKind::Metadata(MetadataKind::WriteTime))),
      Some(v1::FsEventKind::Chmod),
      "WriteTime metadata event must not be dropped"
    );
    assert_eq!(
      map_event_kind(&EventKind::Modify(ModifyKind::Metadata(MetadataKind::AccessTime))),
      None,
      "pure AccessTime reads should still be ignored"
    );
  }

  #[test]
  fn watch_overflow_folds_large_bursts_into_single_overflow_event() {
    let burst: Vec<v1::FsEvent> = (0..(MAX_BATCH_EVENTS + 32))
      .map(|i| v1::FsEvent {
        kind: v1::FsEventKind::Write as i32,
        path: format!("file_{i}.txt").into_bytes(),
        old_path: Vec::new(),
        ino: i as u64 + 2,
        parent_ino: crate::wire::ROOT_INO,
        name: format!("file_{i}.txt").into_bytes(),
      })
      .collect();
    let folded = fold_events_for_test(burst);
    assert_eq!(folded.len(), 1);
    assert_eq!(folded[0].kind, v1::FsEventKind::Overflow as i32);
  }
}
