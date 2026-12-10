//! OSC 7501 (Program Status Protocol, rev 0.4) parser, store, and encoder.
//!
//! Reference: <https://www.superlogical.com/rex/docs/build/program-status>

/// Response to an `OSC 7501 ; ? ST` capability query when no interactive
/// client terminal is attached to answer on the program's behalf.
///
/// Reference: <https://www.superlogical.com/rex/docs/build/program-status>
pub(crate) const QUERY_RESPONSE: &[u8] = b"\x1b]7501;?:states=idle,working,done,blocked,error:kinds=permission,question,auth\x1b\\";

/// Maximum accepted byte length of an OSC 7501 payload.
const MAX_SEQUENCE_BYTES: usize = 4096;
/// Maximum byte length of a single key name.
const MAX_KEY_BYTES: usize = 16;
/// Maximum byte length of a hierarchical `id`.
const MAX_ID_BYTES: usize = 128;
/// Maximum number of `/`-separated segments in an `id`.
const MAX_ID_LEVELS: usize = 8;
/// Maximum byte length of a single `id` segment or `app` identifier.
const MAX_IDENT_BYTES: usize = 32;
/// Maximum base64-encoded byte length of `title`.
const MAX_TITLE_ENCODED_BYTES: usize = 256;
/// Maximum decoded UTF-8 byte length of `title`.
const MAX_TITLE_DECODED_BYTES: usize = 192;
/// Maximum base64-encoded byte length of `msg`.
const MAX_MSG_ENCODED_BYTES: usize = 2732;
/// Maximum decoded UTF-8 byte length of `msg`.
const MAX_MSG_DECODED_BYTES: usize = 2048;
/// Maximum number of concurrent status records kept per terminal (LRU eviction).
const MAX_RECORDS: usize = 256;

/// Execution state reported by a program via OSC 7501.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProgramState {
  Idle,
  Working,
  Done,
  Blocked,
  Error,
}

impl ProgramState {
  /// Returns the wire-format name of this state.
  pub fn as_str(self) -> &'static str {
    match self {
      Self::Idle => "idle",
      Self::Working => "working",
      Self::Done => "done",
      Self::Blocked => "blocked",
      Self::Error => "error",
    }
  }
}

/// Reason a program is waiting for user input when [`ProgramState::Blocked`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BlockedKind {
  Permission,
  Question,
  Auth,
}

impl BlockedKind {
  /// Returns the wire-format name of this blocked kind.
  pub fn as_str(self) -> &'static str {
    match self {
      Self::Permission => "permission",
      Self::Question => "question",
      Self::Auth => "auth",
    }
  }
}

/// A single structured program status record reported via OSC 7501.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProgramStatus {
  /// Optional hierarchical scope path (`seg("/"seg)*`).
  pub id: Option<String>,
  /// Current program state.
  pub state: ProgramState,
  /// Optional blocked reason (only populated when `state == ProgramState::Blocked`).
  pub kind: Option<BlockedKind>,
  /// Optional completion percentage `0..=100` (only populated for `Working` or `Blocked`).
  pub progress: Option<u8>,
  /// Optional application identifier, inherited from the nearest ancestor when omitted.
  pub app: Option<String>,
  /// Optional short UTF-8 title (free of control characters).
  pub title: Option<String>,
  /// Optional detailed UTF-8 status message (free of control characters).
  pub msg: Option<String>,
}

/// Bounded LRU store of active OSC 7501 status records for one terminal.
#[derive(Default)]
pub(crate) struct ProgramStatusStore {
  /// Stored oldest-to-newest (index 0 is least-recently updated).
  records: Vec<ProgramStatus>,
}

impl ProgramStatusStore {
  /// Parses an OSC 7501 payload (the bytes after `7501;`) and applies it.
  ///
  /// Malformed pairs are skipped; limit, base64, UTF-8, or control-character
  /// violations discard the entire report without modifying existing records.
  pub(crate) fn apply_osc(&mut self, payload: &[u8]) {
    let Some(action) = parse_payload(payload) else {
      return;
    };
    match action {
      Action::Clear(None) => self.clear_all(),
      Action::Clear(Some(id)) => self.clear_subtree(&id),
      Action::Update(mut status) => {
        if status.app.is_none()
          && let Some(id) = status.id.as_deref()
        {
          status.app = self.inherited_app(id);
        }
        self.upsert(status);
      }
    }
  }

  /// Removes all records (for example on terminal full reset, `RIS`).
  pub(crate) fn clear_all(&mut self) {
    self.records.clear();
  }

  /// Drops in-progress (`Working` and `Blocked`) records while preserving
  /// terminal outcomes (`Done`, `Error`, `Idle`), used on process exit and
  /// `OSC 133;A` shell prompts.
  pub(crate) fn prune_active(&mut self) {
    self.records.retain(|record| !matches!(record.state, ProgramState::Working | ProgramState::Blocked));
  }

  /// Returns a snapshot of active records in recency order (oldest to newest).
  pub(crate) fn snapshot(&self) -> Vec<ProgramStatus> {
    self.records.clone()
  }

  /// Appends OSC 7501 sequences for every active record to `out` so an
  /// attaching or reconnecting viewer receives the current status.
  pub(crate) fn write_redraw(&self, out: &mut Vec<u8>) {
    for record in &self.records {
      encode_record(record, out);
    }
  }

  fn clear_subtree(&mut self, id: &str) {
    self.records.retain(|record| match record.id.as_deref() {
      Some(existing) => !is_same_or_descendant(existing, id),
      None => true,
    });
  }

  fn inherited_app(&self, id: &str) -> Option<String> {
    let mut cursor = id;
    while let Some((parent, _)) = cursor.rsplit_once('/') {
      if let Some(app) = self.records.iter().find(|record| record.id.as_deref() == Some(parent)).and_then(|record| record.app.as_ref()) {
        return Some(app.clone());
      }
      cursor = parent;
    }
    None
  }

  fn upsert(&mut self, status: ProgramStatus) {
    if let Some(pos) = self.records.iter().position(|existing| existing.id == status.id) {
      self.records.remove(pos);
    } else if self.records.len() >= MAX_RECORDS {
      self.records.remove(0);
    }
    self.records.push(status);
  }
}

enum Action {
  Clear(Option<String>),
  Update(ProgramStatus),
}

fn is_same_or_descendant(candidate: &str, root: &str) -> bool {
  candidate == root || candidate.strip_prefix(root).is_some_and(|rest| rest.starts_with('/'))
}

/// Returns `true` for C0 controls (`U+0000..=U+001F`), DEL (`U+007F`), and C1
/// controls (`U+0080..=U+009F`).
pub(crate) fn is_control_char(c: char) -> bool {
  matches!(c, '\u{0000}'..='\u{001F}' | '\u{007F}' | '\u{0080}'..='\u{009F}')
}

fn is_ident_byte(b: u8) -> bool {
  b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.' | b'+' | b'-')
}

fn is_valid_ident(bytes: &[u8]) -> bool {
  !bytes.is_empty() && bytes.len() <= MAX_IDENT_BYTES && bytes.iter().copied().all(is_ident_byte)
}

fn is_valid_id(bytes: &[u8]) -> bool {
  if bytes.is_empty() || bytes.len() > MAX_ID_BYTES {
    return false;
  }
  let mut levels = 0usize;
  for seg in bytes.split(|&b| b == b'/') {
    levels += 1;
    if levels > MAX_ID_LEVELS || !is_valid_ident(seg) {
      return false;
    }
  }
  true
}

fn parse_progress(bytes: &[u8]) -> Option<u8> {
  if bytes.is_empty() || bytes.len() > 3 || !bytes.iter().all(u8::is_ascii_digit) {
    return None;
  }
  let s = std::str::from_utf8(bytes).ok()?;
  let value: u8 = s.parse().ok()?;
  (value <= 100).then_some(value)
}

fn parse_b64_text(encoded: &[u8], max_encoded: usize, max_decoded: usize) -> Option<String> {
  if encoded.len() > max_encoded {
    return None;
  }
  let decoded = decode_base64(encoded)?;
  if decoded.len() > max_decoded {
    return None;
  }
  let text = String::from_utf8(decoded).ok()?;
  if text.chars().any(is_control_char) {
    return None;
  }
  Some(text)
}

fn parse_payload(payload: &[u8]) -> Option<Action> {
  if payload.len() > MAX_SEQUENCE_BYTES {
    return None;
  }

  let mut raw_state: Option<&[u8]> = None;
  let mut raw_kind: Option<&[u8]> = None;
  let mut raw_progress: Option<&[u8]> = None;
  let mut raw_id: Option<&[u8]> = None;
  let mut raw_app: Option<&[u8]> = None;
  let mut raw_title: Option<&[u8]> = None;
  let mut raw_msg: Option<&[u8]> = None;

  for pair in payload.split(|&b| b == b':') {
    let Some(eq) = pair.iter().position(|&b| b == b'=') else {
      // Malformed pair without `=` is skipped.
      continue;
    };
    let key = &pair[..eq];
    let value = &pair[eq + 1..];
    if key.is_empty() {
      continue;
    }
    if key.len() > MAX_KEY_BYTES {
      return None;
    }
    match key {
      b"state" => raw_state = Some(value),
      b"kind" => raw_kind = Some(value),
      b"progress" => raw_progress = Some(value),
      b"id" => raw_id = Some(value),
      b"app" => raw_app = Some(value),
      b"title" => raw_title = Some(value),
      b"msg" => raw_msg = Some(value),
      _ => {
        // Unknown keys are ignored for forward compatibility.
      }
    }
  }

  let raw_state = raw_state?;

  // Validate `id` before acting so an invalid `id` on `state=clear` discards
  // the report instead of clearing all records.
  let id = match raw_id {
    Some(bytes) => {
      if !is_valid_id(bytes) {
        return None;
      }
      Some(std::str::from_utf8(bytes).ok()?.to_owned())
    }
    None => None,
  };

  let app = match raw_app {
    Some(bytes) => {
      if !is_valid_ident(bytes) {
        return None;
      }
      Some(std::str::from_utf8(bytes).ok()?.to_owned())
    }
    None => None,
  };

  let title = match raw_title {
    Some(bytes) => Some(parse_b64_text(bytes, MAX_TITLE_ENCODED_BYTES, MAX_TITLE_DECODED_BYTES)?),
    None => None,
  };

  let msg = match raw_msg {
    Some(bytes) => Some(parse_b64_text(bytes, MAX_MSG_ENCODED_BYTES, MAX_MSG_DECODED_BYTES)?),
    None => None,
  };

  if raw_state == b"clear" {
    return Some(Action::Clear(id));
  }

  let state = match raw_state {
    b"idle" => ProgramState::Idle,
    b"working" => ProgramState::Working,
    b"done" => ProgramState::Done,
    b"blocked" => ProgramState::Blocked,
    b"error" => ProgramState::Error,
    _ => return None,
  };

  let kind = if state == ProgramState::Blocked {
    match raw_kind {
      Some(b"permission") => Some(BlockedKind::Permission),
      Some(b"question") => Some(BlockedKind::Question),
      Some(b"auth") => Some(BlockedKind::Auth),
      _ => None,
    }
  } else {
    None
  };

  let progress = if matches!(state, ProgramState::Working | ProgramState::Blocked) {
    raw_progress.and_then(parse_progress)
  } else {
    None
  };

  Some(Action::Update(ProgramStatus {
    id,
    state,
    kind,
    progress,
    app,
    title,
    msg,
  }))
}

fn encode_record(record: &ProgramStatus, out: &mut Vec<u8>) {
  out.extend_from_slice(b"\x1b]7501;state=");
  out.extend_from_slice(record.state.as_str().as_bytes());
  if let Some(id) = &record.id {
    out.extend_from_slice(b":id=");
    out.extend_from_slice(id.as_bytes());
  }
  if let Some(kind) = record.kind {
    out.extend_from_slice(b":kind=");
    out.extend_from_slice(kind.as_str().as_bytes());
  }
  if let Some(progress) = record.progress {
    out.extend_from_slice(b":progress=");
    out.extend_from_slice(progress.to_string().as_bytes());
  }
  if let Some(app) = &record.app {
    out.extend_from_slice(b":app=");
    out.extend_from_slice(app.as_bytes());
  }
  if let Some(title) = &record.title {
    out.extend_from_slice(b":title=");
    encode_base64(title.as_bytes(), out);
  }
  if let Some(msg) = &record.msg {
    out.extend_from_slice(b":msg=");
    encode_base64(msg.as_bytes(), out);
  }
  out.extend_from_slice(b"\x1b\\");
}

// Standard RFC 4648 base64 decoder with optional `=` padding.
// Implemented inline to avoid adding an external dependency for ~40 lines of
// strict wire-input validation.
fn decode_base64(input: &[u8]) -> Option<Vec<u8>> {
  if input.is_empty() {
    return Some(Vec::new());
  }
  let padding = input.iter().rev().take_while(|&&b| b == b'=').count();
  if padding > 2 {
    return None;
  }
  if padding > 0 && !input.len().is_multiple_of(4) {
    return None;
  }
  let data = &input[..input.len() - padding];
  if data.len() % 4 == 1 {
    return None;
  }

  let mut out = Vec::with_capacity((data.len() / 4) * 3 + 2);
  let mut chunks = data.chunks_exact(4);
  for chunk in &mut chunks {
    let a = b64_val(chunk[0])?;
    let b = b64_val(chunk[1])?;
    let c = b64_val(chunk[2])?;
    let d = b64_val(chunk[3])?;
    out.push((a << 2) | (b >> 4));
    out.push((b << 4) | (c >> 2));
    out.push((c << 6) | d);
  }
  match chunks.remainder() {
    [] => {}
    [b0, b1] => {
      let a = b64_val(*b0)?;
      let b = b64_val(*b1)?;
      if b & 0x0f != 0 {
        return None;
      }
      out.push((a << 2) | (b >> 4));
    }
    [b0, b1, b2] => {
      let a = b64_val(*b0)?;
      let b = b64_val(*b1)?;
      let c = b64_val(*b2)?;
      if c & 0x03 != 0 {
        return None;
      }
      out.push((a << 2) | (b >> 4));
      out.push((b << 4) | (c >> 2));
    }
    _ => return None,
  }
  Some(out)
}

fn b64_val(b: u8) -> Option<u8> {
  match b {
    b'A'..=b'Z' => Some(b - b'A'),
    b'a'..=b'z' => Some(b - b'a' + 26),
    b'0'..=b'9' => Some(b - b'0' + 52),
    b'+' => Some(62),
    b'/' => Some(63),
    _ => None,
  }
}

const B64_ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

fn encode_base64(input: &[u8], out: &mut Vec<u8>) {
  let mut chunks = input.chunks_exact(3);
  for chunk in &mut chunks {
    let n = (u32::from(chunk[0]) << 16) | (u32::from(chunk[1]) << 8) | u32::from(chunk[2]);
    out.push(B64_ALPHABET[((n >> 18) & 0x3f) as usize]);
    out.push(B64_ALPHABET[((n >> 12) & 0x3f) as usize]);
    out.push(B64_ALPHABET[((n >> 6) & 0x3f) as usize]);
    out.push(B64_ALPHABET[(n & 0x3f) as usize]);
  }
  match chunks.remainder() {
    [] => {}
    [b0] => {
      let n = u32::from(*b0) << 16;
      out.push(B64_ALPHABET[((n >> 18) & 0x3f) as usize]);
      out.push(B64_ALPHABET[((n >> 12) & 0x3f) as usize]);
      out.push(b'=');
      out.push(b'=');
    }
    [b0, b1] => {
      let n = (u32::from(*b0) << 16) | (u32::from(*b1) << 8);
      out.push(B64_ALPHABET[((n >> 18) & 0x3f) as usize]);
      out.push(B64_ALPHABET[((n >> 12) & 0x3f) as usize]);
      out.push(B64_ALPHABET[((n >> 6) & 0x3f) as usize]);
      out.push(b'=');
    }
    _ => unreachable!(),
  }
}

#[cfg(test)]
mod tests {
  use super::*;

  fn b64(s: &str) -> String {
    let mut out = Vec::new();
    encode_base64(s.as_bytes(), &mut out);
    String::from_utf8(out).unwrap()
  }

  #[test]
  fn base64_roundtrips_with_and_without_padding() {
    for sample in ["", "a", "ab", "abc", "hello world", "Apply 3 to add?"] {
      let encoded = b64(sample);
      assert_eq!(decode_base64(encoded.as_bytes()).as_deref(), Some(sample.as_bytes()));
      let unpadded = encoded.trim_end_matches('=');
      assert_eq!(decode_base64(unpadded.as_bytes()).as_deref(), Some(sample.as_bytes()));
    }
    assert!(decode_base64(b"a").is_none());
    assert!(decode_base64(b"ab=").is_none());
    assert!(decode_base64(b"a===").is_none());
    assert!(decode_base64(b"ab=c").is_none());
    assert!(decode_base64(b"!!!!").is_none());
    // Non-canonical trailing bits must be rejected.
    assert!(decode_base64(b"AB==").is_none());
  }

  #[test]
  fn parses_full_blocked_status_with_base64_fields() {
    let mut store = ProgramStatusStore::default();
    let payload = format!(
      "state=blocked:kind=permission:progress=42:id=build/step-1:app=cargo:title={}:msg={}",
      b64("Approve build"),
      b64("Allow running tests?")
    );
    store.apply_osc(payload.as_bytes());
    assert_eq!(
      store.snapshot(),
      vec![ProgramStatus {
        id: Some("build/step-1".into()),
        state: ProgramState::Blocked,
        kind: Some(BlockedKind::Permission),
        progress: Some(42),
        app: Some("cargo".into()),
        title: Some("Approve build".into()),
        msg: Some("Allow running tests?".into()),
      }]
    );
  }

  #[test]
  fn kind_and_progress_are_scoped_to_valid_states() {
    let mut store = ProgramStatusStore::default();
    store.apply_osc(b"state=working:kind=permission:progress=75");
    assert_eq!(
      store.snapshot(),
      vec![ProgramStatus {
        id: None,
        state: ProgramState::Working,
        kind: None,
        progress: Some(75),
        app: None,
        title: None,
        msg: None,
      }]
    );

    store.apply_osc(b"state=done:kind=auth:progress=100");
    assert_eq!(
      store.snapshot(),
      vec![ProgramStatus {
        id: None,
        state: ProgramState::Done,
        kind: None,
        progress: None,
        app: None,
        title: None,
        msg: None,
      }]
    );

    // Out-of-range progress is skipped rather than discarding the report.
    store.apply_osc(b"state=working:progress=101");
    assert_eq!(store.snapshot()[0].progress, None);
    assert_eq!(store.snapshot()[0].state, ProgramState::Working);
  }

  #[test]
  fn unknown_keys_ignored_repeated_keys_last_wins_and_malformed_pairs_skipped() {
    let mut store = ProgramStatusStore::default();
    store.apply_osc(b":malformed:future=yes:state=working:state=blocked:kind=question:kind=auth:=empty");
    assert_eq!(
      store.snapshot(),
      vec![ProgramStatus {
        id: None,
        state: ProgramState::Blocked,
        kind: Some(BlockedKind::Auth),
        progress: None,
        app: None,
        title: None,
        msg: None,
      }]
    );
  }

  #[test]
  fn rejects_limit_base64_utf8_and_control_char_violations() {
    let mut store = ProgramStatusStore::default();
    store.apply_osc(b"state=idle");
    let baseline = store.snapshot();

    // Sequence > 4096 bytes.
    let huge = format!("state=working:x={}", "a".repeat(4100));
    store.apply_osc(huge.as_bytes());
    assert_eq!(store.snapshot(), baseline);

    // Key > 16 bytes.
    store.apply_osc(b"state=working:abcdefghijklmnopq=1");
    assert_eq!(store.snapshot(), baseline);

    // Invalid base64 in title.
    store.apply_osc(b"state=working:title=***not-b64***");
    assert_eq!(store.snapshot(), baseline);

    // Invalid UTF-8 in msg (`0xff 0xfe` -> `//4=`).
    store.apply_osc(b"state=working:msg=//4=");
    assert_eq!(store.snapshot(), baseline);

    // Control characters in title/msg: C0 (\x1b), DEL (\x7f), C1 (\u{0085}).
    for bad in [
      "hi\x1bthere",
      "hi\x7fthere",
      "hi\u{0085}there",
      "line1\nline2",
    ] {
      let payload = format!("state=working:title={}", b64(bad));
      store.apply_osc(payload.as_bytes());
      assert_eq!(store.snapshot(), baseline, "expected rejection for {bad:?}");
    }

    // Title > 192 bytes decoded (193 'a's -> 260 bytes encoded).
    let long_title = format!("state=working:title={}", b64(&"a".repeat(193)));
    store.apply_osc(long_title.as_bytes());
    assert_eq!(store.snapshot(), baseline);

    // Msg > 2048 bytes decoded (2049 'a's -> 2732 bytes encoded, decoded > 2048).
    let long_msg = format!("state=working:msg={}", b64(&"a".repeat(2049)));
    store.apply_osc(long_msg.as_bytes());
    assert_eq!(store.snapshot(), baseline);

    // Invalid id: > 8 levels, > 128B, empty segment, invalid char.
    store.apply_osc(b"state=working:id=a/b/c/d/e/f/g/h/i");
    store.apply_osc(b"state=working:id=a//b");
    store.apply_osc(b"state=working:id=/a");
    store.apply_osc(b"state=working:id=a/b!");
    store.apply_osc(format!("state=working:id={}", "a".repeat(33)).as_bytes());
    store.apply_osc(
      format!("state=working:id={}/{}/{}/{}/{}", "a".repeat(30), "b".repeat(30), "c".repeat(30), "d".repeat(30), "e".repeat(10)).as_bytes(),
    );
    assert_eq!(store.snapshot(), baseline);

    // Invalid id on clear must NOT wipe existing records.
    store.apply_osc(b"state=clear:id=bad//id");
    assert_eq!(store.snapshot(), baseline);
  }

  #[test]
  fn hierarchical_id_clear_and_app_inheritance() {
    let mut store = ProgramStatusStore::default();
    store.apply_osc(b"state=working:id=agent:app=coder");
    store.apply_osc(b"state=working:id=agent/sub");
    store.apply_osc(b"state=working:id=agent/sub/leaf");
    store.apply_osc(b"state=working:id=agent-other:app=other");

    let snap = store.snapshot();
    assert_eq!(snap.len(), 4);
    assert_eq!(snap[1].app.as_deref(), Some("coder"));
    assert_eq!(snap[2].app.as_deref(), Some("coder"));

    // Clearing `agent` deletes `agent`, `agent/sub`, `agent/sub/leaf`, but NOT `agent-other`.
    store.apply_osc(b"state=clear:id=agent");
    let snap = store.snapshot();
    assert_eq!(snap.len(), 1);
    assert_eq!(snap[0].id.as_deref(), Some("agent-other"));

    // Clearing without `id` deletes everything.
    store.apply_osc(b"state=clear");
    assert!(store.snapshot().is_empty());
  }

  #[test]
  fn lru_eviction_caps_at_256_records() {
    let mut store = ProgramStatusStore::default();
    for i in 0..300 {
      store.apply_osc(format!("state=working:id=job-{i}").as_bytes());
    }
    let snap = store.snapshot();
    assert_eq!(snap.len(), MAX_RECORDS);
    assert_eq!(snap[0].id.as_deref(), Some("job-44"));
    assert_eq!(snap[MAX_RECORDS - 1].id.as_deref(), Some("job-299"));

    // Touching job-44 refreshes it so job-45 is evicted next, leaving job-46 oldest.
    store.apply_osc(b"state=done:id=job-44");
    store.apply_osc(b"state=working:id=job-300");
    let snap = store.snapshot();
    assert_eq!(snap.len(), MAX_RECORDS);
    assert_eq!(snap[0].id.as_deref(), Some("job-46"));
    assert_eq!(snap[MAX_RECORDS - 2].id.as_deref(), Some("job-44"));
    assert_eq!(snap[MAX_RECORDS - 1].id.as_deref(), Some("job-300"));
  }

  #[test]
  fn prune_active_drops_working_and_blocked_preserving_done_and_error() {
    let mut store = ProgramStatusStore::default();
    store.apply_osc(b"state=working:id=w");
    store.apply_osc(b"state=blocked:kind=permission:id=b");
    store.apply_osc(b"state=done:id=d");
    store.apply_osc(b"state=error:id=e");

    store.prune_active();
    let ids: Vec<_> = store.snapshot().into_iter().filter_map(|r| r.id).collect();
    assert_eq!(ids, vec!["d", "e"]);
  }

  #[test]
  fn redraw_encoding_roundtrips_through_parser() {
    let mut store = ProgramStatusStore::default();
    let payload =
      format!("state=blocked:kind=question:progress=50:id=a/b:app=tool:title={}:msg={}", b64("Confirm"), b64("Proceed with deploy?"));
    store.apply_osc(payload.as_bytes());

    let mut encoded = Vec::new();
    store.write_redraw(&mut encoded);
    let inner = encoded.strip_prefix(b"\x1b]7501;").and_then(|s| s.strip_suffix(b"\x1b\\")).expect("valid OSC 7501 ST framing");

    let mut replayed = ProgramStatusStore::default();
    replayed.apply_osc(inner);
    assert_eq!(replayed.snapshot(), store.snapshot());
  }
}
