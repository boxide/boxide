//! The terminal-state model of a process on a terminal: what its screen
//! shows and which input modes it turned on, so a client that attaches, or
//! one that fell behind, gets the current screen drawn instead of a replay
//! of raw bytes that may start inside the alternate screen or an escape
//! sequence.
//!
//! `vt100` keeps the screen, the cursor and most input modes. It does not
//! track focus reporting, the kitty keyboard protocol's flags, xterm's
//! modifyOtherKeys, color scheme reports or the window title; [`Extras`]
//! records those from the sequences `vt100` passes on as unhandled.

use std::num::NonZeroU16;

/// A process's terminal, fed with the same bytes as its replay buffer.
pub(crate) struct Screen {
  parser: vt100::Parser<Extras>,
  /// Whether the program has written anything.
  written: bool,
}

/// What the model tracks beside `vt100`.
#[derive(Default)]
struct Extras {
  /// DEC private mode 1004.
  focus: bool,
  /// The kitty keyboard protocol's flag stacks of the primary and the
  /// alternate screen; the top is the last element.
  keyboard: [Vec<u16>; 2],
  /// xterm's modifyOtherKeys level, `CSI > 4 ; level m`; 0 is off.
  modify_other_keys: u16,
  /// DEC private mode 2031: the terminal reports color scheme changes.
  color_scheme_reports: bool,
  /// DEC private mode 7 (DECAWM) turned off: no autowrap.
  no_autowrap: bool,
  /// The cursor color the program set with OSC 12, until it resets it with
  /// OSC 112.
  cursor_color: Option<Vec<u8>>,
  title: Option<Vec<u8>>,
  /// Answers to the queries in the bytes processed last that the model can
  /// answer, a cursor position report with the cursor where its query
  /// found it.
  answers: Vec<u8>,
}

impl Extras {
  fn keyboard_mut(&mut self, screen: &vt100::Screen) -> &mut Vec<u16> {
    &mut self.keyboard[usize::from(screen.alternate_screen())]
  }

  fn keyboard_flags(&self, alternate: bool) -> u16 {
    self.keyboard[usize::from(alternate)].last().copied().unwrap_or(0)
  }
}

// The kitty keyboard protocol keeps one stack of flags per screen:
// `CSI > flags u` pushes, `CSI < n u` pops n entries, `CSI = flags ; mode u`
// sets (1), adds (2) or removes (3) flags on the top entry.
// The stack is capped at 16 so a program that only pushes cannot grow the model.
const KEYBOARD_STACK: usize = 16;

impl vt100::Callbacks for Extras {
  fn set_window_title(&mut self, _: &mut vt100::Screen, title: &[u8]) {
    self.title = Some(title.to_vec());
  }

  fn unhandled_osc(&mut self, _: &mut vt100::Screen, params: &[&[u8]]) {
    match params {
      [b"12", color, ..] if *color != b"?" => self.cursor_color = Some(color.to_vec()),
      [b"112", ..] => self.cursor_color = None,
      _ => {}
    }
  }

  fn unhandled_csi(&mut self, screen: &mut vt100::Screen, i1: Option<u8>, _i2: Option<u8>, params: &[&[u16]], c: char) {
    let first = params.first().and_then(|p| p.first()).copied();
    match (i1, c) {
      // `CSI 6 n`, DSR, is answered `CSI r ; c R` (1-based).
      (None, 'n') if first == Some(6) => {
        let (row, col) = screen.cursor_position();
        self.answers.extend_from_slice(cursor_report(row, col).as_bytes());
      }
      // `CSI 5 n`, the operating status, is answered "OK", `CSI 0 n`.
      (None, 'n') if first == Some(5) => self.answers.extend_from_slice(b"\x1b[0n"),
      // Primary device attributes (DA1), `CSI c` or `CSI 0 c`: a VT220 with
      // ANSI color (`CSI ? 62 ; 22 c`). Queries about the client's own terminal
      // (kitty keyboard flags, OSC 10/11 colors, DECRQM, XTVERSION, DA2) are
      // left unanswered because input is forwarded verbatim.
      (None, 'c') if first.unwrap_or(0) == 0 => self.answers.extend_from_slice(b"\x1b[?62;22c"),
      // DEC private modes 1004 (focus), 2031 (color scheme reports), 7 (DECAWM).
      (Some(b'?'), 'h' | 'l') => {
        if params.iter().any(|p| p.first() == Some(&1004)) {
          self.focus = c == 'h';
        }
        if params.iter().any(|p| p.first() == Some(&2031)) {
          self.color_scheme_reports = c == 'h';
        }
        if params.iter().any(|p| p.first() == Some(&7)) {
          self.no_autowrap = c == 'l';
        }
      }
      // `CSI > 4 ; Pv m` sets modifyOtherKeys to Pv; without Pv it is reset to 0.
      (Some(b'>'), 'm') if first == Some(4) => {
        self.modify_other_keys = params.get(1).and_then(|p| p.first()).copied().unwrap_or(0);
      }
      (Some(b'>'), 'u') => {
        let stack = self.keyboard_mut(screen);
        if stack.len() == KEYBOARD_STACK {
          stack.remove(0);
        }
        stack.push(first.unwrap_or(0));
      }
      (Some(b'<'), 'u') => {
        let stack = self.keyboard_mut(screen);
        let n = usize::from(first.unwrap_or(1).max(1)).min(stack.len());
        stack.truncate(stack.len() - n);
      }
      (Some(b'='), 'u') => {
        let flags = first.unwrap_or(0);
        let mode = params.get(1).and_then(|p| p.first()).copied().unwrap_or(1);
        let stack = self.keyboard_mut(screen);
        if stack.is_empty() {
          stack.push(0);
        }
        if let Some(top) = stack.last_mut() {
          *top = match mode {
            2 => *top | flags,
            3 => *top & !flags,
            _ => flags,
          };
        }
      }
      _ => {}
    }
  }
}

/// Turns off every mode a terminal may have on before a redraw: the
/// alternate screen (its contents are drawn again if the program is on it),
/// mouse reporting, bracketed paste, focus events, the kitty keyboard flags,
/// modifyOtherKeys, color scheme reports, application cursor and keypad
/// keys, the scroll region and the drawing attributes; it turns autowrap
/// on and resets the cursor color.
const RESET: &str = "\x1b[?1049l\x1b[=0;1u\x1b[?1000l\x1b[?1002l\x1b[?1003l\x1b[?1005l\x1b[?1006l\x1b[?1015l\x1b[?2004l\x1b[?1004l\x1b[>4m\x1b[?2031l\x1b[?7h\x1b]112\x07\x1b[?1l\x1b>\x1b[r\x1b[0m";

impl Screen {
  pub(crate) fn new((rows, cols): (u16, u16)) -> Self {
    let (rows, cols) = dimensions(rows, cols);
    Self {
      parser: vt100::Parser::new_with_callbacks(rows, cols, 0, Extras::default()),
      written: false,
    }
  }

  /// Whether the program has written anything. Until it has, there is no
  /// screen to draw: a redraw would only reset and erase the client's
  /// terminal.
  pub(crate) fn written(&self) -> bool {
    self.written
  }

  /// Follows `bytes` and returns the answers a terminal would send to the
  /// queries in them the model can answer: the cursor position (DSR 6), the
  /// status (DSR 5) and the primary device attributes (DA1).
  pub(crate) fn process(&mut self, bytes: &[u8]) -> Vec<u8> {
    self.written |= !bytes.is_empty();
    self.parser.process(bytes);
    std::mem::take(&mut self.parser.callbacks_mut().answers)
  }

  pub(crate) fn resize(&mut self, rows: u16, cols: u16) {
    let (rows, cols) = dimensions(rows, cols);
    self.parser.set_size(rows, cols);
  }

  /// The bytes that turn any terminal into this one: a reset, the main
  /// screen and the alternate screen when the program is on it, the
  /// screen's contents and cursor, then the program's input modes and title.
  pub(crate) fn redraw(&self) -> Vec<u8> {
    let screen = self.parser.screen();
    let extras = self.parser.callbacks();
    let mut out = String::from(RESET);
    if screen.alternate_screen() {
      // The program's main screen goes under the alternate one, so that
      // when the program leaves the alternate screen the client shows the
      // program's main screen rather than its own.
      out.push_str(&main_screen(screen).contents_formatted());
      out.push_str("\x1b[?1049h");
    }
    // The contents, the cursor and `vt100`'s input modes (keypad, cursor
    // keys, bracketed paste, mouse, cursor style).
    out.push_str(&screen.state_formatted());
    if extras.focus {
      out.push_str("\x1b[?1004h");
    }
    let flags = extras.keyboard_flags(screen.alternate_screen());
    if flags != 0 {
      out.push_str(&format!("\x1b[={flags};1u"));
    }
    if extras.modify_other_keys != 0 {
      out.push_str(&format!("\x1b[>4;{}m", extras.modify_other_keys));
    }
    if extras.color_scheme_reports {
      out.push_str("\x1b[?2031h");
    }
    // After the contents, which `vt100` draws relying on autowrap.
    if extras.no_autowrap {
      out.push_str("\x1b[?7l");
    }
    let mut out = out.into_bytes();
    if let Some(color) = &extras.cursor_color {
      out.extend_from_slice(b"\x1b]12;");
      out.extend_from_slice(color);
      out.push(0x07);
    }
    if let Some(title) = &extras.title {
      out.extend_from_slice(b"\x1b]2;");
      out.extend_from_slice(title);
      out.push(0x07);
    }
    out
  }
}

/// The program's main screen while it is on the alternate one, with the
/// cursor and attributes it saved on entering the alternate screen.
fn main_screen(screen: &vt100::Screen) -> vt100::Screen {
  let (rows, cols) = screen.size();
  let mut scratch = vt100::Parser::new(rows, cols, 0);
  *scratch.screen_mut() = screen.clone();
  scratch.process(b"\x1b[?1049l");
  scratch.screen().clone()
}

/// A cursor position report for `vt100`'s 0-based `row` and `col`.
fn cursor_report(row: u16, col: u16) -> String {
  format!("\x1b[{};{}R", u32::from(row) + 1, u32::from(col) + 1)
}

fn dimensions(rows: u16, cols: u16) -> (NonZeroU16, NonZeroU16) {
  (NonZeroU16::new(rows).unwrap_or(NonZeroU16::MIN), NonZeroU16::new(cols).unwrap_or(NonZeroU16::MIN))
}

#[cfg(test)]
mod tests {
  use super::*;

  /// What a client's terminal shows after it receives `bytes`.
  fn client(rows: u16, cols: u16, bytes: &[u8]) -> vt100::Parser {
    let (rows, cols) = dimensions(rows, cols);
    let mut parser = vt100::Parser::new(rows, cols, 0);
    parser.process(bytes);
    parser
  }

  #[test]
  fn redraw_reproduces_an_alternate_screen_frame() {
    let mut screen = Screen::new((10, 40));
    let (rows, cols) = dimensions(10, 40);
    let mut program = vt100::Parser::new(rows, cols, 0);
    let output = b"shell$ top\r\n\x1b[?1049h\x1b[2J\x1b[H\x1b[1mTOP\x1b[0m\x1b[5;10Hrow five\x1b[?2004h\x1b[?1000h\x1b[?1006h\x1b[3;3H";
    screen.process(output);
    program.process(output);

    let mut attached = client(10, 40, b"garbage everywhere\x1b[?1049h junk");
    attached.process(&screen.redraw());

    assert_eq!(attached.screen().contents(), program.screen().contents());
    assert_eq!(attached.screen().cursor_position(), (2, 2));
    assert!(attached.screen().alternate_screen());
    assert!(attached.screen().bracketed_paste());
    assert_eq!(attached.screen().mouse_protocol_mode(), vt100::MouseProtocolMode::PressRelease);
    assert_eq!(attached.screen().mouse_protocol_encoding(), vt100::MouseProtocolEncoding::Sgr);
    assert!(attached.screen().cell(0, 0).is_some_and(vt100::Cell::bold));
  }

  #[test]
  fn redraw_leaves_the_alternate_screen_when_the_program_did() {
    let mut screen = Screen::new((5, 20));
    screen.process(b"\x1b[?1049hfull screen\x1b[?1049lback\r\n");
    let mut attached = client(5, 20, b"\x1b[?1049hstale alternate");
    attached.process(&screen.redraw());
    assert!(!attached.screen().alternate_screen());
    assert_eq!(attached.screen().contents().trim_end(), "back");
  }

  #[test]
  fn redraw_restores_focus_keyboard_flags_and_title() {
    let mut screen = Screen::new((5, 20));
    screen.process(b"\x1b]2;editor\x07\x1b[?1004h\x1b[>1u\x1b[>5u\x1b[<1u\x1b[=2;2u");
    let redraw = String::from_utf8(screen.redraw()).unwrap();
    assert!(redraw.contains("\x1b[?1004h"), "{redraw:?}");
    assert!(redraw.ends_with("\x1b[=3;1u\x1b]2;editor\x07"), "{redraw:?}");
  }

  #[test]
  fn redraw_restores_the_modes_tuis_set_beyond_input_modes() {
    let set = [
      "\x1b[>4;2m",
      "\x1b[?2031h",
      "\x1b[?7l",
      "\x1b]12;#eeeeee\x07",
    ];
    let mut screen = Screen::new((5, 20));
    let off = String::from_utf8(screen.redraw()).unwrap();
    assert!(off.starts_with(RESET), "{off:?}");
    for reset in ["\x1b[>4m", "\x1b[?2031l", "\x1b[?7h", "\x1b]112\x07"] {
      assert!(RESET.contains(reset), "{reset:?}");
    }
    assert!(set.iter().all(|s| !off.contains(s)), "{off:?}");

    screen.process(set.concat().as_bytes());
    let on = String::from_utf8(screen.redraw()).unwrap();
    assert!(set.iter().all(|s| on.contains(s)), "{on:?}");

    screen.process(b"\x1b[>4m\x1b[?2031l\x1b[?7h\x1b]112\x07");
    let undone = String::from_utf8(screen.redraw()).unwrap();
    assert!(set.iter().all(|s| !undone.contains(s)), "{undone:?}");
  }

  #[test]
  fn keyboard_flags_belong_to_their_screen() {
    let mut screen = Screen::new((5, 20));
    screen.process(b"\x1b[?1049h\x1b[>1u\x1b[?1049l");
    let redraw = String::from_utf8(screen.redraw()).unwrap();
    assert!(!redraw.contains("\x1b[=1;1u"), "{redraw:?}");
  }

  #[test]
  fn a_cursor_position_query_is_answered_with_the_cursor_where_it_was_asked() {
    let mut screen = Screen::new((24, 80));
    let answers = screen.process(b"\x1b[3;5H\x1b[6n\x1b[5n\x1b[10;20Hx\x1b[6n");
    assert_eq!(answers, b"\x1b[3;5R\x1b[0n\x1b[10;21R");
    assert!(screen.process(b"more").is_empty());
  }

  #[test]
  fn primary_device_attributes_are_answered_and_the_client_terminals_features_are_not() {
    let mut screen = Screen::new((24, 80));
    let answers = screen.process(b"\x1b[?u\x1b]11;?\x07\x1b[?2026$p\x1b[>q\x1b[>c\x1b[c\x1b[0c");
    assert_eq!(answers, b"\x1b[?62;22c\x1b[?62;22c");
  }

  #[test]
  fn resize_follows_the_terminal() {
    let mut screen = Screen::new((5, 20));
    screen.resize(8, 30);
    screen.process(b"\x1b[8;30Hx");
    let attached = client(8, 30, &screen.redraw());
    assert_eq!(attached.screen().cell(7, 29).map(vt100::Cell::contents), Some("x"));
  }

  #[test]
  fn leaving_the_alternate_screen_after_an_attach_shows_the_programs_main_screen() {
    let mut screen = Screen::new((6, 30));
    let (rows, cols) = dimensions(6, 30);
    let mut program = vt100::Parser::new(rows, cols, 0);
    let before = b"shell$ ls\r\nfile-a  file-b\r\nshell$ vi\x1b[?1049h\x1b[2J\x1b[H~ editor\x1b[3;2H";
    screen.process(before);
    program.process(before);

    let mut attached = client(6, 30, b"the client's own old main\r\nscreen, more of it");
    attached.process(&screen.redraw());
    assert!(attached.screen().alternate_screen());
    assert_eq!(attached.screen().contents(), program.screen().contents());

    let after = b"\x1b[?1049lafter";
    program.process(after);
    attached.process(after);
    assert!(!attached.screen().alternate_screen());
    assert_eq!(attached.screen().contents(), program.screen().contents());
    assert_eq!(attached.screen().cursor_position(), program.screen().cursor_position());
  }
}
