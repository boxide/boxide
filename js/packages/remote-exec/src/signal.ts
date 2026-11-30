import { constants as osConstants } from 'node:os';

// Standard POSIX signal numbers (Linux/x86_64/arm64 asm-generic/signal.h) used
// as a fallback when a host (e.g. Windows) lacks POSIX entries in `os.constants.signals`.
// Source: https://github.com/torvalds/linux/blob/v6.12/include/uapi/asm-generic/signal.h#L15-L45
const POSIX_SIGNALS: Record<string, number> = {
  ABRT: 6,
  ALRM: 14,
  BUS: 7,
  CHLD: 17,
  CONT: 18,
  FPE: 8,
  HUP: 1,
  ILL: 4,
  INT: 2,
  IO: 29,
  KILL: 9,
  PIPE: 13,
  PROF: 27,
  QUIT: 3,
  SEGV: 11,
  STOP: 19,
  SYS: 31,
  TERM: 15,
  TRAP: 5,
  TSTP: 20,
  TTIN: 21,
  TTOU: 22,
  URG: 23,
  USR1: 10,
  USR2: 12,
  VTALRM: 26,
  WINCH: 28,
  XCPU: 24,
  XFSZ: 25,
};

/**
 * Maps a signal name (such as `'TERM'`, `'KILL'`, or `'SIGTERM'`) to the
 * conventional shell exit code `128 + signum` (or `128` if unknown).
 */
export const signalToExitCode = (name: string): number => {
  const normalized = name.toUpperCase().replace(/^SIG/, '');
  if (!normalized) return 128;
  const osSignals = osConstants.signals as Record<string, number | undefined>;
  const signum = osSignals[`SIG${normalized}`] ?? POSIX_SIGNALS[normalized];
  return signum !== undefined ? 128 + signum : 128;
};
