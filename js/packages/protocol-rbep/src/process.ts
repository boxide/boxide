import type { MessageInitShape } from '@bufbuild/protobuf';

import type { ExecStartSchema } from './generated/rbep/v1/exec_pb';
import { StatusCode } from './generated/rbep/v1/session_pb';
import {
  type ExecStreamHandle,
  type ExecStreamHandlers,
  Refusal,
  SessionClosed,
} from './sessionCore';

export interface ExecSessionLike {
  openExec: (
    start: MessageInitShape<typeof ExecStartSchema>,
    handlers: ExecStreamHandlers,
  ) => ExecStreamHandle;
}

const textEncoder = new TextEncoder();

export interface ExecStartedInfo {
  readonly pid: bigint;
  /** Server-assigned handle for `ExecAttach` when `exec.hold` is active; empty otherwise. */
  readonly process: string;
}

export type ExecExitStatus =
  | { readonly code: number; readonly signal?: undefined }
  | { readonly code?: undefined; readonly signal: string };

export interface ExecOptions {
  clearEnv?: boolean;
  cwd?: string;
  env?: Record<string, string>;
  extensions?: Record<string, Uint8Array>;
  noStdin?: boolean;
}

export interface PtyOptions {
  clearEnv?: boolean;
  cols?: number;
  cwd?: string;
  env?: Record<string, string>;
  extensions?: Record<string, Uint8Array>;
  rows?: number;
}

/**
 * Programmatic handle for a piped remote process (separate `stdout` and `stderr`,
 * writable `stdin`, and pull-based RBEP credit backpressure via Web Streams).
 */
export interface ExecProcess {
  close: (code?: StatusCode, message?: string) => void;
  eof: () => Promise<void>;
  readonly exited: Promise<ExecExitStatus>;
  /** Resolves with `Frame.extensions` sent on this stream before `exited` (or `{}` if none). */
  readonly extensions: Promise<Record<string, Uint8Array>>;
  readonly id: number;
  kill: () => Promise<void>;
  signal: (name: string) => Promise<void>;
  readonly started: Promise<ExecStartedInfo>;
  readonly stderr: ReadableStream<Uint8Array>;
  readonly stdin: WritableStream<Uint8Array>;
  readonly stdout: ReadableStream<Uint8Array>;
  write: (data: Uint8Array | string) => Promise<void>;
}

/**
 * Programmatic handle for an interactive remote PTY session (combined `output`
 * stream, writable `input`, `resize`, and pull-based RBEP credit backpressure).
 */
export interface PtySession {
  close: (code?: StatusCode, message?: string) => void;
  readonly exited: Promise<ExecExitStatus>;
  /** Resolves with `Frame.extensions` sent on this stream before `exited` (or `{}` if none). */
  readonly extensions: Promise<Record<string, Uint8Array>>;
  readonly id: number;
  readonly input: WritableStream<Uint8Array>;
  kill: () => Promise<void>;
  readonly output: ReadableStream<Uint8Array>;
  resize: (rows: number, cols: number) => Promise<void>;
  signal: (name: string) => Promise<void>;
  readonly started: Promise<ExecStartedInfo>;
  write: (data: Uint8Array | string) => Promise<void>;
}

interface ByteStreamController {
  close: () => void;
  error: (err: Error) => void;
  push: (chunk: Uint8Array) => void | Promise<void>;
  readonly stream: ReadableStream<Uint8Array>;
}

const createByteStream = (highWaterMark = 16): ByteStreamController => {
  let ctrl!: ReadableStreamDefaultController<Uint8Array>;
  let closed = false;
  let canceled = false;
  let pullResolve: (() => void) | undefined;

  const wakePull = () => {
    if (pullResolve) {
      const resolve = pullResolve;
      pullResolve = undefined;
      resolve();
    }
  };

  const stream = new ReadableStream<Uint8Array>(
    {
      cancel() {
        canceled = true;
        closed = true;
        wakePull();
      },
      pull() {
        wakePull();
      },
      start(controller) {
        ctrl = controller;
      },
    },
    { highWaterMark },
  );

  return {
    close() {
      if (closed) return;
      closed = true;
      wakePull();
      try {
        ctrl.close();
      } catch {
        // Already closed or errored.
      }
    },
    error(err) {
      if (closed) return;
      closed = true;
      wakePull();
      try {
        ctrl.error(err);
      } catch {
        // Already closed or errored.
      }
    },
    push(chunk) {
      if (closed || canceled) return;
      ctrl.enqueue(chunk);
      if (ctrl.desiredSize !== null && ctrl.desiredSize <= 0) {
        return new Promise<void>((resolve) => {
          pullResolve = resolve;
        });
      }
      return undefined;
    },
    stream,
  };
};

const toBytes = (data: Uint8Array | string): Uint8Array =>
  typeof data === 'string' ? textEncoder.encode(data) : data;

const createWritableStdin = (handle: ExecStreamHandle): WritableStream<Uint8Array> =>
  new WritableStream<Uint8Array>({
    abort() {
      handle.close(StatusCode.CANCELLED, 'stdin aborted');
    },
    close() {
      return handle.sendStdinEof();
    },
    write(chunk) {
      return handle.sendStdin(chunk);
    },
  });

const closeError = (reason: { code: StatusCode; message: string }): Error =>
  reason.code === StatusCode.UNAVAILABLE
    ? new SessionClosed(reason.message || 'session closed')
    : new Refusal(reason.code, reason.message || `stream closed (${reason.code})`);

export function createExecProcess(
  session: ExecSessionLike,
  argv: string[],
  options: ExecOptions = {},
): ExecProcess {
  const stdout = createByteStream();
  const stderr = createByteStream();

  let startedSettled = false;
  let resolveStarted!: (info: ExecStartedInfo) => void;
  let rejectStarted!: (err: Error) => void;
  const started = new Promise<ExecStartedInfo>((resolve, reject) => {
    resolveStarted = resolve;
    rejectStarted = reject;
  });

  let exitedSettled = false;
  let resolveExited!: (status: ExecExitStatus) => void;
  let rejectExited!: (err: Error) => void;
  const exited = new Promise<ExecExitStatus>((resolve, reject) => {
    resolveExited = resolve;
    rejectExited = reject;
  });

  const handle = session.openExec(
    {
      argv,
      clearEnv: options.clearEnv ?? false,
      cwd: options.cwd ?? '',
      env: options.env ?? {},
      extensions: options.extensions ?? {},
      noStdin: options.noStdin ?? false,
    },
    {
      onClose: (reason) => {
        if (reason.code !== StatusCode.OK && !exitedSettled) {
          const err = closeError(reason);
          if (!startedSettled) {
            startedSettled = true;
            rejectStarted(err);
          }
          exitedSettled = true;
          rejectExited(err);
          stdout.error(err);
          stderr.error(err);
          return;
        }
        stdout.close();
        stderr.close();
        if (!startedSettled) {
          startedSettled = true;
          rejectStarted(new SessionClosed('exec stream closed before started'));
        }
        if (!exitedSettled) {
          exitedSettled = true;
          rejectExited(new SessionClosed('exec stream closed before exit status'));
        }
      },
      onOutput: (output) => {
        switch (output.body.case) {
          case 'started': {
            if (!startedSettled) {
              startedSettled = true;
              resolveStarted({
                pid: output.body.value.pid,
                process: output.body.value.process,
              });
            }
            return undefined;
          }
          case 'stdout': {
            return stdout.push(output.body.value);
          }
          case 'stderr': {
            return stderr.push(output.body.value);
          }
          case 'exited': {
            if (!exitedSettled) {
              exitedSettled = true;
              const status = output.body.value.status;
              if (status.case === 'code') {
                resolveExited({ code: status.value });
              } else if (status.case === 'signal') {
                resolveExited({ signal: status.value });
              } else {
                resolveExited({ code: 0 });
              }
            }
            return undefined;
          }
          default: {
            return undefined;
          }
        }
      },
    },
  );

  // Prevent unhandled rejection warnings if callers only await `exited` and ignore `started`.
  started.catch(() => {});

  return {
    close: (code, message) => handle.close(code, message),
    eof: () => handle.sendStdinEof(),
    exited,
    extensions: handle.extensions,
    id: handle.id,
    kill: () => handle.signal('KILL'),
    signal: (name) => handle.signal(name),
    started,
    stderr: stderr.stream,
    stdin: createWritableStdin(handle),
    stdout: stdout.stream,
    write: (data) => handle.sendStdin(toBytes(data)),
  };
}

export function createPtySession(
  session: ExecSessionLike,
  argv: string[] = [],
  options: PtyOptions = {},
): PtySession {
  const output = createByteStream();

  let startedSettled = false;
  let resolveStarted!: (info: ExecStartedInfo) => void;
  let rejectStarted!: (err: Error) => void;
  const started = new Promise<ExecStartedInfo>((resolve, reject) => {
    resolveStarted = resolve;
    rejectStarted = reject;
  });

  let exitedSettled = false;
  let resolveExited!: (status: ExecExitStatus) => void;
  let rejectExited!: (err: Error) => void;
  const exited = new Promise<ExecExitStatus>((resolve, reject) => {
    resolveExited = resolve;
    rejectExited = reject;
  });

  const handle = session.openExec(
    {
      argv,
      clearEnv: options.clearEnv ?? false,
      cwd: options.cwd ?? '',
      env: options.env ?? {},
      extensions: options.extensions ?? {},
      noStdin: false,
      tty: {
        cols: options.cols ?? 80,
        rows: options.rows ?? 24,
      },
    },
    {
      onClose: (reason) => {
        if (reason.code !== StatusCode.OK && !exitedSettled) {
          const err = closeError(reason);
          if (!startedSettled) {
            startedSettled = true;
            rejectStarted(err);
          }
          exitedSettled = true;
          rejectExited(err);
          output.error(err);
          return;
        }
        output.close();
        if (!startedSettled) {
          startedSettled = true;
          rejectStarted(new SessionClosed('pty stream closed before started'));
        }
        if (!exitedSettled) {
          exitedSettled = true;
          rejectExited(new SessionClosed('pty stream closed before exit status'));
        }
      },
      onOutput: (msg) => {
        switch (msg.body.case) {
          case 'started': {
            if (!startedSettled) {
              startedSettled = true;
              resolveStarted({
                pid: msg.body.value.pid,
                process: msg.body.value.process,
              });
            }
            return undefined;
          }
          case 'stdout':
          case 'stderr': {
            return output.push(msg.body.value);
          }
          case 'exited': {
            if (!exitedSettled) {
              exitedSettled = true;
              const status = msg.body.value.status;
              if (status.case === 'code') {
                resolveExited({ code: status.value });
              } else if (status.case === 'signal') {
                resolveExited({ signal: status.value });
              } else {
                resolveExited({ code: 0 });
              }
            }
            return undefined;
          }
          default: {
            return undefined;
          }
        }
      },
    },
  );

  started.catch(() => {});

  return {
    close: (code, message) => handle.close(code, message),
    exited,
    extensions: handle.extensions,
    id: handle.id,
    input: createWritableStdin(handle),
    kill: () => handle.signal('KILL'),
    output: output.stream,
    resize: (rows, cols) => handle.resize(rows, cols),
    signal: (name) => handle.signal(name),
    started,
    write: (data) => handle.sendStdin(toBytes(data)),
  };
}
