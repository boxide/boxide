import { constants as osConstants } from 'node:os';

import { create, type MessageInitShape } from '@bufbuild/protobuf';

import {
  type ExecInputSchema,
  type ExecOutput,
  type ExecStart,
  ExecStartSchema,
} from './generated/rbep/v1/exec_pb';
import { type Frame, FrameSchema, StatusCode, type Welcome } from './generated/rbep/v1/session_pb';
import {
  type BaseStream,
  initialSessionCredit,
  initialStreamCredit,
  PROTOCOL_MAJOR,
  PROTOCOL_MINOR,
  SessionClosed,
  SessionCore,
  type SessionCoreOptions,
} from './sessionCore';
import { frameLimit } from './wire';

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

export interface ClientSessionOptions extends SessionCoreOptions {
  /** Capabilities to request in `Hello`. */
  capabilities: string[];
  implementation: { name: string; version: string };
  /** Session token presented in `Hello`. */
  token: Uint8Array;
}

export interface ExecStreamHandlers {
  onClose?: (reason: { code: StatusCode; message: string }) => void;
  onOutput: (output: ExecOutput) => void | Promise<void>;
}

export interface ExecStreamHandle {
  close: (code?: StatusCode, message?: string) => void;
  readonly id: number;
  resize: (rows: number, cols: number) => Promise<void>;
  sendStdin: (data: Uint8Array) => Promise<void>;
  sendStdinEof: () => Promise<void>;
  signal: (name: string) => Promise<void>;
}

interface ClientStream extends BaseStream {
  onClose?: (reason: { code: StatusCode; message: string }) => void;
  onFrame: (frame: Frame, bytes: number) => void;
  recvTail?: Promise<void>;
  sendChain: Promise<void>;
}

/**
 * The client side of one RBEP v1 session over a byte transport (stdio via
 * `data`, or WebSocket binary messages via `message`).
 */
export class ClientSession extends SessionCore<ClientStream> {
  private nextStreamId = 1;
  private welcomeValue?: Welcome;
  private welcomePromise?: Promise<Welcome>;
  private welcomeResolve?: (welcome: Welcome) => void;
  private welcomeReject?: (error: Error) => void;

  constructor(private readonly options: ClientSessionOptions) {
    super(options);
  }

  get welcome(): Welcome | undefined {
    return this.welcomeValue;
  }

  /** Sends `Hello` on stream 0 and resolves with `Welcome`. Idempotent if already connecting or connected. */
  connect(): Promise<Welcome> {
    if (this.ended) return Promise.reject(new SessionClosed('session already ended'));
    if (this.welcomeValue) return Promise.resolve(this.welcomeValue);
    if (this.welcomePromise) return this.welcomePromise;
    this.welcomePromise = new Promise<Welcome>((resolve, reject) => {
      this.welcomeResolve = resolve;
      this.welcomeReject = reject;
    });
    this.enqueue(
      create(FrameSchema, {
        body: {
          case: 'hello',
          value: {
            capabilities: this.options.capabilities,
            extensions: [],
            implementation: this.options.implementation,
            maxFrameBytes: this.ownFrameLimit,
            token: this.options.token,
            versions: [{ major: PROTOCOL_MAJOR, minor: PROTOCOL_MINOR }],
          },
        },
        stream: 0,
      }),
    );
    return this.welcomePromise;
  }

  /** Opens an exec stream and returns a handle for sending stdin/resize/signals. */
  openExec(
    start: MessageInitShape<typeof ExecStartSchema>,
    handlers: ExecStreamHandlers,
  ): ExecStreamHandle {
    if (this.ended) throw new SessionClosed('session ended');
    if (!this.welcomeValue) throw new Error('cannot open stream before Welcome');
    const id = this.nextStreamId;
    this.nextStreamId += 2;
    const stream: ClientStream = {
      closedBySelf: false,
      onClose: handlers.onClose,
      onFrame: (frame, bytes) => {
        if (frame.body.case !== 'execOutput') {
          if (bytes > 0) this.releaseCredit(id, bytes);
          return;
        }
        const output = frame.body.value;
        const invoke = (): void | Promise<void> => {
          let result: void | Promise<void>;
          try {
            result = handlers.onOutput(output);
          } catch (error) {
            if (bytes > 0) this.releaseCredit(id, bytes);
            this.finish(
              StatusCode.INTERNAL,
              error instanceof Error ? error.message : String(error),
            );
            return;
          }
          if (result && typeof (result as PromiseLike<void>).then === 'function') {
            return Promise.resolve(result).then(
              () => {
                if (bytes > 0) this.releaseCredit(id, bytes);
              },
              (error) => {
                if (bytes > 0) this.releaseCredit(id, bytes);
                this.finish(
                  StatusCode.INTERNAL,
                  error instanceof Error ? error.message : String(error),
                );
              },
            );
          }
          if (bytes > 0) this.releaseCredit(id, bytes);
          return undefined;
        };

        if (!stream.recvTail) {
          const pending = invoke();
          if (pending) {
            const tracked = pending.finally(() => {
              if (stream.recvTail === tracked) stream.recvTail = undefined;
            });
            stream.recvTail = tracked;
          }
        } else {
          const tracked = stream.recvTail
            .then(() => invoke())
            .finally(() => {
              if (stream.recvTail === tracked) stream.recvTail = undefined;
            });
          stream.recvTail = tracked;
        }
      },
      recvRemaining: initialStreamCredit(this.ownFrameLimit),
      sendAvailable: initialStreamCredit(this.peerFrameLimit),
      sendChain: Promise.resolve(),
    };
    this.streams.set(id, stream);
    this.enqueue(
      create(FrameSchema, {
        body: {
          case: 'open',
          value: { kind: { case: 'exec', value: create(ExecStartSchema, start) as ExecStart } },
        },
        stream: id,
      }),
    );

    const sendExec = (body: MessageInitShape<typeof ExecInputSchema>['body']) =>
      this.sendOnStream(id, stream, { case: 'execInput', value: { body } });

    const enqueueStdin = (task: () => Promise<void>): Promise<void> => {
      const next = stream.sendChain.then(task, task);
      stream.sendChain = next.catch(() => {});
      return next;
    };

    return {
      close: (code = StatusCode.OK, message = '') => {
        if (stream.closedBySelf || !this.streams.has(id)) return;
        stream.closedBySelf = true;
        this.streams.delete(id);
        this.rejectWaitersFor(stream, new SessionClosed('stream closed'));
        this.enqueue(
          create(FrameSchema, { body: { case: 'close', value: { code, message } }, stream: id }),
        );
      },
      id,
      resize: (rows, cols) => sendExec({ case: 'resize', value: { cols, rows } }),
      sendStdin: (data) =>
        enqueueStdin(async () => {
          const maxChunk = Math.max(1024, this.peerFrameLimit - 1024);
          if (data.length <= maxChunk) {
            await sendExec({ case: 'stdin', value: data });
            return;
          }
          for (let offset = 0; offset < data.length; offset += maxChunk) {
            await sendExec({
              case: 'stdin',
              value: data.subarray(offset, Math.min(offset + maxChunk, data.length)),
            });
          }
        }),
      sendStdinEof: () => enqueueStdin(() => sendExec({ case: 'stdinEof', value: true })),
      signal: (name) => sendExec({ case: 'signal', value: name }),
    };
  }

  close(code = StatusCode.OK, message = '') {
    this.finish(code, message, true);
  }

  protected dispatch(frame: Frame) {
    if (!this.welcomeValue) {
      if (frame.stream === 0 && frame.body.case === 'welcome') {
        this.welcomeValue = frame.body.value;
        this.peerFrameLimit = frameLimit(this.welcomeValue.maxFrameBytes);
        this.sessionSendAvailable = initialSessionCredit(this.peerFrameLimit);
        this.startPinger();
        this.welcomeResolve?.(this.welcomeValue);
        this.welcomeResolve = undefined;
        this.welcomeReject = undefined;
        return;
      }
      if (frame.stream === 0 && frame.body.case === 'close') {
        const msg = frame.body.value.message || `refused (${frame.body.value.code})`;
        this.finish(frame.body.value.code, msg, false);
        return;
      }
      this.finish(StatusCode.INVALID, 'expected Welcome on stream 0');
      return;
    }

    if (frame.stream === 0) {
      this.sessionFrame(frame);
      return;
    }

    const stream = this.streams.get(frame.stream);
    if (!stream) return;

    switch (frame.body.case) {
      case 'credit': {
        stream.sendAvailable += Number(frame.body.value.bytes);
        this.drainSendWaiters();
        return;
      }
      case 'close': {
        this.streams.delete(frame.stream);
        this.rejectWaitersFor(stream, new SessionClosed('stream closed'));
        const reason = { code: frame.body.value.code, message: frame.body.value.message };
        if (stream.recvTail) {
          void stream.recvTail.then(() => stream.onClose?.(reason));
        } else {
          stream.onClose?.(reason);
        }
        return;
      }
      default: {
        const bytes = this.consumed(frame, stream, false);
        if (bytes === undefined) return;
        stream.onFrame(frame, bytes);
      }
    }
  }

  protected onFinish(reason: { code: StatusCode; message: string }) {
    const err = new SessionClosed(reason.message || `session closed (${reason.code})`);
    if (this.welcomeReject) {
      this.welcomeReject(err);
      this.welcomeResolve = undefined;
      this.welcomeReject = undefined;
    }
    for (const stream of this.streams.values()) {
      if (stream.recvTail) {
        void stream.recvTail.then(() => stream.onClose?.(reason));
      } else {
        stream.onClose?.(reason);
      }
    }
  }
}
