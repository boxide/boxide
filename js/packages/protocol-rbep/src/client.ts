import { create, type MessageInitShape } from '@bufbuild/protobuf';

import type { ExecStartSchema } from './generated/rbep/v1/exec_pb';
import type { FsMountSchema } from './generated/rbep/v1/fs_pb';
import {
  type Frame,
  FrameSchema,
  StatusCode,
  type StreamOpen,
  type Welcome,
} from './generated/rbep/v1/session_pb';
import {
  createExecProcess,
  createPtySession,
  type ExecOptions,
  type ExecProcess,
  type PtyOptions,
  type PtySession,
} from './process';
import {
  type BaseStream,
  type ExecStreamHandle,
  type ExecStreamHandlers,
  type FsStreamHandle,
  type FsStreamHandlers,
  initialSessionCredit,
  PROTOCOL_MAJOR,
  PROTOCOL_MINOR,
  SessionClosed,
  SessionCore,
  type SessionCoreOptions,
  type StreamContext,
  type StreamHandler,
} from './sessionCore';
import { frameLimit } from './wire';

export type {
  ExecStreamHandle,
  ExecStreamHandlers,
  FsStreamHandle,
  FsStreamHandlers,
} from './sessionCore';

export interface ClientSessionOptions extends SessionCoreOptions {
  /** Capabilities to request in `Hello`. */
  capabilities: string[];
  /** Extension keys the client understands, sent in `Hello.extensions`. */
  extensions?: string[];
  implementation: { name: string; version: string };
  /**
   * Optional handler for reverse streams opened by the server (even stream IDs,
   * RBEP v1 §4). Throwing a `Refusal` closes that stream with its status code.
   */
  onStreamOpen?: (open: StreamOpen, context: StreamContext) => StreamHandler;
  /** Session token presented in `Hello`. */
  token: Uint8Array;
}

/**
 * The client side of one RBEP v1 session over a byte transport (stdio via
 * `data`, or WebSocket binary messages via `message`).
 *
 * Initiates odd stream IDs (`1, 3, 5, ...`) and optionally accepts reverse
 * even stream IDs (`2, 4, 6, ...`) from the server via `onStreamOpen`.
 */
export class ClientSession extends SessionCore<BaseStream> {
  private granted = new Set<string>();
  private grantedExtensions = new Set<string>();
  private nextStreamId = 1;
  private welcomeValue?: Welcome;
  private welcomePromise?: Promise<Welcome>;
  private welcomeResolve?: (welcome: Welcome) => void;
  private welcomeReject?: (error: Error) => void;

  constructor(private readonly options: ClientSessionOptions) {
    super(options);
  }

  /** Extensions negotiated during `Hello` / `Welcome`. */
  get extensions(): ReadonlySet<string> {
    return this.grantedExtensions;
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
            extensions: this.options.extensions ?? [],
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

  /** Opens an exec stream (odd stream ID) and returns a handle for sending stdin/resize/signals. */
  openExec(
    start: MessageInitShape<typeof ExecStartSchema>,
    handlers: ExecStreamHandlers,
  ): ExecStreamHandle {
    if (this.ended) throw new SessionClosed('session ended');
    if (!this.welcomeValue) throw new Error('cannot open stream before Welcome');
    const id = this.nextStreamId;
    this.nextStreamId += 2;
    return this.openExecStream(id, start, handlers);
  }

  /** Opens a file mount stream (odd stream ID) and returns a handle for `FsRequest`s. */
  openFs(
    mount: MessageInitShape<typeof FsMountSchema>,
    handlers?: FsStreamHandlers,
  ): FsStreamHandle {
    if (this.ended) throw new SessionClosed('session ended');
    if (!this.welcomeValue) throw new Error('cannot open stream before Welcome');
    const id = this.nextStreamId;
    this.nextStreamId += 2;
    return this.openFsStream(id, mount, handlers);
  }

  /**
   * Opens a piped remote process with Web Streams `stdin`/`stdout`/`stderr`
   * and pull-based RBEP credit backpressure.
   */
  exec(argv: string[], options?: ExecOptions): ExecProcess {
    return createExecProcess(this, argv, options);
  }

  /**
   * Opens an interactive remote PTY session with Web Streams `input`/`output`,
   * `resize`, and pull-based RBEP credit backpressure.
   */
  pty(argv: string[] = [], options?: PtyOptions): PtySession {
    return createPtySession(this, argv, options);
  }

  close(code = StatusCode.OK, message = '') {
    this.finish(code, message, true);
  }

  protected dispatch(frame: Frame) {
    if (!this.welcomeValue) {
      if (frame.stream === 0 && frame.body.case === 'welcome') {
        this.welcomeValue = frame.body.value;
        this.granted = new Set(this.welcomeValue.capabilities);
        this.grantedExtensions = new Set(this.welcomeValue.extensions);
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

    this.dispatchStreamFrame(frame, (id, open) => {
      this.handleIncomingOpen(
        id,
        open,
        0,
        'server',
        this.granted,
        this.grantedExtensions,
        this.options.onStreamOpen,
      );
    });
  }

  protected onFinish(reason: { code: StatusCode; message: string }) {
    const err = new SessionClosed(reason.message || `session closed (${reason.code})`);
    if (this.welcomeReject) {
      this.welcomeReject(err);
      this.welcomeResolve = undefined;
      this.welcomeReject = undefined;
    }
    this.notifyStreamsClosed(reason);
  }
}
