import { create, type MessageInitShape } from '@bufbuild/protobuf';
import { intersection } from 'es-toolkit';

import type { ExecStartSchema } from './generated/rbep/v1/exec_pb';
import type { FsMountSchema } from './generated/rbep/v1/fs_pb';
import {
  type Frame,
  FrameSchema,
  type Hello,
  StatusCode,
  type StreamOpen,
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

export {
  creditedBytes,
  type FrameBody,
  initialSessionCredit,
  initialStreamCredit,
  MISSED_PONGS,
  PING_INTERVAL_MS,
  PROTOCOL_MAJOR,
  PROTOCOL_MINOR,
  Refusal,
  SessionClosed,
  type StreamContext,
  type StreamHandler,
} from './sessionCore';

export interface ServerOptions extends SessionCoreOptions {
  /** Capabilities this server has; it grants those the client asks for. */
  capabilities: string[];
  /** Checks `Hello.token` (spec §3.1); the session is refused when it fails. */
  checkToken: (token: Uint8Array) => boolean;
  /** Extension keys this server understands; it grants the intersection with `Hello.extensions`. */
  extensions?: string[];
  implementation: { name: string; version: string };
  /** Opens a handler for a stream the client opened. Throwing refuses it. */
  open: (open: StreamOpen, context: StreamContext) => StreamHandler;
  termGraceMs?: number;
}

/**
 * The server side of one RBEP session over a byte transport (stdio, or a
 * WebSocket whose messages the caller feeds whole through `message`).
 *
 * Accepts odd stream IDs (`1, 3, 5, ...`) opened by the client and can
 * reverse-open even stream IDs (`2, 4, 6, ...`) back to the client via
 * `openExec`, `openFs`, `exec`, and `pty`.
 */
export class ServerSession extends SessionCore<BaseStream> {
  private granted = new Set<string>();
  private grantedExtensions = new Set<string>();
  private nextStreamId = 2;
  private welcomed = false;

  constructor(private readonly options: ServerOptions) {
    super(options);
  }

  /** Capabilities negotiated during `Hello` / `Welcome`. */
  get capabilities(): ReadonlySet<string> {
    return this.granted;
  }

  /** Extensions negotiated during `Hello` / `Welcome`. */
  get extensions(): ReadonlySet<string> {
    return this.grantedExtensions;
  }

  /** Whether `Hello` has been accepted and `Welcome` sent. */
  get isWelcomed(): boolean {
    return this.welcomed;
  }

  /** Reverse-opens an exec stream on the client (even stream ID, RBEP v1 §4). */
  openExec(
    start: MessageInitShape<typeof ExecStartSchema>,
    handlers: ExecStreamHandlers,
  ): ExecStreamHandle {
    if (this.ended) throw new SessionClosed('session ended');
    if (!this.welcomed) throw new Error('cannot open stream before Welcome');
    const id = this.nextStreamId;
    this.nextStreamId += 2;
    return this.openExecStream(id, start, handlers);
  }

  /** Reverse-opens a file mount stream on the client (even stream ID, RBEP v1 §4). */
  openFs(
    mount: MessageInitShape<typeof FsMountSchema>,
    handlers?: FsStreamHandlers,
  ): FsStreamHandle {
    if (this.ended) throw new SessionClosed('session ended');
    if (!this.welcomed) throw new Error('cannot open stream before Welcome');
    const id = this.nextStreamId;
    this.nextStreamId += 2;
    return this.openFsStream(id, mount, handlers);
  }

  /** Reverse-opens a piped process on the client with Web Streams and credit backpressure. */
  exec(argv: string[], options?: ExecOptions): ExecProcess {
    return createExecProcess(this, argv, options);
  }

  /** Reverse-opens an interactive PTY session on the client with Web Streams and credit backpressure. */
  pty(argv: string[] = [], options?: PtyOptions): PtySession {
    return createPtySession(this, argv, options);
  }

  protected dispatch(frame: Frame) {
    if (!this.welcomed) {
      if (frame.stream !== 0 || frame.body.case !== 'hello') {
        this.finish(StatusCode.INVALID, 'the first frame must be Hello on stream 0');
        return;
      }
      this.hello(frame.body.value);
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
        1,
        'client',
        this.granted,
        this.grantedExtensions,
        this.options.open,
      );
    });
  }

  private hello(hello: Hello) {
    const major = hello.versions.find((v) => v.major === PROTOCOL_MAJOR);
    if (!major) {
      this.finish(
        StatusCode.UNSUPPORTED,
        `no common major version (server speaks ${PROTOCOL_MAJOR})`,
      );
      return;
    }
    if (!this.options.checkToken(hello.token)) {
      this.finish(StatusCode.PERMISSION, 'session token refused');
      return;
    }
    this.granted = new Set(intersection(hello.capabilities, this.options.capabilities));
    this.grantedExtensions = new Set(intersection(hello.extensions, this.options.extensions ?? []));
    this.peerFrameLimit = frameLimit(hello.maxFrameBytes);
    this.sessionSendAvailable = initialSessionCredit(this.peerFrameLimit);
    this.welcomed = true;
    this.enqueue(
      create(FrameSchema, {
        body: {
          case: 'welcome',
          value: {
            capabilities: [...this.granted],
            extensions: [...this.grantedExtensions],
            holdBufferBytes: 0n,
            holdMs: 0,
            implementation: this.options.implementation,
            maxFrameBytes: this.ownFrameLimit,
            termGraceMs: this.options.termGraceMs ?? 0,
            version: { major: PROTOCOL_MAJOR, minor: PROTOCOL_MINOR },
          },
        },
        stream: 0,
      }),
    );
    this.startPinger();
  }

  protected onFinish(reason: { code: StatusCode; message: string }) {
    this.notifyStreamsClosed(reason);
  }
}
