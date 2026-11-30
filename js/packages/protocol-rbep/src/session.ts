import { create } from '@bufbuild/protobuf';

import {
  type Frame,
  FrameSchema,
  type Hello,
  StatusCode,
  type StreamOpen,
} from './generated/rbep/v1/session_pb';
import {
  type BaseStream,
  type FrameBody,
  initialSessionCredit,
  initialStreamCredit,
  PROTOCOL_MAJOR,
  PROTOCOL_MINOR,
  SessionClosed,
  SessionCore,
  type SessionCoreOptions,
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
  SessionClosed,
} from './sessionCore';

/** What a stream handler sees of its stream. */
export interface StreamContext {
  /** Ends the stream with a status; later sends are dropped. */
  close: (code: StatusCode, message?: string) => void;
  /** The capabilities granted for the session. */
  readonly granted: ReadonlySet<string>;
  readonly id: number;
  /** This server's frame limit: no frame the client sends may exceed it. */
  readonly ownFrameLimit: number;
  /** The client's frame limit: no frame this server sends may exceed it. */
  readonly peerFrameLimit: number;
  /** Sends a frame body on this stream, waiting for credit when it carries data. */
  send: (body: FrameBody) => Promise<void>;
}

export interface StreamHandler {
  /** The client closed the stream, or the session ended. */
  closed: (reason: { code: StatusCode; message: string }) => void;
  /** A frame from the client on this stream, after `StreamOpen`. */
  frame: (frame: Frame) => void;
}

export interface ServerOptions extends SessionCoreOptions {
  /** Capabilities this server has; it grants those the client asks for. */
  capabilities: string[];
  /** Checks `Hello.token` (spec §3.1); the session is refused when it fails. */
  checkToken: (token: Uint8Array) => boolean;
  implementation: { name: string; version: string };
  /** Opens a handler for a stream the client opened. Throwing refuses it. */
  open: (open: StreamOpen, context: StreamContext) => StreamHandler;
  termGraceMs?: number;
}

interface OpenStream extends BaseStream {
  handler?: StreamHandler;
}

/**
 * The server side of one RBEP session over a byte transport (stdio, or a
 * WebSocket whose messages the caller feeds whole through `message`).
 */
export class ServerSession extends SessionCore<OpenStream> {
  private granted = new Set<string>();
  private welcomed = false;

  constructor(private readonly options: ServerOptions) {
    super(options);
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
    if (frame.body.case === 'open') {
      this.openStream(frame.stream, frame.body.value);
      return;
    }
    const stream = this.streams.get(frame.stream);
    if (!stream) {
      // A frame for a stream that already ended crossed its close; drop it.
      return;
    }
    switch (frame.body.case) {
      case 'credit': {
        stream.sendAvailable += Number(frame.body.value.bytes);
        this.drainSendWaiters();
        return;
      }
      case 'close': {
        this.streams.delete(frame.stream);
        this.rejectWaitersFor(stream, new SessionClosed('stream closed'));
        stream.handler?.closed({ code: frame.body.value.code, message: frame.body.value.message });
        return;
      }
      default: {
        if (this.consumed(frame, stream) === undefined) return;
        stream.handler?.frame(frame);
      }
    }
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
    const own = new Set(this.options.capabilities);
    this.granted = new Set(hello.capabilities.filter((c) => own.has(c)));
    this.peerFrameLimit = frameLimit(hello.maxFrameBytes);
    this.sessionSendAvailable = initialSessionCredit(this.peerFrameLimit);
    this.welcomed = true;
    this.enqueue(
      create(FrameSchema, {
        body: {
          case: 'welcome',
          value: {
            capabilities: [...this.granted],
            extensions: [],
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

  private openStream(id: number, open: StreamOpen) {
    if (id % 2 === 0 || this.streams.has(id)) {
      this.finish(StatusCode.INVALID, `stream ${id} cannot be opened by the client`);
      return;
    }
    const stream: OpenStream = {
      closedBySelf: false,
      recvRemaining: initialStreamCredit(this.ownFrameLimit),
      sendAvailable: initialStreamCredit(this.peerFrameLimit),
    };
    this.streams.set(id, stream);
    const context: StreamContext = {
      close: (code, message = '') => {
        if (stream.closedBySelf || !this.streams.has(id)) return;
        stream.closedBySelf = true;
        this.streams.delete(id);
        this.rejectWaitersFor(stream, new SessionClosed('stream closed'));
        this.enqueue(
          create(FrameSchema, { body: { case: 'close', value: { code, message } }, stream: id }),
        );
      },
      granted: this.granted,
      id,
      ownFrameLimit: this.ownFrameLimit,
      peerFrameLimit: this.peerFrameLimit,
      send: (body) => this.sendOnStream(id, stream, body),
    };
    try {
      stream.handler = this.options.open(open, context);
    } catch (error) {
      const refusal =
        error instanceof Refusal ? error : new Refusal(StatusCode.INTERNAL, String(error));
      context.close(refusal.code, refusal.message);
    }
  }

  protected onFinish(reason: { code: StatusCode; message: string }) {
    for (const stream of this.streams.values()) {
      stream.handler?.closed(reason);
    }
  }
}

/** Thrown by `open` to refuse a stream with a status. */
export class Refusal extends Error {
  constructor(
    readonly code: StatusCode,
    message: string,
  ) {
    super(message);
  }
}
