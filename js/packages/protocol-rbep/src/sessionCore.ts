import { create, type MessageInitShape, toBinary } from '@bufbuild/protobuf';
import { errorMessageFrom, toError } from '@moeru/std';

import {
  type ExecInputSchema,
  type ExecOutput,
  type ExecStart,
  ExecStartSchema,
} from './generated/rbep/v1/exec_pb';
import {
  type FsMount,
  type FsMounted,
  FsMountSchema,
  FsRequestSchema,
  type FsResponse,
  FsResponseSchema,
} from './generated/rbep/v1/fs_pb';
import {
  type Frame,
  FrameSchema,
  StatusCode,
  type StreamOpen,
} from './generated/rbep/v1/session_pb';
import { encodeFrameBatches, FrameDecoder, frameLimit } from './wire';

export const PROTOCOL_MAJOR = 1;
export const PROTOCOL_MINOR = 0;

/** Spec §4: liveness. */
export const PING_INTERVAL_MS = 15_000;
export const MISSED_PONGS = 3;

export type FrameBody = MessageInitShape<typeof FrameSchema>['body'];

/** Bytes a frame counts against credit (spec §4); control frames count nothing. */
export const creditedBytes = (frame: Frame): number => {
  const { body } = frame;
  switch (body.case) {
    case 'execInput': {
      return body.value.body.case === 'stdin' ? body.value.body.value.length : 0;
    }
    case 'execOutput': {
      const out = body.value.body;
      return out.case === 'stdout' || out.case === 'stderr' ? out.value.length : 0;
    }
    case 'fsRequest': {
      // The encoded size of the request itself, not of the frame around it:
      // both sides must count the same bytes or credit drifts.
      return toBinary(FsRequestSchema, body.value).length;
    }
    case 'fsResponse': {
      return toBinary(FsResponseSchema, body.value).length;
    }
    default: {
      return 0;
    }
  }
};

export const initialStreamCredit = (frameBytes: number) => frameBytes;
export const initialSessionCredit = (frameBytes: number) => 2 * frameBytes;

export class SessionClosed extends Error {}

/** Thrown by a stream open handler to refuse a stream with a status. */
export class Refusal extends Error {
  constructor(
    readonly code: StatusCode,
    message: string,
  ) {
    super(message);
  }
}

/** What a stream handler sees of its stream. */
export interface StreamContext {
  /** Ends the stream with a status; later sends are dropped. */
  close: (code: StatusCode, message?: string) => void;
  /** The extension keys negotiated during `Hello` / `Welcome`. */
  readonly extensions: ReadonlySet<string>;
  /** The capabilities granted for the session. */
  readonly granted: ReadonlySet<string>;
  readonly id: number;
  /** This peer's frame limit: no frame the remote peer sends may exceed it. */
  readonly ownFrameLimit: number;
  /** The remote peer's frame limit: no frame this peer sends may exceed it. */
  readonly peerFrameLimit: number;
  /** Sends a frame body (and optional `Frame.extensions`) on this stream, waiting for credit when it carries data. */
  send: (body: FrameBody, extensions?: Record<string, Uint8Array>) => Promise<void>;
}

export interface StreamHandler {
  /** The remote peer closed the stream, or the session ended. */
  closed: (reason: { code: StatusCode; message: string }) => void;
  /** A frame from the remote peer on this stream, after `StreamOpen`. */
  frame: (frame: Frame) => void;
}

export interface ExecStreamHandlers {
  onClose?: (reason: { code: StatusCode; message: string }) => void;
  onOutput: (output: ExecOutput) => void | Promise<void>;
}

export interface ExecStreamHandle {
  close: (code?: StatusCode, message?: string) => void;
  /** Resolves with `Frame.extensions` sent on this stream before `ExecExited` (or `{}` if none). */
  readonly extensions: Promise<Record<string, Uint8Array>>;
  readonly id: number;
  resize: (rows: number, cols: number) => Promise<void>;
  sendStdin: (data: Uint8Array) => Promise<void>;
  sendStdinEof: () => Promise<void>;
  signal: (name: string) => Promise<void>;
}

export interface FsStreamHandlers {
  onClose?: (reason: { code: StatusCode; message: string }) => void;
  onResponse?: (response: FsResponse) => void | Promise<void>;
}

export interface FsStreamHandle {
  close: (code?: StatusCode, message?: string) => void;
  readonly id: number;
  /** Resolves with the initial `FsMounted` reply (id `0n`), or rejects if the mount is refused/closed. */
  readonly mounted: Promise<FsMounted>;
  /** Sends an `FsRequest` with an auto-assigned id and resolves with its matching `FsResponse` body. */
  request: (body: MessageInitShape<typeof FsRequestSchema>['body']) => Promise<FsResponse['body']>;
  /** Sends a raw `FsRequest` frame on this stream. */
  sendRequest: (request: MessageInitShape<typeof FsRequestSchema>) => Promise<void>;
}

export interface BaseStream {
  closedBySelf: boolean;
  handler?: StreamHandler;
  onClose?: (reason: { code: StatusCode; message: string }) => void;
  onFrame?: (frame: Frame, bytes: number) => void;
  recvRemaining: number;
  recvTail?: Promise<void>;
  sendAvailable: number;
  sendChain?: Promise<void>;
}

export interface SessionCoreOptions {
  /** Ends the underlying transport. */
  end: () => void;
  /** Called once when the session ends. */
  ended?: (reason: { code: StatusCode; message: string }) => void;
  /** The largest frame this peer accepts. */
  maxFrameBytes?: number;
  /** Writes length-prefixed frames to the transport. */
  write: (bytes: Uint8Array) => void;
}

interface Waiter<TStream extends BaseStream> {
  bytes: number;
  reject: (error: Error) => void;
  resolve: () => void;
  stream: TStream;
}

/**
 * Shared RBEP v1 session transport, framing, credit flow control, and liveness
 * machinery used by both `ServerSession` and `ClientSession`.
 */
export abstract class SessionCore<TStream extends BaseStream> {
  private readonly decoder: FrameDecoder;
  protected readonly streams = new Map<number, TStream>();
  protected sessionSendAvailable = 0;
  protected sessionRecvRemaining: number;
  private readonly sendWaiters: Waiter<TStream>[] = [];
  protected peerFrameLimit = frameLimit(0);
  protected ended = false;
  private outbox: Frame[] = [];
  private flushScheduled = false;
  private readonly pendingCredit = new Map<number, number>();
  private missedPongs = 0;
  private pinger?: ReturnType<typeof setInterval>;

  constructor(protected readonly coreOptions: SessionCoreOptions) {
    this.decoder = new FrameDecoder(() => this.ownFrameLimit);
    this.sessionRecvRemaining = initialSessionCredit(this.ownFrameLimit);
  }

  protected get ownFrameLimit() {
    return frameLimit(this.coreOptions.maxFrameBytes ?? 0);
  }

  /** Feeds bytes from a stream transport (stdio). */
  data(chunk: Uint8Array) {
    this.receive(() => this.decoder.push(chunk));
  }

  /** Feeds one WebSocket binary message. */
  message(data: Uint8Array) {
    this.receive(() => this.decoder.message(data));
  }

  /** Notifies that the underlying transport closed. */
  transportEnded() {
    this.finish(StatusCode.UNAVAILABLE, 'transport ended', false);
  }

  protected startPinger() {
    this.pinger = setInterval(() => this.ping(), PING_INTERVAL_MS);
    const timer = this.pinger as { unref?: () => void } | undefined;
    timer?.unref?.();
  }

  protected receive(decode: () => Frame[]) {
    if (this.ended) return;
    let frames: Frame[];
    try {
      frames = decode();
    } catch (error) {
      this.finish(StatusCode.INVALID, errorMessageFrom(error) ?? String(error));
      return;
    }
    for (const frame of frames) {
      if (this.ended) return;
      try {
        this.dispatch(frame);
      } catch (error) {
        this.finish(StatusCode.INTERNAL, errorMessageFrom(error) ?? String(error));
      }
    }
  }

  protected abstract dispatch(frame: Frame): void;

  /** Hook called during `finish` before clearing streams and ending the transport. */
  protected abstract onFinish(reason: { code: StatusCode; message: string }): void;

  protected sessionFrame(frame: Frame) {
    switch (frame.body.case) {
      case 'credit': {
        this.sessionSendAvailable += Number(frame.body.value.bytes);
        this.drainSendWaiters();
        return;
      }
      case 'ping': {
        this.enqueue(
          create(FrameSchema, {
            body: { case: 'pong', value: { timestampMs: frame.body.value.timestampMs } },
            stream: 0,
          }),
        );
        return;
      }
      case 'pong': {
        this.missedPongs = 0;
        return;
      }
      case 'close': {
        this.finish(frame.body.value.code, frame.body.value.message, false);
        return;
      }
      default: {
        this.finish(
          StatusCode.INVALID,
          `unexpected ${frame.body.case ?? 'empty'} frame on stream 0`,
        );
      }
    }
  }

  protected async sendOnStream(
    id: number,
    stream: TStream,
    body: FrameBody,
    extensions?: Record<string, Uint8Array>,
  ) {
    if (this.ended || stream.closedBySelf || !this.streams.has(id)) return;
    const frame = create(FrameSchema, {
      body,
      ...(extensions ? { extensions } : {}),
      stream: id,
    });
    const bytes = creditedBytes(frame);
    if (bytes > 0) {
      await this.acquireCredit(stream, bytes);
      if (this.ended || stream.closedBySelf || !this.streams.has(id)) {
        this.sessionSendAvailable += bytes;
        if (!this.ended) this.drainSendWaiters();
        return;
      }
    }
    this.enqueue(frame);
  }

  /** Atomically acquires both stream and session send credit without partial deduction. */
  protected acquireCredit(stream: TStream, bytes: number): Promise<void> {
    const hasQueuedForStream = this.sendWaiters.some((w) => w.stream === stream);
    if (
      !hasQueuedForStream &&
      stream.sendAvailable >= bytes &&
      this.sessionSendAvailable >= bytes
    ) {
      stream.sendAvailable -= bytes;
      this.sessionSendAvailable -= bytes;
      return Promise.resolve();
    }
    return new Promise<void>((resolve, reject) => {
      this.sendWaiters.push({ bytes, reject, resolve, stream });
    });
  }

  protected drainSendWaiters() {
    const blockedStreams = new Set<TStream>();
    let i = 0;
    while (i < this.sendWaiters.length) {
      const w = this.sendWaiters[i];
      if (
        !blockedStreams.has(w.stream) &&
        w.stream.sendAvailable >= w.bytes &&
        this.sessionSendAvailable >= w.bytes
      ) {
        this.sendWaiters.splice(i, 1);
        w.stream.sendAvailable -= w.bytes;
        this.sessionSendAvailable -= w.bytes;
        w.resolve();
      } else {
        blockedStreams.add(w.stream);
        i += 1;
      }
    }
  }

  protected rejectWaitersFor(stream: TStream, error: Error) {
    for (let i = this.sendWaiters.length - 1; i >= 0; i -= 1) {
      if (this.sendWaiters[i].stream === stream) {
        const [w] = this.sendWaiters.splice(i, 1);
        w.reject(error);
      }
    }
  }

  /**
   * Checks and deducts receive credit for a data frame (spec §4).
   * Returns the credited byte count, or `undefined` if credit was exceeded
   * (in which case the session is ended).
   *
   * When `immediate` is `true` (default), replenishing `Credit` frames are
   * queued immediately; pass `false` to defer replenishment until async
   * consumption completes via `releaseCredit(streamId, bytes)`.
   */
  protected consumed(frame: Frame, stream: TStream, immediate = true): number | undefined {
    const bytes = creditedBytes(frame);
    if (bytes <= 0) return 0;
    if (bytes > stream.recvRemaining || bytes > this.sessionRecvRemaining) {
      this.finish(StatusCode.INVALID, 'peer exceeded credit');
      return undefined;
    }
    stream.recvRemaining -= bytes;
    this.sessionRecvRemaining -= bytes;
    if (immediate) {
      this.releaseCredit(frame.stream, bytes);
    }
    return bytes;
  }

  /**
   * Queues replenishing `Credit` for `bytes` previously deducted by `consumed(..., false)`.
   * Always replenishes session credit (stream 0); replenishes stream credit only if the
   * stream is still open.
   */
  protected releaseCredit(streamId: number, bytes: number) {
    if (this.ended || bytes <= 0) return;
    if (streamId !== 0 && this.streams.has(streamId)) {
      this.pendingCredit.set(streamId, (this.pendingCredit.get(streamId) ?? 0) + bytes);
    }
    this.pendingCredit.set(0, (this.pendingCredit.get(0) ?? 0) + bytes);
    this.scheduleFlush();
  }

  protected ping() {
    if (this.missedPongs >= MISSED_PONGS) {
      this.finish(StatusCode.UNAVAILABLE, `${MISSED_PONGS} pings were not answered`);
      return;
    }
    this.missedPongs += 1;
    this.enqueue(
      create(FrameSchema, {
        body: { case: 'ping', value: { timestampMs: BigInt(Date.now()) } },
        stream: 0,
      }),
    );
  }

  protected enqueue(frame: Frame) {
    if (this.ended) return;
    this.outbox.push(frame);
    this.scheduleFlush();
  }

  /**
   * Frames queued in one turn of the event loop leave in one write, which on
   * the WebSocket binding is one message (spec §3).
   */
  protected scheduleFlush() {
    if (this.flushScheduled) return;
    this.flushScheduled = true;
    const scheduleImmediate = (
      globalThis as { setImmediate?: (callback: () => void) => unknown }
    ).setImmediate;
    if (typeof scheduleImmediate === 'function') {
      scheduleImmediate(() => this.flush());
    } else {
      queueMicrotask(() => this.flush());
    }
  }

  protected flush(force = false) {
    this.flushScheduled = false;
    if (this.ended && !force) return;
    if (!this.ended) {
      for (const [streamId, bytes] of this.pendingCredit) {
        if (bytes <= 0) continue;
        if (streamId === 0) {
          this.sessionRecvRemaining += bytes;
        } else {
          const stream = this.streams.get(streamId);
          if (!stream) continue;
          stream.recvRemaining += bytes;
        }
        this.outbox.push(
          create(FrameSchema, {
            body: { case: 'credit', value: { bytes: BigInt(bytes) } },
            stream: streamId,
          }),
        );
      }
    }
    this.pendingCredit.clear();
    if (this.outbox.length === 0) return;
    try {
      for (const batch of encodeFrameBatches(this.outbox.splice(0), this.peerFrameLimit)) {
        this.coreOptions.write(batch);
      }
    } catch (error) {
      this.finish(StatusCode.INTERNAL, errorMessageFrom(error) ?? String(error));
    }
  }

  protected dispatchStreamFrame(frame: Frame, onOpen: (id: number, open: StreamOpen) => void) {
    if (frame.body.case === 'open') {
      onOpen(frame.stream, frame.body.value);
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
        const reason = { code: frame.body.value.code, message: frame.body.value.message };
        if (stream.handler) {
          stream.handler.closed(reason);
        } else if (stream.recvTail && reason.code === StatusCode.OK) {
          void stream.recvTail.then(() => stream.onClose?.(reason));
        } else {
          stream.onClose?.(reason);
        }
        return;
      }
      default: {
        if (stream.handler) {
          if (this.consumed(frame, stream) === undefined) return;
          stream.handler.frame(frame);
        } else if (stream.onFrame) {
          const bytes = this.consumed(frame, stream, false);
          if (bytes === undefined) return;
          stream.onFrame(frame, bytes);
        }
      }
    }
  }

  protected handleIncomingOpen(
    id: number,
    open: StreamOpen,
    expectedParity: 0 | 1,
    peerRole: 'client' | 'server',
    granted: ReadonlySet<string>,
    grantedExtensions: ReadonlySet<string>,
    openHandler?: (open: StreamOpen, context: StreamContext) => StreamHandler,
  ) {
    if (id === 0 || id % 2 !== expectedParity || this.streams.has(id)) {
      this.finish(StatusCode.INVALID, `stream ${id} cannot be opened by the ${peerRole}`);
      return;
    }
    const stream = {
      closedBySelf: false,
      recvRemaining: initialStreamCredit(this.ownFrameLimit),
      sendAvailable: initialStreamCredit(this.peerFrameLimit),
    } as TStream;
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
      extensions: grantedExtensions,
      granted,
      id,
      ownFrameLimit: this.ownFrameLimit,
      peerFrameLimit: this.peerFrameLimit,
      send: (body, extensions) => this.sendOnStream(id, stream, body, extensions),
    };
    if (!openHandler) {
      context.close(StatusCode.UNSUPPORTED, 'reverse streams are not supported');
      return;
    }
    try {
      stream.handler = openHandler(open, context);
    } catch (error) {
      const refusal =
        error instanceof Refusal ? error : new Refusal(StatusCode.INTERNAL, String(error));
      context.close(refusal.code, refusal.message);
    }
  }

  protected openExecStream(
    id: number,
    start: MessageInitShape<typeof ExecStartSchema>,
    handlers: ExecStreamHandlers,
  ): ExecStreamHandle {
    const collectedExtensions: Record<string, Uint8Array> = {};
    let extensionsSettled = false;
    let resolveExtensions!: (value: Record<string, Uint8Array>) => void;
    const extensions = new Promise<Record<string, Uint8Array>>((resolve) => {
      resolveExtensions = resolve;
    });
    const settleExtensions = () => {
      if (extensionsSettled) return;
      extensionsSettled = true;
      resolveExtensions({ ...collectedExtensions });
    };

    let closeNotified = false;
    const notifyClose = (reason: { code: StatusCode; message: string }) => {
      if (closeNotified) return;
      closeNotified = true;
      settleExtensions();
      handlers.onClose?.(reason);
    };
    const stream = {
      closedBySelf: false,
      onClose: notifyClose,
      onFrame: (frame: Frame, bytes: number) => {
        if (frame.extensions && Object.keys(frame.extensions).length > 0) {
          Object.assign(collectedExtensions, frame.extensions);
          settleExtensions();
        }
        if (frame.body.case !== 'execOutput') {
          if (bytes > 0) this.releaseCredit(id, bytes);
          return;
        }
        const output = frame.body.value;
        const invoke = (): void | Promise<void> => {
          if (output.body.case === 'exited') {
            settleExtensions();
          }
          let result: void | Promise<void>;
          try {
            result = handlers.onOutput(output);
          } catch (error) {
            if (bytes > 0) this.releaseCredit(id, bytes);
            this.finish(StatusCode.INTERNAL, errorMessageFrom(error) ?? String(error));
            return;
          }
          if (result && typeof (result as PromiseLike<void>).then === 'function') {
            return Promise.resolve(result).then(
              () => {
                if (bytes > 0) this.releaseCredit(id, bytes);
              },
              (error) => {
                if (bytes > 0) this.releaseCredit(id, bytes);
                this.finish(StatusCode.INTERNAL, errorMessageFrom(error) ?? String(error));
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
    } as TStream;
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
      const next = (stream.sendChain ?? Promise.resolve()).then(task, task);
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
        notifyClose({ code, message });
      },
      extensions,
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

  protected openFsStream(
    id: number,
    mount: MessageInitShape<typeof FsMountSchema>,
    handlers: FsStreamHandlers = {},
  ): FsStreamHandle {
    let mountedSettled = false;
    let resolveMounted!: (info: FsMounted) => void;
    let rejectMounted!: (error: Error) => void;
    const mounted = new Promise<FsMounted>((resolve, reject) => {
      resolveMounted = resolve;
      rejectMounted = reject;
    });
    mounted.catch(() => {});

    let nextRequestId = 1n;
    const pendingRequests = new Map<
      bigint,
      { reject: (error: Error) => void; resolve: (body: FsResponse['body']) => void }
    >();

    const failPending = (reason: { code: StatusCode; message: string }) => {
      const err =
        reason.code !== StatusCode.OK && reason.code !== StatusCode.UNAVAILABLE
          ? new Refusal(reason.code, reason.message || `stream closed (${reason.code})`)
          : new SessionClosed(reason.message || 'stream closed');
      if (!mountedSettled) {
        mountedSettled = true;
        rejectMounted(err);
      }
      for (const entry of pendingRequests.values()) {
        entry.reject(err);
      }
      pendingRequests.clear();
    };

    const stream = {
      closedBySelf: false,
      onClose: (reason: { code: StatusCode; message: string }) => {
        failPending(reason);
        handlers.onClose?.(reason);
      },
      onFrame: (frame: Frame, bytes: number) => {
        if (frame.body.case !== 'fsResponse') {
          if (bytes > 0) this.releaseCredit(id, bytes);
          return;
        }
        const response = frame.body.value;
        if (response.id === 0n && response.body.case === 'mounted') {
          if (!mountedSettled) {
            mountedSettled = true;
            resolveMounted(response.body.value);
          }
        } else {
          const entry = pendingRequests.get(response.id);
          if (entry) {
            pendingRequests.delete(response.id);
            entry.resolve(response.body);
          }
        }

        if (!handlers.onResponse) {
          if (bytes > 0) this.releaseCredit(id, bytes);
          return;
        }

        const onResponse = handlers.onResponse;
        const invoke = (): void | Promise<void> => {
          let result: void | Promise<void>;
          try {
            result = onResponse(response);
          } catch (error) {
            if (bytes > 0) this.releaseCredit(id, bytes);
            this.finish(StatusCode.INTERNAL, errorMessageFrom(error) ?? String(error));
            return;
          }
          if (result && typeof (result as PromiseLike<void>).then === 'function') {
            return Promise.resolve(result).then(
              () => {
                if (bytes > 0) this.releaseCredit(id, bytes);
              },
              (error) => {
                if (bytes > 0) this.releaseCredit(id, bytes);
                this.finish(StatusCode.INTERNAL, errorMessageFrom(error) ?? String(error));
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
    } as TStream;

    this.streams.set(id, stream);
    this.enqueue(
      create(FrameSchema, {
        body: {
          case: 'open',
          value: { kind: { case: 'fs', value: create(FsMountSchema, mount) as FsMount } },
        },
        stream: id,
      }),
    );

    const sendRequest = (request: MessageInitShape<typeof FsRequestSchema>) =>
      this.sendOnStream(id, stream, {
        case: 'fsRequest',
        value: create(FsRequestSchema, request),
      });

    return {
      close: (code = StatusCode.OK, message = '') => {
        if (stream.closedBySelf || !this.streams.has(id)) return;
        stream.closedBySelf = true;
        this.streams.delete(id);
        this.rejectWaitersFor(stream, new SessionClosed('stream closed'));
        failPending({ code, message: message || 'stream closed' });
        this.enqueue(
          create(FrameSchema, { body: { case: 'close', value: { code, message } }, stream: id }),
        );
      },
      id,
      mounted,
      request: (body) => {
        if (this.ended || stream.closedBySelf || !this.streams.has(id)) {
          return Promise.reject(new SessionClosed('stream closed'));
        }
        const reqId = nextRequestId;
        nextRequestId += 1n;
        return new Promise<FsResponse['body']>((resolve, reject) => {
          pendingRequests.set(reqId, { reject, resolve });
          void sendRequest({ body, id: reqId }).catch((error: unknown) => {
            if (pendingRequests.delete(reqId)) {
              reject(toError(error));
            }
          });
        });
      },
      sendRequest,
    };
  }

  protected notifyStreamsClosed(reason: { code: StatusCode; message: string }) {
    for (const stream of this.streams.values()) {
      if (stream.handler) {
        stream.handler.closed(reason);
      } else {
        stream.onClose?.(reason);
      }
    }
  }

  /** Ends the session, telling the peer why unless the transport is gone. */
  finish(code: StatusCode, message: string, tell = true) {
    if (this.ended) return;
    this.ended = true;
    this.pendingCredit.clear();
    if (tell) {
      this.outbox.push(
        create(FrameSchema, { body: { case: 'close', value: { code, message } }, stream: 0 }),
      );
      this.flushScheduled = false;
      this.flush(true);
    }
    clearInterval(this.pinger);
    const reason = { code, message };
    this.onFinish(reason);
    this.streams.clear();
    const err = new SessionClosed(message || `session closed (${code})`);
    for (const w of this.sendWaiters.splice(0)) w.reject(err);
    this.coreOptions.ended?.(reason);
    this.coreOptions.end();
  }
}
