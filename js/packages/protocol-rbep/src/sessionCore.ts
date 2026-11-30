import { create, type MessageInitShape, toBinary } from '@bufbuild/protobuf';

import { FsRequestSchema, FsResponseSchema } from './generated/rbep/v1/fs_pb';
import { type Frame, FrameSchema, StatusCode } from './generated/rbep/v1/session_pb';
import { encodeFrameBatches, FrameDecoder, frameLimit, WireError } from './wire';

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

export interface BaseStream {
  closedBySelf: boolean;
  recvRemaining: number;
  sendAvailable: number;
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
      this.finish(StatusCode.INVALID, error instanceof WireError ? error.message : String(error));
      return;
    }
    for (const frame of frames) {
      if (this.ended) return;
      try {
        this.dispatch(frame);
      } catch (error) {
        this.finish(StatusCode.INTERNAL, error instanceof Error ? error.message : String(error));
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

  protected async sendOnStream(id: number, stream: TStream, body: FrameBody) {
    if (this.ended || stream.closedBySelf || !this.streams.has(id)) return;
    const frame = create(FrameSchema, { body, stream: id });
    const bytes = creditedBytes(frame);
    if (bytes > 0) {
      await this.acquireCredit(stream, bytes);
      if (this.ended || stream.closedBySelf || !this.streams.has(id)) return;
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
    let i = 0;
    while (i < this.sendWaiters.length) {
      const w = this.sendWaiters[i];
      if (w.stream.sendAvailable >= w.bytes && this.sessionSendAvailable >= w.bytes) {
        this.sendWaiters.splice(i, 1);
        w.stream.sendAvailable -= w.bytes;
        this.sessionSendAvailable -= w.bytes;
        w.resolve();
      } else {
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

  protected flush() {
    this.flushScheduled = false;
    if (this.ended) return;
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
    this.pendingCredit.clear();
    if (this.outbox.length === 0) return;
    try {
      for (const batch of encodeFrameBatches(this.outbox.splice(0), this.peerFrameLimit)) {
        this.coreOptions.write(batch);
      }
    } catch (error) {
      this.finish(StatusCode.INTERNAL, error instanceof Error ? error.message : String(error));
    }
  }

  /** Ends the session, telling the peer why unless the transport is gone. */
  finish(code: StatusCode, message: string, tell = true) {
    if (this.ended) return;
    if (tell) {
      this.outbox.push(
        create(FrameSchema, { body: { case: 'close', value: { code, message } }, stream: 0 }),
      );
      this.flushScheduled = false;
      this.flush();
    }
    this.ended = true;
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
