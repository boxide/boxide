import { create } from '@bufbuild/protobuf';
import { describe, expect, it } from 'vitest';

import {
  ClientSession,
  encodeFrames,
  ExecutorServer,
  type Frame,
  FrameDecoder,
  FrameSchema,
  type ServerSession,
  SessionClosed,
  StatusCode,
} from '../index';

const decodeAll = (chunks: Uint8Array[]): Frame[] => {
  const decoder = new FrameDecoder(() => 64 * 1024);
  const frames: Frame[] = [];
  for (const chunk of chunks) {
    frames.push(...decoder.message(chunk));
  }
  return frames;
};

describe('SessionCore flow control & lifecycle regressions', () => {
  it('refunds session send credit when a stream closes while awaiting credit', async () => {
    const token = new Uint8Array([1, 2, 3, 4]);
    const smallLimit = 4096;

    const server = new ExecutorServer({
      checkToken: (got) => Buffer.from(got).equals(Buffer.from(token)),
      exec: { termGraceMs: 500 },
      fs: { resolveRoot: () => '', resumeMs: 0 },
      implementation: { name: 'test-server', version: '1.0' },
      maxFrameBytes: smallLimit,
    });

    const peer: { client?: ClientSession; server?: ServerSession } = {};
    const serverSession = server.session({
      end: () => peer.client?.transportEnded(),
      write: (bytes) => queueMicrotask(() => peer.client?.message(bytes)),
    });
    peer.server = serverSession;

    const clientSession = new ClientSession({
      capabilities: ['exec'],
      end: () => peer.server?.transportEnded(),
      implementation: { name: 'test-client', version: '1.0' },
      maxFrameBytes: smallLimit,
      token,
      write: (bytes) => queueMicrotask(() => peer.server?.message(bytes)),
    });
    peer.client = clientSession;

    await clientSession.connect();

    // Access internal credit/stream state to deterministically create the race:
    // Stream 1 awaits credit -> credit arrives -> drainSendWaiters resolves stream 1's waiter ->
    // stream 1 closes BEFORE its sendOnStream microtask resumes -> credit must be refunded to stream 2.
    const core = clientSession as unknown as {
      drainSendWaiters: () => void;
      sessionSendAvailable: number;
      streams: Map<number, { sendAvailable: number }>;
    };

    const s1 = clientSession.openExec(
      { argv: [process.execPath, '-e', 'process.stdin.resume()'], clearEnv: false, cwd: '', env: {} },
      { onOutput: () => {} },
    );
    const s2 = clientSession.openExec(
      { argv: [process.execPath, '-e', 'process.stdin.resume()'], clearEnv: false, cwd: '', env: {} },
      { onOutput: () => {} },
    );

    // Exhaust session credit so both streams must wait.
    core.sessionSendAvailable = 0;

    let s2Sent = false;
    const p1 = s1.sendStdin(new Uint8Array(100)).catch(() => {});
    const p2 = s2.sendStdin(new Uint8Array(100)).then(() => {
      s2Sent = true;
    });

    // Let enqueueStdin advance to acquireCredit so both waiters are queued.
    await Promise.resolve();

    // Grant exactly 100 bytes of session credit: drainSendWaiters wakes s1 (not s2).
    core.sessionSendAvailable = 100;
    core.drainSendWaiters();
    expect(core.sessionSendAvailable).toBe(0);
    expect(s2Sent).toBe(false);

    // Synchronously close s1 before its microtask resumes: sendOnStream must refund the 100 bytes
    // and drainSendWaiters so s2 completes!
    s1.close(StatusCode.CANCELLED, 'aborted');

    await Promise.all([p1, p2]);
    expect(s2Sent).toBe(true);

    s2.close(StatusCode.OK, 'done');
    clientSession.close(StatusCode.OK, 'done');
  });

  it('preserves per-stream FIFO ordering in drainSendWaiters without head-of-line blocking other streams', async () => {
    const token = new Uint8Array([5, 6, 7, 8]);
    const sentFrames: Frame[] = [];

    const server = new ExecutorServer({
      checkToken: (got) => Buffer.from(got).equals(Buffer.from(token)),
      exec: { termGraceMs: 500 },
      fs: { resolveRoot: () => '', resumeMs: 0 },
      implementation: { name: 'test-server', version: '1.0' },
    });

    const peer: { client?: ClientSession; server?: ServerSession } = {};
    const serverSession = server.session({
      end: () => peer.client?.transportEnded(),
      write: (bytes) => queueMicrotask(() => peer.client?.message(bytes)),
    });
    peer.server = serverSession;

    const clientSession = new ClientSession({
      capabilities: ['exec'],
      end: () => peer.server?.transportEnded(),
      implementation: { name: 'test-client', version: '1.0' },
      token,
      write: (bytes) => {
        sentFrames.push(...decodeAll([bytes]));
        queueMicrotask(() => peer.server?.message(bytes));
      },
    });
    peer.client = clientSession;

    await clientSession.connect();

    const core = clientSession as unknown as {
      acquireCredit: (stream: unknown, bytes: number) => Promise<void>;
      drainSendWaiters: () => void;
      sessionSendAvailable: number;
      streams: Map<number, { sendAvailable: number }>;
    };

    const sA = clientSession.openExec(
      { argv: [process.execPath, '-e', ''], clearEnv: false, cwd: '', env: {} },
      { onOutput: () => {} },
    );
    const sB = clientSession.openExec(
      { argv: [process.execPath, '-e', ''], clearEnv: false, cwd: '', env: {} },
      { onOutput: () => {} },
    );

    const streamA = core.streams.get(sA.id)!;
    const streamB = core.streams.get(sB.id)!;

    // Force queueing on both streams.
    core.sessionSendAvailable = 0;

    const order: string[] = [];
    const wA1 = core.acquireCredit(streamA, 200).then(() => order.push('A-200'));
    const wA2 = core.acquireCredit(streamA, 50).then(() => order.push('A-50'));
    const wB1 = core.acquireCredit(streamB, 50).then(() => order.push('B-50'));

    // Grant 100 bytes: A-200 cannot fit, so A-50 MUST NOT overtake A-200,
    // while B-50 on stream B SHOULD proceed immediately.
    core.sessionSendAvailable = 100;
    core.drainSendWaiters();
    await wB1;
    expect(order).toEqual(['B-50']);

    // Grant 250 more bytes: now A-200 and A-50 both resolve in FIFO order.
    core.sessionSendAvailable += 250;
    core.drainSendWaiters();
    await Promise.all([wA1, wA2]);
    expect(order).toEqual(['B-50', 'A-200', 'A-50']);

    sA.close(StatusCode.OK);
    sB.close(StatusCode.OK);
    clientSession.close(StatusCode.OK, 'done');
  });

  it('does not emit Credit frames after stream-0 Close during finish()', async () => {
    const token = new Uint8Array([9, 10, 11, 12]);
    const writtenChunks: Uint8Array[] = [];

    const clientSession = new ClientSession({
      capabilities: ['exec'],
      end: () => {},
      implementation: { name: 'test-client', version: '1.0' },
      token,
      write: (bytes) => {
        writtenChunks.push(bytes);
      },
    });

    // Feed Welcome so the session is established.
    const connectPromise = clientSession.connect();
    const welcomeFrame = create(FrameSchema, {
      body: {
        case: 'welcome',
        value: {
          capabilities: ['exec'],
          extensions: [],
          holdBufferBytes: 0n,
          holdMs: 0,
          implementation: { name: 'mock-server', version: '1.0' },
          maxFrameBytes: 65_536,
          termGraceMs: 0,
          version: { major: 1, minor: 0 },
        },
      },
      stream: 0,
    });
    clientSession.message(encodeFrames([welcomeFrame]));
    await connectPromise;

    // Queue pending credit on stream 0, then immediately finish().
    const core = clientSession as unknown as {
      releaseCredit: (streamId: number, bytes: number) => void;
    };
    core.releaseCredit(0, 512);
    writtenChunks.length = 0;

    clientSession.close(StatusCode.OK, 'bye');

    const frames = decodeAll(writtenChunks);
    const closeIdx = frames.findIndex((f) => f.stream === 0 && f.body.case === 'close');
    expect(closeIdx).toBeGreaterThanOrEqual(0);
    const creditAfterClose = frames.slice(closeIdx + 1).filter((f) => f.body.case === 'credit');
    expect(creditAfterClose).toEqual([]);
  });

  it('settles ExecProcess.exited and closes streams cleanly when proc.close() is called', async () => {
    const token = new Uint8Array([13, 14, 15, 16]);
    const server = new ExecutorServer({
      checkToken: (got) => Buffer.from(got).equals(Buffer.from(token)),
      exec: { termGraceMs: 500 },
      fs: { resolveRoot: () => '', resumeMs: 0 },
      implementation: { name: 'test-server', version: '1.0' },
    });

    const peer: { client?: ClientSession; server?: ServerSession } = {};
    const serverSession = server.session({
      end: () => peer.client?.transportEnded(),
      write: (bytes) => queueMicrotask(() => peer.client?.message(bytes)),
    });
    peer.server = serverSession;

    const clientSession = new ClientSession({
      capabilities: ['exec'],
      end: () => peer.server?.transportEnded(),
      implementation: { name: 'test-client', version: '1.0' },
      token,
      write: (bytes) => queueMicrotask(() => peer.server?.message(bytes)),
    });
    peer.client = clientSession;

    await clientSession.connect();

    const proc = clientSession.exec(
      [process.execPath, '-e', 'setInterval(() => {}, 1000)'],
      { noStdin: true },
    );
    await proc.started;

    proc.close(StatusCode.OK, 'client cancelled');

    await expect(proc.exited).rejects.toBeInstanceOf(SessionClosed);
    const reader = proc.stdout.getReader();
    const { done } = await reader.read();
    expect(done).toBe(true);

    clientSession.close(StatusCode.OK, 'done');
  });

  it('settles ExecProcess immediately on non-OK remote Close even when stdout is backpressured', async () => {
    const token = new Uint8Array([17, 18, 19, 20]);

    const clientSession = new ClientSession({
      capabilities: ['exec'],
      end: () => {},
      implementation: { name: 'test-client', version: '1.0' },
      token,
      write: () => {},
    });

    const connectPromise = clientSession.connect();
    clientSession.message(
      encodeFrames([
        create(FrameSchema, {
          body: {
            case: 'welcome',
            value: {
              capabilities: ['exec'],
              extensions: [],
              holdBufferBytes: 0n,
              holdMs: 0,
              implementation: { name: 'mock-server', version: '1.0' },
              maxFrameBytes: 65_536,
              termGraceMs: 0,
              version: { major: 1, minor: 0 },
            },
          },
          stream: 0,
        }),
      ]),
    );
    await connectPromise;

    const proc = clientSession.exec(['dummy'], { noStdin: true });
    // Push enough stdout chunks without reading to fill the highWaterMark (16) and backpressure recvTail.
    for (let i = 0; i < 20; i += 1) {
      clientSession.message(
        encodeFrames([
          create(FrameSchema, {
            body: {
              case: 'execOutput',
              value: { body: { case: 'stdout', value: new Uint8Array([65]) } },
            },
            stream: proc.id,
          }),
        ]),
      );
    }

    // Remote sends non-OK Close while stdout is completely unread/backpressured.
    clientSession.message(
      encodeFrames([
        create(FrameSchema, {
          body: {
            case: 'close',
            value: { code: StatusCode.INTERNAL, message: 'boom' },
          },
          stream: proc.id,
        }),
      ]),
    );

    // Must settle immediately without deadlocking on backpressured recvTail!
    await expect(proc.exited).rejects.toMatchObject({
      code: StatusCode.INTERNAL,
      message: 'boom',
    });

    clientSession.close(StatusCode.OK, 'done');
  });
});
