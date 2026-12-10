import { mkdir, mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';

import { create, fromBinary, toBinary } from '@bufbuild/protobuf';
import { afterEach, beforeEach, describe, expect, it } from 'vitest';

import {
  creditedBytes,
  encodeFrames,
  Errno,
  ExecutorServer,
  FrameDecoder,
  FrameSchema,
  FsEventBatchSchema,
  FsEventKind,
  FsEventSchema,
  FsFileType,
  FsLockMode,
  FsMountedSchema,
  FsRequestSchema,
  FsResponseSchema,
  FsWatchControlSchema,
  type NativeBoxideAddon,
  type NativeHostFs,
  type NativeHostFsOptions,
  type PtyModule,
  StatusCode,
  tryLoadNativeAddonSync,
} from '../index';
import { TestClient } from './client';

const IS_WINDOWS = process.platform === 'win32';
const NATIVE_ADDON = tryLoadNativeAddonSync();

let root: string;
const server = (opts?: {
  exclude?: string[];
  loadPty?: () => Promise<PtyModule>;
  native?: boolean | NativeBoxideAddon;
}) =>
  new ExecutorServer({
    checkToken: (token) => token.length === 1 && token[0] === 1,
    exec: { loadPty: opts?.loadPty, termGraceMs: 100 },
    fs: {
      exclude: opts?.exclude,
      native: opts?.native ?? false,
      resolveRoot: (bytes) => path.join(root, Buffer.from(bytes).toString()),
      resumeMs: 5000,
    },
    implementation: { name: 'test-server', version: '0' },
  });

beforeEach(async () => {
  root = await mkdtemp(path.join(os.tmpdir(), 'executor-'));
});
afterEach(async () => {
  await rm(root, { force: true, recursive: true });
});

describe('session', () => {
  it('grants only the capabilities both sides have', async () => {
    const client = new TestClient(server());
    const welcome = await client.hello(['exec', 'fs', 'exec.hold', 'secure.e2e']);
    expect(welcome.capabilities.sort()).toEqual(['exec', 'fs']);
    expect(welcome.maxFrameBytes).toBeGreaterThanOrEqual(1024 * 1024);
  });

  it('refuses a session whose token does not match', async () => {
    const client = new TestClient(server());
    await expect(client.hello(['exec'], new Uint8Array([2]))).rejects.toThrow(/token/);
    expect(client.ended).toBe(true);
  });

  it('ends the session on a frame larger than its limit', async () => {
    const client = new TestClient(server());
    await client.hello(['exec']);
    const header = Buffer.alloc(4);
    header.writeUInt32BE(64 * 1024 * 1024);
    client.session.data(header);
    const close = await client.until(0, (f) => f.body.case === 'close');
    expect(close.body.case === 'close' && close.body.value.code).toBe(StatusCode.INVALID);
  });
});

describe('exec', () => {
  it('runs a command and reports its output and exit code', async () => {
    const client = new TestClient(server());
    await client.hello(['exec']);
    const id = client.open({
      case: 'open',
      value: {
        kind: {
          case: 'exec',
          value: {
            argv: [process.execPath, '-e', "console.log('out'); console.error('err'); process.exit(3);"],
            cwd: root,
          },
        },
      },
    });
    const exited = await client.until(
      id,
      (f) => f.body.case === 'execOutput' && f.body.value.body.case === 'exited',
    );
    expect(exited.body.case === 'execOutput' && exited.body.value.body.value).toMatchObject({
      status: { case: 'code', value: 3 },
    });
    expect(client.output(id)).toContain('out');
    expect(client.output(id)).toContain('err');
    const close = await client.until(id, (f) => f.body.case === 'close');
    expect(close.body.case === 'close' && close.body.value.code).toBe(StatusCode.OK);
  });

  it('feeds stdin and closes it', async () => {
    const client = new TestClient(server());
    await client.hello(['exec']);
    const id = client.open({
      case: 'open',
      value: {
        kind: {
          case: 'exec',
          value: { argv: [process.execPath, '-e', 'process.stdin.pipe(process.stdout)'], cwd: root },
        },
      },
    });
    client.send(id, {
      case: 'execInput',
      value: { body: { case: 'stdin', value: Buffer.from('hello\n') } },
    });
    client.send(id, { case: 'execInput', value: { body: { case: 'stdinEof', value: true } } });
    await client.until(id, (f) => f.body.case === 'close');
    expect(client.output(id)).toBe('hello\n');
  });

  it('launches the platform default shell when argv is empty', async () => {
    const client = new TestClient(server());
    await client.hello(['exec']);
    const id = client.open({
      case: 'open',
      value: { kind: { case: 'exec', value: { argv: [], cwd: root } } },
    });
    await client.until(
      id,
      (f) => f.body.case === 'execOutput' && f.body.value.body.case === 'started',
    );
    client.send(id, {
      case: 'execInput',
      value: { body: { case: 'stdin', value: Buffer.from('echo default-shell-ok\nexit 0\n') } },
    });
    client.send(id, { case: 'execInput', value: { body: { case: 'stdinEof', value: true } } });
    const exited = await client.until(
      id,
      (f) => f.body.case === 'execOutput' && f.body.value.body.case === 'exited',
    );
    expect(exited.body.case === 'execOutput' && exited.body.value.body.value).toMatchObject({
      status: { case: 'code', value: 0 },
    });
    expect(client.output(id)).toContain('default-shell-ok');
  });

  it.skipIf(IS_WINDOWS)('reports a signal only when one ended the process', async () => {
    const client = new TestClient(server());
    await client.hello(['exec', 'exec.signals.posix', 'exec.pgroup']);
    const id = client.open({
      case: 'open',
      value: {
        kind: {
          case: 'exec',
          value: { argv: [process.execPath, '-e', 'setTimeout(() => {}, 30000)'], cwd: root },
        },
      },
    });
    await client.until(
      id,
      (f) => f.body.case === 'execOutput' && f.body.value.body.case === 'started',
    );
    client.send(id, { case: 'execInput', value: { body: { case: 'signal', value: 'NOSUCH' } } });
    await client.until(
      id,
      (f) => f.body.case === 'execOutput' && f.body.value.body.case === 'signalUnsupported',
    );
    client.send(id, { case: 'execInput', value: { body: { case: 'signal', value: 'TERM' } } });
    const exited = await client.until(
      id,
      (f) => f.body.case === 'execOutput' && f.body.value.body.case === 'exited',
    );
    expect(exited.body.case === 'execOutput' && exited.body.value.body.value).toMatchObject({
      status: { case: 'signal', value: 'TERM' },
    });
  });

  it.runIf(IS_WINDOWS)('executes .cmd shims via cmd.exe on Windows', async () => {
    const shimPath = path.join(root, 'echo-args.cmd');
    await writeFile(shimPath, '@echo off\r\necho arg1=%~1 arg2=%~2\r\n');
    const client = new TestClient(server());
    await client.hello(['exec']);
    const id = client.open({
      case: 'open',
      value: {
        kind: {
          case: 'exec',
          value: { argv: [shimPath, 'hello world', 'two'], cwd: root },
        },
      },
    });
    const exited = await client.until(
      id,
      (f) => f.body.case === 'execOutput' && f.body.value.body.case === 'exited',
    );
    expect(exited.body.case === 'execOutput' && exited.body.value.body.value).toMatchObject({
      status: { case: 'code', value: 0 },
    });
    expect(client.output(id)).toContain('arg1=hello world arg2=two');
  });

  it('refuses a command that cannot start', async () => {
    const client = new TestClient(server());
    await client.hello(['exec']);
    const id = client.open({
      case: 'open',
      value: { kind: { case: 'exec', value: { argv: ['no-such-command-xyz'], cwd: root } } },
    });
    const close = await client.until(id, (f) => f.body.case === 'close');
    expect(close.body.case === 'close' && close.body.value.code).toBe(StatusCode.NOT_FOUND);
  });

  it('does not spawn a PTY if the stream closes while loadPty is pending', async () => {
    let spawnCalled = false;
    let resolvePty!: (mod: PtyModule) => void;
    const ptyPromise = new Promise<PtyModule>((resolve) => {
      resolvePty = resolve;
    });
    const client = new TestClient(server({ loadPty: () => ptyPromise }));
    await client.hello(['exec', 'exec.pty']);
    const id = client.open({
      case: 'open',
      value: {
        kind: {
          case: 'exec',
          value: {
            argv: [process.execPath, '-e', 'console.log("hi")'],
            cwd: root,
            tty: { cols: 80, rows: 24 },
          },
        },
      },
    });
    // Wait a tick for start() to reach await loadPty(), then close the stream.
    await new Promise((r) => setTimeout(r, 20));
    client.send(id, { case: 'close', value: { code: StatusCode.CANCELLED, message: 'cancelled' } });
    resolvePty({
      spawn: () => {
        spawnCalled = true;
        throw new Error('should not be called');
      },
    });
    await new Promise((r) => setTimeout(r, 30));
    expect(spawnCalled).toBe(false);
  });

  it('waits for credit before sending more output', async () => {
    const client = new TestClient(server(), false);
    await client.hello(['exec']);
    const script =
      'const buf = Buffer.alloc(64 * 1024); ' +
      'let i = 0; ' +
      'function push() { ' +
      '  while (i < 128) { i++; if (!process.stdout.write(buf)) { process.stdout.once("drain", push); return; } } ' +
      '} push();';
    const id = client.open({
      case: 'open',
      value: {
        kind: {
          case: 'exec',
          value: { argv: [process.execPath, '-e', script], cwd: root },
        },
      },
    });
    await client.until(
      id,
      (f) => f.body.case === 'execOutput' && f.body.value.body.case === 'stdout',
    );
    await new Promise((r) => setTimeout(r, 300));
    const sent = () => client.outputByteLength(id);
    // The session window is twice the client's frame limit (1 MiB).
    expect(sent()).toBeLessThanOrEqual(2 * 1024 * 1024);
    const before = sent();
    client.send(id, { case: 'credit', value: { bytes: BigInt(8 * 1024 * 1024) } });
    client.send(0, { case: 'credit', value: { bytes: BigInt(8 * 1024 * 1024) } });
    await client.until(id, (f) => f.body.case === 'close', 10_000);
    expect(before).toBeLessThan(8 * 1024 * 1024);
    expect(sent()).toBe(8 * 1024 * 1024);
  });
});

describe('fs', () => {
  const mount = async (client: TestClient, resume?: Uint8Array, readOnly = false) => {
    const id = client.open({
      case: 'open',
      value: {
        kind: {
          case: 'fs',
          value: { readOnly, resume: resume ?? new Uint8Array(), root: Buffer.from('') },
        },
      },
    });
    const first = await client.until(
      id,
      (f) => f.body.case === 'fsResponse' || f.body.case === 'close',
    );
    if (first.body.case !== 'fsResponse' || first.body.value.body.case !== 'mounted') {
      throw new Error(`not mounted: ${JSON.stringify(first.body.value)}`);
    }
    return { id, mounted: first.body.value.body.value };
  };

  it('looks up, reads and writes files by inode', async () => {
    await writeFile(path.join(root, 'a.txt'), 'hello world');
    const client = new TestClient(server());
    await client.hello(['fs', 'fs.write']);
    const { id, mounted } = await mount(client);
    expect(mounted.root?.ino).toBe(1n);
    expect(mounted.maxIoBytes).toBeGreaterThan(0);

    const entry = await client.fs(id, {
      case: 'lookup',
      value: { name: Buffer.from('a.txt'), parent: 1n },
    });
    expect(entry.case).toBe('entry');
    const ino = entry.case === 'entry' ? entry.value.attr!.ino : 0n;
    expect(entry.case === 'entry' && entry.value.attr!.kind).toBe(FsFileType.REGULAR);

    const opened = await client.fs(id, { case: 'open', value: { flags: 2, ino } });
    const fh = opened.case === 'opened' ? opened.value.fh : 0n;
    const data = await client.fs(id, { case: 'read', value: { fh, ino, offset: 6n, size: 100 } });
    expect(data.case === 'data' && Buffer.from(data.value.data).toString()).toBe('world');
    expect(data.case === 'data' && data.value.eof).toBe(true);

    await client.fs(id, {
      case: 'write',
      value: { data: Buffer.from('WORLD'), fh, ino, offset: 6n },
    });
    await client.fs(id, { case: 'release', value: { fh, ino } });
    expect(await readFile(path.join(root, 'a.txt'), 'utf8')).toBe('hello WORLD');

    const again = await client.fs(id, { case: 'release', value: { fh, ino } });
    expect(again.case === 'error' && again.value.errno).toBe(Errno.EBADF);
  });

  // ROOT CAUSE:
  //
  // If the client accepted larger frames than the server, max_io_bytes
  // followed the client's limit alone, so a write request larger than the
  // server's own limit ended the session.
  //
  // The fix keeps max_io_bytes within both limits.
  it('keeps max_io_bytes within both frame limits', async () => {
    const client = new TestClient(server());
    await client.hello(['fs'], new Uint8Array([1]), 16 * 1024 * 1024);
    const { mounted } = await mount(client, undefined, true);
    expect(mounted.maxIoBytes).toBeLessThan(1024 * 1024);
  });

  it.skipIf(IS_WINDOWS)('gives two names of one file the same inode', async () => {
    await writeFile(path.join(root, 'a'), 'x');
    const client = new TestClient(server());
    await client.hello(['fs', 'fs.write', 'fs.link']);
    const { id } = await mount(client);
    const a = await client.fs(id, {
      case: 'lookup',
      value: { name: Buffer.from('a'), parent: 1n },
    });
    const ino = a.case === 'entry' ? a.value.attr!.ino : 0n;
    const b = await client.fs(id, {
      case: 'link',
      value: { ino, newName: Buffer.from('b'), newParent: 1n },
    });
    expect(b.case === 'entry' && b.value.attr!.ino).toBe(ino);
  });

  it('refuses names that leave the root', async () => {
    const client = new TestClient(server());
    await client.hello(['fs']);
    const { id } = await mount(client, undefined, true);
    for (const name of ['..', '.', 'a/b', '']) {
      const reply = await client.fs(id, {
        case: 'lookup',
        value: { name: Buffer.from(name), parent: 1n },
      });
      expect(reply.case === 'error' && reply.value.errno).toBe(Errno.EINVAL);
    }
  });

  it('answers operations that were not granted with ENOSYS', async () => {
    const client = new TestClient(server());
    await client.hello(['fs', 'fs.write']);
    const { id } = await mount(client);
    const reply = await client.fs(id, {
      case: 'symlink',
      value: { linkTarget: Buffer.from('x'), name: Buffer.from('l'), parent: 1n },
    });
    expect(reply.case === 'error' && reply.value.errno).toBe(Errno.ENOSYS);
  });

  it('pages a listing and continues a prefetch from what it did not reach', async () => {
    for (const d of ['x', 'x/y', 'x/y/z']) await mkdir(path.join(root, d));
    for (let i = 0; i < 10; i += 1) await writeFile(path.join(root, `f${i}`), '');
    const client = new TestClient(server());
    await client.hello(['fs', 'fs.prefetch-tree']);
    const { id } = await mount(client, undefined, true);

    const page = await client.fs(id, {
      case: 'readdirplus',
      value: { ino: 1n, maxEntries: 4, offset: 0n },
    });
    expect(
      page.case === 'readdirplus' && page.value.entries.map((e) => Buffer.from(e.name).toString()),
    ).toEqual(['f0', 'f1', 'f2', 'f3']);
    expect(page.case === 'readdirplus' && page.value.eof).toBe(false);

    const tree = await client.fs(id, {
      case: 'prefetchTree',
      value: { ino: 1n, maxDepth: 5, maxDirs: 2, skipNames: [] },
    });
    expect(tree.case).toBe('prefetchTree');
    if (tree.case !== 'prefetchTree') return;
    expect(tree.value.dirs.length).toBe(2);
    expect(tree.value.unvisited.length).toBe(1);
  });

  it('resumes a mount with its inodes and handles after the session drops', async () => {
    await writeFile(path.join(root, 'a'), 'kept');
    const shared = server();
    const first = new TestClient(shared);
    await first.hello(['fs', 'fs.write', 'fs.resume']);
    const { id, mounted } = await mount(first);
    expect(mounted.resumeMs).toBe(5000);
    const entry = await first.fs(id, {
      case: 'lookup',
      value: { name: Buffer.from('a'), parent: 1n },
    });
    const ino = entry.case === 'entry' ? entry.value.attr!.ino : 0n;
    const opened = await first.fs(id, { case: 'open', value: { flags: 0, ino } });
    const fh = opened.case === 'opened' ? opened.value.fh : 0n;
    first.session.transportEnded();

    const second = new TestClient(shared);
    await second.hello(['fs', 'fs.write', 'fs.resume']);
    const resumed = await mount(second, mounted.resume);
    expect(resumed.mounted.resumed).toBe(true);
    expect(resumed.mounted.generation).toBe(mounted.generation);
    const data = await second.fs(resumed.id, {
      case: 'read',
      value: { fh, ino, offset: 0n, size: 10 },
    });
    expect(data.case === 'data' && Buffer.from(data.value.data).toString()).toBe('kept');

    const third = new TestClient(shared);
    await third.hello(['fs', 'fs.write', 'fs.resume']);
    const fresh = await mount(third, mounted.resume);
    expect(fresh.mounted.resumed).toBe(false);
    const stale = await third.fs(fresh.id, { case: 'getattr', value: { ino } });
    expect(stale.case === 'error' && stale.value.errno).toBe(Errno.ESTALE);
  });

  it('answers watchControl with ENOSYS when fs.watch is not supported', async () => {
    const client = new TestClient(server());
    await client.hello(['fs', 'fs.watch']);
    const { id, mounted } = await mount(client, undefined, true);
    expect(mounted.capabilities).not.toContain('fs.watch');

    const reply = await client.fs(id, {
      case: 'watchControl',
      value: { debounceMs: 50, enabled: true },
    });
    expect(reply.case).toBe('error');
    if (reply.case === 'error') {
      expect(reply.value.errno).toBe(Errno.ENOSYS);
      expect(reply.value.message).toContain('fs.watch');
    }
  });

  it('round-trips FsWatchControl and unsolicited FsEventBatch frames', () => {
    const control = create(FsWatchControlSchema, { debounceMs: 75, enabled: true });
    const req = create(FsRequestSchema, {
      body: { case: 'watchControl', value: control },
      id: 42n,
    });
    const decodedReq = fromBinary(FsRequestSchema, toBinary(FsRequestSchema, req));
    expect(decodedReq.id).toBe(42n);
    expect(decodedReq.body.case).toBe('watchControl');
    if (decodedReq.body.case === 'watchControl') {
      expect(decodedReq.body.value.enabled).toBe(true);
      expect(decodedReq.body.value.debounceMs).toBe(75);
    }

    const batch = create(FsEventBatchSchema, {
      events: [
        create(FsEventSchema, {
          ino: 12n,
          kind: FsEventKind.RENAME,
          name: Buffer.from('b.txt'),
          oldPath: Buffer.from('a.txt'),
          parentIno: 1n,
          path: Buffer.from('b.txt'),
        }),
        create(FsEventSchema, {
          ino: 0n,
          kind: FsEventKind.OVERFLOW,
          name: new Uint8Array(),
          oldPath: new Uint8Array(),
          parentIno: 0n,
          path: new Uint8Array(),
        }),
      ],
      seq: 7n,
    });
    const resp = create(FsResponseSchema, {
      body: { case: 'fsEvents', value: batch },
      id: 0n,
    });
    const frame = create(FrameSchema, {
      body: { case: 'fsResponse', value: resp },
      stream: 1,
    });
    expect(creditedBytes(frame)).toBe(toBinary(FsResponseSchema, resp).length);
    expect(creditedBytes(frame)).toBeGreaterThan(0);

    const decoder = new FrameDecoder(() => 1024 * 1024);
    const [decodedFrame] = decoder.push(encodeFrames([frame]));
    expect(decodedFrame.stream).toBe(1);
    expect(decodedFrame.body.case).toBe('fsResponse');
    if (decodedFrame.body.case === 'fsResponse') {
      expect(decodedFrame.body.value.id).toBe(0n);
      expect(decodedFrame.body.value.body.case).toBe('fsEvents');
      if (decodedFrame.body.value.body.case === 'fsEvents') {
        expect(decodedFrame.body.value.body.value.seq).toBe(7n);
        expect(decodedFrame.body.value.body.value.events).toHaveLength(2);
        const [first, second] = decodedFrame.body.value.body.value.events;
        expect(first.kind).toBe(FsEventKind.RENAME);
        expect(Buffer.from(first.path).toString()).toBe('b.txt');
        expect(Buffer.from(first.oldPath).toString()).toBe('a.txt');
        expect(first.ino).toBe(12n);
        expect(first.parentIno).toBe(1n);
        expect(Buffer.from(first.name).toString()).toBe('b.txt');
        expect(second.kind).toBe(FsEventKind.OVERFLOW);
      }
    }
  });
});

describe('fs (native wiring)', () => {
  const createStubAddon = () => {
    const opened: { options?: NativeHostFsOptions | null; root: string }[] = [];
    let stopCount = 0;
    let pushEvent!: (batchBytes: Buffer | null) => void;
    const queue: (Buffer | null)[] = [];
    let waiter: ((value: Buffer | null) => void) | undefined;

    const enqueue = (value: Buffer | null) => {
      if (waiter) {
        const resolve = waiter;
        waiter = undefined;
        resolve(value);
      } else {
        queue.push(value);
      }
    };
    pushEvent = enqueue;

    const caps = {
      caseSensitive: true,
      compound: true,
      hardLink: true,
      locks: true,
      ownership: false,
      prefetchTree: true,
      rbepCapabilities: [
        'fs.case-sensitive',
        'fs.symlink',
        'fs.link',
        'fs.rename-replace-open',
        'fs.locks',
        'fs.compound',
        'fs.prefetch-tree',
        'fs.watch',
      ],
      renameReplaceOpen: true,
      symlink: true,
      watch: true,
    };

    const addon: NativeBoxideAddon = {
      NativeHostFs: {
        open(mountRoot: string, options?: NativeHostFsOptions | null): NativeHostFs {
          opened.push({ options, root: mountRoot });
          const readOnly = Boolean(options?.readOnly);
          let watching = false;

          const instance: NativeHostFs = {
            capabilities: () => ({ ...caps, watch: watching }),
            handleRequest: async (requestBytes: Buffer) => {
              const req = fromBinary(FsRequestSchema, requestBytes);
              switch (req.body.case) {
                case 'lookup': {
                  const name = Buffer.from(req.body.value.name).toString();
                  if (name === 'hello.txt') {
                    return Buffer.from(
                      toBinary(
                        FsResponseSchema,
                        create(FsResponseSchema, {
                          body: {
                            case: 'entry',
                            value: {
                              attr: { ino: 42n, kind: FsFileType.REGULAR, size: 5n },
                              generation: 1n,
                            },
                          },
                          id: req.id,
                        }),
                      ),
                    );
                  }
                  return Buffer.from(
                    toBinary(
                      FsResponseSchema,
                      create(FsResponseSchema, {
                        body: { case: 'error', value: { errno: Errno.ENOENT, message: 'not found' } },
                        id: req.id,
                      }),
                    ),
                  );
                }
                case 'open': {
                  return Buffer.from(
                    toBinary(
                      FsResponseSchema,
                      create(FsResponseSchema, {
                        body: { case: 'opened', value: { fh: 7n, openFlags: 0 } },
                        id: req.id,
                      }),
                    ),
                  );
                }
                case 'read': {
                  return Buffer.from(
                    toBinary(
                      FsResponseSchema,
                      create(FsResponseSchema, {
                        body: { case: 'data', value: { data: Buffer.from('hello'), eof: true } },
                        id: req.id,
                      }),
                    ),
                  );
                }
                case 'watchControl': {
                  return Buffer.from(
                    toBinary(
                      FsResponseSchema,
                      create(FsResponseSchema, {
                        body: watching
                          ? { case: 'ok', value: {} }
                          : {
                              case: 'error',
                              value: { errno: Errno.ENOSYS, message: 'fs.watch is not active' },
                            },
                        id: req.id,
                      }),
                    ),
                  );
                }
                default: {
                  return Buffer.from(
                    toBinary(
                      FsResponseSchema,
                      create(FsResponseSchema, {
                        body: { case: 'error', value: { errno: Errno.ENOSYS, message: 'unsupported' } },
                        id: req.id,
                      }),
                    ),
                  );
                }
              }
            },
            handleRequestSync: () => {
              throw new Error('handleRequestSync should not be called by async stream');
            },
            isCaseSensitive: () => true,
            isReadOnly: () => readOnly,
            isWatching: () => watching,
            mountedReply: () =>
              Buffer.from(
                toBinary(
                  FsMountedSchema,
                  create(FsMountedSchema, {
                    capabilities: watching
                      ? caps.rbepCapabilities
                      : caps.rbepCapabilities.filter((c) => c !== 'fs.watch'),
                    generation: 1n,
                    lockMode: FsLockMode.LOCAL,
                    maxIoBytes: 512 * 1024,
                    readOnly,
                    root: { ino: 1n, kind: FsFileType.DIRECTORY },
                  }),
                ),
              ),
            nextWatchEvent: () => {
              if (!watching && queue.length === 0) return Promise.resolve(null);
              if (queue.length > 0) return Promise.resolve(queue.shift() ?? null);
              return new Promise<Buffer | null>((resolve) => {
                waiter = resolve;
              });
            },
            root: () => mountRoot,
            startWatch: async () => {
              if (readOnly) return false;
              watching = true;
              return true;
            },
            stopWatch: () => {
              if (watching) {
                watching = false;
                stopCount += 1;
                enqueue(null);
              }
            },
          };
          return instance;
        },
      },
      fsCapabilities: () => caps,
      isPathCaseSensitive: () => true,
      resolveRoot: (_allowed, req) => req,
    };

    return { addon, getStopCount: () => stopCount, opened, pushEvent };
  };

  it('advertises fs.watch, serves lookup/open/read, handles watchControl, and streams FsEventBatch', async () => {
    const stub = createStubAddon();
    const client = new TestClient(server({ exclude: ['.env'], native: stub.addon }));
    const welcome = await client.hello(['fs', 'fs.write', 'fs.watch']);
    expect(welcome.capabilities).toContain('fs.watch');

    const id = client.open({
      case: 'open',
      value: {
        kind: {
          case: 'fs',
          value: { readOnly: false, resume: new Uint8Array(), root: Buffer.from('') },
        },
      },
    });
    const first = await client.until(id, (f) => f.body.case === 'fsResponse');
    expect(first.body.case === 'fsResponse' && first.body.value.body.case).toBe('mounted');
    if (first.body.case === 'fsResponse' && first.body.value.body.case === 'mounted') {
      expect(first.body.value.body.value.capabilities).toContain('fs.watch');
    }
    expect(stub.opened[0]?.options?.exclude).toEqual(['.env']);

    const entry = await client.fs(id, {
      case: 'lookup',
      value: { name: Buffer.from('hello.txt'), parent: 1n },
    });
    expect(entry.case === 'entry' && entry.value.attr?.ino).toBe(42n);

    const opened = await client.fs(id, { case: 'open', value: { flags: 0, ino: 42n } });
    expect(opened.case === 'opened' && opened.value.fh).toBe(7n);

    const read = await client.fs(id, { case: 'read', value: { fh: 7n, ino: 42n, offset: 0n, size: 16 } });
    expect(read.case === 'data' && Buffer.from(read.value.data).toString()).toBe('hello');

    const ctrl = await client.fs(id, {
      case: 'watchControl',
      value: { debounceMs: 50, enabled: true },
    });
    expect(ctrl.case).toBe('ok');

    // Push an unsolicited FsEventBatch from the native watcher.
    const eventResp = create(FsResponseSchema, {
      body: {
        case: 'fsEvents',
        value: create(FsEventBatchSchema, {
          events: [
            create(FsEventSchema, {
              ino: 42n,
              kind: FsEventKind.WRITE,
              name: Buffer.from('hello.txt'),
              oldPath: new Uint8Array(),
              parentIno: 1n,
              path: Buffer.from('hello.txt'),
            }),
          ],
          seq: 1n,
        }),
      },
      id: 0n,
    });
    stub.pushEvent(Buffer.from(toBinary(FsResponseSchema, eventResp)));

    const evFrame = await client.until(
      id,
      (f) => f.body.case === 'fsResponse' && f.body.value.body.case === 'fsEvents',
    );
    expect(evFrame.body.case === 'fsResponse' && evFrame.body.value.id).toBe(0n);
    if (evFrame.body.case === 'fsResponse' && evFrame.body.value.body.case === 'fsEvents') {
      expect(evFrame.body.value.body.value.seq).toBe(1n);
      expect(Buffer.from(evFrame.body.value.body.value.events[0].path).toString()).toBe('hello.txt');
    }

    client.session.transportEnded();
    expect(stub.getStopCount()).toBe(1);
  });

  it('omits fs.watch and returns ENOSYS for watchControl on read-only native mounts', async () => {
    const stub = createStubAddon();
    const client = new TestClient(server({ native: stub.addon }));
    await client.hello(['fs', 'fs.watch']);

    const id = client.open({
      case: 'open',
      value: {
        kind: {
          case: 'fs',
          value: { readOnly: true, resume: new Uint8Array(), root: Buffer.from('') },
        },
      },
    });
    const first = await client.until(id, (f) => f.body.case === 'fsResponse');
    if (first.body.case === 'fsResponse' && first.body.value.body.case === 'mounted') {
      expect(first.body.value.body.value.capabilities).not.toContain('fs.watch');
    }

    const ctrl = await client.fs(id, {
      case: 'watchControl',
      value: { debounceMs: 50, enabled: true },
    });
    expect(ctrl.case === 'error' && ctrl.value.errno).toBe(Errno.ENOSYS);
  });
});

describe.runIf(NATIVE_ADDON !== undefined)('fs (native addon)', () => {
  it('auto-enables NativeHostFs, advertises fs.watch, serves lookup/open/read, handles watchControl, and streams real OS watch events', async () => {
    const trackedPath = path.join(root, 'tracked.txt');
    await writeFile(trackedPath, 'initial-payload');
    await writeFile(path.join(root, 'secret.env'), 'TOKEN=123');

    // Omit `native` to verify ExecutorServer auto-loads the native addon by default.
    const nativeServer = new ExecutorServer({
      checkToken: (token) => token.length === 1 && token[0] === 1,
      exec: { termGraceMs: 100 },
      fs: {
        exclude: ['secret.env'],
        resolveRoot: (bytes) => path.join(root, Buffer.from(bytes).toString()),
        resumeMs: 5000,
      },
      implementation: { name: 'test-native-server', version: '0' },
    });

    const client = new TestClient(nativeServer);
    const welcome = await client.hello(['fs', 'fs.write', 'fs.watch']);
    expect(welcome.capabilities).toContain('fs.watch');

    const id = client.open({
      case: 'open',
      value: {
        kind: {
          case: 'fs',
          value: { readOnly: false, resume: new Uint8Array(), root: Buffer.from('') },
        },
      },
    });
    const mountedFrame = await client.until(id, (f) => f.body.case === 'fsResponse');
    expect(mountedFrame.body.case === 'fsResponse' && mountedFrame.body.value.body.case).toBe(
      'mounted',
    );
    if (
      mountedFrame.body.case === 'fsResponse' &&
      mountedFrame.body.value.body.case === 'mounted'
    ) {
      expect(mountedFrame.body.value.body.value.capabilities).toContain('fs.watch');
    }

    // Excluded path returns ENOENT.
    const excluded = await client.fs(id, {
      case: 'lookup',
      value: { name: Buffer.from('secret.env'), parent: 1n },
    });
    expect(excluded.case === 'error' && excluded.value.errno).toBe(Errno.ENOENT);

    // Lookup, open, and read tracked.txt.
    const entry = await client.fs(id, {
      case: 'lookup',
      value: { name: Buffer.from('tracked.txt'), parent: 1n },
    });
    expect(entry.case).toBe('entry');
    const ino = entry.case === 'entry' ? entry.value.attr!.ino : 0n;

    const opened = await client.fs(id, { case: 'open', value: { flags: 0, ino } });
    expect(opened.case).toBe('opened');
    const fh = opened.case === 'opened' ? opened.value.fh : 0n;

    const data = await client.fs(id, { case: 'read', value: { fh, ino, offset: 0n, size: 64 } });
    expect(data.case === 'data' && Buffer.from(data.value.data).toString()).toBe('initial-payload');
    await client.fs(id, { case: 'release', value: { fh, ino } });

    // watchControl succeeds instead of returning ENOSYS.
    const ctrl = await client.fs(id, {
      case: 'watchControl',
      value: { debounceMs: 25, enabled: true },
    });
    expect(ctrl.case).toBe('ok');

    // Allow the OS watcher to arm, then perform an external host write.
    await new Promise((r) => setTimeout(r, 80));
    await writeFile(trackedPath, 'updated-externally');

    const eventFrame = await client.until(
      id,
      (f) =>
        f.body.case === 'fsResponse' &&
        f.body.value.body.case === 'fsEvents' &&
        f.body.value.body.value.events.some(
          (ev) => Buffer.from(ev.path).toString() === 'tracked.txt',
        ),
      5000,
    );
    expect(eventFrame.body.case === 'fsResponse' && eventFrame.body.value.id).toBe(0n);
    if (
      eventFrame.body.case === 'fsResponse' &&
      eventFrame.body.value.body.case === 'fsEvents'
    ) {
      const ev = eventFrame.body.value.body.value.events.find(
        (e) => Buffer.from(e.path).toString() === 'tracked.txt',
      );
      expect(ev?.ino).toBe(ino);
      expect(ev?.parentIno).toBe(1n);
    }

    client.session.transportEnded();
  });
});
