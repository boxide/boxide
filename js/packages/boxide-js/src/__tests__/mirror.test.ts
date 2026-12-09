import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import os from 'node:os';
import path from 'node:path';

import { describe, expect, it } from 'vitest';

import {
  ClientSession,
  createMirrorHandler,
  createRootResolver,
  ExecutorServer,
  FsFileType,
  type MirrorOptions,
  Refusal,
  type ServerSession,
  StatusCode,
} from '../index';

const collectStream = async (stream: ReadableStream<Uint8Array>): Promise<string> => {
  const reader = stream.getReader();
  const chunks: Uint8Array[] = [];
  for (;;) {
    const { done, value } = await reader.read();
    if (done) break;
    chunks.push(value);
  }
  return Buffer.concat(chunks).toString('utf8');
};

const createDuplexPair = (serverRoot: string, mirror?: MirrorOptions) => {
  const token = new Uint8Array([0xba, 0xbe, 0xca, 0xfe]);
  const executor = new ExecutorServer({
    checkToken: (got) => Buffer.from(got).equals(Buffer.from(token)),
    exec: { termGraceMs: 500 },
    fs: { resolveRoot: createRootResolver([serverRoot]), resumeMs: 0 },
    implementation: { name: 'test-server', version: '1.0' },
  });

  const peer: { client?: ClientSession; server?: ServerSession } = {};
  const serverSession = executor.session({
    end: () => {
      peer.client?.transportEnded();
    },
    write: (bytes) => {
      queueMicrotask(() => peer.client?.message(bytes));
    },
  });
  peer.server = serverSession;

  const clientSession = new ClientSession({
    capabilities: ['exec', 'exec.pgroup', 'exec.signals.posix', 'fs', 'fs.write'],
    end: () => {
      peer.server?.transportEnded();
    },
    implementation: { name: 'test-client', version: '1.0' },
    onStreamOpen: mirror ? createMirrorHandler(mirror) : undefined,
    token,
    write: (bytes) => {
      queueMicrotask(() => peer.server?.message(bytes));
    },
  });
  peer.client = clientSession;

  return { clientSession, serverSession };
};

describe('Bidirectional RBEP StreamOpen & MirrorHost', () => {
  it('multiplexes forward exec with concurrent reverse fs mount, allowed reverse exec, and rejected disallowed reverse exec on one session', async () => {
    const serverDir = mkdtempSync(path.join(os.tmpdir(), 'rbep-mirror-server-'));
    const clientDir = mkdtempSync(path.join(os.tmpdir(), 'rbep-mirror-client-'));
    try {
      const sampleContent = 'hello from mirrored local fs!\n';
      writeFileSync(path.join(clientDir, 'greeting.txt'), sampleContent, 'utf8');

      const { clientSession, serverSession } = createDuplexPair(serverDir, {
        exec: {
          allowedCommands: [path.basename(process.execPath)],
          cwd: clientDir,
        },
        fs: {
          allowedRoots: [clientDir],
        },
      });

      const welcome = await clientSession.connect();
      expect(welcome.capabilities).toContain('exec');
      expect(welcome.capabilities).toContain('fs');
      expect(serverSession.isWelcomed).toBe(true);

      // 1. Forward exec from client -> server (odd stream 1)
      const forwardProc = clientSession.exec(
        [process.execPath, '-e', 'process.stdout.write("forward-ok")'],
        { cwd: serverDir, noStdin: true },
      );
      expect(forwardProc.id).toBe(1);

      // 2. Concurrently, server reverse-opens FsMount on client's mirrored dir (even stream 2)
      const reverseFs = serverSession.openFs({
        readOnly: true,
        root: Buffer.from(clientDir),
      });
      expect(reverseFs.id).toBe(2);

      // 3. Concurrently, server reverse-opens ExecStart for an allowed command (even stream 4)
      const reverseAllowedProc = serverSession.exec(
        [process.execPath, '-e', 'process.stdout.write("reverse-exec-ok")'],
        { noStdin: true },
      );
      expect(reverseAllowedProc.id).toBe(4);

      // 4. Server reverse-opens ExecStart for a disallowed command (even stream 6)
      const disallowedClose = new Promise<{ code: StatusCode; message: string }>((resolve) => {
        const handle = serverSession.openExec(
          {
            argv: ['sh', '-c', 'echo should-not-run'],
            clearEnv: false,
            cwd: clientDir,
            env: {},
            noStdin: true,
          },
          {
            onClose: (reason) => resolve(reason),
            onOutput: () => {},
          },
        );
        expect(handle.id).toBe(6);
      });

      const [forwardStdout, forwardExit, reverseFsRead, reverseStdout, reverseExit, disallowed] =
        await Promise.all([
          collectStream(forwardProc.stdout),
          forwardProc.exited,
          (async () => {
            const mounted = await reverseFs.mounted;
            expect(mounted.readOnly).toBe(true);
            const lookup = await reverseFs.request({
              case: 'lookup',
              value: { name: Buffer.from('greeting.txt'), parent: 1n },
            });
            expect(lookup.case).toBe('entry');
            if (lookup.case !== 'entry' || !lookup.value.attr) {
              throw new Error('expected entry');
            }
            expect(lookup.value.attr.kind).toBe(FsFileType.REGULAR);
            const ino = lookup.value.attr.ino;

            const opened = await reverseFs.request({
              case: 'open',
              value: { flags: 0, ino },
            });
            expect(opened.case).toBe('opened');
            if (opened.case !== 'opened') throw new Error('expected opened');
            const fh = opened.value.fh;

            const read = await reverseFs.request({
              case: 'read',
              value: { fh, ino, offset: 0n, size: 1024 },
            });
            expect(read.case).toBe('data');
            if (read.case !== 'data') throw new Error('expected data');

            await reverseFs.request({
              case: 'release',
              value: { fh, ino },
            });
            reverseFs.close(StatusCode.OK, 'done');
            return Buffer.from(read.value.data).toString('utf8');
          })(),
          collectStream(reverseAllowedProc.stdout),
          reverseAllowedProc.exited,
          disallowedClose,
        ]);

      expect(forwardStdout).toBe('forward-ok');
      expect(forwardExit).toEqual({ code: 0 });
      expect(reverseFsRead).toBe(sampleContent);
      expect(reverseStdout).toBe('reverse-exec-ok');
      expect(reverseExit).toEqual({ code: 0 });
      expect(disallowed.code).toBe(StatusCode.PERMISSION);

      clientSession.close(StatusCode.OK, 'done');
    } finally {
      rmSync(serverDir, { force: true, recursive: true });
      rmSync(clientDir, { force: true, recursive: true });
    }
  });

  it('enforces readOnly on mirrored fs and rejects empty argv on mirrored exec', async () => {
    const serverDir = mkdtempSync(path.join(os.tmpdir(), 'rbep-mirror-ro-server-'));
    const clientDir = mkdtempSync(path.join(os.tmpdir(), 'rbep-mirror-ro-client-'));
    try {
      const { clientSession, serverSession } = createDuplexPair(serverDir, {
        exec: {
          allowedCommands: [path.basename(process.execPath)],
        },
        fs: {
          allowedRoots: [clientDir],
          readOnly: true,
        },
      });
      await clientSession.connect();

      const writableFs = serverSession.openFs({
        readOnly: false,
        root: Buffer.from(clientDir),
      });
      await expect(writableFs.mounted).rejects.toMatchObject({
        code: StatusCode.PERMISSION,
      });

      const emptyArgvProc = serverSession.exec([], { cwd: clientDir, noStdin: true });
      await expect(emptyArgvProc.exited).rejects.toBeInstanceOf(Refusal);
      await expect(emptyArgvProc.exited).rejects.toMatchObject({
        code: StatusCode.PERMISSION,
      });

      clientSession.close(StatusCode.OK, 'done');
    } finally {
      rmSync(serverDir, { force: true, recursive: true });
      rmSync(clientDir, { force: true, recursive: true });
    }
  });

  it('refuses reverse streams with UNSUPPORTED when ClientSession has no onStreamOpen handler', async () => {
    const serverDir = mkdtempSync(path.join(os.tmpdir(), 'rbep-no-mirror-'));
    try {
      const { clientSession, serverSession } = createDuplexPair(serverDir);
      await clientSession.connect();

      const reverseFs = serverSession.openFs({
        readOnly: true,
        root: Buffer.from(serverDir),
      });
      await expect(reverseFs.mounted).rejects.toMatchObject({
        code: StatusCode.UNSUPPORTED,
      });

      // Session remains healthy for forward streams afterwards.
      const proc = clientSession.exec([process.execPath, '-e', 'process.stdout.write("alive")'], {
        cwd: serverDir,
        noStdin: true,
      });
      expect(await collectStream(proc.stdout)).toBe('alive');
      expect(await proc.exited).toEqual({ code: 0 });

      clientSession.close(StatusCode.OK, 'done');
    } finally {
      rmSync(serverDir, { force: true, recursive: true });
    }
  });
});
