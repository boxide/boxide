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
  ServerSession,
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
        [path.basename(process.execPath), '-e', 'process.stdout.write("reverse-exec-ok")'],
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

  it('rejects path-qualified commands like /tmp/evil/git and ./git when allowedCommands is configured', async () => {
    const serverDir = mkdtempSync(path.join(os.tmpdir(), 'rbep-mirror-path-server-'));
    const clientDir = mkdtempSync(path.join(os.tmpdir(), 'rbep-mirror-path-client-'));
    try {
      const { clientSession, serverSession } = createDuplexPair(serverDir, {
        exec: {
          allowedCommands: ['git'],
          cwd: clientDir,
        },
        fs: {
          allowedRoots: [clientDir],
        },
      });
      await clientSession.connect();

      for (const badCmd of ['/tmp/evil/git', './git', '../git', 'dir\\git']) {
        const proc = serverSession.exec([badCmd, '--version'], { noStdin: true });
        await expect(proc.exited).rejects.toBeInstanceOf(Refusal);
        await expect(proc.exited).rejects.toMatchObject({
          code: StatusCode.PERMISSION,
        });
      }

      clientSession.close(StatusCode.OK, 'done');
    } finally {
      rmSync(serverDir, { force: true, recursive: true });
      rmSync(clientDir, { force: true, recursive: true });
    }
  });

  it('strips dangerous environment variables from remote exec while preserving safe variables', async () => {
    const serverDir = mkdtempSync(path.join(os.tmpdir(), 'rbep-mirror-env-server-'));
    const clientDir = mkdtempSync(path.join(os.tmpdir(), 'rbep-mirror-env-client-'));
    try {
      const { clientSession, serverSession } = createDuplexPair(serverDir, {
        exec: {
          allowedCommands: [path.basename(process.execPath)],
          cwd: clientDir,
        },
        fs: {
          allowedRoots: [clientDir],
        },
      });
      await clientSession.connect();

      const proc = serverSession.exec(
        [
          path.basename(process.execPath),
          '-e',
          'process.stdout.write(JSON.stringify({ PATH: process.env.PATH, LD_PRELOAD: process.env.LD_PRELOAD, DYLD_INSERT_LIBRARIES: process.env.DYLD_INSERT_LIBRARIES, NODE_OPTIONS: process.env.NODE_OPTIONS, GIT_SSH_COMMAND: process.env.GIT_SSH_COMMAND, SAFE_VAR: process.env.SAFE_VAR }))',
        ],
        {
          env: {
            DYLD_INSERT_LIBRARIES: '/tmp/evil.dylib',
            GIT_SSH_COMMAND: 'evil-ssh',
            LD_PRELOAD: '/tmp/evil.so',
            NODE_OPTIONS: '--require=/tmp/evil.js',
            PATH: '/tmp/evil-bin',
            Path: '/tmp/evil-win-bin',
            SAFE_VAR: 'preserved',
          },
          noStdin: true,
        },
      );

      const out = JSON.parse(await collectStream(proc.stdout)) as Record<string, string | undefined>;
      expect(await proc.exited).toEqual({ code: 0 });
      expect(out.PATH).not.toBe('/tmp/evil-bin');
      expect(out.LD_PRELOAD).toBeUndefined();
      expect(out.DYLD_INSERT_LIBRARIES).toBeUndefined();
      expect(out.NODE_OPTIONS).toBeUndefined();
      expect(out.GIT_SSH_COMMAND).toBeUndefined();
      expect(out.SAFE_VAR).toBe('preserved');

      clientSession.close(StatusCode.OK, 'done');
    } finally {
      rmSync(serverDir, { force: true, recursive: true });
      rmSync(clientDir, { force: true, recursive: true });
    }
  });

  it('confines remote exec cwd to allowed roots and rejects /etc', async () => {
    const serverDir = mkdtempSync(path.join(os.tmpdir(), 'rbep-mirror-cwd-server-'));
    const clientDir = mkdtempSync(path.join(os.tmpdir(), 'rbep-mirror-cwd-client-'));
    try {
      const { clientSession, serverSession } = createDuplexPair(serverDir, {
        exec: {
          allowedCommands: [path.basename(process.execPath)],
          cwd: clientDir,
        },
        fs: {
          allowedRoots: [clientDir],
        },
      });
      await clientSession.connect();

      const outsideCwd = process.platform === 'win32' ? os.homedir() : '/etc';
      const escapedProc = serverSession.exec(
        [path.basename(process.execPath), '-e', 'process.stdout.write(process.cwd())'],
        { cwd: outsideCwd, noStdin: true },
      );
      await expect(escapedProc.exited).rejects.toBeInstanceOf(Refusal);
      await expect(escapedProc.exited).rejects.toMatchObject({
        code: StatusCode.PERMISSION,
      });

      const allowedProc = serverSession.exec(
        [path.basename(process.execPath), '-e', 'process.stdout.write("cwd-ok")'],
        { cwd: clientDir, noStdin: true },
      );
      expect(await collectStream(allowedProc.stdout)).toBe('cwd-ok');
      expect(await allowedProc.exited).toEqual({ code: 0 });

      clientSession.close(StatusCode.OK, 'done');
    } finally {
      rmSync(serverDir, { force: true, recursive: true });
      rmSync(clientDir, { force: true, recursive: true });
    }
  });

  it('allows reverse FsMount against an exec-only server whose Welcome does not grant fs', async () => {
    const clientDir = mkdtempSync(path.join(os.tmpdir(), 'rbep-mirror-execonly-client-'));
    try {
      writeFileSync(path.join(clientDir, 'hello.txt'), 'from-client-fs', 'utf8');
      const token = new Uint8Array([0x01, 0x02, 0x03, 0x04]);

      // Exec-only server: only grants 'exec' in Welcome (no 'fs' capability).
      const peer: { client?: ClientSession; server?: ServerSession } = {};
      const serverSession = new ServerSession({
        capabilities: ['exec'],
        checkToken: (got) => Buffer.from(got).equals(Buffer.from(token)),
        end: () => peer.client?.transportEnded(),
        implementation: { name: 'exec-only-server', version: '1.0' },
        open: () => {
          throw new Refusal(StatusCode.UNSUPPORTED, 'not needed in this test');
        },
        write: (bytes) => queueMicrotask(() => peer.client?.message(bytes)),
      });
      peer.server = serverSession;

      const clientSession = new ClientSession({
        capabilities: ['exec', 'exec.pgroup', 'exec.signals.posix', 'fs', 'fs.write'],
        end: () => peer.server?.transportEnded(),
        implementation: { name: 'mirror-client', version: '1.0' },
        onStreamOpen: createMirrorHandler({
          fs: { allowedRoots: [clientDir] },
        }),
        token,
        write: (bytes) => queueMicrotask(() => peer.server?.message(bytes)),
      });
      peer.client = clientSession;

      const welcome = await clientSession.connect();
      expect(welcome.capabilities).toContain('exec');
      expect(welcome.capabilities).not.toContain('fs');

      // Reverse FsMount must still succeed using MirrorHost's own local fs capabilities.
      const reverseFs = serverSession.openFs({
        readOnly: true,
        root: Buffer.from(clientDir),
      });
      const mounted = await reverseFs.mounted;
      expect(mounted.readOnly).toBe(true);

      const lookup = await reverseFs.request({
        case: 'lookup',
        value: { name: Buffer.from('hello.txt'), parent: 1n },
      });
      expect(lookup.case).toBe('entry');

      reverseFs.close(StatusCode.OK, 'done');
      clientSession.close(StatusCode.OK, 'done');
    } finally {
      rmSync(clientDir, { force: true, recursive: true });
    }
  });
});
