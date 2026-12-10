import { mkdtempSync, realpathSync, rmSync, symlinkSync } from 'node:fs';
import os from 'node:os';
import path from 'node:path';

import { describe, expect, it } from 'vitest';

import {
  ClientSession,
  createRootResolver,
  ExecutorServer,
  Refusal,
  signalToExitCode,
  StatusCode,
} from '../index';

const IS_WINDOWS = process.platform === 'win32';

const createPair = (tmp: string) => {
  const token = new Uint8Array([0xde, 0xad, 0xbe, 0xef]);
  const server = new ExecutorServer({
    checkToken: (got) => Buffer.from(got).equals(Buffer.from(token)),
    exec: { termGraceMs: 500 },
    fs: { resolveRoot: createRootResolver([tmp]), resumeMs: 0 },
    implementation: { name: 'test-server', version: '1.0' },
  });

  let clientEnded = false;
  let serverEnded = false;
  const peer: { client?: ClientSession; server?: ReturnType<ExecutorServer['session']> } = {};
  peer.server = server.session({
    end: () => {
      serverEnded = true;
      peer.client?.transportEnded();
    },
    write: (bytes) => {
      // Simulate WebSocket binary message delivery
      queueMicrotask(() => peer.client?.message(bytes));
    },
  });
  const clientSession = new ClientSession({
    capabilities: ['exec', 'exec.pgroup', 'exec.signals.posix', 'fs'],
    end: () => {
      clientEnded = true;
      peer.server?.transportEnded();
    },
    implementation: { name: 'test-client', version: '1.0' },
    token,
    write: (bytes) => {
      queueMicrotask(() => peer.server?.message(bytes));
    },
  });
  peer.client = clientSession;

  return {
    clientSession,
    isClientEnded: () => clientEnded,
    isServerEnded: () => serverEnded,
  };
};

describe('ClientSession and hardening', () => {
  it('runs a command over the WebSocket message binding with stdin and exit code', async () => {
    const tmp = mkdtempSync(path.join(os.tmpdir(), 'rbep-client-'));
    try {
      const { clientSession, isClientEnded, isServerEnded } = createPair(tmp);
      const welcome = await clientSession.connect();
      expect(welcome.version?.major).toBe(1);
      expect(welcome.capabilities).toContain('exec');

      let stdout = '';
      let exitCode: number | undefined;
      const done = new Promise<void>((resolve) => {
        const handle = clientSession.openExec(
          {
            argv: [
              process.execPath,
              '-e',
              'let s=""; process.stdin.on("data",d=>s+=d); process.stdin.on("end",()=>console.log("got:"+s.trim()));',
            ],
            clearEnv: false,
            cwd: tmp,
            env: {},
            noStdin: false,
          },
          {
            onClose: () => resolve(),
            onOutput: (out) => {
              if (out.body.case === 'stdout') {
                stdout += Buffer.from(out.body.value).toString();
              } else if (out.body.case === 'exited' && out.body.value.status.case === 'code') {
                exitCode = out.body.value.status.value;
              }
            },
          },
        );
        void handle.sendStdin(Buffer.from('hello-rbep\n')).then(() => handle.sendStdinEof());
      });

      await done;
      expect(stdout.trim()).toBe('got:hello-rbep');
      expect(exitCode).toBe(0);

      clientSession.close(StatusCode.OK, 'done');
      expect(isClientEnded()).toBe(true);
      expect(isServerEnded()).toBe(true);
    } finally {
      rmSync(tmp, { force: true, recursive: true });
    }
  });

  it('splits oversized stdin and ensures stdinEof never overtakes credit-blocked stdin', async () => {
    const tmp = mkdtempSync(path.join(os.tmpdir(), 'rbep-stdin-order-'));
    try {
      const { clientSession } = createPair(tmp);
      await clientSession.connect();

      // 2.5 MiB exceeds the 1 MiB frame limit and the 1 MiB initial stream credit,
      // so sendStdin must split into chunks and wait for credit. Calling sendStdinEof()
      // immediately without awaiting sendStdin must still deliver EOF after all bytes.
      const payloadSize = 2 * 1024 * 1024 + 512 * 1024;
      const payload = Buffer.alloc(payloadSize, 0x61);

      let reportedSize = '';
      let exitCode: number | undefined;
      const done = new Promise<void>((resolve) => {
        const handle = clientSession.openExec(
          {
            argv: [
              process.execPath,
              '-e',
              'let n=0; process.stdin.on("data",d=>n+=d.length); process.stdin.on("end",()=>console.log(String(n)));',
            ],
            clearEnv: false,
            cwd: tmp,
            env: {},
            noStdin: false,
          },
          {
            onClose: () => resolve(),
            onOutput: (out) => {
              if (out.body.case === 'stdout') {
                reportedSize += Buffer.from(out.body.value).toString();
              } else if (out.body.case === 'exited' && out.body.value.status.case === 'code') {
                exitCode = out.body.value.status.value;
              }
            },
          },
        );
        // Intentionally fire-and-forget in sequence without awaiting between calls.
        void handle.sendStdin(payload);
        void handle.sendStdinEof();
      });

      await done;
      expect(exitCode).toBe(0);
      expect(Number(reportedSize.trim())).toBe(payloadSize);
      clientSession.close(StatusCode.OK, 'done');
    } finally {
      rmSync(tmp, { force: true, recursive: true });
    }
  });

  it('preserves strict order and defers credit replenishment for async onOutput', async () => {
    const tmp = mkdtempSync(path.join(os.tmpdir(), 'rbep-async-out-'));
    try {
      const { clientSession } = createPair(tmp);
      await clientSession.connect();

      const chunks: string[] = [];
      let closed = false;
      const done = new Promise<void>((resolve) => {
        clientSession.openExec(
          {
            argv: [
              process.execPath,
              '-e',
              'for (let i = 0; i < 5; i++) process.stdout.write("chunk-" + i + "\\n");',
            ],
            clearEnv: false,
            cwd: tmp,
            env: {},
            noStdin: true,
          },
          {
            onClose: () => {
              closed = true;
              resolve();
            },
            onOutput: async (out) => {
              await new Promise((r) => setTimeout(r, 10));
              if (out.body.case === 'stdout') {
                expect(closed).toBe(false);
                chunks.push(Buffer.from(out.body.value).toString());
              }
            },
          },
        );
      });

      await done;
      expect(chunks.join('')).toBe('chunk-0\nchunk-1\nchunk-2\nchunk-3\nchunk-4\n');
      clientSession.close(StatusCode.OK, 'done');
    } finally {
      rmSync(tmp, { force: true, recursive: true });
    }
  });

  it('supports interactive programmatic stdio via client.exec() Web Streams', async () => {
    const tmp = mkdtempSync(path.join(os.tmpdir(), 'rbep-exec-proc-'));
    try {
      const { clientSession } = createPair(tmp);
      await clientSession.connect();

      const script = [
        'process.stdout.write("READY\\n");',
        'process.stdin.setEncoding("utf8");',
        'let buf = "";',
        'process.stdin.on("data", (d) => {',
        '  buf += d;',
        '  if (buf.includes("\\n")) {',
        '    const line = buf.trim();',
        '    process.stdout.write("ECHO:" + line + "\\n");',
        '    process.stderr.write("ERR:" + line + "\\n");',
        '    process.exit(0);',
        '  }',
        '});',
      ].join(' ');

      const proc = clientSession.exec([process.execPath, '-e', script], { cwd: tmp });
      const info = await proc.started;
      expect(info.pid).toBeGreaterThan(0n);

      const decoder = new TextDecoder();
      const stdoutReader = proc.stdout.getReader();
      let seen = '';
      while (!seen.includes('READY\n')) {
        const { done, value } = await stdoutReader.read();
        if (done) break;
        seen += decoder.decode(value, { stream: true });
      }
      expect(seen).toContain('READY\n');

      await proc.write('confirm-yes\n');

      while (true) {
        const { done, value } = await stdoutReader.read();
        if (done) break;
        seen += decoder.decode(value, { stream: true });
      }

      let stderrText = '';
      const stderrReader = proc.stderr.getReader();
      while (true) {
        const { done, value } = await stderrReader.read();
        if (done) break;
        stderrText += decoder.decode(value, { stream: true });
      }

      const status = await proc.exited;
      expect(status).toEqual({ code: 0 });
      expect(seen).toContain('ECHO:confirm-yes\n');
      expect(stderrText).toBe('ERR:confirm-yes\n');
      clientSession.close(StatusCode.OK, 'done');
    } finally {
      rmSync(tmp, { force: true, recursive: true });
    }
  });

  it('maps POSIX signal names to conventional exit codes', () => {
    expect(signalToExitCode('HUP')).toBe(129);
    expect(signalToExitCode('INT')).toBe(130);
    expect(signalToExitCode('KILL')).toBe(137);
    expect(signalToExitCode('TERM')).toBe(143);
    expect(signalToExitCode('SIGTERM')).toBe(143);
    expect(signalToExitCode('term')).toBe(143);
    expect(signalToExitCode('NOSUCH')).toBe(128);
    expect(signalToExitCode('')).toBe(128);
  });

  it.skipIf(IS_WINDOWS)('rejects symlink escapes in createRootResolver', () => {
    const allowed = mkdtempSync(path.join(os.tmpdir(), 'rbep-allowed-'));
    const outside = mkdtempSync(path.join(os.tmpdir(), 'rbep-outside-'));
    try {
      const link = path.join(allowed, 'escape');
      symlinkSync(outside, link);
      const resolveRoot = createRootResolver([allowed]);

      expect(resolveRoot(Buffer.from(allowed))).toBe(realpathSync(allowed));
      expect(() => resolveRoot(Buffer.from(link))).toThrow(Refusal);
    } finally {
      rmSync(allowed, { force: true, recursive: true });
      rmSync(outside, { force: true, recursive: true });
    }
  });

  it('handles empty allowedRoots and filesystem roots in createRootResolver', () => {
    const emptyResolver = createRootResolver([]);
    expect(() => emptyResolver(Buffer.from(''))).toThrow(Refusal);
    try {
      emptyResolver(Buffer.from(''));
    } catch (error) {
      expect(error).toBeInstanceOf(Refusal);
      expect((error as Refusal).code).toBe(StatusCode.PERMISSION);
    }

    const fsRoot = path.parse(os.tmpdir()).root;
    const rootResolver = createRootResolver([fsRoot]);
    expect(rootResolver(Buffer.from(os.tmpdir()))).toBe(realpathSync(os.tmpdir()));
  });
});
