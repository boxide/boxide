import { mkdtempSync, rmSync } from 'node:fs';
import os from 'node:os';

import { delay } from 'es-toolkit';
import { join } from 'pathe';
import { describe, expect, it, vi } from 'vitest';

import {
  ClientSession,
  createRootResolver,
  type ExecHostOptions,
  ExecutorServer,
  SessionClosed,
} from '../index';

const encoder = new TextEncoder();
const decoder = new TextDecoder();

const readStream = async (stream: ReadableStream<Uint8Array>): Promise<string> => {
  const reader = stream.getReader();
  const chunks: Uint8Array[] = [];
  for (;;) {
    const { done, value } = await reader.read();
    if (done) break;
    chunks.push(value);
  }
  return decoder.decode(Buffer.concat(chunks));
};

interface PairOptions {
  clientExtensions?: string[];
  clientToken?: Uint8Array;
  exec?: Partial<ExecHostOptions>;
  serverExtensions?: string[];
}

const createExtensionPair = (tmp: string, options: PairOptions = {}) => {
  const expectedToken = new Uint8Array([0xca, 0xfe, 0xba, 0xbe]);
  const server = new ExecutorServer({
    checkToken: (got) => Buffer.from(got).equals(Buffer.from(expectedToken)),
    exec: {
      termGraceMs: 500,
      ...options.exec,
    },
    extensions: options.serverExtensions,
    fs: { resolveRoot: createRootResolver([tmp]), resumeMs: 0 },
    implementation: { name: 'test-server', version: '1.0' },
  });

  const peer: { client?: ClientSession; server?: ReturnType<ExecutorServer['session']> } = {};
  peer.server = server.session({
    end: () => peer.client?.transportEnded(),
    write: (bytes) => {
      queueMicrotask(() => peer.client?.message(bytes));
    },
  });
  const client = new ClientSession({
    capabilities: ['exec', 'exec.pgroup', 'exec.signals.posix', 'fs'],
    end: () => peer.server?.transportEnded(),
    extensions: options.clientExtensions,
    implementation: { name: 'test-client', version: '1.0' },
    token: options.clientToken ?? expectedToken,
    write: (bytes) => {
      queueMicrotask(() => peer.server?.message(bytes));
    },
  });
  peer.client = client;

  return { client, serverSession: peer.server };
};

describe('RBEP extensions (T-15434)', () => {
  it('negotiates extension intersection during Hello/Welcome handshake', async () => {
    const tmp = mkdtempSync(join(os.tmpdir(), 'rbep-ext-'));
    try {
      const { client, serverSession } = createExtensionPair(tmp, {
        clientExtensions: ['lobehub.agent-files', 'acme.client-only', 'acme.shared'],
        serverExtensions: ['acme.server-only', 'lobehub.agent-files', 'acme.shared'],
      });

      const welcome = await client.connect();
      expect(welcome.extensions).toEqual(['lobehub.agent-files', 'acme.shared']);
      expect(client.welcome?.extensions).toEqual(['lobehub.agent-files', 'acme.shared']);
      expect([...client.extensions]).toEqual(['lobehub.agent-files', 'acme.shared']);
      expect([...serverSession.extensions]).toEqual(['lobehub.agent-files', 'acme.shared']);
      client.close();
    } finally {
      rmSync(tmp, { force: true, recursive: true });
    }
  });

  it('delivers onStart extensions frame before exited and filters un-negotiated keys', async () => {
    const tmp = mkdtempSync(join(os.tmpdir(), 'rbep-ext-'));
    try {
      const onStart = vi.fn(async (start, ctx) => {
        expect(start.argv).toEqual([process.execPath, '-e', 'console.log("ok")']);
        expect(start.cwd).toBe(tmp);
        expect(decoder.decode(start.extensions['lobehub.agent-files'])).toBe('{"req":1}');
        expect(ctx.extensions.has('lobehub.agent-files')).toBe(true);
        // Simulate async scan that finishes slightly after a fast command exits.
        await delay(40);
        return {
          'lobehub.agent-files': encoder.encode('{"files":["AGENTS.md"]}'),
          'unnegotiated.ext': encoder.encode('should-be-filtered'),
        };
      });

      const { client } = createExtensionPair(tmp, {
        clientExtensions: ['lobehub.agent-files'],
        exec: { extensionDeadlineMs: 500, onStart },
        serverExtensions: ['lobehub.agent-files'],
      });

      await client.connect();
      const proc = client.exec([process.execPath, '-e', 'console.log("ok")'], {
        cwd: tmp,
        extensions: { 'lobehub.agent-files': encoder.encode('{"req":1}') },
      });

      const order: string[] = [];
      void proc.extensions.then(() => order.push('extensions'));
      void proc.exited.then(() => order.push('exited'));

      const [stdout, exit, extensions] = await Promise.all([
        readStream(proc.stdout),
        proc.exited,
        proc.extensions,
      ]);

      expect(stdout.trim()).toBe('ok');
      expect(exit).toEqual({ code: 0 });
      expect(order).toEqual(['extensions', 'exited']);
      expect(Object.keys(extensions)).toEqual(['lobehub.agent-files']);
      expect(decoder.decode(extensions['lobehub.agent-files'])).toBe('{"files":["AGENTS.md"]}');
      expect(onStart).toHaveBeenCalledTimes(1);
      client.close();
    } finally {
      rmSync(tmp, { force: true, recursive: true });
    }
  });

  it('delivers extensions early while a slower command is still running', async () => {
    const tmp = mkdtempSync(join(os.tmpdir(), 'rbep-ext-'));
    try {
      const { client } = createExtensionPair(tmp, {
        clientExtensions: ['lobehub.agent-files'],
        exec: {
          onStart: async () => ({
            'lobehub.agent-files': encoder.encode('early-payload'),
          }),
        },
        serverExtensions: ['lobehub.agent-files'],
      });

      await client.connect();
      const proc = client.exec(
        [process.execPath, '-e', 'setTimeout(() => console.log("done"), 120)'],
        { cwd: tmp },
      );

      let exitedBeforeExt = false;
      void proc.exited.then(() => {
        exitedBeforeExt = true;
      });
      const ext = await proc.extensions;
      expect(exitedBeforeExt).toBe(false);
      expect(decoder.decode(ext['lobehub.agent-files'])).toBe('early-payload');

      const [stdout, exit] = await Promise.all([readStream(proc.stdout), proc.exited]);
      expect(stdout.trim()).toBe('done');
      expect(exit).toEqual({ code: 0 });
      client.close();
    } finally {
      rmSync(tmp, { force: true, recursive: true });
    }
  });

  it('is backward compatible when either side omits extensions', async () => {
    const tmp = mkdtempSync(join(os.tmpdir(), 'rbep-ext-'));
    try {
      const onStart = vi.fn(async () => ({
        'lobehub.agent-files': encoder.encode('never-sent'),
      }));

      // Server supports extension, client omits it (0.1.9 client behavior).
      const pair1 = createExtensionPair(tmp, {
        exec: { onStart },
        serverExtensions: ['lobehub.agent-files'],
      });
      const welcome1 = await pair1.client.connect();
      expect(welcome1.extensions).toEqual([]);
      const proc1 = pair1.client.exec([process.execPath, '-e', 'console.log("compat1")'], {
        cwd: tmp,
      });
      const [out1, exit1, ext1] = await Promise.all([
        readStream(proc1.stdout),
        proc1.exited,
        proc1.extensions,
      ]);
      expect(out1.trim()).toBe('compat1');
      expect(exit1).toEqual({ code: 0 });
      expect(ext1).toEqual({});
      expect(onStart).not.toHaveBeenCalled();
      pair1.client.close();

      // Client requests extension, server omits it (0.1.9 server behavior).
      const pair2 = createExtensionPair(tmp, {
        clientExtensions: ['lobehub.agent-files'],
      });
      const welcome2 = await pair2.client.connect();
      expect(welcome2.extensions).toEqual([]);
      const proc2 = pair2.client.exec([process.execPath, '-e', 'console.log("compat2")'], {
        cwd: tmp,
      });
      const [out2, exit2, ext2] = await Promise.all([
        readStream(proc2.stdout),
        proc2.exited,
        proc2.extensions,
      ]);
      expect(out2.trim()).toBe('compat2');
      expect(exit2).toEqual({ code: 0 });
      expect(ext2).toEqual({});
      pair2.client.close();
    } finally {
      rmSync(tmp, { force: true, recursive: true });
    }
  });

  it('never invokes onStart when Hello auth token check fails', async () => {
    const tmp = mkdtempSync(join(os.tmpdir(), 'rbep-ext-'));
    try {
      const onStart = vi.fn(async () => ({
        'lobehub.agent-files': encoder.encode('secret'),
      }));

      const { client } = createExtensionPair(tmp, {
        clientExtensions: ['lobehub.agent-files'],
        clientToken: new Uint8Array([0x00, 0x00, 0x00, 0x00]),
        exec: { onStart },
        serverExtensions: ['lobehub.agent-files'],
      });

      await expect(client.connect()).rejects.toThrow(SessionClosed);
      expect(onStart).not.toHaveBeenCalled();
    } finally {
      rmSync(tmp, { force: true, recursive: true });
    }
  });

  it('swallows onStart throws without affecting command exit code or output', async () => {
    const tmp = mkdtempSync(join(os.tmpdir(), 'rbep-ext-'));
    try {
      const onStart = vi.fn(async () => {
        throw new Error('disk scan exploded');
      });

      const { client } = createExtensionPair(tmp, {
        clientExtensions: ['lobehub.agent-files'],
        exec: { onStart },
        serverExtensions: ['lobehub.agent-files'],
      });

      await client.connect();
      const proc = client.exec([process.execPath, '-e', 'console.log("alive"); process.exit(7)'], {
        cwd: tmp,
      });

      const order: string[] = [];
      void proc.extensions.then(() => order.push('extensions'));
      void proc.exited.then(() => order.push('exited'));

      const [stdout, exit, extensions] = await Promise.all([
        readStream(proc.stdout),
        proc.exited,
        proc.extensions,
      ]);

      expect(stdout.trim()).toBe('alive');
      expect(exit).toEqual({ code: 7 });
      expect(extensions).toEqual({});
      expect(order).toEqual(['extensions', 'exited']);
      expect(onStart).toHaveBeenCalledTimes(1);
      client.close();
    } finally {
      rmSync(tmp, { force: true, recursive: true });
    }
  });

  it('bounds waiting on a slow onStart by extensionDeadlineMs without breaking exec', async () => {
    const tmp = mkdtempSync(join(os.tmpdir(), 'rbep-ext-'));
    try {
      const onStart = vi.fn(async () => {
        await delay(500);
        return { 'lobehub.agent-files': encoder.encode('too-late') };
      });

      const { client } = createExtensionPair(tmp, {
        clientExtensions: ['lobehub.agent-files'],
        exec: { extensionDeadlineMs: 50, onStart },
        serverExtensions: ['lobehub.agent-files'],
      });

      await client.connect();
      const startedAt = Date.now();
      const proc = client.exec([process.execPath, '-e', 'console.log("fast")'], { cwd: tmp });

      const [stdout, exit, extensions] = await Promise.all([
        readStream(proc.stdout),
        proc.exited,
        proc.extensions,
      ]);
      const elapsed = Date.now() - startedAt;

      expect(stdout.trim()).toBe('fast');
      expect(exit).toEqual({ code: 0 });
      expect(extensions).toEqual({});
      expect(elapsed).toBeLessThan(350);
      expect(onStart).toHaveBeenCalledTimes(1);
      client.close();
    } finally {
      rmSync(tmp, { force: true, recursive: true });
    }
  });
});
