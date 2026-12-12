#!/usr/bin/env node
/**
 * RBEP v1 extensions negotiation and `ExecHostOptions.onStart` hook example.
 *
 * Demonstrates:
 * 1. Negotiating reverse-DNS extension keys during `Hello` / `Welcome`.
 * 2. Sending request-scoped extension payloads on `client.exec(..., { extensions })`.
 * 3. Returning negotiated extension metadata from `ExecHostOptions.onStart`.
 * 4. Receiving `await proc.extensions` before `await proc.exited`.
 *
 * Usage:
 *   node js/examples/extensions-hook.mjs
 */
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';

import { ClientSession, createRootResolver, ExecutorServer } from 'boxide';

const EXT_KEY = 'com.example.exec-meta';
const encoder = new TextEncoder();
const decoder = new TextDecoder();

const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'boxide-ext-example-'));

try {
  const token = encoder.encode('ext-token');
  const executor = new ExecutorServer({
    checkToken: (got) => Buffer.from(got).equals(Buffer.from(token)),
    exec: {
      extensionDeadlineMs: 1000,
      onStart: async (start, ctx) => {
        if (!ctx.extensions.has(EXT_KEY)) return;
        const incoming = start.extensions[EXT_KEY]
          ? JSON.parse(decoder.decode(start.extensions[EXT_KEY]))
          : {};
        return {
          [EXT_KEY]: encoder.encode(
            JSON.stringify({
              argv0: path.basename(start.argv[0] ?? ''),
              cwd: start.cwd,
              requestId: incoming.requestId ?? null,
            }),
          ),
          // Un-negotiated keys are automatically filtered out by ExecHost:
          'com.example.unnegotiated': encoder.encode('dropped'),
        };
      },
      termGraceMs: 2000,
    },
    extensions: [EXT_KEY, 'com.example.server-only'],
    fs: { resolveRoot: createRootResolver([tmpDir]), resumeMs: 0 },
    implementation: { name: 'ext-server', version: '0.1.0' },
  });

  const pair = { client: undefined, server: undefined };
  pair.server = executor.session({
    end: () => pair.client?.transportEnded(),
    write: (bytes) => {
      queueMicrotask(() => pair.client?.message(bytes));
    },
  });

  const client = new ClientSession({
    capabilities: ['exec', 'exec.pgroup', 'exec.signals.posix'],
    end: () => pair.server?.transportEnded(),
    extensions: [EXT_KEY, 'com.example.client-only'],
    implementation: { name: 'ext-client', version: '0.1.0' },
    token,
    write: (bytes) => {
      queueMicrotask(() => pair.server?.message(bytes));
    },
  });
  pair.client = client;

  const welcome = await client.connect();
  console.log('[ext] negotiated extensions:', welcome.extensions.join(', '));

  const proc = client.exec([process.execPath, '-e', 'console.log("hello extensions")'], {
    cwd: tmpDir,
    extensions: {
      [EXT_KEY]: encoder.encode(JSON.stringify({ requestId: 'req-42' })),
    },
  });

  const order = [];
  const [stdout, extPayload, exit] = await Promise.all([
    new Response(proc.stdout).text(),
    proc.extensions.then((ext) => {
      order.push('extensions');
      return ext;
    }),
    proc.exited.then((status) => {
      order.push('exited');
      return status;
    }),
  ]);

  console.log('[ext] stdout:', stdout.trim());
  console.log('[ext] delivery order:', order.join(' -> '));
  console.log('[ext] received keys:', Object.keys(extPayload).join(', '));
  console.log('[ext] payload:', decoder.decode(extPayload[EXT_KEY]));
  console.log('[ext] exit:', JSON.stringify(exit));

  client.close();
} finally {
  fs.rmSync(tmpDir, { force: true, recursive: true });
}
