#!/usr/bin/env node
/**
 * Bidirectional RBEP v1 MirrorHost example.
 *
 * Demonstrates a ClientSession that exposes a confined local directory and a
 * strict command allowlist back to the server via `createMirrorHandler`.
 * The server then opens reverse streams (even stream IDs) to read/write files
 * on the client and run allowlisted commands, while non-allowlisted commands
 * are refused with `StatusCode.PERMISSION`.
 *
 * Usage:
 *   node js/examples/mirror-host.mjs
 */
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';

import {
  ClientSession,
  createMirrorHandler,
  openRemoteFs,
  ServerSession,
} from 'boxide';

const clientDir = fs.mkdtempSync(path.join(os.tmpdir(), 'boxide-mirror-example-'));
fs.writeFileSync(path.join(clientDir, 'local.txt'), 'owned by client machine\n');

try {
  const token = new TextEncoder().encode('mirror-token');
  const pair = { client: undefined, server: undefined };

  // Server side: accepts client handshake, then reverse-opens streams on the client
  const server = new ServerSession({
    capabilities: ['exec', 'exec.pgroup', 'exec.signals.posix', 'fs', 'fs.write'],
    checkToken: (got) => Buffer.from(got).equals(Buffer.from(token)),
    end: () => pair.client?.transportEnded(),
    implementation: { name: 'mirror-server', version: '0.1.0' },
    open: () => {
      throw new Error('this example only demonstrates reverse streams');
    },
    write: (bytes) => {
      queueMicrotask(() => pair.client?.message(bytes));
    },
  });

  // Client side: attaches `createMirrorHandler` to serve reverse FsMount & ExecStart
  const client = new ClientSession({
    capabilities: ['exec', 'exec.pgroup', 'exec.signals.posix', 'fs', 'fs.write'],
    end: () => pair.server?.transportEnded(),
    implementation: { name: 'mirror-client', version: '0.1.0' },
    onStreamOpen: createMirrorHandler({
      exec: {
        allowedCommands: ['node'],
        cwd: clientDir,
      },
      fs: {
        allowedRoots: [clientDir],
        readOnly: false,
      },
    }),
    token,
    write: (bytes) => {
      queueMicrotask(() => pair.server?.message(bytes));
    },
  });

  pair.client = client;
  pair.server = server;

  await client.connect();

  // 1. Server reads & writes files inside the client's allowed root via reverse RemoteFs
  const mirroredFs = await openRemoteFs(server, clientDir);
  const original = await mirroredFs.readFile('local.txt', 'utf8');
  await mirroredFs.writeFile('from-server.txt', 'written over reverse stream\n');
  console.log('[mirror] server read client file:', original.trim());
  mirroredFs.close();

  // 2. Server runs an allowlisted bare command (`node`) on the client
  const allowedProc = server.exec(
    ['node', '-e', 'console.log("ran inside:", process.cwd())'],
    { cwd: clientDir },
  );
  const [out, status] = await Promise.all([
    new Response(allowedProc.stdout).text(),
    allowedProc.exited,
  ]);
  console.log('[mirror] allowlisted command:', out.trim(), 'status:', JSON.stringify(status));

  // 3. Server tries a non-allowlisted command -> rejected by MirrorHost
  const deniedProc = server.exec(['rm', '-rf', '/']);
  try {
    await deniedProc.exited;
    throw new Error('expected non-allowlisted command to be refused');
  } catch (err) {
    console.log('[mirror] blocked command rejected as expected:', err.message);
  }

  client.close();
} finally {
  fs.rmSync(clientDir, { force: true, recursive: true });
}
