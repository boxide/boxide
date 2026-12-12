#!/usr/bin/env node
/**
 * High-level `openRemoteFs()` / `RemoteFs` (`node:fs/promises`-style) example.
 *
 * Self-contained by default (starts an in-process ExecutorServer over TCP),
 * or pass `--connect HOST:PORT --root DIR` to talk to an external JS or Rust
 * RBEP v1 executor server.
 *
 * Usage:
 *   node js/examples/client-remote-fs.mjs
 *   node js/examples/client-remote-fs.mjs --connect 127.0.0.1:17788 --root /tmp/boxide-dir
 */
import fs from 'node:fs';
import net from 'node:net';
import os from 'node:os';
import path from 'node:path';
import { parseArgs } from 'node:util';

import {
  ClientSession,
  createRootResolver,
  ExecutorServer,
  openRemoteFs,
  RemoteFsError,
} from 'boxide';

const { values } = parseArgs({
  options: {
    connect: { type: 'string' },
    root: { type: 'string' },
    token: { default: '', type: 'string' },
  },
});

let embeddedServer;
let tempRoot;
let host = '127.0.0.1';
let port = 0;
let mountRoot = values.root;
const token = new TextEncoder().encode(values.token);

try {
  if (values.connect) {
    if (!mountRoot) {
      throw new Error('--root DIR is required when using --connect');
    }
    const [h, p] = values.connect.split(':');
    host = h;
    port = Number(p);
  } else {
    tempRoot = fs.mkdtempSync(path.join(os.tmpdir(), 'boxide-rfs-example-'));
    mountRoot = tempRoot;
    const executor = new ExecutorServer({
      checkToken: (got) => Buffer.from(got).equals(Buffer.from(token)),
      exec: { termGraceMs: 2000 },
      fs: { resolveRoot: createRootResolver([tempRoot]), resumeMs: 0 },
      implementation: { name: 'embedded-rfs-server', version: '0.1.0' },
    });
    embeddedServer = net.createServer((socket) => {
      const session = executor.session({
        end: () => socket.end(),
        write: (bytes) => {
          if (!socket.destroyed) socket.write(bytes);
        },
      });
      socket.on('data', (chunk) => session.data(chunk));
      socket.on('end', () => session.transportEnded());
      socket.on('error', () => session.transportEnded());
    });
    await new Promise((resolve) => embeddedServer.listen(0, host, resolve));
    port = embeddedServer.address().port;
  }

  const socket = await new Promise((resolve, reject) => {
    const s = net.createConnection({ host, port }, () => resolve(s));
    s.once('error', reject);
  });

  const client = new ClientSession({
    capabilities: ['fs', 'fs.write', 'fs.symlink', 'fs.link', 'fs.mode-bits', 'fs.case-sensitive'],
    end: () => socket.end(),
    implementation: { name: 'example-rfs-client', version: '0.1.0' },
    token,
    write: (bytes) => {
      if (!socket.destroyed) socket.write(bytes);
    },
  });
  socket.on('data', (chunk) => client.data(chunk));
  socket.on('end', () => client.transportEnded());
  socket.on('error', () => client.transportEnded());

  await client.connect();

  const rfs = await openRemoteFs(client, mountRoot, { readOnly: false });
  const demoDir = 'boxide-demo';

  // Clean any leftover state from a previous run
  await rfs.rm(demoDir, { force: true, recursive: true });

  // 1. Create directories and write files
  await rfs.mkdir(`${demoDir}/nested`, { recursive: true });
  await rfs.writeFile(`${demoDir}/nested/hello.txt`, 'hello from RemoteFs\n', { mode: 0o644 });

  // 2. Read back, stat, and list directory with file types
  const content = await rfs.readFile(`${demoDir}/nested/hello.txt`, 'utf8');
  const stats = await rfs.stat(`${demoDir}/nested/hello.txt`);
  const entries = await rfs.readdir(`${demoDir}/nested`, { withFileTypes: true });
  console.log('[rfs] readFile:', content.trim());
  console.log(`[rfs] stat: size=${stats.size} isFile=${stats.isFile()}`);
  console.log(
    '[rfs] readdir:',
    entries.map((e) => `${e.name} (${e.isFile() ? 'file' : 'other'})`).join(', '),
  );

  // 3. Rename & exists check
  await rfs.rename(`${demoDir}/nested/hello.txt`, `${demoDir}/nested/renamed.txt`);
  console.log(
    '[rfs] exists after rename:',
    'old=',
    await rfs.exists(`${demoDir}/nested/hello.txt`),
    'new=',
    await rfs.exists(`${demoDir}/nested/renamed.txt`),
  );

  // 4. Typed POSIX error handling
  try {
    await rfs.readFile(`${demoDir}/does-not-exist.txt`, 'utf8');
  } catch (err) {
    if (err instanceof RemoteFsError) {
      console.log(`[rfs] expected error: code=${err.code} errno=${err.errno}`);
    } else {
      throw err;
    }
  }

  // 5. Cleanup
  await rfs.rm(demoDir, { force: true, recursive: true });
  rfs.close();
  client.close();
  socket.destroy();
} finally {
  embeddedServer?.close();
  if (tempRoot) fs.rmSync(tempRoot, { force: true, recursive: true });
}
