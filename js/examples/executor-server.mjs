#!/usr/bin/env node
/**
 * RBEP v1 ExecutorServer exposing one or more local directories and local
 * command execution over TCP or a Unix domain socket.
 *
 * Uses `createRootResolver` for canonical symlink-safe root confinement and
 * optional `exclude` / `readOnlyPaths` path policies (enforced when the
 * `boxide-napi` native addon is available).
 *
 * Usage:
 *   node js/examples/executor-server.mjs --root /tmp/boxide-dir --port 17788
 *   node js/examples/executor-server.mjs --root /tmp/boxide-dir --unix /tmp/boxide.sock
 *   node js/examples/executor-server.mjs --root /tmp/boxide-dir --exclude .ssh --read-only-path readonly
 */
import fs from 'node:fs';
import net from 'node:net';
import path from 'node:path';
import { parseArgs } from 'node:util';

import { createRootResolver, ExecutorServer } from 'boxide';

const { values } = parseArgs({
  options: {
    exclude: { default: [], multiple: true, type: 'string' },
    host: { default: '127.0.0.1', type: 'string' },
    port: { default: '17788', type: 'string' },
    'read-only-path': { default: [], multiple: true, type: 'string' },
    root: { default: ['/tmp/boxide-dir'], multiple: true, type: 'string' },
    token: { default: '', type: 'string' },
    unix: { type: 'string' },
  },
});

const allowedRoots = values.root.map((dir) => {
  const abs = path.resolve(dir);
  fs.mkdirSync(abs, { recursive: true });
  return fs.realpathSync(abs);
});

const expectedToken = values.token ? Buffer.from(values.token, 'utf8') : undefined;
const resolveRoot = createRootResolver(allowedRoots);

const executorServer = new ExecutorServer({
  checkToken: (got) =>
    expectedToken ? Buffer.from(got).equals(expectedToken) : true,
  exec: { termGraceMs: 3000 },
  fs: {
    exclude: values.exclude,
    readOnlyPaths: values['read-only-path'],
    resolveRoot: (requested, readOnly) => {
      const resolved = resolveRoot(requested, readOnly);
      console.log(`[boxide] FsMount OK -> ${resolved} (readOnly=${readOnly})`);
      return resolved;
    },
    resumeMs: 10_000,
  },
  implementation: { name: 'boxide-example-server', version: '0.1.0' },
});

const server = net.createServer((socket) => {
  console.log('[boxide] RBEP peer connected');
  const session = executorServer.session({
    end: () => socket.end(),
    write: (bytes) => {
      if (!socket.destroyed) socket.write(bytes);
    },
  });
  socket.on('data', (chunk) => session.data(chunk));
  socket.on('end', () => {
    console.log('[boxide] RBEP peer disconnected');
    session.transportEnded();
  });
  socket.on('error', () => session.transportEnded());
});

if (values.unix) {
  if (fs.existsSync(values.unix)) fs.unlinkSync(values.unix);
  server.listen(values.unix, () => {
    console.log(`[boxide] listening on unix:${values.unix}`);
    console.log(`[boxide] capabilities: ${executorServer.capabilities.join(', ')}`);
    console.log(`[boxide] exposed roots: ${allowedRoots.join(', ')}`);
  });
} else {
  const port = Number(values.port);
  server.listen(port, values.host, () => {
    console.log(`[boxide] listening on ${values.host}:${port}`);
    console.log(`[boxide] capabilities: ${executorServer.capabilities.join(', ')}`);
    console.log(`[boxide] exposed roots: ${allowedRoots.join(', ')}`);
  });
}
