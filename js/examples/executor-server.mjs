#!/usr/bin/env node
/**
 * Minimal RBEP v1 ExecutorServer example exposing one or more local directories
 * and local command execution over TCP or a Unix domain socket.
 *
 * Usage:
 *   node js/examples/executor-server.mjs --root /tmp/boxide-mac-dir --port 17788
 *   node js/examples/executor-server.mjs --root ~/my-repo --unix /tmp/boxide.sock
 */
import fs from 'node:fs';
import net from 'node:net';
import path from 'node:path';
import { parseArgs } from 'node:util';

import {
  ExecutorServer,
  Refusal,
  StatusCode,
} from '../packages/boxide-js/dist/index.mjs';

const { values } = parseArgs({
  options: {
    host: { default: '127.0.0.1', type: 'string' },
    port: { default: '17788', type: 'string' },
    root: { default: ['/tmp/boxide-mac-dir'], multiple: true, type: 'string' },
    unix: { type: 'string' },
  },
});

const allowedRoots = values.root.map((dir) => {
  const abs = path.resolve(dir);
  fs.mkdirSync(abs, { recursive: true });
  return fs.realpathSync(abs);
});

const allowedLookup = new Map();
for (const dir of values.root) {
  const abs = path.resolve(dir);
  const real = fs.realpathSync(abs);
  allowedLookup.set(abs, real);
  allowedLookup.set(real, real);
}

const executorServer = new ExecutorServer({
  checkToken: () => true,
  exec: { termGraceMs: 3000 },
  fs: {
    resolveRoot: (requested) => {
      const reqPath = Buffer.from(requested).toString('utf8');
      const matched = allowedLookup.get(reqPath) ?? allowedLookup.get(path.resolve(reqPath));
      if (matched) {
        console.log(`[boxide-js] FsMount OK: ${reqPath} -> ${matched}`);
        return matched;
      }
      console.log(`[boxide-js] FsMount denied: ${reqPath}`);
      throw new Refusal(StatusCode.NOT_FOUND, `mount root not exposed: ${reqPath}`);
    },
    resumeMs: 10_000,
  },
  implementation: { name: 'boxide-js-example', version: '0.1.1' },
});

const server = net.createServer((socket) => {
  console.log('[boxide-js] RBEP peer connected');
  const session = executorServer.session({
    end: () => socket.end(),
    write: (bytes) => {
      if (!socket.destroyed) socket.write(bytes);
    },
  });
  socket.on('data', (chunk) => session.data(chunk));
  socket.on('end', () => {
    console.log('[boxide-js] RBEP peer disconnected');
    session.transportEnded();
  });
  socket.on('error', () => session.transportEnded());
});

if (values.unix) {
  if (fs.existsSync(values.unix)) fs.unlinkSync(values.unix);
  server.listen(values.unix, () => {
    console.log(`[boxide-js] listening on unix:${values.unix}`);
    console.log(`[boxide-js] exposed roots: ${allowedRoots.join(', ')}`);
  });
} else {
  const port = Number(values.port);
  server.listen(port, values.host, () => {
    console.log(`[boxide-js] listening on ${values.host}:${port}`);
    console.log(`[boxide-js] exposed roots: ${allowedRoots.join(', ')}`);
  });
}
