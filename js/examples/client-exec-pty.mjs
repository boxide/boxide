#!/usr/bin/env node
/**
 * ClientSession exec() and pty() example.
 *
 * Self-contained by default (starts an in-process ExecutorServer over TCP),
 * or pass `--connect HOST:PORT --root DIR` to talk to an external JS or Rust
 * RBEP v1 executor server.
 *
 * Usage:
 *   node js/examples/client-exec-pty.mjs
 *   node js/examples/client-exec-pty.mjs --connect 127.0.0.1:17788 --root /tmp/boxide-dir
 */
import fs from 'node:fs';
import net from 'node:net';
import os from 'node:os';
import path from 'node:path';
import { parseArgs } from 'node:util';

import { ClientSession, createRootResolver, ExecutorServer } from 'boxide';

const { values } = parseArgs({
  options: {
    connect: { type: 'string' },
    root: { type: 'string' },
    token: { default: '', type: 'string' },
  },
});

const readText = (stream) => new Response(stream).text();

async function connectOverTcp(host, port, token) {
  const socket = await new Promise((resolve, reject) => {
    const s = net.createConnection({ host, port }, () => resolve(s));
    s.once('error', reject);
  });

  const client = new ClientSession({
    capabilities: ['exec', 'exec.pty', 'exec.pgroup', 'exec.signals.posix'],
    end: () => socket.end(),
    implementation: { name: 'example-exec-client', version: '0.1.0' },
    token,
    write: (bytes) => {
      if (!socket.destroyed) socket.write(bytes);
    },
  });
  socket.on('data', (chunk) => client.data(chunk));
  socket.on('end', () => client.transportEnded());
  socket.on('error', () => client.transportEnded());
  return { client, socket };
}

let embeddedServer;
let tempRoot;
let host = '127.0.0.1';
let port = 0;
let cwd = values.root;
const token = new TextEncoder().encode(values.token);

try {
  if (values.connect) {
    const [h, p] = values.connect.split(':');
    host = h;
    port = Number(p);
  } else {
    tempRoot = fs.mkdtempSync(path.join(os.tmpdir(), 'boxide-exec-example-'));
    cwd = tempRoot;
    const executor = new ExecutorServer({
      checkToken: (got) => Buffer.from(got).equals(Buffer.from(token)),
      exec: { termGraceMs: 2000 },
      fs: { resolveRoot: createRootResolver([tempRoot]), resumeMs: 0 },
      implementation: { name: 'embedded-exec-server', version: '0.1.0' },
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

  const { client, socket } = await connectOverTcp(host, port, token);
  const welcome = await client.connect();
  console.log('[exec] connected, granted capabilities:', welcome.capabilities.join(', '));

  // 1. Piped command with stdin -> stdout + stderr
  const proc = client.exec(
    [
      process.execPath,
      '-e',
      [
        'let buf = "";',
        'process.stdin.setEncoding("utf8");',
        'process.stdin.on("data", (d) => (buf += d));',
        'process.stdin.on("end", () => {',
        '  console.log("ECHO:", buf.trim().toUpperCase());',
        '  console.error("STDERR: ok");',
        '});',
      ].join('\n'),
    ],
    { cwd, env: { EXAMPLE_GREETING: 'hello' } },
  );

  const started = await proc.started;
  await proc.write('hello from rbep stdin\n');
  await proc.eof();

  const [stdout, stderr, exit] = await Promise.all([
    readText(proc.stdout),
    readText(proc.stderr),
    proc.exited,
  ]);
  console.log(`[exec] pid=${started.pid} exit=${JSON.stringify(exit)}`);
  console.log('[exec] stdout:', stdout.trim());
  console.log('[exec] stderr:', stderr.trim());

  // 2. Interactive PTY (runs whenever the server grants `exec.pty`, e.g. Rust executor-server)
  if (welcome.capabilities.includes('exec.pty')) {
    const pty = client.pty(
      [process.execPath, '-e', 'console.log("pty cols=" + process.stdout.columns)'],
      { cols: 100, cwd, rows: 30 },
    );
    await pty.started;
    await pty.resize(40, 120);
    const [ptyOut, ptyExit] = await Promise.all([readText(pty.output), pty.exited]);
    console.log('[pty] exit:', JSON.stringify(ptyExit), 'output:', ptyOut.trim());
  } else {
    console.log('[pty] skipped (`exec.pty` not granted; pass `loadPty` or connect to Rust executor-server)');
  }

  client.close();
  socket.destroy();
} finally {
  embeddedServer?.close();
  if (tempRoot) fs.rmSync(tempRoot, { force: true, recursive: true });
}
