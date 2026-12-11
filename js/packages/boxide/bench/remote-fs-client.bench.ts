import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import fsp from 'node:fs/promises';
import os from 'node:os';

import { join } from 'pathe';
import { afterAll, beforeAll, describe, test } from 'vitest';

import {
  ClientSession,
  createRootResolver,
  ExecutorServer,
  FsLockMode,
  type FsStreamHandle,
  openRemoteFs,
  type RemoteFs,
  StatusCode,
} from '../src/index';

const encoder = new TextEncoder();
const decoder = new TextDecoder();

function createSessionPair(root: string, native: boolean) {
  const token = new Uint8Array([0xca, 0xfe, 0xba, 0xbe]);
  const server = new ExecutorServer({
    checkToken: (got) => Buffer.from(got).equals(Buffer.from(token)),
    exec: { termGraceMs: 200 },
    fs: { native, resolveRoot: createRootResolver([root]), resumeMs: 5_000 },
    implementation: { name: 'bench-server', version: '0.1.0' },
  });

  let clientSession: ClientSession | undefined;
  let serverSession: ReturnType<ExecutorServer['session']> | undefined;

  serverSession = server.session({
    end: () => clientSession?.transportEnded(),
    write: (bytes) => {
      const copy = new Uint8Array(bytes);
      queueMicrotask(() => clientSession?.message(copy));
    },
  });

  clientSession = new ClientSession({
    capabilities: ['fs'],
    end: () => serverSession?.transportEnded(),
    implementation: { name: 'bench-client', version: '0.1.0' },
    token,
    write: (bytes) => {
      const copy = new Uint8Array(bytes);
      queueMicrotask(() => serverSession?.message(copy));
    },
  });

  return { client: clientSession, server };
}

async function rawReadFile(
  fs: FsStreamHandle,
  rootIno: bigint,
  maxIoBytes: number,
  name: string,
): Promise<string> {
  const entry = await fs.request({
    case: 'lookup',
    value: { name: encoder.encode(name), parent: rootIno },
  });
  if (entry.case !== 'entry' || !entry.value.attr) throw new Error('missing');
  const ino = entry.value.attr.ino;
  const opened = await fs.request({
    case: 'open',
    value: { flags: 0, ino, writeback: false },
  });
  if (opened.case !== 'opened') throw new Error('open failed');
  const fh = opened.value.fh;
  try {
    const chunks: Uint8Array[] = [];
    let offset = 0;
    while (true) {
      const res = await fs.request({
        case: 'read',
        value: { fh, ino, offset: BigInt(offset), size: maxIoBytes },
      });
      if (res.case !== 'data') break;
      if (res.value.data.length > 0) {
        chunks.push(res.value.data);
        offset += res.value.data.length;
      }
      if (res.value.eof || res.value.data.length === 0) break;
    }
    return decoder.decode(Buffer.concat(chunks));
  } finally {
    await fs.request({ case: 'release', value: { fh, ino, lockOwner: 0n } });
  }
}

let dir = '';
let jsFs!: RemoteFs;
let rawStream!: FsStreamHandle;
let rawRootIno = 1n;
let rawMaxIo = 65_536;
let jsClient!: ClientSession;

beforeAll(async () => {
  dir = mkdtempSync(join(os.tmpdir(), 'boxide-remotefs-bench-'));
  mkdirSync(join(dir, '.git'));
  writeFileSync(join(dir, 'AGENTS.md'), '# Rules\n'.repeat(512)); // ~4KB
  writeFileSync(join(dir, 'AGENTS.override.md'), '# Override\n'.repeat(128)); // ~1.4KB
  writeFileSync(join(dir, 'large.bin'), Buffer.alloc(256 * 1024, 0x61)); // 256KB

  const manyDir = join(dir, 'many');
  mkdirSync(manyDir);
  for (let i = 0; i < 50; i += 1) {
    writeFileSync(join(manyDir, `file-${String(i).padStart(2, '0')}.txt`), `hello ${i}`);
  }

  for (const name of ['deploy', 'review', 'lint', 'release']) {
    const sdir = join(dir, '.agents', 'skills', name);
    mkdirSync(sdir, { recursive: true });
    writeFileSync(
      join(sdir, 'SKILL.md'),
      `---\nname: ${name}\ndescription: Skill ${name} description\n---\nBody\n`,
    );
  }

  const jsPair = createSessionPair(dir, false);
  jsClient = jsPair.client;
  await jsClient.connect();
  jsFs = await openRemoteFs(jsClient, dir, { readOnly: true });

  rawStream = jsClient.openFs({
    lockMode: FsLockMode.LOCAL,
    readOnly: true,
    root: encoder.encode(dir),
  });
  const mounted = await rawStream.mounted;
  rawRootIno = mounted.root!.ino;
  rawMaxIo = mounted.maxIoBytes;
});

afterAll(() => {
  rawStream?.close(StatusCode.OK, 'done');
  jsFs?.close();
  jsClient?.close();
  if (dir) rmSync(dir, { force: true, recursive: true });
});

describe('RemoteFs benchmarks', () => {
  test('readFile 4KB (AGENTS.md)', async ({ bench }) => {
    await bench.compare(
      bench('node:fs/promises (local)', async () => {
        await fsp.readFile(join(dir, 'AGENTS.md'), 'utf8');
      }),
      bench('raw openFs RPC (JS FsHost)', async () => {
        await rawReadFile(rawStream, rawRootIno, rawMaxIo, 'AGENTS.md');
      }),
      bench('RemoteFs.readFile (JS FsHost)', async () => {
        await jsFs.readFile('AGENTS.md', 'utf8');
      }),
    );
  });

  test('readFile 256KB binary', async ({ bench }) => {
    await bench.compare(
      bench('node:fs/promises (local)', async () => {
        await fsp.readFile(join(dir, 'large.bin'));
      }),
      bench('RemoteFs.readFile (JS FsHost)', async () => {
        await jsFs.readFile('large.bin');
      }),
    );
  });

  test('readdir 50 entries (withFileTypes: true)', async ({ bench }) => {
    await bench.compare(
      bench('node:fs/promises (local)', async () => {
        await fsp.readdir(join(dir, 'many'), { withFileTypes: true });
      }),
      bench('RemoteFs.readdir (JS FsHost)', async () => {
        await jsFs.readdir('many', { withFileTypes: true });
      }),
    );
  });

  test('discover workflow (.git + 2x AGENTS + 4x SKILL.md)', async ({ bench }) => {
    await bench.compare(
      bench('node:fs/promises (local)', async () => {
        await Promise.all([
          fsp.stat(join(dir, '.git')),
          fsp.readFile(join(dir, 'AGENTS.md'), 'utf8'),
          fsp.readFile(join(dir, 'AGENTS.override.md'), 'utf8'),
          fsp.readdir(join(dir, '.agents', 'skills'), { withFileTypes: true }).then((entries) =>
            Promise.all(
              entries.map((e) =>
                fsp.readFile(join(dir, '.agents', 'skills', e.name, 'SKILL.md'), 'utf8'),
              ),
            ),
          ),
        ]);
      }),
      bench('RemoteFs (JS FsHost)', async () => {
        await Promise.all([
          jsFs.exists('.git'),
          jsFs.readFile('AGENTS.md', 'utf8'),
          jsFs.readFile('AGENTS.override.md', 'utf8'),
          jsFs.readdir('.agents/skills', { withFileTypes: true }).then((entries) =>
            Promise.all(
              entries.map((e) => jsFs.readFile(`.agents/skills/${e.name}/SKILL.md`, 'utf8')),
            ),
          ),
        ]);
      }),
    );
  });
});
