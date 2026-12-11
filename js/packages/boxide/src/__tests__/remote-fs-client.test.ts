import {
  mkdirSync,
  mkdtempSync,
  readFileSync,
  rmSync,
  symlinkSync,
  writeFileSync,
} from 'node:fs';
import os from 'node:os';

import { create } from '@bufbuild/protobuf';
import { join } from 'pathe';
import { isWindows } from 'std-env';
import { afterEach, beforeEach, describe, expect, it } from 'vitest';

import {
  ClientSession,
  createRootResolver,
  Errno,
  ExecutorServer,
  FsAttrReplySchema,
  FsAttrSchema,
  FsDirEntrySchema,
  FsFileType,
  FsMountedSchema,
  FsReadDirPlusReplySchema,
  type FsStreamHandle,
  openRemoteFs,
  RemoteDirent,
  RemoteFs,
  RemoteFsError,
  RemoteStats,
  SessionClosed,
  StatusCode,
} from '../index';

function createSessionPair(
  root: string,
  options?: { maxFrameBytes?: number; native?: boolean },
) {
  const token = new Uint8Array([0xca, 0xfe, 0xba, 0xbe]);
  const server = new ExecutorServer({
    checkToken: (got) => Buffer.from(got).equals(Buffer.from(token)),
    exec: { termGraceMs: 200 },
    fs: {
      native: options?.native ?? false,
      resolveRoot: createRootResolver([root]),
      resumeMs: 0,
    },
    implementation: { name: 'test-server', version: '1.0' },
    maxFrameBytes: options?.maxFrameBytes,
  });

  const peer: { client?: ClientSession; server?: ReturnType<ExecutorServer['session']> } = {};
  peer.server = server.session({
    end: () => {
      peer.client?.transportEnded();
    },
    write: (bytes) => {
      queueMicrotask(() => peer.client?.message(bytes));
    },
  });

  const client = new ClientSession({
    capabilities: ['fs', 'fs.write', 'fs.symlink', 'fs.link', 'fs.mode-bits', 'fs.case-sensitive'],
    end: () => {
      peer.server?.transportEnded();
    },
    implementation: { name: 'test-client', version: '1.0' },
    maxFrameBytes: options?.maxFrameBytes,
    token,
    write: (bytes) => {
      queueMicrotask(() => peer.server?.message(bytes));
    },
  });
  peer.client = client;

  return { client };
}

async function expectRemoteFsError(
  promise: Promise<unknown>,
  code: string,
  errno?: number,
): Promise<RemoteFsError> {
  try {
    await promise;
    expect.unreachable(`expected RemoteFsError(${code}) to be thrown`);
  } catch (error) {
    expect(error).toBeInstanceOf(RemoteFsError);
    const fsError = error as RemoteFsError;
    expect(fsError.code).toBe(code);
    if (errno !== undefined) {
      expect(fsError.errno).toBe(errno);
    }
    return fsError;
  }
}

describe('RemoteFs client', () => {
  let tmp: string;

  beforeEach(() => {
    tmp = mkdtempSync(join(os.tmpdir(), 'boxide-remote-fs-'));
  });

  afterEach(() => {
    rmSync(tmp, { force: true, recursive: true });
  });

  it('reads UTF-8, binary, multi-chunk, and maxBytes-capped files', async () => {
    const { client } = createSessionPair(tmp);
    await client.connect();
    try {
      const fs = await openRemoteFs(client, tmp);
      expect(fs.root).toBe(tmp);
      expect(fs.maxIoBytes).toBeGreaterThan(0);
      expect(fs.capabilities).toContain('fs.write');

      writeFileSync(join(tmp, 'hello.txt'), 'Hello, RBEP! 🌍\n', 'utf8');
      expect(await fs.readFile('hello.txt', 'utf8')).toBe('Hello, RBEP! 🌍\n');
      expect(await fs.readFile('/hello.txt', { encoding: 'utf8' })).toBe('Hello, RBEP! 🌍\n');

      const raw = await fs.readFile('./hello.txt');
      expect(raw).toBeInstanceOf(Uint8Array);
      expect(Buffer.from(raw).toString('utf8')).toBe('Hello, RBEP! 🌍\n');

      // Multi-chunk binary read (> 3x maxIoBytes)
      const largeSize = fs.maxIoBytes * 3 + 1234;
      const large = new Uint8Array(largeSize);
      for (let i = 0; i < largeSize; i += 1) {
        large[i] = i & 0xff;
      }
      writeFileSync(join(tmp, 'large.bin'), large);

      const gotLarge = await fs.readFile('large.bin');
      expect(gotLarge.length).toBe(largeSize);
      expect(Buffer.from(gotLarge).equals(Buffer.from(large))).toBe(true);

      // maxBytes cap across chunk boundary and within first chunk
      const cappedMulti = await fs.readFile('large.bin', { maxBytes: fs.maxIoBytes + 500 });
      expect(cappedMulti.length).toBe(fs.maxIoBytes + 500);
      expect(Buffer.from(cappedMulti).equals(Buffer.from(large.subarray(0, fs.maxIoBytes + 500)))).toBe(
        true,
      );

      const cappedText = await fs.readFile('hello.txt', { encoding: 'utf8', maxBytes: 5 });
      expect(cappedText).toBe('Hello');

      const cappedZero = await fs.readFile('hello.txt', { maxBytes: 0 });
      expect(cappedZero.length).toBe(0);

      await expectRemoteFsError(fs.readFile('hello.txt', { maxBytes: -1 }), 'EINVAL', Errno.EINVAL);

      mkdirSync(join(tmp, 'dir'));
      await expectRemoteFsError(fs.readFile('dir'), 'EISDIR', Errno.EISDIR);

      fs.close();
    } finally {
      client.close(StatusCode.OK, 'done');
    }
  });

  it('lists directories with names, withFileTypes, pagination, and maxEntries', async () => {
    const { client } = createSessionPair(tmp, { maxFrameBytes: 64 * 1024 });
    await client.connect();
    try {
      const fs = await openRemoteFs(client, tmp);

      writeFileSync(join(tmp, 'alpha.txt'), 'a');
      mkdirSync(join(tmp, 'beta-dir'));
      if (!isWindows) {
        symlinkSync('alpha.txt', join(tmp, 'gamma-link'));
      }

      const names = await fs.readdir();
      expect(names).toContain('alpha.txt');
      expect(names).toContain('beta-dir');
      if (!isWindows) {
        expect(names).toContain('gamma-link');
      }

      const dirents = await fs.readdir('.', { withFileTypes: true });
      const byName = new Map<string, RemoteDirent>(dirents.map((d) => [d.name, d]));

      const alpha = byName.get('alpha.txt');
      expect(alpha).toBeInstanceOf(RemoteDirent);
      expect(alpha?.isFile()).toBe(true);
      expect(alpha?.isDirectory()).toBe(false);
      expect(alpha?.isSymbolicLink()).toBe(false);
      expect(alpha?.kind).toBe(FsFileType.REGULAR);
      expect(alpha?.ino).toBeGreaterThan(0n);

      const beta = byName.get('beta-dir');
      expect(beta?.isDirectory()).toBe(true);
      expect(beta?.isFile()).toBe(false);
      expect(beta?.kind).toBe(FsFileType.DIRECTORY);

      if (!isWindows) {
        const gamma = byName.get('gamma-link');
        expect(gamma?.isSymbolicLink()).toBe(true);
        expect(gamma?.kind).toBe(FsFileType.SYMLINK);
      }

      // Create enough entries in a subdirectory to require multiple readdirplus pages
      // with a 64 KiB frame limit (~150 bytes estimated per entry -> ~500 entries > 64 KiB).
      const manyDir = join(tmp, 'many');
      mkdirSync(manyDir);
      const totalFiles = 550;
      for (let i = 0; i < totalFiles; i += 1) {
        const name = `entry-${String(i).padStart(4, '0')}-padding-name.txt`;
        writeFileSync(join(manyDir, name), '');
      }

      const allMany = await fs.readdir('many');
      expect(allMany.length).toBe(totalFiles);
      expect(allMany[0]).toBe('entry-0000-padding-name.txt');
      expect(allMany[totalFiles - 1]).toBe(`entry-${String(totalFiles - 1).padStart(4, '0')}-padding-name.txt`);

      const cappedMany = await fs.readdir('many', { maxEntries: 10 });
      expect(cappedMany.length).toBe(10);

      const cappedDirents = await fs.readdir('many', { maxEntries: 5, withFileTypes: true });
      expect(cappedDirents.length).toBe(5);
      expect(cappedDirents.every((d) => d.isFile())).toBe(true);

      await expectRemoteFsError(fs.readdir('alpha.txt'), 'ENOTDIR', Errno.ENOTDIR);

      fs.close();
    } finally {
      client.close(StatusCode.OK, 'done');
    }
  });

  it('supports stat, lstat, exists, and readlink', async () => {
    const { client } = createSessionPair(tmp);
    await client.connect();
    try {
      const fs = await openRemoteFs(client, tmp);

      writeFileSync(join(tmp, 'target.txt'), 'payload-123');
      mkdirSync(join(tmp, 'subdir'));

      const rootStat = await fs.stat('');
      expect(rootStat).toBeInstanceOf(RemoteStats);
      expect(rootStat.isDirectory()).toBe(true);
      expect(rootStat.isFile()).toBe(false);
      expect(rootStat.ino).toBe(1n);

      const fileStat = await fs.stat('target.txt');
      expect(fileStat.isFile()).toBe(true);
      expect(fileStat.isDirectory()).toBe(false);
      expect(fileStat.isSymbolicLink()).toBe(false);
      expect(fileStat.size).toBe(11);
      expect(fileStat.mtimeMs).toBeGreaterThan(0);
      expect(fileStat.atimeMs).toBeGreaterThan(0);
      expect(fileStat.ctimeMs).toBeGreaterThan(0);
      expect(fileStat.ino).toBeGreaterThan(1n);

      expect(await fs.exists('target.txt')).toBe(true);
      expect(await fs.exists('subdir')).toBe(true);
      expect(await fs.exists('missing.txt')).toBe(false);
      expect(await fs.exists('target.txt/child')).toBe(false);

      if (!isWindows) {
        symlinkSync('target.txt', join(tmp, 'rel-link'));
        symlinkSync('missing-target', join(tmp, 'dangling-link'));
        symlinkSync('/etc/passwd', join(tmp, 'escape-link'));

        const linkLstat = await fs.lstat('rel-link');
        expect(linkLstat.isSymbolicLink()).toBe(true);
        expect(linkLstat.isFile()).toBe(false);

        const linkStat = await fs.stat('rel-link');
        expect(linkStat.isFile()).toBe(true);
        expect(linkStat.size).toBe(11);

        expect(await fs.readlink('rel-link')).toBe('target.txt');
        expect(await fs.readFile('rel-link', 'utf8')).toBe('payload-123');

        expect(await fs.exists('rel-link')).toBe(true);
        expect(await fs.exists('dangling-link')).toBe(false);
        expect((await fs.lstat('dangling-link')).isSymbolicLink()).toBe(true);

        // Symlink pointing outside the mount root must be rejected
        await expectRemoteFsError(fs.stat('escape-link'), 'EACCES', Errno.EACCES);
        await expectRemoteFsError(fs.readFile('escape-link', 'utf8'), 'EACCES', Errno.EACCES);
      }

      fs.close();
    } finally {
      client.close(StatusCode.OK, 'done');
    }
  });

  it('supports writeFile, mkdir, rename, unlink, rmdir, and rm', async () => {
    const { client } = createSessionPair(tmp, { maxFrameBytes: 64 * 1024 });
    await client.connect();
    try {
      const fs = await openRemoteFs(client, tmp);

      // writeFile string & overwrite with shorter content (truncation)
      await fs.writeFile('note.txt', 'initial longer content');
      expect(readFileSync(join(tmp, 'note.txt'), 'utf8')).toBe('initial longer content');

      await fs.writeFile('note.txt', 'short');
      expect(await fs.readFile('note.txt', 'utf8')).toBe('short');

      // Multi-chunk writeFile
      const bigData = new Uint8Array(fs.maxIoBytes * 2 + 777);
      for (let i = 0; i < bigData.length; i += 1) {
        bigData[i] = (i * 7) & 0xff;
      }
      await fs.writeFile('big.bin', bigData);
      expect(Buffer.from(readFileSync(join(tmp, 'big.bin'))).equals(Buffer.from(bigData))).toBe(
        true,
      );

      // mkdir single & recursive
      await fs.mkdir('single');
      expect((await fs.stat('single')).isDirectory()).toBe(true);
      await expectRemoteFsError(fs.mkdir('single'), 'EEXIST', Errno.EEXIST);

      await fs.mkdir('deep/nested/dir', { recursive: true });
      expect((await fs.stat('deep/nested/dir')).isDirectory()).toBe(true);
      // Recursive mkdir on existing directory is a no-op
      await fs.mkdir('deep/nested/dir', { recursive: true });

      // rename across directories
      await fs.rename('note.txt', 'deep/nested/moved.txt');
      expect(await fs.exists('note.txt')).toBe(false);
      expect(await fs.readFile('deep/nested/moved.txt', 'utf8')).toBe('short');

      // unlink
      await fs.unlink('big.bin');
      expect(await fs.exists('big.bin')).toBe(false);

      // rmdir on empty vs non-empty
      await fs.rmdir('single');
      expect(await fs.exists('single')).toBe(false);
      await expectRemoteFsError(fs.rmdir('deep'), 'ENOTEMPTY', Errno.ENOTEMPTY);

      // rm on file, missing with/without force, directory with/without recursive
      await fs.writeFile('temp.txt', 'bye');
      await fs.rm('temp.txt');
      expect(await fs.exists('temp.txt')).toBe(false);

      await expectRemoteFsError(fs.rm('does-not-exist'), 'ENOENT', Errno.ENOENT);
      await fs.rm('does-not-exist', { force: true });
      await fs.rm('missing-dir/file.txt', { force: true });

      await expectRemoteFsError(fs.rm('deep'), 'EISDIR', Errno.EISDIR);
      await fs.rm('deep', { recursive: true });
      expect(await fs.exists('deep')).toBe(false);

      fs.close();
    } finally {
      client.close(StatusCode.OK, 'done');
    }
  });

  it('enforces read-only mounts with EROFS', async () => {
    const { client } = createSessionPair(tmp);
    await client.connect();
    try {
      writeFileSync(join(tmp, 'existing.txt'), 'readonly');
      mkdirSync(join(tmp, 'empty-dir'));

      const fs = await openRemoteFs(client, tmp, { readOnly: true });

      expect(await fs.readFile('existing.txt', 'utf8')).toBe('readonly');
      expect(await fs.readdir()).toContain('existing.txt');

      await expectRemoteFsError(fs.writeFile('new.txt', 'data'), 'EROFS', Errno.EROFS);
      await expectRemoteFsError(fs.mkdir('new-dir'), 'EROFS', Errno.EROFS);
      await expectRemoteFsError(fs.unlink('existing.txt'), 'EROFS', Errno.EROFS);
      await expectRemoteFsError(fs.rmdir('empty-dir'), 'EROFS', Errno.EROFS);
      await expectRemoteFsError(fs.rename('existing.txt', 'renamed.txt'), 'EROFS', Errno.EROFS);

      fs.close();
    } finally {
      client.close(StatusCode.OK, 'done');
    }
  });

  it('reports ENOENT and rejects .. path traversals escaping the mount root', async () => {
    const { client } = createSessionPair(tmp);
    await client.connect();
    try {
      mkdirSync(join(tmp, 'a', 'b'), { recursive: true });
      writeFileSync(join(tmp, 'a', 'ok.txt'), 'inside');

      const fs = await openRemoteFs(client, tmp);

      await expectRemoteFsError(fs.stat('nope.txt'), 'ENOENT', Errno.ENOENT);
      await expectRemoteFsError(fs.readFile('nope.txt', 'utf8'), 'ENOENT', Errno.ENOENT);

      // In-root normalization with .. and mixed separators succeeds
      expect(await fs.readFile('a/b/../ok.txt', 'utf8')).toBe('inside');
      expect(await fs.readFile('./a//b\\..\\ok.txt', 'utf8')).toBe('inside');

      // Escaping mount root is rejected with EACCES
      for (const badPath of ['..', '../etc/passwd', 'a/../../secret', '/../../secret', 'a\\..\\..\\secret']) {
        await expectRemoteFsError(fs.stat(badPath), 'EACCES', Errno.EACCES);
        await expectRemoteFsError(fs.readFile(badPath, 'utf8'), 'EACCES', Errno.EACCES);
        await expectRemoteFsError(fs.writeFile(badPath, 'x'), 'EACCES', Errno.EACCES);
        await expectRemoteFsError(fs.exists(badPath), 'EACCES', Errno.EACCES);
      }

      // NUL byte rejected with EINVAL
      await expectRemoteFsError(fs.stat('bad\0path'), 'EINVAL', Errno.EINVAL);

      fs.close();
    } finally {
      client.close(StatusCode.OK, 'done');
    }
  });

  it('disposes the underlying stream via await using', async () => {
    const { client } = createSessionPair(tmp);
    await client.connect();
    try {
      let leaked: RemoteFs | undefined;
      {
        await using fs = await openRemoteFs(client, tmp);
        leaked = fs;
        await fs.writeFile('disposable.txt', 'ok');
        expect(await fs.readFile('disposable.txt', 'utf8')).toBe('ok');
      }

      expect(leaked).toBeDefined();
      await expect(leaked!.readdir()).rejects.toThrow(SessionClosed);
    } finally {
      client.close(StatusCode.OK, 'done');
    }
  });

  it('auto-paginates readdirplus across multiple pages until eof or maxEntries', async () => {
    const allNames = ['a.txt', 'b.txt', 'c.txt', 'd.txt', 'e.txt'];
    const offsetsSeen: bigint[] = [];
    const rootAttr = create(FsAttrSchema, { ino: 1n, kind: FsFileType.DIRECTORY, perm: 0o755 });
    const mounted = create(FsMountedSchema, {
      capabilities: ['fs'],
      maxIoBytes: 4096,
      root: rootAttr,
    });

    const handle: FsStreamHandle = {
      close: () => {},
      id: 1,
      mounted: Promise.resolve(mounted),
      request: async (body) => {
        if (body?.case === 'getattr') {
          return { case: 'attr', value: create(FsAttrReplySchema, { attr: rootAttr }) };
        }
        if (body?.case === 'readdirplus') {
          const offset = body.value?.offset ?? 0n;
          const start = Number(offset);
          offsetsSeen.push(offset);
          const pageLimit = Math.min(2, body.value?.maxEntries || 2);
          const slice = allNames.slice(start, start + pageLimit);
          const entries = slice.map((name, idx) =>
            create(FsDirEntrySchema, {
              attr: create(FsAttrSchema, {
                ino: BigInt(start + idx + 2),
                kind: FsFileType.REGULAR,
                perm: 0o644,
              }),
              ino: BigInt(start + idx + 2),
              name: new TextEncoder().encode(name),
              offset: BigInt(start + idx + 1),
            }),
          );
          return {
            case: 'readdirplus',
            value: create(FsReadDirPlusReplySchema, {
              entries,
              eof: start + slice.length >= allNames.length,
            }),
          };
        }
        throw new Error(`unexpected request ${body?.case ?? 'empty'}`);
      },
      sendRequest: async () => {},
    };

    const fs = new RemoteFs(handle, '/mock', mounted);
    expect(await fs.readdir()).toEqual(allNames);
    expect(offsetsSeen).toEqual([0n, 2n, 4n]);

    offsetsSeen.length = 0;
    const capped = await fs.readdir('', { maxEntries: 3, withFileTypes: true });
    expect(capped.map((d) => d.name)).toEqual(['a.txt', 'b.txt', 'c.txt']);
    expect(offsetsSeen).toEqual([0n, 2n]);
  });
});
