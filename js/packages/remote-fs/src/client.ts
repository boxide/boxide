import {
  type ClientSession,
  type FsAttr,
  FsFileType,
  FsLockMode,
  type FsMounted,
  type FsRequestSchema,
  type FsResponse,
  type FsStreamHandle,
} from '@boxide/protocol-rbep';
import type { MessageInitShape } from '@bufbuild/protobuf';

import { Errno, errnoCode } from './errno';

type FsRequestBody = MessageInitShape<typeof FsRequestSchema>['body'];

// Linux open(2) flag values used on the RBEP wire (spec §6.2, `FsOpen.flags`).
// Source: https://github.com/torvalds/linux/blob/v6.12/include/uapi/asm-generic/fcntl.h#L19-L36
const LINUX_O_RDONLY = 0;
const LINUX_O_WRONLY = 1;
const LINUX_O_TRUNC = 0o1000;

const DEFAULT_MAX_IO_BYTES = 65_536;
const DEFAULT_FILE_MODE = 0o644;
const DEFAULT_DIR_MODE = 0o755;
const MAX_SYMLINK_HOPS = 40;

const textEncoder = new TextEncoder();
const textDecoder = new TextDecoder();

export interface OpenRemoteFsOptions {
  /** Lock mode requested for the mount (defaults to `FsLockMode.LOCAL`). */
  lockMode?: FsLockMode;
  /** Opens the mount read-only when `true` (defaults to `false`). */
  readOnly?: boolean;
}

export interface ReadFileOptions {
  /** Text encoding to decode the file contents into a string. */
  encoding?: BufferEncoding;
  /** Maximum number of bytes to read from the file. */
  maxBytes?: number;
}

export interface ReaddirOptions {
  /** Maximum number of directory entries to return. */
  maxEntries?: number;
  /** When `true`, returns `RemoteDirent` objects instead of entry names. */
  withFileTypes?: boolean;
}

export interface WriteFileOptions {
  /** POSIX permission bits for newly created files (defaults to `0o644`). */
  mode?: number;
}

export interface MkdirOptions {
  /** POSIX permission bits for newly created directories (defaults to `0o755`). */
  mode?: number;
  /** Create missing parent directories when `true` (defaults to `false`). */
  recursive?: boolean;
}

export interface RmOptions {
  /** Ignore missing paths when `true` (defaults to `false`). */
  force?: boolean;
  /** Recursively remove directories and their contents when `true` (defaults to `false`). */
  recursive?: boolean;
}

/** Filesystem error surfaced by `RemoteFs` operations with POSIX `code` and Linux `errno`. */
export class RemoteFsError extends Error {
  constructor(
    readonly code: string,
    readonly errno: number,
    message: string,
  ) {
    super(message);
    this.name = 'RemoteFsError';
  }

  static fromErrno(errno: number, message?: string): RemoteFsError {
    const code = errnoCode(errno);
    return new RemoteFsError(code, errno, message || code);
  }
}

/** File metadata returned by `RemoteFs.stat` and `RemoteFs.lstat`. */
export class RemoteStats {
  readonly size: number;
  readonly mode: number;
  readonly ino: bigint;
  readonly mtimeMs: number;
  readonly atimeMs: number;
  readonly ctimeMs: number;
  readonly kind: FsFileType;

  constructor(attr: FsAttr) {
    this.size = Number(attr.size);
    this.mode = attr.perm;
    this.ino = attr.ino;
    this.mtimeMs = Number(attr.mtimeSec) * 1000 + attr.mtimeNsec / 1_000_000;
    this.atimeMs = Number(attr.atimeSec) * 1000 + attr.atimeNsec / 1_000_000;
    this.ctimeMs = Number(attr.ctimeSec) * 1000 + attr.ctimeNsec / 1_000_000;
    this.kind = attr.kind;
  }

  isFile(): boolean {
    return this.kind === FsFileType.REGULAR;
  }

  isDirectory(): boolean {
    return this.kind === FsFileType.DIRECTORY;
  }

  isSymbolicLink(): boolean {
    return this.kind === FsFileType.SYMLINK;
  }
}

/** Directory entry returned by `RemoteFs.readdir(path, { withFileTypes: true })`. */
export class RemoteDirent {
  constructor(
    readonly name: string,
    readonly ino: bigint,
    readonly kind: FsFileType,
  ) {}

  isFile(): boolean {
    return this.kind === FsFileType.REGULAR;
  }

  isDirectory(): boolean {
    return this.kind === FsFileType.DIRECTORY;
  }

  isSymbolicLink(): boolean {
    return this.kind === FsFileType.SYMLINK;
  }
}

/**
 * Splits and normalizes a path relative to the mount root.
 * Rejects NUL bytes (`EINVAL`) and `..` segments that escape the mount root (`EACCES`).
 */
function normalizeSegments(rawParts: Iterable<string>, base: readonly string[] = []): string[] {
  const segments = [...base];
  for (const part of rawParts) {
    if (part.includes('\0')) {
      throw new RemoteFsError('EINVAL', Errno.EINVAL, 'path contains NUL byte');
    }
    if (part === '' || part === '.') continue;
    if (part === '..') {
      if (segments.length === 0) {
        throw new RemoteFsError('EACCES', Errno.EACCES, 'path escapes mount root');
      }
      segments.pop();
      continue;
    }
    segments.push(part);
  }
  return segments;
}

function normalizePath(input: string): string[] {
  if (input.includes('\0')) {
    throw new RemoteFsError('EINVAL', Errno.EINVAL, 'path contains NUL byte');
  }
  return normalizeSegments(input.split(/[\\/]/));
}

function isAbsolutePath(target: string): boolean {
  return target.startsWith('/') || target.startsWith('\\') || /^[A-Za-z]:[\\/]/.test(target);
}

function stripMountRoot(target: string, root: string): string | undefined {
  const normTarget = target.replaceAll('\\', '/');
  const normRoot = root.replaceAll('\\', '/').replace(/\/+$/, '') || '/';
  if (normTarget === normRoot) return '';
  if (normRoot === '/') {
    return normTarget.startsWith('/') ? normTarget.slice(1) : undefined;
  }
  const prefix = `${normRoot}/`;
  return normTarget.startsWith(prefix) ? normTarget.slice(prefix.length) : undefined;
}

function concatChunks(chunks: Uint8Array[], totalBytes: number): Uint8Array {
  if (chunks.length === 0) return new Uint8Array(0);
  if (chunks.length === 1) return chunks[0];
  const out = new Uint8Array(totalBytes);
  let offset = 0;
  for (const chunk of chunks) {
    out.set(chunk, offset);
    offset += chunk.length;
  }
  return out;
}

function unexpectedResponse(operation: string, got: FsResponse['body']['case']): RemoteFsError {
  return new RemoteFsError(
    'EIO',
    Errno.EIO,
    `unexpected response "${got ?? 'empty'}" for fs ${operation}`,
  );
}

/**
 * `node:fs/promises`-style client wrapper over an RBEP v1 file stream.
 *
 * All paths are confined to the mounted `root`; `..` traversals escaping the
 * mount root are rejected with `RemoteFsError('EACCES', ...)`.
 */
export class RemoteFs implements AsyncDisposable {
  readonly root: string;
  readonly maxIoBytes: number;
  readonly capabilities: readonly string[];
  private readonly rootIno: bigint;

  constructor(
    private readonly handle: FsStreamHandle,
    root: string,
    mounted: FsMounted,
  ) {
    this.root = root;
    this.maxIoBytes = mounted.maxIoBytes > 0 ? mounted.maxIoBytes : DEFAULT_MAX_IO_BYTES;
    this.capabilities = Object.freeze([...mounted.capabilities]);
    this.rootIno = mounted.root?.ino ?? 1n;
  }

  /** Returns file metadata, following a symlink at the final component. */
  async stat(path: string): Promise<RemoteStats> {
    const attr = await this.resolve(path, true);
    return new RemoteStats(attr);
  }

  /** Returns file metadata without following a symlink at the final component. */
  async lstat(path: string): Promise<RemoteStats> {
    const attr = await this.resolve(path, false);
    return new RemoteStats(attr);
  }

  /** Returns `true` if `path` exists (following symlinks), or `false` on `ENOENT`/`ENOTDIR`. */
  async exists(path: string): Promise<boolean> {
    try {
      await this.stat(path);
      return true;
    } catch (error) {
      if (
        error instanceof RemoteFsError &&
        (error.code === 'ENOENT' || error.code === 'ENOTDIR')
      ) {
        return false;
      }
      throw error;
    }
  }

  readFile(path: string, encoding: BufferEncoding): Promise<string>;
  readFile(path: string, options: { encoding: BufferEncoding; maxBytes?: number }): Promise<string>;
  readFile(path: string, options?: { encoding?: undefined; maxBytes?: number }): Promise<Uint8Array>;
  async readFile(
    path: string,
    encodingOrOptions?: BufferEncoding | ReadFileOptions,
  ): Promise<string | Uint8Array> {
    const encoding =
      typeof encodingOrOptions === 'string' ? encodingOrOptions : encodingOrOptions?.encoding;
    const maxBytes =
      typeof encodingOrOptions === 'string' ? undefined : encodingOrOptions?.maxBytes;
    if (maxBytes !== undefined && maxBytes < 0) {
      throw new RemoteFsError('EINVAL', Errno.EINVAL, 'maxBytes must be non-negative');
    }

    const attr = await this.resolve(path, true);
    if (attr.kind === FsFileType.DIRECTORY) {
      throw new RemoteFsError('EISDIR', Errno.EISDIR, 'illegal operation on a directory');
    }

    const opened = await this.call({
      case: 'open',
      value: { flags: LINUX_O_RDONLY, ino: attr.ino, writeback: false },
    });
    if (opened.case !== 'opened') {
      throw unexpectedResponse('open', opened.case);
    }

    const { fh } = opened.value;
    const chunks: Uint8Array[] = [];
    let totalBytes = 0;
    let failed = false;

    try {
      let offset = 0;
      while (true) {
        const toRead =
          maxBytes === undefined
            ? this.maxIoBytes
            : Math.min(this.maxIoBytes, maxBytes - totalBytes);
        if (toRead <= 0) break;

        const reply = await this.call({
          case: 'read',
          value: { fh, ino: attr.ino, offset: BigInt(offset), size: toRead },
        });
        if (reply.case !== 'data') {
          throw unexpectedResponse('read', reply.case);
        }

        const { data, eof } = reply.value;
        if (data.length > 0) {
          chunks.push(data);
          offset += data.length;
          totalBytes += data.length;
        }
        if (eof || data.length === 0) break;
      }
    } catch (error) {
      failed = true;
      throw error;
    } finally {
      if (failed) {
        await this.release(attr.ino, fh).catch(() => {});
      } else {
        await this.release(attr.ino, fh);
      }
    }

    const bytes = concatChunks(chunks, totalBytes);
    if (encoding !== undefined) {
      return Buffer.from(bytes.buffer, bytes.byteOffset, bytes.byteLength).toString(encoding);
    }
    return bytes;
  }

  readdir(path?: string): Promise<string[]>;
  readdir(
    path: string,
    options: { withFileTypes: true; maxEntries?: number },
  ): Promise<RemoteDirent[]>;
  readdir(
    path?: string,
    options?: { withFileTypes?: false; maxEntries?: number },
  ): Promise<string[]>;
  async readdir(
    path = '',
    options?: ReaddirOptions,
  ): Promise<string[] | RemoteDirent[]> {
    const withFileTypes = options?.withFileTypes ?? false;
    const maxEntries = options?.maxEntries;

    const attr = await this.resolve(path, true);
    if (attr.kind !== FsFileType.DIRECTORY) {
      throw new RemoteFsError('ENOTDIR', Errno.ENOTDIR, 'not a directory');
    }

    if (maxEntries !== undefined && maxEntries <= 0) {
      return [];
    }

    const entries: RemoteDirent[] = [];
    let offset = 0n;

    while (true) {
      const remaining = maxEntries === undefined ? 0 : maxEntries - entries.length;
      if (maxEntries !== undefined && remaining <= 0) break;

      const reply = await this.call({
        case: 'readdirplus',
        value: { ino: attr.ino, maxEntries: remaining, offset },
      });
      if (reply.case !== 'readdirplus') {
        throw unexpectedResponse('readdirplus', reply.case);
      }

      const page = reply.value.entries;
      if (page.length === 0) break;

      for (const entry of page) {
        const name = textDecoder.decode(entry.name);
        entries.push(
          new RemoteDirent(name, entry.ino, entry.attr?.kind ?? FsFileType.UNSPECIFIED),
        );
        offset = entry.offset;
        if (maxEntries !== undefined && entries.length >= maxEntries) break;
      }

      if (reply.value.eof) break;
    }

    return withFileTypes ? entries : entries.map((entry) => entry.name);
  }

  /** Reads the target of a symbolic link. */
  async readlink(path: string): Promise<string> {
    const attr = await this.resolve(path, false);
    return this.readlinkIno(attr.ino);
  }

  /** Creates or truncates a file and writes `data` in chunks up to `maxIoBytes`. */
  async writeFile(
    path: string,
    data: Uint8Array | string,
    options?: WriteFileOptions,
  ): Promise<void> {
    const segments = normalizePath(path);
    if (segments.length === 0) {
      throw new RemoteFsError('EISDIR', Errno.EISDIR, 'cannot write to mount root');
    }

    const parent = await this.resolveSegments(segments.slice(0, -1), true, 0);
    if (parent.kind !== FsFileType.DIRECTORY) {
      throw new RemoteFsError('ENOTDIR', Errno.ENOTDIR, 'parent is not a directory');
    }

    const name = segments[segments.length - 1];
    const bytes = typeof data === 'string' ? textEncoder.encode(data) : data;
    const mode = options?.mode ?? DEFAULT_FILE_MODE;

    const created = await this.call({
      case: 'create',
      value: {
        flags: LINUX_O_WRONLY | LINUX_O_TRUNC,
        mode,
        name: textEncoder.encode(name),
        parent: parent.ino,
        writeback: false,
      },
    });
    if (created.case !== 'created') {
      throw unexpectedResponse('create', created.case);
    }

    const ino = created.value.attr?.ino ?? 0n;
    const { fh } = created.value;
    let failed = false;

    try {
      let offset = 0;
      while (offset < bytes.length) {
        const chunk = bytes.subarray(offset, Math.min(offset + this.maxIoBytes, bytes.length));
        const reply = await this.call({
          case: 'write',
          value: { data: chunk, fh, ino, offset: BigInt(offset) },
        });
        if (reply.case !== 'written') {
          throw unexpectedResponse('write', reply.case);
        }
        const { written } = reply.value;
        if (written <= 0) {
          throw new RemoteFsError('EIO', Errno.EIO, 'short write: 0 bytes written');
        }
        offset += written;
      }
    } catch (error) {
      failed = true;
      throw error;
    } finally {
      if (failed) {
        await this.release(ino, fh).catch(() => {});
      } else {
        await this.release(ino, fh);
      }
    }
  }

  /** Creates a directory (and missing parents when `options.recursive` is `true`). */
  async mkdir(path: string, options?: MkdirOptions): Promise<void> {
    const segments = normalizePath(path);
    const mode = options?.mode ?? DEFAULT_DIR_MODE;
    const recursive = options?.recursive ?? false;

    if (segments.length === 0) {
      if (recursive) return;
      throw new RemoteFsError('EEXIST', Errno.EEXIST, 'mount root already exists');
    }

    if (!recursive) {
      const parent = await this.resolveSegments(segments.slice(0, -1), true, 0);
      if (parent.kind !== FsFileType.DIRECTORY) {
        throw new RemoteFsError('ENOTDIR', Errno.ENOTDIR, 'parent is not a directory');
      }
      const name = segments[segments.length - 1];
      const reply = await this.call({
        case: 'mkdir',
        value: { mode, name: textEncoder.encode(name), parent: parent.ino },
      });
      if (reply.case !== 'entry') {
        throw unexpectedResponse('mkdir', reply.case);
      }
      return;
    }

    let currentIno = this.rootIno;
    const prefix: string[] = [];

    for (let i = 0; i < segments.length; i += 1) {
      const segment = segments[i];
      const isLast = i === segments.length - 1;
      let attr: FsAttr;
      try {
        attr = await this.lookup(currentIno, segment);
        if (attr.kind === FsFileType.SYMLINK) {
          attr = await this.resolveSegments([...prefix, segment], true, 0);
        }
        if (attr.kind !== FsFileType.DIRECTORY) {
          throw isLast
            ? new RemoteFsError('EEXIST', Errno.EEXIST, 'file exists and is not a directory')
            : new RemoteFsError('ENOTDIR', Errno.ENOTDIR, 'not a directory');
        }
      } catch (error) {
        if (!(error instanceof RemoteFsError) || error.code !== 'ENOENT') {
          throw error;
        }
        try {
          const reply = await this.call({
            case: 'mkdir',
            value: { mode, name: textEncoder.encode(segment), parent: currentIno },
          });
          if (reply.case !== 'entry' || !reply.value.attr) {
            throw unexpectedResponse('mkdir', reply.case);
          }
          attr = reply.value.attr;
        } catch (mkdirError) {
          if (mkdirError instanceof RemoteFsError && mkdirError.code === 'EEXIST') {
            attr = await this.lookup(currentIno, segment);
            if (attr.kind !== FsFileType.DIRECTORY) {
              throw mkdirError;
            }
          } else {
            throw mkdirError;
          }
        }
      }
      currentIno = attr.ino;
      prefix.push(segment);
    }
  }

  /** Removes a file or symbolic link. */
  async unlink(path: string): Promise<void> {
    const segments = normalizePath(path);
    if (segments.length === 0) {
      throw new RemoteFsError('EISDIR', Errno.EISDIR, 'cannot unlink mount root');
    }
    const parent = await this.resolveSegments(segments.slice(0, -1), true, 0);
    const name = segments[segments.length - 1];
    const reply = await this.call({
      case: 'unlink',
      value: { name: textEncoder.encode(name), parent: parent.ino },
    });
    if (reply.case !== 'ok') {
      throw unexpectedResponse('unlink', reply.case);
    }
  }

  /** Removes an empty directory. */
  async rmdir(path: string): Promise<void> {
    const segments = normalizePath(path);
    if (segments.length === 0) {
      throw new RemoteFsError('EBUSY', Errno.EBUSY, 'cannot remove mount root');
    }
    const parent = await this.resolveSegments(segments.slice(0, -1), true, 0);
    const name = segments[segments.length - 1];
    const reply = await this.call({
      case: 'rmdir',
      value: { name: textEncoder.encode(name), parent: parent.ino },
    });
    if (reply.case !== 'ok') {
      throw unexpectedResponse('rmdir', reply.case);
    }
  }

  /** Removes a file, symlink, or (with `recursive: true`) a directory tree. */
  async rm(path: string, options?: RmOptions): Promise<void> {
    const recursive = options?.recursive ?? false;
    const force = options?.force ?? false;
    const segments = normalizePath(path);
    if (segments.length === 0) {
      throw new RemoteFsError('EBUSY', Errno.EBUSY, 'cannot remove mount root');
    }

    let parent: FsAttr;
    try {
      parent = await this.resolveSegments(segments.slice(0, -1), true, 0);
    } catch (error) {
      if (
        force &&
        error instanceof RemoteFsError &&
        (error.code === 'ENOENT' || error.code === 'ENOTDIR')
      ) {
        return;
      }
      throw error;
    }

    const name = segments[segments.length - 1];
    let target: FsAttr;
    try {
      target = await this.lookup(parent.ino, name);
    } catch (error) {
      if (force && error instanceof RemoteFsError && error.code === 'ENOENT') {
        return;
      }
      throw error;
    }

    if (target.kind === FsFileType.DIRECTORY) {
      if (!recursive) {
        throw new RemoteFsError('EISDIR', Errno.EISDIR, 'path is a directory');
      }
      await this.removeDirContents(target.ino);
      const reply = await this.call({
        case: 'rmdir',
        value: { name: textEncoder.encode(name), parent: parent.ino },
      });
      if (reply.case !== 'ok') {
        throw unexpectedResponse('rmdir', reply.case);
      }
      return;
    }

    const reply = await this.call({
      case: 'unlink',
      value: { name: textEncoder.encode(name), parent: parent.ino },
    });
    if (reply.case !== 'ok') {
      throw unexpectedResponse('unlink', reply.case);
    }
  }

  /** Renames or moves an entry within the mount. */
  async rename(oldPath: string, newPath: string): Promise<void> {
    const oldSegments = normalizePath(oldPath);
    const newSegments = normalizePath(newPath);
    if (oldSegments.length === 0 || newSegments.length === 0) {
      throw new RemoteFsError('EINVAL', Errno.EINVAL, 'cannot rename mount root');
    }

    const oldParent = await this.resolveSegments(oldSegments.slice(0, -1), true, 0);
    const newParent = await this.resolveSegments(newSegments.slice(0, -1), true, 0);
    const oldName = oldSegments[oldSegments.length - 1];
    const newName = newSegments[newSegments.length - 1];

    const reply = await this.call({
      case: 'rename',
      value: {
        flags: 0,
        name: textEncoder.encode(oldName),
        newName: textEncoder.encode(newName),
        newParent: newParent.ino,
        parent: oldParent.ino,
      },
    });
    if (reply.case !== 'ok') {
      throw unexpectedResponse('rename', reply.case);
    }
  }

  /** Closes the underlying RBEP file stream. */
  close(): void {
    this.handle.close();
  }

  async [Symbol.asyncDispose](): Promise<void> {
    this.close();
  }

  private async call(body: FsRequestBody): Promise<FsResponse['body']> {
    const response = await this.handle.request(body);
    if (response.case === 'error') {
      throw RemoteFsError.fromErrno(response.value.errno, response.value.message);
    }
    return response;
  }

  private async getattr(ino: bigint): Promise<FsAttr> {
    const reply = await this.call({ case: 'getattr', value: { ino } });
    if (reply.case !== 'attr' || !reply.value.attr) {
      throw unexpectedResponse('getattr', reply.case);
    }
    return reply.value.attr;
  }

  private async lookup(parent: bigint, name: string): Promise<FsAttr> {
    const reply = await this.call({
      case: 'lookup',
      value: { name: textEncoder.encode(name), parent },
    });
    if (reply.case !== 'entry' || !reply.value.attr) {
      throw unexpectedResponse('lookup', reply.case);
    }
    return reply.value.attr;
  }

  private async readlinkIno(ino: bigint): Promise<string> {
    const reply = await this.call({ case: 'readlink', value: { ino } });
    if (reply.case !== 'linkTarget') {
      throw unexpectedResponse('readlink', reply.case);
    }
    return textDecoder.decode(reply.value.target);
  }

  private async release(ino: bigint, fh: bigint): Promise<void> {
    const reply = await this.call({ case: 'release', value: { fh, ino, lockOwner: 0n } });
    if (reply.case !== 'ok') {
      throw unexpectedResponse('release', reply.case);
    }
  }

  private async resolve(path: string, followFinal: boolean): Promise<FsAttr> {
    return this.resolveSegments(normalizePath(path), followFinal, 0);
  }

  private async resolveSegments(
    segments: string[],
    followFinal: boolean,
    hops: number,
  ): Promise<FsAttr> {
    if (segments.length === 0) {
      return this.getattr(this.rootIno);
    }

    let currentIno = this.rootIno;
    const resolvedPrefix: string[] = [];

    for (let i = 0; i < segments.length; i += 1) {
      const name = segments[i];
      const isLast = i === segments.length - 1;
      const attr = await this.lookup(currentIno, name);

      if (attr.kind === FsFileType.SYMLINK && (!isLast || followFinal)) {
        if (hops >= MAX_SYMLINK_HOPS) {
          throw new RemoteFsError('ELOOP', Errno.ELOOP, 'too many levels of symbolic links');
        }
        const target = await this.readlinkIno(attr.ino);
        let nextBase: string[];
        if (isAbsolutePath(target)) {
          const relative = stripMountRoot(target, this.root);
          if (relative === undefined) {
            throw new RemoteFsError('EACCES', Errno.EACCES, 'symlink target escapes mount root');
          }
          nextBase = normalizeSegments(relative.split(/[\\/]/));
        } else {
          nextBase = normalizeSegments(target.split(/[\\/]/), resolvedPrefix);
        }
        const remaining = segments.slice(i + 1);
        const nextSegments = normalizeSegments(remaining, nextBase);
        return this.resolveSegments(nextSegments, followFinal, hops + 1);
      }

      if (isLast) return attr;
      currentIno = attr.ino;
      resolvedPrefix.push(name);
    }

    return this.getattr(currentIno);
  }

  private async removeDirContents(dirIno: bigint): Promise<void> {
    let offset = 0n;
    const children: { ino: bigint; isDir: boolean; name: Uint8Array }[] = [];

    while (true) {
      const reply = await this.call({
        case: 'readdirplus',
        value: { ino: dirIno, maxEntries: 0, offset },
      });
      if (reply.case !== 'readdirplus') {
        throw unexpectedResponse('readdirplus', reply.case);
      }
      const page = reply.value.entries;
      if (page.length === 0) break;
      for (const entry of page) {
        children.push({
          ino: entry.ino,
          isDir: entry.attr?.kind === FsFileType.DIRECTORY,
          name: entry.name,
        });
        offset = entry.offset;
      }
      if (reply.value.eof) break;
    }

    for (const child of children) {
      if (child.isDir) {
        await this.removeDirContents(child.ino);
        const reply = await this.call({
          case: 'rmdir',
          value: { name: child.name, parent: dirIno },
        });
        if (reply.case !== 'ok') {
          throw unexpectedResponse('rmdir', reply.case);
        }
      } else {
        const reply = await this.call({
          case: 'unlink',
          value: { name: child.name, parent: dirIno },
        });
        if (reply.case !== 'ok') {
          throw unexpectedResponse('unlink', reply.case);
        }
      }
    }
  }
}

/** Opens an RBEP v1 file stream on `client` for `root` and wraps it in a `RemoteFs` client. */
export async function openRemoteFs(
  client: ClientSession,
  root: string,
  options?: OpenRemoteFsOptions,
): Promise<RemoteFs> {
  const handle = client.openFs({
    lockMode: options?.lockMode ?? FsLockMode.LOCAL,
    readOnly: options?.readOnly ?? false,
    root: textEncoder.encode(root),
  });
  const mounted = await handle.mounted;
  return new RemoteFs(handle, root, mounted);
}
