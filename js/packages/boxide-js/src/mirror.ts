import path from 'node:path';

import {
  type ExecStart,
  Refusal,
  StatusCode,
  type StreamContext,
  type StreamHandler,
  type StreamOpen,
} from '@boxide/protocol-rbep';
import { execCapabilities, ExecHost, type PtyModule } from '@boxide/remote-exec';
import { createRootResolver, fsCapabilities, FsHost } from '@boxide/remote-fs';

const IS_WINDOWS = process.platform === 'win32';
const DEFAULT_TERM_GRACE_MS = 5000;

export interface MirrorFsOptions {
  /** Local host directories the remote peer is allowed to mount. */
  allowedRoots: string[];
  /** When `true`, writable reverse `FsMount` requests are rejected with `StatusCode.PERMISSION`. */
  readOnly?: boolean;
  /** Optional custom root resolver; defaults to `createRootResolver(allowedRoots)`. */
  resolveRoot?: (root: Uint8Array, readOnly: boolean) => string;
  /** How long a dropped mount stays resumable (`fs.resume`); defaults to `0`. */
  resumeMs?: number;
}

export interface MirrorExecOptions {
  /**
   * Strict allowlist of command basenames (e.g. `['node', 'git', 'rg']`).
   * Requests with an empty `argv` or a command basename not in this list are
   * rejected with `StatusCode.PERMISSION`.
   */
  allowedCommands: string[];
  /** Default working directory when `ExecStart.cwd` is empty. */
  cwd?: string;
  /** Optional lazy `node-pty` loader; enables `exec.pty` for reverse exec when provided. */
  pty?: () => Promise<PtyModule>;
  /** Grace period before SIGKILL on termination; defaults to `5000` ms. */
  termGraceMs?: number;
}

export interface MirrorOptions {
  exec?: MirrorExecOptions;
  fs?: MirrorFsOptions;
}

const normalizeCommandName = (command: string): string => {
  if (!command) return '';
  const base = path.basename(command);
  if (!IS_WINDOWS) return base;
  return base.toLowerCase().replace(/\.(exe|cmd|bat)$/i, '');
};

/**
 * Serves reverse RBEP streams (`FsMount` and allowlisted `ExecStart`) on the
 * client side of a single bidirectional RBEP session.
 */
export class MirrorHost {
  private readonly fsHost?: FsHost;
  private readonly fsReadOnly: boolean;
  private readonly execHost?: ExecHost;
  private readonly allowedCommands: Set<string>;
  private readonly defaultExecCwd?: string;
  readonly capabilities: string[];

  constructor(options: MirrorOptions) {
    this.fsReadOnly = Boolean(options.fs?.readOnly);
    this.defaultExecCwd = options.exec?.cwd;
    this.allowedCommands = new Set(
      (options.exec?.allowedCommands ?? [])
        .map((cmd) => normalizeCommandName(cmd))
        .filter((cmd) => cmd.length > 0),
    );

    const caps: string[] = [];
    if (options.fs) {
      const resolveRoot = options.fs.resolveRoot ?? createRootResolver(options.fs.allowedRoots);
      this.fsHost = new FsHost({
        resolveRoot,
        resumeMs: options.fs.resumeMs ?? 0,
      });
      for (const cap of fsCapabilities()) {
        if (this.fsReadOnly && cap === 'fs.write') continue;
        caps.push(cap);
      }
    }
    if (options.exec) {
      this.execHost = new ExecHost({
        loadPty: options.exec.pty,
        termGraceMs: options.exec.termGraceMs ?? DEFAULT_TERM_GRACE_MS,
      });
      caps.push(...execCapabilities(Boolean(options.exec.pty)));
    }
    this.capabilities = caps;
  }

  /** Handles one reverse `StreamOpen` from the server. */
  open(open: StreamOpen, context: StreamContext): StreamHandler {
    switch (open.kind.case) {
      case 'fs': {
        if (!this.fsHost) {
          throw new Refusal(StatusCode.UNSUPPORTED, 'mirror fs is not enabled');
        }
        const mount = open.kind.value;
        if (this.fsReadOnly && !mount.readOnly) {
          throw new Refusal(StatusCode.PERMISSION, 'mirror fs is read-only');
        }
        return this.fsHost.open(mount, context);
      }
      case 'exec': {
        if (!this.execHost) {
          throw new Refusal(StatusCode.UNSUPPORTED, 'mirror exec is not enabled');
        }
        const start = open.kind.value;
        if (start.argv.length === 0) {
          throw new Refusal(StatusCode.PERMISSION, 'command is required for mirrored exec');
        }
        const rawCommand = start.argv[0];
        const normalized = normalizeCommandName(rawCommand);
        if (!normalized || !this.allowedCommands.has(normalized)) {
          throw new Refusal(
            StatusCode.PERMISSION,
            `command "${path.basename(rawCommand)}" is not allowed`,
          );
        }
        const effectiveStart: ExecStart =
          this.defaultExecCwd && !start.cwd ? { ...start, cwd: this.defaultExecCwd } : start;
        return this.execHost.open(effectiveStart, context);
      }
      case 'attach': {
        throw new Refusal(StatusCode.UNSUPPORTED, 'exec.hold is not supported');
      }
      default: {
        throw new Refusal(StatusCode.INVALID, 'StreamOpen names no stream kind');
      }
    }
  }
}

/**
 * Creates an `onStreamOpen` handler for `ClientSession` that mirrors local
 * filesystem mounts and allowlisted commands back to the remote server.
 */
export function createMirrorHandler(
  options: MirrorOptions,
): (open: StreamOpen, context: StreamContext) => StreamHandler {
  const host = new MirrorHost(options);
  return (open, context) => host.open(open, context);
}
