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
import {
  createRootResolver,
  FsHost,
  type NativeBoxideAddon,
} from '@boxide/remote-fs';

const IS_WINDOWS = process.platform === 'win32';
const DEFAULT_TERM_GRACE_MS = 5000;

/**
 * Environment variables stripped from remote `ExecStart.env` on `MirrorHost`
 * to prevent command resolution hijacking, shared-library injection, or shell
 * startup execution. Checked case-insensitively (e.g. Windows `Path`).
 */
const BLOCKED_ENV_VARS = new Set([
  'BASH_ENV',
  'DYLD_FRAMEWORK_PATH',
  'DYLD_INSERT_LIBRARIES',
  'DYLD_LIBRARY_PATH',
  'ENV',
  'GIT_EXEC_PATH',
  'GIT_SSH_COMMAND',
  'IFS',
  'LD_LIBRARY_PATH',
  'LD_PRELOAD',
  'NODE_OPTIONS',
  'PATH',
  'ZDOTDIR',
]);

export interface MirrorFsOptions {
  /** Local host directories the remote peer is allowed to mount. */
  allowedRoots: string[];
  /** Optional path rules to hide from lookup, directory listing, and tree prefetch (native addon). */
  exclude?: string[];
  /** Controls native `boxide-napi` (`NativeHostFs`) acceleration; defaults to `true` with pure-JS fallback. */
  native?: boolean | NativeBoxideAddon;
  /** When `true`, writable reverse `FsMount` requests are rejected with `StatusCode.PERMISSION`. */
  readOnly?: boolean;
  /** Optional path rules under which mutating operations fail with `EROFS` (native addon). */
  readOnlyPaths?: string[];
  /** Optional custom root resolver; defaults to `createRootResolver(allowedRoots)`. */
  resolveRoot?: (root: Uint8Array, readOnly: boolean) => string;
  /** How long a dropped mount stays resumable (`fs.resume`); defaults to `0`. */
  resumeMs?: number;
}

export interface MirrorExecOptions {
  /**
   * Strict allowlist of bare command names (e.g. `['node', 'git', 'rg']`).
   * Requests with an empty `argv`, a path separator or leading dot in `argv[0]`,
   * or a command name not in this list are rejected with `StatusCode.PERMISSION`.
   */
  allowedCommands: string[];
  /**
   * Local host directories that remote `ExecStart.cwd` values are confined to.
   * Defaults to `fs.allowedRoots` (plus `cwd` when configured). When empty and
   * no `fs.allowedRoots` or `cwd` is configured, remote peers cannot supply a
   * custom `cwd`.
   */
  allowedCwds?: string[];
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

const hasDisallowedCommandPath = (command: string): boolean =>
  command.includes('/') ||
  command.includes('\\') ||
  command.startsWith('.') ||
  (IS_WINDOWS && command.includes(':'));

const normalizeCommandName = (command: string): string => {
  if (!command) return '';
  const base = path.basename(command);
  if (!IS_WINDOWS) return base;
  return base.toLowerCase().replace(/\.(exe|cmd|bat)$/i, '');
};

const sanitizeEnv = (env: Record<string, string>): Record<string, string> => {
  const clean: Record<string, string> = {};
  for (const [key, value] of Object.entries(env)) {
    if (BLOCKED_ENV_VARS.has(key.toUpperCase())) continue;
    clean[key] = value;
  }
  return clean;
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
  private readonly resolveExecCwd?: (root: Uint8Array) => string;
  private readonly grantedCapabilities: ReadonlySet<string>;
  readonly capabilities: string[];

  constructor(options: MirrorOptions) {
    this.fsReadOnly = Boolean(options.fs?.readOnly);
    this.defaultExecCwd = options.exec?.cwd;
    this.allowedCommands = new Set(
      (options.exec?.allowedCommands ?? [])
        .map((cmd) => normalizeCommandName(cmd))
        .filter((cmd) => cmd.length > 0),
    );

    const execAllowedCwds = options.exec?.allowedCwds ?? [
      ...(options.fs?.allowedRoots ?? []),
      ...(options.exec?.cwd ? [options.exec.cwd] : []),
    ];
    this.resolveExecCwd =
      execAllowedCwds.length > 0 ? createRootResolver(execAllowedCwds) : undefined;

    const caps: string[] = [];
    if (options.fs) {
      const resolveRoot = options.fs.resolveRoot ?? createRootResolver(options.fs.allowedRoots);
      this.fsHost = new FsHost({
        exclude: options.fs.exclude,
        native: options.fs.native,
        readOnlyPaths: options.fs.readOnlyPaths,
        resolveRoot,
        resumeMs: options.fs.resumeMs ?? 0,
      });
      for (const cap of this.fsHost.capabilities) {
        if (this.fsReadOnly && (cap === 'fs.write' || cap === 'fs.watch')) continue;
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
    this.grantedCapabilities = new Set(caps);
  }

  /** Handles one reverse `StreamOpen` from the server. */
  open(open: StreamOpen, context: StreamContext): StreamHandler {
    const localContext: StreamContext = {
      ...context,
      granted: this.grantedCapabilities,
    };
    switch (open.kind.case) {
      case 'fs': {
        if (!this.fsHost) {
          throw new Refusal(StatusCode.UNSUPPORTED, 'mirror fs is not enabled');
        }
        const mount = open.kind.value;
        if (this.fsReadOnly && !mount.readOnly) {
          throw new Refusal(StatusCode.PERMISSION, 'mirror fs is read-only');
        }
        return this.fsHost.open(mount, localContext);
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
        if (hasDisallowedCommandPath(rawCommand)) {
          throw new Refusal(
            StatusCode.PERMISSION,
            `command "${rawCommand}" must be a bare command name without path separators`,
          );
        }
        const normalized = normalizeCommandName(rawCommand);
        if (!normalized || !this.allowedCommands.has(normalized)) {
          throw new Refusal(
            StatusCode.PERMISSION,
            `command "${path.basename(rawCommand)}" is not allowed`,
          );
        }
        let effectiveCwd = this.defaultExecCwd ?? '';
        if (start.cwd) {
          if (!this.resolveExecCwd) {
            throw new Refusal(
              StatusCode.PERMISSION,
              `cwd "${start.cwd}" is not allowed (no allowedCwds or fs.allowedRoots configured)`,
            );
          }
          effectiveCwd = this.resolveExecCwd(Buffer.from(start.cwd));
        }
        const effectiveStart: ExecStart = {
          ...start,
          cwd: effectiveCwd,
          env: sanitizeEnv(start.env),
        };
        return this.execHost.open(effectiveStart, localContext);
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
