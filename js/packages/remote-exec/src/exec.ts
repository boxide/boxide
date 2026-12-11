import { type ChildProcess, spawn, type SpawnOptions, type StdioOptions } from 'node:child_process';
import { constants as fsConstants, promises as fsp } from 'node:fs';
import { constants as osConstants } from 'node:os';
import path from 'node:path';

import {
  type ExecInput,
  ExecOutputSchema,
  type ExecStart,
  type Frame,
  Refusal,
  StatusCode,
  type StreamContext,
  type StreamHandler,
} from '@boxide/protocol-rbep';
import { create, type MessageInitShape } from '@bufbuild/protobuf';
import { errorMessageFrom } from '@moeru/std';
import { env as hostEnv, isWindows } from 'std-env';

type OutputBody = MessageInitShape<typeof ExecOutputSchema>['body'];

/** The slice of a `node-pty` PTY this module drives. */
export interface Pty {
  kill: (signal?: string) => void;
  onData: (listener: (data: string) => void) => unknown;
  onExit: (listener: (event: { exitCode: number; signal?: number }) => void) => unknown;
  pause: () => void;
  pid: number;
  resize: (cols: number, rows: number) => void;
  resume: () => void;
  write: (data: string | Buffer) => void;
}

export interface PtyModule {
  spawn: (
    file: string,
    args: string[],
    options: {
      cols: number;
      cwd: string;
      encoding: null;
      env: Record<string, string>;
      name: string;
      rows: number;
    },
  ) => Pty;
}

const DEFAULT_EXTENSION_DEADLINE_MS = 1000;

export interface ExecHostOptions {
  /**
   * Maximum time in milliseconds to wait for `onStart` to finish after the
   * command exits before sending `ExecExited` without extensions. Defaults to 1000ms.
   */
  extensionDeadlineMs?: number;
  /** Loads `node-pty` lazily; a host without it does not grant `exec.pty`. */
  loadPty?: () => Promise<PtyModule>;
  /**
   * Optional hook invoked when an `ExecStart` arrives on a session with
   * negotiated extensions. Runs concurrently with command execution; negotiated
   * keys returned are sent in a `Frame` carrying `extensions` before `ExecExited`.
   * Errors and timeouts are swallowed so command exit status is unaffected.
   */
  onStart?: (
    start: ExecStart,
    context: StreamContext,
  ) => Promise<Record<string, Uint8Array> | void> | Record<string, Uint8Array> | void;
  /** Spec §5: how long `TERM` waits before the tree is ended, without `exec.signals.posix`. */
  termGraceMs: number;
}

/** The exec capabilities this implementation can grant on this host (spec §7). */
export const execCapabilities = (pty: boolean): string[] => {
  const caps = ['exec'];
  if (pty) caps.push('exec.pty');
  // Children start in their own process group, which POSIX signals reach whole.
  if (!isWindows) caps.push('exec.pgroup', 'exec.signals.posix');
  // TODO(executor-exec-hold): `exec.hold` (keeping a process and its output
  // across a dropped stream) is not implemented; a client asking for it is
  // not granted it. Revisit when a client reattaches after reconnects.
  return caps;
};

export class ExecHost {
  constructor(private readonly options: ExecHostOptions) {}

  open(start: ExecStart, context: StreamContext): StreamHandler {
    if (!context.granted.has('exec'))
      throw new Refusal(StatusCode.UNSUPPORTED, 'exec was not granted');
    if (start.tty && !context.granted.has('exec.pty')) {
      throw new Refusal(StatusCode.UNSUPPORTED, 'exec.pty was not granted');
    }
    const stream = new ExecStream(context, this.options);
    void stream.start(start);
    return stream;
  }
}

type Running = { kind: 'pipe'; child: ChildProcess } | { kind: 'pty'; pty: Pty };

class ExecStream implements StreamHandler {
  private running?: Running;
  private ended = false;
  private exited = false;
  private exitFrameQueued = false;
  private extensionsSent = false;
  private extensionsPromise?: Promise<Record<string, Uint8Array> | undefined>;
  private readonly pending: ExecInput[] = [];
  /** Output sends in order, so `exited` never overtakes the last bytes. */
  private chain: Promise<void> = Promise.resolve();

  constructor(
    private readonly context: StreamContext,
    private readonly options: ExecHostOptions,
  ) {}

  async start(start: ExecStart) {
    if (this.options.onStart && this.context.extensions.size > 0) {
      this.extensionsPromise = this.runOnStart(start);
    }
    const cwd = start.cwd || process.cwd();
    try {
      const stat = await fsp.stat(cwd);
      if (!stat.isDirectory()) throw new Error('not a directory');
    } catch {
      this.context.close(StatusCode.NOT_FOUND, `cwd ${cwd} is not a directory`);
      return;
    }
    const env = start.clearEnv
      ? { ...start.env }
      : { ...(hostEnv as Record<string, string>), ...start.env };
    const argv =
      start.argv.length > 0
        ? start.argv
        : isWindows
          ? [env.COMSPEC || env.ComSpec || 'cmd.exe']
          : [env.SHELL || '/bin/sh'];
    const [file, ...args] = argv;
    const program = await resolveProgram(file, cwd, env.PATH ?? env.Path ?? '');
    if (!program) {
      this.context.close(StatusCode.NOT_FOUND, `${file}: command not found`);
      return;
    }
    if (this.ended) return;
    let spawned: Running | undefined;
    try {
      spawned = start.tty
        ? await this.spawnPty(program, args, cwd, env, start.tty.cols, start.tty.rows)
        : await this.spawnPipe(program, args, cwd, env, start.noStdin);
    } catch (error) {
      // A program that cannot start is refused before `started` (spec §5).
      const code = (error as NodeJS.ErrnoException).code;
      this.context.close(
        code === 'ENOENT' || code === 'EACCES' ? StatusCode.NOT_FOUND : StatusCode.INTERNAL,
        errorMessageFrom(error) ?? String(error),
      );
      return;
    }
    if (!spawned) return;
    this.running = spawned;
    if (this.ended) {
      this.signal(this.running, 'KILL');
      return;
    }
    const pid = this.running.kind === 'pty' ? this.running.pty.pid : (this.running.child.pid ?? 0);
    this.output({ case: 'started', value: { pid: BigInt(pid), process: '' } });
    for (const input of this.pending.splice(0)) this.input(input);
  }

  private async spawnPipe(
    program: string,
    args: string[],
    cwd: string,
    env: Record<string, string>,
    noStdin: boolean,
  ): Promise<Running> {
    const stdio: StdioOptions = [noStdin ? 'ignore' : 'pipe', 'pipe', 'pipe'];
    const options: SpawnOptions = {
      cwd,
      // A new process group, so a signal reaches the whole command (`exec.pgroup`).
      detached: !isWindows,
      env,
      stdio,
      windowsHide: true,
    };
    let child: ChildProcess;
    if (isWindows && /\.(cmd|bat)$/i.test(program)) {
      const comspec = env.COMSPEC || env.ComSpec || 'cmd.exe';
      const cmdLine = buildCmdExeCommandLine(program, args);
      child = spawn(comspec, ['/d', '/s', '/c', cmdLine], {
        ...options,
        windowsVerbatimArguments: true,
      });
    } else {
      child = spawn(program, args, options);
    }
    this.attachPipe(child.stdout, 'stdout');
    this.attachPipe(child.stderr, 'stderr');
    child.stdin?.on('error', () => {
      // The command closed its stdin; later input is dropped.
    });
    // `close` comes after both the exit and the end of stdout and stderr (spec §5: end of stream).
    child.on('close', (code, signal) =>
      this.exit(code, signal ? signal.replace(/^SIG/, '') : undefined),
    );
    // `spawn` or `error` comes first: whether the program started at all.
    await new Promise<void>((resolve, reject) => {
      child.once('spawn', () => resolve());
      child.once('error', (error) => {
        this.exited = true;
        reject(error);
      });
    });
    return { child, kind: 'pipe' as const };
  }

  private async spawnPty(
    program: string,
    args: string[],
    cwd: string,
    env: Record<string, string>,
    cols: number,
    rows: number,
  ): Promise<Running | undefined> {
    if (!this.options.loadPty) throw new Error('no PTY module');
    const ptyModule = await this.options.loadPty();
    if (this.ended) return undefined;
    const pty = ptyModule.spawn(program, args, {
      cols: cols || 80,
      cwd,
      encoding: null,
      env: { TERM: 'xterm-256color', ...env },
      name: env.TERM ?? 'xterm-256color',
      rows: rows || 24,
    });
    let inflight = 0;
    pty.onData((data) => {
      inflight += 1;
      pty.pause();
      const buf = typeof data === 'string' ? Buffer.from(data) : data;
      void this.sendOutputChunks('stdout', buf).finally(() => {
        inflight -= 1;
        if (inflight === 0) pty.resume();
      });
    });
    pty.onExit(({ exitCode, signal }) => {
      const name = signal ? signalName(signal) : undefined;
      this.exit(name ? null : exitCode, name);
    });
    return { kind: 'pty' as const, pty };
  }

  private attachPipe(source: NodeJS.ReadableStream | null, which: 'stdout' | 'stderr') {
    if (!source) return;
    let inflight = 0;
    source.on('data', (chunk: Buffer) => {
      inflight += 1;
      source.pause();
      void this.sendOutputChunks(which, chunk).finally(() => {
        inflight -= 1;
        if (inflight === 0) source.resume();
      });
    });
  }

  private sendOutputChunks(which: 'stdout' | 'stderr', chunk: Uint8Array): Promise<void> {
    const maxChunk = Math.max(1024, this.context.peerFrameLimit - 1024);
    if (chunk.length <= maxChunk) {
      return this.output({ case: which, value: chunk });
    }
    let last: Promise<void> = Promise.resolve();
    for (let offset = 0; offset < chunk.length; offset += maxChunk) {
      last = this.output({
        case: which,
        value: chunk.subarray(offset, Math.min(offset + maxChunk, chunk.length)),
      });
    }
    return last;
  }

  private output(body: OutputBody) {
    const next = this.chain.then(() =>
      this.context
        .send({ case: 'execOutput', value: create(ExecOutputSchema, { body }) })
        .catch(() => {
          // The stream or the session ended; the process is ended by `closed`.
        }),
    );
    this.chain = next;
    return next;
  }

  private async runOnStart(start: ExecStart): Promise<Record<string, Uint8Array> | undefined> {
    try {
      const raw = await this.options.onStart?.(start, this.context);
      if (!raw) return undefined;
      const filtered: Record<string, Uint8Array> = {};
      let count = 0;
      for (const [key, value] of Object.entries(raw)) {
        if (this.context.extensions.has(key)) {
          filtered[key] = value;
          count += 1;
        }
      }
      if (count === 0) return undefined;
      this.sendExtensions(filtered);
      return filtered;
    } catch {
      // Swallow hook errors so command exit code is completely unaffected.
      return undefined;
    }
  }

  private sendExtensions(extensions: Record<string, Uint8Array>) {
    if (this.extensionsSent || this.exitFrameQueued || this.ended) return;
    this.extensionsSent = true;
    const next = this.chain.then(() =>
      this.context.send({ case: undefined, value: undefined }, extensions).catch(() => {
        // The stream or the session ended.
      }),
    );
    this.chain = next;
  }

  private exit(code: number | null, signal: string | undefined) {
    if (this.exited) return;
    this.exited = true;
    const status =
      signal === undefined
        ? { case: 'code' as const, value: code ?? 0 }
        : { case: 'signal' as const, value: signal };
    void this.finishExit(status);
  }

  private async finishExit(
    status: { case: 'code'; value: number } | { case: 'signal'; value: string },
  ) {
    if (this.extensionsPromise && !this.extensionsSent && !this.ended) {
      const deadlineMs = this.options.extensionDeadlineMs ?? DEFAULT_EXTENSION_DEADLINE_MS;
      if (deadlineMs > 0) {
        let timer: ReturnType<typeof setTimeout> | undefined;
        try {
          await Promise.race([
            this.extensionsPromise,
            new Promise<void>((resolve) => {
              timer = setTimeout(resolve, deadlineMs);
              (timer as { unref?: () => void }).unref?.();
            }),
          ]);
        } finally {
          if (timer !== undefined) clearTimeout(timer);
        }
      }
    }
    if (this.ended) return;
    this.exitFrameQueued = true;
    await this.output({ case: 'exited', value: { status } });
    this.context.close(StatusCode.OK);
  }

  frame(frame: Frame) {
    if (frame.body.case !== 'execInput') {
      this.context.close(
        StatusCode.INVALID,
        `unexpected ${frame.body.case ?? 'empty'} frame on an exec stream`,
      );
      return;
    }
    if (!this.running) {
      this.pending.push(frame.body.value);
      return;
    }
    this.input(frame.body.value);
  }

  private input(input: ExecInput) {
    const running = this.running;
    if (!running || this.exited) return;
    const { body } = input;
    switch (body.case) {
      case 'stdin': {
        if (running.kind === 'pty') running.pty.write(Buffer.from(body.value));
        else running.child.stdin?.write(body.value);
        return;
      }
      case 'stdinEof': {
        // NOTICE: a PTY has no end of input; ^D is what a terminal sends, and
        // it ends input only for a program in canonical mode. REVIEW: spec §5
        // does not say what `stdin_eof` means with a PTY.
        if (running.kind === 'pty') running.pty.write('\u0004');
        else running.child.stdin?.end();
        return;
      }
      case 'signal': {
        this.signal(running, body.value);
        return;
      }
      case 'resize': {
        if (running.kind === 'pty')
          running.pty.resize(body.value.cols || 80, body.value.rows || 24);
        return;
      }
      default:
    }
  }

  private signal(running: Running, name: string) {
    const pid = running.kind === 'pty' ? running.pty.pid : running.child.pid;
    if (!pid) return;
    if (isWindows) {
      this.windowsSignal(running, name);
      return;
    }
    const signal = `SIG${name}` as NodeJS.Signals;
    if (!(signal in osConstants.signals)) {
      void this.output({ case: 'signalUnsupported', value: name });
      return;
    }
    try {
      // The command's whole process group (`exec.pgroup`).
      process.kill(-pid, signal);
    } catch {
      // The group already exited; its exit is reported on its own.
    }
  }

  private windowsSignal(running: Running, name: string) {
    switch (name) {
      case 'INT': {
        if (running.kind === 'pty') {
          running.pty.write('\u0003');
          return;
        }
        // NOTICE: Node cannot send CTRL_BREAK_EVENT to a console group, so a
        // piped command on Windows cannot be interrupted.
        void this.output({ case: 'signalUnsupported', value: name });
        return;
      }
      case 'TERM': {
        // NOTICE: without CTRL_BREAK_EVENT the grace period is all a command
        // gets before its tree is ended (spec §5 table).
        setTimeout(() => {
          if (this.exited) return;
          this.windowsSignal(running, 'KILL');
        }, this.options.termGraceMs).unref();
        return;
      }
      case 'KILL': {
        if (this.exited) return;
        // TODO(executor-windows-exec): end the whole tree through a job object;
        // `taskkill /T /F` is the fallback the spec allows.
        const pid = running.kind === 'pty' ? running.pty.pid : running.child.pid;
        if (!pid) return;
        const killer = spawn('taskkill', ['/T', '/F', '/PID', String(pid)], { windowsHide: true });
        killer.on('error', () => {
          // Ignore errors if `taskkill` is unavailable or the process already exited.
        });
        return;
      }
      case 'WINCH': {
        return;
      }
      default: {
        void this.output({ case: 'signalUnsupported', value: name });
      }
    }
  }

  /** The client closed the stream or the session ended: the command is ended (no `exec.hold`). */
  closed() {
    this.ended = true;
    const running = this.running;
    if (!running || this.exited) return;
    this.signal(running, 'KILL');
  }
}

/**
 * Quotes an argument for `cmd.exe /d /s /c "..."` so spaces, quotes, and cmd
 * metacharacters are passed intact to a `.cmd` / `.bat` script.
 */
const quoteCmdExeArg = (arg: string): string => {
  if (arg.length === 0) return '""';
  const escaped = arg.replace(/(\\*)"/g, '$1$1\\"').replace(/(\\+)$/, '$1$1');
  if (/[\s"&|<>()^%!]/.test(arg)) {
    return `"${escaped}"`;
  }
  return escaped;
};

const buildCmdExeCommandLine = (program: string, args: string[]): string => {
  const parts = [`"${program.replace(/"/g, '""')}"`, ...args.map(quoteCmdExeArg)];
  return `"${parts.join(' ')}"`;
};

/** Resolves `file` as a shell would: a path as given, a bare name through PATH. */
const resolveProgram = async (
  file: string,
  cwd: string,
  searchPath: string,
): Promise<string | undefined> => {
  if (file.includes('/') || (isWindows && file.includes('\\'))) {
    return path.resolve(cwd, file);
  }
  const extensions = isWindows
    ? ['', ...(hostEnv.PATHEXT ?? '.EXE;.CMD;.BAT').split(';').filter(Boolean)]
    : [''];
  for (const dir of searchPath.split(path.delimiter)) {
    if (!dir) continue;
    for (const ext of extensions) {
      const candidate = path.join(dir, file + ext);
      try {
        const stat = await fsp.stat(candidate);
        if (!stat.isFile()) continue;
        await fsp.access(candidate, isWindows ? fsConstants.F_OK : fsConstants.X_OK);
        return candidate;
      } catch {
        // Not here.
      }
    }
  }
  return undefined;
};

const signalName = (signal: number) => {
  for (const [name, number] of Object.entries(osConstants.signals)) {
    if (number === signal) return name.replace(/^SIG/, '');
  }
  return undefined;
};
