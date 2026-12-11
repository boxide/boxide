import { Refusal, ServerSession, StatusCode } from '@boxide/protocol-rbep';
import { execCapabilities, ExecHost, type ExecHostOptions } from '@boxide/remote-exec';
import { FsHost, type FsHostOptions } from '@boxide/remote-fs';

export interface ExecutorServerOptions {
  checkToken: (token: Uint8Array) => boolean;
  exec: ExecHostOptions;
  /** Extension keys this server understands; intersected with `Hello.extensions` into `Welcome.extensions`. */
  extensions?: string[];
  fs: FsHostOptions;
  implementation: { name: string; version: string };
  maxFrameBytes?: number;
}

/**
 * An RBEP server for this machine: exec streams and file streams. One
 * instance serves many sessions; mounts kept for `fs.resume` outlive them.
 */
export class ExecutorServer {
  private readonly execHost: ExecHost;
  private readonly fsHost: FsHost;
  readonly capabilities: string[];
  readonly extensions: string[];

  constructor(private readonly options: ExecutorServerOptions) {
    this.execHost = new ExecHost(options.exec);
    this.fsHost = new FsHost(options.fs);
    this.capabilities = [...execCapabilities(Boolean(options.exec.loadPty)), ...this.fsHost.capabilities];
    this.extensions = [...(options.extensions ?? [])];
  }

  /** Starts a session over a transport; feed it with `data` (stdio) or `message` (WebSocket). */
  session(transport: { write: (bytes: Uint8Array) => void; end: () => void }) {
    return new ServerSession({
      capabilities: this.capabilities,
      checkToken: this.options.checkToken,
      end: transport.end,
      extensions: this.extensions,
      implementation: this.options.implementation,
      maxFrameBytes: this.options.maxFrameBytes,
      open: (open, context) => {
        switch (open.kind.case) {
          case 'exec': {
            return this.execHost.open(open.kind.value, context);
          }
          case 'fs': {
            return this.fsHost.open(open.kind.value, context);
          }
          case 'attach': {
            throw new Refusal(StatusCode.UNSUPPORTED, 'exec.hold is not supported');
          }
          default: {
            throw new Refusal(StatusCode.INVALID, 'StreamOpen names no stream kind');
          }
        }
      },
      termGraceMs: this.options.exec.termGraceMs,
      write: transport.write,
    });
  }
}
