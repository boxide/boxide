export interface NativeFsCapabilities {
  caseSensitive: boolean;
  compound: boolean;
  hardLink: boolean;
  locks: boolean;
  ownership: boolean;
  prefetchTree: boolean;
  rbepCapabilities: string[];
  renameReplaceOpen: boolean;
  symlink: boolean;
  watch: boolean;
}

export interface NativeHostFsOptions {
  allowedRoots?: string[];
  exclude?: string[];
  lockMode?: string;
  readOnly?: boolean;
  readOnlyPaths?: string[];
}

export interface NativeHostFs {
  capabilities: () => NativeFsCapabilities;
  handleRequest: (requestBytes: Buffer) => Promise<Buffer>;
  handleRequestSync: (requestBytes: Buffer) => Buffer;
  isCaseSensitive: () => boolean;
  isReadOnly: () => boolean;
  mountedReply: (lockMode?: string | null) => Buffer;
  root: () => string;
}

export interface NativeHostFsStatic {
  open: (root: string, options?: NativeHostFsOptions | null) => NativeHostFs;
}

export type NativeHostFsConstructor = NativeHostFsStatic;

export interface NativeBoxideAddon {
  NativeHostFs: NativeHostFsStatic;
  fsCapabilities: (dir?: string | null) => NativeFsCapabilities;
  isPathCaseSensitive: (dir: string) => boolean;
  resolveRoot: (allowedRoots: string[], requested: string) => string;
}

/**
 * Loads the platform-specific `@boxide/remote-fs` napi-rs native addon
 * (`@boxide/remote-fs-<target>`). Callers that support a pure-JS fallback can
 * catch the thrown error when no prebuilt binary is installed for the current
 * platform.
 */
export async function loadNativeAddon(): Promise<NativeBoxideAddon> {
  const key = `${process.platform}-${process.arch}`;
  const candidates: Record<string, string[]> = {
    'darwin-arm64': ['@boxide/remote-fs-darwin-arm64'],
    'darwin-x64': ['@boxide/remote-fs-darwin-x64'],
    'linux-arm64': ['@boxide/remote-fs-linux-arm64-gnu', '@boxide/remote-fs-linux-arm64-musl'],
    'linux-x64': ['@boxide/remote-fs-linux-x64-gnu', '@boxide/remote-fs-linux-x64-musl'],
    'win32-arm64': ['@boxide/remote-fs-win32-arm64-msvc'],
    'win32-x64': ['@boxide/remote-fs-win32-x64-msvc'],
  };
  const packages = candidates[key] ?? [];
  const errors: string[] = [];
  for (const pkg of packages) {
    try {
      return (await import(pkg)) as NativeBoxideAddon;
    } catch (err) {
      const msg = err instanceof Error ? err.message : String(err);
      errors.push(`${pkg}: ${msg}`);
    }
  }
  throw new Error(
    `No prebuilt @boxide/remote-fs native addon loaded for ${key}` +
      (errors.length > 0 ? ` (${errors.join('; ')})` : ''),
  );
}
