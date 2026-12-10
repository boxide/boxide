import { existsSync } from 'node:fs';
import { createRequire } from 'node:module';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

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
  isWatching: () => boolean;
  mountedReply: (lockMode?: string | null) => Buffer;
  nextWatchEvent: () => Promise<Buffer | null>;
  root: () => string;
  startWatch: () => Promise<boolean>;
  stopWatch: () => void;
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

const PLATFORM_TARGETS: Record<string, string[]> = {
  'darwin-arm64': ['darwin-arm64'],
  'darwin-x64': ['darwin-x64'],
  'linux-arm64': ['linux-arm64-gnu', 'linux-arm64-musl'],
  'linux-x64': ['linux-x64-gnu', 'linux-x64-musl'],
  'win32-arm64': ['win32-arm64-msvc'],
  'win32-x64': ['win32-x64-msvc'],
};

const nativeRequire = createRequire(import.meta.url);
const packageRoot = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..');

let cachedAddon: NativeBoxideAddon | null | undefined;

/**
 * Synchronously loads the platform-specific `@boxide/remote-fs` napi-rs native
 * addon, checking a local `remote-fs.<target>.node` build first and then the
 * published `@boxide/remote-fs-<target>` optional package.
 */
export function loadNativeAddonSync(): NativeBoxideAddon {
  if (cachedAddon) return cachedAddon;

  const key = `${process.platform}-${process.arch}`;
  const targets = PLATFORM_TARGETS[key] ?? [];
  const errors: string[] = [];

  for (const target of targets) {
    const localBinary = path.join(packageRoot, `remote-fs.${target}.node`);
    if (existsSync(localBinary)) {
      try {
        const loaded = nativeRequire(localBinary) as NativeBoxideAddon;
        cachedAddon = loaded;
        return loaded;
      } catch (err) {
        const msg = err instanceof Error ? err.message : String(err);
        errors.push(`${localBinary}: ${msg}`);
      }
    }

    const pkg = `@boxide/remote-fs-${target}`;
    try {
      const loaded = nativeRequire(pkg) as NativeBoxideAddon;
      cachedAddon = loaded;
      return loaded;
    } catch (err) {
      const msg = err instanceof Error ? err.message : String(err);
      errors.push(`${pkg}: ${msg}`);
    }
  }

  cachedAddon = null;
  throw new Error(
    `No prebuilt @boxide/remote-fs native addon loaded for ${key}` +
      (errors.length > 0 ? ` (${errors.join('; ')})` : ''),
  );
}

/**
 * Attempts to synchronously load the platform-specific `@boxide/remote-fs`
 * native addon, returning `undefined` if no binary is installed for this
 * platform.
 */
export function tryLoadNativeAddonSync(): NativeBoxideAddon | undefined {
  if (cachedAddon !== undefined) return cachedAddon ?? undefined;
  try {
    return loadNativeAddonSync();
  } catch {
    return undefined;
  }
}

/**
 * Loads the platform-specific `@boxide/remote-fs` napi-rs native addon
 * (`@boxide/remote-fs-<target>`). Callers that support a pure-JS fallback can
 * catch the thrown error when no prebuilt binary is installed for the current
 * platform.
 */
export async function loadNativeAddon(): Promise<NativeBoxideAddon> {
  return loadNativeAddonSync();
}
