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
}

export interface NativeBoxideAddon {
  fsCapabilities: (dir: string) => NativeFsCapabilities;
  isPathCaseSensitive: (dir: string) => boolean;
  resolveRoot: (allowedRoots: string[], requested: string) => string;
}

/**
 * Loads the platform-specific `boxide-js` napi-rs native addon (`boxide-js-<target>`).
 * Callers that support a pure-JS fallback can catch the thrown error when no
 * prebuilt binary is installed for the current platform.
 */
export async function loadNativeAddon(): Promise<NativeBoxideAddon> {
  const key = `${process.platform}-${process.arch}`;
  const candidates: Record<string, string[]> = {
    'darwin-arm64': ['boxide-js-darwin-arm64'],
    'darwin-x64': ['boxide-js-darwin-x64'],
    'linux-arm64': ['boxide-js-linux-arm64-gnu', 'boxide-js-linux-arm64-musl'],
    'linux-x64': ['boxide-js-linux-x64-gnu', 'boxide-js-linux-x64-musl'],
    'win32-arm64': ['boxide-js-win32-arm64-msvc'],
    'win32-x64': ['boxide-js-win32-x64-msvc'],
  };
  const packages = candidates[key] ?? [];
  for (const pkg of packages) {
    try {
      return (await import(pkg)) as NativeBoxideAddon;
    } catch {
      // try next candidate
    }
  }
  throw new Error(`No prebuilt boxide-js native addon available for ${key}`);
}
