import { createRequire } from 'node:module';

import type * as Binding from './binding';

export type NativeFsCapabilities = Binding.JsFsCapabilities;
export type NativeHostFsOptions = Binding.NativeHostFsOptions;
export type NativeHostFs = Binding.NativeHostFs;
export type NativeHostFsStatic = Pick<typeof Binding.NativeHostFs, 'open'>;
export type NativeHostFsConstructor = NativeHostFsStatic;
export type NativeBoxideAddon = Pick<
  typeof Binding,
  'fsCapabilities' | 'isPathCaseSensitive' | 'resolveRoot'
> & {
  NativeHostFs: NativeHostFsStatic;
};

const nativeRequire = createRequire(import.meta.url);

let cachedAddon: NativeBoxideAddon | null | undefined;

/**
 * Synchronously loads the platform-specific `@boxide/remote-fs` napi-rs native
 * addon via the auto-generated NAPI-RS `binding.cjs` loader.
 */
export function loadNativeAddonSync(): NativeBoxideAddon {
  if (cachedAddon) return cachedAddon;

  try {
    const loaded = nativeRequire('./binding.cjs') as NativeBoxideAddon;
    cachedAddon = loaded;
    return loaded;
  } catch (err) {
    cachedAddon = null;
    throw err;
  }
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
