import { existsSync, readdirSync } from 'node:fs';

import { join, resolve } from 'pathe';
import { defineConfig } from 'tsdown';

const srcDir = resolve(import.meta.dirname, 'src');
const localNodeBinaries = existsSync(srcDir)
  ? readdirSync(srcDir)
      .filter((name) => name.endsWith('.node'))
      .map((name) => join('src', name))
  : [];

export default defineConfig({
  copy: ['src/binding.cjs', ...localNodeBinaries],
  dts: true,
  entry: ['src/index.ts'],
  format: 'esm',
});
