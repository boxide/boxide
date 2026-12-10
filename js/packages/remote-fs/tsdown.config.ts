import { existsSync, readdirSync } from 'node:fs';
import path from 'node:path';

import { defineConfig } from 'tsdown';

const srcDir = path.resolve(import.meta.dirname, 'src');
const localNodeBinaries = existsSync(srcDir)
  ? readdirSync(srcDir)
      .filter((name) => name.endsWith('.node'))
      .map((name) => path.join('src', name))
  : [];

export default defineConfig({
  copy: ['src/binding.cjs', ...localNodeBinaries],
  dts: true,
  entry: ['src/index.ts'],
  format: 'esm',
});
