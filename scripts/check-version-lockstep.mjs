#!/usr/bin/env node
/**
 * Verify that root `package.json` and `js/packages/*\/package.json` match
 * `[workspace.package].version` in `Cargo.toml`.
 */
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

import { parse } from '@decimalturn/toml-patch';

const repoRoot = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..');
const cargoToml = parse(fs.readFileSync(path.join(repoRoot, 'Cargo.toml'), 'utf8'));
const targetVersion = cargoToml?.workspace?.package?.version;

if (typeof targetVersion !== 'string' || !targetVersion) {
  throw new Error('Could not find workspace.package.version in Cargo.toml');
}

const packagesDir = path.join(repoRoot, 'js', 'packages');
const pkgPaths = [
  path.join(repoRoot, 'package.json'),
  ...fs
    .readdirSync(packagesDir, { withFileTypes: true })
    .filter((entry) => entry.isDirectory())
    .map((entry) => path.join(packagesDir, entry.name, 'package.json'))
    .filter((pkgPath) => fs.existsSync(pkgPath))
    .sort(),
];

const mismatched = [];
for (const pkgPath of pkgPaths) {
  const pkg = JSON.parse(fs.readFileSync(pkgPath, 'utf8'));
  if (pkg.version !== targetVersion) {
    mismatched.push({ current: pkg.version, path: path.relative(repoRoot, pkgPath) });
  }
}

if (mismatched.length > 0) {
  console.error(`JS package versions are out of sync with Cargo.toml (${targetVersion}):`);
  for (const item of mismatched) {
    console.error(`  - ${item.path}: ${item.current} (expected ${targetVersion})`);
  }
  console.error(`Run \`pnpm exec bumpp ${targetVersion} --no-commit --no-tag --no-push --yes\` to synchronize them.`);
  process.exit(1);
}

console.log(`All JS package.json versions match Cargo.toml (${targetVersion}).`);
