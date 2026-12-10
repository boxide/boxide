#!/usr/bin/env node
/**
 * Keep root and `js/packages/*` package.json versions in lockstep with
 * `[workspace.package].version` in `Cargo.toml`.
 *
 * Usage:
 *   node scripts/sync-js-version.mjs          # update mismatched package.json files
 *   node scripts/sync-js-version.mjs --check  # fail if any package.json differs
 */
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const repoRoot = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..');
const checkOnly = process.argv.includes('--check');

function readWorkspaceVersion() {
  const cargoToml = fs.readFileSync(path.join(repoRoot, 'Cargo.toml'), 'utf8');
  const sectionMatch = cargoToml.match(/\[workspace\.package\]([\s\S]*?)(?:\n\[|$)/);
  if (!sectionMatch) {
    throw new Error('Could not find [workspace.package] section in Cargo.toml');
  }
  const versionMatch = sectionMatch[1].match(/^\s*version\s*=\s*"([^"]+)"/m);
  if (!versionMatch) {
    throw new Error('Could not find version in [workspace.package] of Cargo.toml');
  }
  return versionMatch[1];
}

function collectPackageJsonPaths() {
  const packagesDir = path.join(repoRoot, 'js', 'packages');
  const entries = fs
    .readdirSync(packagesDir, { withFileTypes: true })
    .filter((entry) => entry.isDirectory())
    .map((entry) => path.join(packagesDir, entry.name, 'package.json'))
    .filter((pkgPath) => fs.existsSync(pkgPath))
    .sort();

  return [path.join(repoRoot, 'package.json'), ...entries];
}

const targetVersion = readWorkspaceVersion();
const pkgPaths = collectPackageJsonPaths();
const mismatched = [];

for (const pkgPath of pkgPaths) {
  const raw = fs.readFileSync(pkgPath, 'utf8');
  const pkg = JSON.parse(raw);
  const relPath = path.relative(repoRoot, pkgPath);
  if (pkg.version !== targetVersion) {
    mismatched.push({ current: pkg.version, path: relPath });
    if (!checkOnly) {
      const updated = raw.replace(
        /("version"\s*:\s*")([^"]+)(")/,
        `$1${targetVersion}$3`,
      );
      if (updated === raw) {
        throw new Error(`Failed to update version field in ${relPath}`);
      }
      fs.writeFileSync(pkgPath, updated, 'utf8');
    }
  }
}

if (mismatched.length === 0) {
  console.log(`All JS package.json versions match Cargo.toml (${targetVersion}).`);
  process.exit(0);
}

if (checkOnly) {
  console.error(`JS package versions are out of sync with Cargo.toml (${targetVersion}):`);
  for (const item of mismatched) {
    console.error(`  - ${item.path}: ${item.current} (expected ${targetVersion})`);
  }
  console.error('Run `node scripts/sync-js-version.mjs` to synchronize them.');
  process.exit(1);
}

console.log(`Synced ${mismatched.length} package.json file(s) to ${targetVersion}:`);
for (const item of mismatched) {
  console.log(`  - ${item.path}: ${item.current} -> ${targetVersion}`);
}
