import { readFile, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { cwd } from 'node:process';

import { parse, patch } from '@decimalturn/toml-patch';
import { defineConfig } from 'bumpp';

interface WorkspaceCargoToml {
  workspace?: {
    dependencies?: Record<string, { path?: string; version?: string } | string>;
    package?: {
      version?: string;
    };
  };
}

async function syncWorkspaceVersions() {
  const packageJsonPath = join(cwd(), 'package.json');
  const packageJson = JSON.parse(await readFile(packageJsonPath, 'utf8')) as { version?: unknown };
  if (typeof packageJson.version !== 'string') {
    throw new TypeError('package.json does not contain a valid version');
  }
  const newVersion = packageJson.version;

  const cargoTomlPath = join(cwd(), 'Cargo.toml');
  const cargoTomlSource = await readFile(cargoTomlPath, 'utf8');
  const cargoToml = parse(cargoTomlSource) as WorkspaceCargoToml;
  if (typeof cargoToml.workspace?.package?.version !== 'string') {
    throw new TypeError('Cargo.toml does not contain a valid workspace.package.version');
  }

  let cargoChanged = cargoToml.workspace.package.version !== newVersion;
  cargoToml.workspace.package.version = newVersion;
  for (const dep of Object.values(cargoToml.workspace.dependencies ?? {})) {
    if (typeof dep === 'object' && dep !== null && typeof dep.path === 'string' && dep.version !== newVersion) {
      dep.version = newVersion;
      cargoChanged = true;
    }
  }
  if (cargoChanged) {
    await writeFile(cargoTomlPath, patch(cargoTomlSource, cargoToml), 'utf8');
  }
}

export default defineConfig({
  all: true,
  commit: 'chore(release): v%s',
  execute: async () => {
    await syncWorkspaceVersions();
  },
  push: false,
  recursive: true,
  sign: false,
});
