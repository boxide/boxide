import { readFile, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { cwd } from 'node:process';

import { parse, patch } from '@decimalturn/toml-patch';
import { defineConfig } from 'bumpp';

interface WorkspaceCargoToml {
  workspace?: {
    package?: {
      version?: string;
    };
  };
}

async function syncCargoToml() {
  const cargoTomlPath = join(cwd(), 'Cargo.toml');
  const cargoTomlSource = await readFile(cargoTomlPath, 'utf8');
  const cargoToml = parse(cargoTomlSource) as WorkspaceCargoToml;

  if (typeof cargoToml.workspace?.package?.version !== 'string') {
    throw new TypeError('Cargo.toml does not contain a valid workspace.package.version');
  }

  const packageJsonPath = join(cwd(), 'package.json');
  const packageJson = JSON.parse(await readFile(packageJsonPath, 'utf8')) as { version?: unknown };
  if (typeof packageJson.version !== 'string') {
    throw new TypeError('package.json does not contain a valid version');
  }

  if (cargoToml.workspace.package.version === packageJson.version) {
    return;
  }

  cargoToml.workspace.package.version = packageJson.version;
  await writeFile(cargoTomlPath, patch(cargoTomlSource, cargoToml), 'utf8');
}

export default defineConfig({
  all: true,
  commit: 'chore(release): v%s',
  execute: async () => {
    await syncCargoToml();
  },
  push: false,
  recursive: true,
  sign: false,
});
