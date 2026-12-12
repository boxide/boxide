#!/usr/bin/env node
/**
 * Verify that relative Markdown links across root README, docs/, crate READMEs,
 * and JS package READMEs point to existing files or directories in the repo.
 */
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const repoRoot = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..');

function collectMarkdown(dir, out = []) {
  if (!fs.existsSync(dir)) return out;
  for (const entry of fs.readdirSync(dir, { withFileTypes: true })) {
    const full = path.join(dir, entry.name);
    if (entry.isDirectory()) {
      collectMarkdown(full, out);
    } else if (entry.name.endsWith('.md')) {
      out.push(full);
    }
  }
  return out;
}

const files = [
  path.join(repoRoot, 'README.md'),
  ...collectMarkdown(path.join(repoRoot, 'docs')),
  ...fs
    .readdirSync(path.join(repoRoot, 'crates'), { withFileTypes: true })
    .filter((e) => e.isDirectory())
    .map((e) => path.join(repoRoot, 'crates', e.name, 'README.md'))
    .filter((p) => fs.existsSync(p)),
  ...fs
    .readdirSync(path.join(repoRoot, 'js', 'packages'), { withFileTypes: true })
    .filter((e) => e.isDirectory())
    .map((e) => path.join(repoRoot, 'js', 'packages', e.name, 'README.md'))
    .filter((p) => fs.existsSync(p)),
];

const linkRegex = /!?\[[^\]]*\]\(([^)]+)\)/g;
const broken = [];

for (const file of files) {
  const raw = fs.readFileSync(file, 'utf8');
  // Strip fenced code blocks so example snippets do not trigger false positives.
  const stripped = raw.replace(/```[\s\S]*?```/g, '');
  let match;
  while ((match = linkRegex.exec(stripped)) !== null) {
    const rawTarget = match[1].trim().split(/\s+/)[0];
    if (
      !rawTarget ||
      rawTarget.startsWith('#') ||
      rawTarget.startsWith('http://') ||
      rawTarget.startsWith('https://') ||
      rawTarget.startsWith('mailto:')
    ) {
      continue;
    }
    const targetPath = rawTarget.split('#')[0];
    if (!targetPath) continue;
    const resolved = path.resolve(path.dirname(file), targetPath);
    if (!fs.existsSync(resolved)) {
      broken.push({
        file: path.relative(repoRoot, file),
        target: rawTarget,
      });
    }
  }
}

if (broken.length > 0) {
  console.error('Broken relative Markdown links found:');
  for (const item of broken) {
    console.error(`  - ${item.file} -> ${item.target}`);
  }
  process.exit(1);
}

console.log(`Checked ${files.length} Markdown files: all relative links resolve cleanly.`);
