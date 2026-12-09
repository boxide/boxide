#!/usr/bin/env node
/**
 * Compares `head.json` against an optional `base.json` emitted by
 * `cargo run --release -p boxide-rbep --example bench -- --json`
 * and prints a Markdown report suitable for a sticky PR comment.
 */
import fs from 'node:fs';

const [, , headPath, basePath] = process.argv;
if (!headPath) {
  console.error('Usage: node scripts/compare-bench.mjs <head.json> [base.json]');
  process.exit(2);
}

const headEntries = JSON.parse(fs.readFileSync(headPath, 'utf8'));
const baseEntries =
  basePath && fs.existsSync(basePath) ? JSON.parse(fs.readFileSync(basePath, 'utf8')) : null;
const baseByName = new Map((baseEntries ?? []).map((e) => [e.name, e]));

const REGRESSION_THRESHOLD = 0.15;
const IMPROVEMENT_THRESHOLD = 0.10;

let regressions = 0;
let improvements = 0;

const lines = ['### Boxide Benchmark Report', ''];

if (baseEntries) {
  lines.push('| Benchmark | Base | PR | Diff |');
  lines.push('| --- | ---: | ---: | ---: |');
} else {
  lines.push('_No benchmark baseline found on base branch; showing PR results only._');
  lines.push('');
  lines.push('| Benchmark | PR |');
  lines.push('| --- | ---: |');
}

for (const entry of headEntries) {
  const headVal = `${entry.value.toFixed(2)} ${entry.unit}`;
  if (!baseEntries) {
    lines.push(`| \`${entry.name}\` | ${headVal} |`);
    continue;
  }

  const base = baseByName.get(entry.name);
  if (!base || base.value === 0) {
    lines.push(`| \`${entry.name}\` | — | ${headVal} | new |`);
    continue;
  }

  const baseVal = `${base.value.toFixed(2)} ${base.unit}`;
  const rawDelta = (entry.value - base.value) / base.value;
  const signedPct = `${rawDelta >= 0 ? '+' : ''}${(rawDelta * 100).toFixed(1)}%`;

  const isWorse = entry.higherIsBetter
    ? rawDelta <= -REGRESSION_THRESHOLD
    : rawDelta >= REGRESSION_THRESHOLD;
  const isBetter = entry.higherIsBetter
    ? rawDelta >= IMPROVEMENT_THRESHOLD
    : rawDelta <= -IMPROVEMENT_THRESHOLD;

  let badge = '';
  if (isWorse) {
    badge = '🔴 ';
    regressions += 1;
  } else if (isBetter) {
    badge = '🟢 ';
    improvements += 1;
  }

  lines.push(`| \`${entry.name}\` | ${baseVal} | ${headVal} | ${badge}${signedPct} |`);
}

lines.push('');
if (baseEntries) {
  lines.push(
    regressions > 0
      ? `> ⚠️ **${regressions} potential regression(s)** (>15% slower) detected; **${improvements}** improvement(s).`
      : `> ✅ No regressions >15% detected (${improvements} improvement(s)).`,
  );
}

console.log(lines.join('\n'));
