#!/usr/bin/env node
/**
 * check-dashboard.mjs — static gate for the Mission Control dashboard + relay.
 *
 * Plain node, zero dependencies. Runs in CI (see .github/workflows/ci.yml).
 *
 * Checks:
 *   1. Every inline <script> block in dashboard/index.html parses (node --check
 *      on a temp file). A syntax error anywhere in the dashboard fails the gate.
 *   2. node --check passes on every relay/*.js.
 *   3. No masking artifact (3+ asterisk runs) in dashboard/index.html,
 *      relay/*.js, relay/.env.example, README.md.
 *   4. dashboard/index.html contains exactly 4 <script tags (3 inline + 1
 *      vendor) so a stray <script> hidden in a comment fails.
 *
 * Exit 0 on success; exit 1 with a message naming the offending file otherwise.
 */

import { readFileSync, writeFileSync, mkdtempSync, rmSync } from 'node:fs';
import { execFileSync } from 'node:child_process';
import { tmpdir } from 'node:os';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..');
const DASHBOARD = path.join(ROOT, 'dashboard', 'index.html');
const RELAY_DIR = path.join(ROOT, 'relay');

const EXPECTED_SCRIPT_TAGS = 4; // 3 inline + 1 vendor (hls.min.js)

let failures = 0;

function fail(file, message) {
  failures++;
  console.error(`FAIL ${file}: ${message}`);
}

function ok(message) {
  console.log(`ok   ${message}`);
}

/* ── 1. Inline <script> syntax check on dashboard/index.html ───────────── */

const html = readFileSync(DASHBOARD, 'utf-8');

// Collect inline script blocks: <script ...>content</script> without src=
const scriptRe = /<script\b([^>]*)>([\s\S]*?)<\/script>/gi;
let m;
let inlineCount = 0;
let vendorCount = 0;
let idx = 0;
const tmpDir = mkdtempSync(path.join(tmpdir(), 'check-dashboard-'));

while ((m = scriptRe.exec(html)) !== null) {
  const attrs = m[1];
  const body = m[2];
  if (/\bsrc\s*=/.test(attrs)) {
    vendorCount++;
    continue;
  }
  inlineCount++;
  idx++;
  const tmpFile = path.join(tmpDir, `inline-${idx}.js`);
  writeFileSync(tmpFile, body, 'utf-8');
  try {
    execFileSync(process.execPath, ['--check', tmpFile], { stdio: 'pipe' });
  } catch (e) {
    const detail = (e.stderr || Buffer.from('')).toString().split('\n').slice(0, 4).join(' | ');
    fail('dashboard/index.html', `inline <script> block #${idx} has a syntax error — ${detail}`);
  }
}

if (failures === 0) ok(`dashboard/index.html: ${inlineCount} inline script block(s) parse cleanly`);

/* ── 2. node --check every relay/*.js ──────────────────────────────────── */

const { readdirSync } = await import('node:fs');
const relayJs = readdirSync(RELAY_DIR).filter((f) => f.endsWith('.js')).sort();
let relayChecked = 0;
for (const f of relayJs) {
  const full = path.join(RELAY_DIR, f);
  try {
    execFileSync(process.execPath, ['--check', full], { stdio: 'pipe' });
    relayChecked++;
  } catch (e) {
    const detail = (e.stderr || Buffer.from('')).toString().split('\n').slice(0, 4).join(' | ');
    fail(`relay/${f}`, `syntax error — ${detail}`);
  }
}
if (failures === 0) ok(`relay/: ${relayChecked} file(s) pass node --check`);

/* ── 3. Masking artifact scan (3+ asterisk runs) ───────────────────────── */

const MASK_RE = /\*{3,}/;
const maskTargets = [
  'dashboard/index.html',
  ...relayJs.map((f) => `relay/${f}`),
  'relay/.env.example',
  'README.md',
];
let maskClean = true;
for (const rel of maskTargets) {
  const full = path.join(ROOT, rel);
  let text;
  try {
    text = readFileSync(full, 'utf-8');
  } catch {
    fail(rel, 'file not found (expected by the gate)');
    maskClean = false;
    continue;
  }
  const lines = text.split('\n');
  for (let i = 0; i < lines.length; i++) {
    if (MASK_RE.test(lines[i])) {
      fail(rel, `line ${i + 1}: masking artifact (3+ asterisks) found`);
      maskClean = false;
    }
  }
}
if (maskClean) ok(`masking scan: clean across ${maskTargets.length} file(s)`);

/* ── 4. Expected <script> tag count ────────────────────────────────────── */

const tagCount = (html.match(/<script\b/gi) || []).length;
if (tagCount !== EXPECTED_SCRIPT_TAGS) {
  fail('dashboard/index.html', `expected exactly ${EXPECTED_SCRIPT_TAGS} <script tags, found ${tagCount} (stray script tag — check comments)`);
} else {
  ok(`dashboard/index.html: exactly ${EXPECTED_SCRIPT_TAGS} <script tags (3 inline + 1 vendor)`);
}

rmSync(tmpDir, { recursive: true, force: true });

/* ── Verdict ───────────────────────────────────────────────────────────── */

if (failures > 0) {
  console.error(`\n${failures} check(s) FAILED.`);
  process.exit(1);
}
console.log('\nAll dashboard/relay static checks passed.');
process.exit(0);
