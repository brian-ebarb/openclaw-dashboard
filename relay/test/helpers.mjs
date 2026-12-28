/**
 * Test helpers — boot the relay as a CHILD PROCESS on a spare port.
 *
 * Hard guarantees:
 *  - RELAY_AUTH_TOKEN is set (auth tests need it).
 *  - SCHEDULER_ENABLED is NEVER set → schedulers stay OFF (that is also
 *    being tested: unset must mean off).
 *  - OC_HOST/OC_PORT point at an unreachable gateway (127.0.0.1:1) so the
 *    gateway WS/HTTP fail fast, but the relay itself must still serve HTTP.
 *  - Every JSON store points into a temp dir — NEVER the repo's real files.
 *
 * NOTE: the gateway reconnect loop makes the child's stderr noisy (connection
 * refused / pairing chatter). The relay writes device identity + stores only
 * under __dirname and the paths we override, so the repo stays clean.
 */

import { spawn } from 'node:child_process';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const RELAY_DIR = path.join(path.dirname(fileURLToPath(import.meta.url)), '..');
const SERVER_JS = path.join(RELAY_DIR, 'server.js');

// Random per-run test secret (avoids any literal-secret-in-repo lint/mask issues).
import { randomBytes } from 'node:crypto';
export const TOKEN = randomBytes(16).toString('hex');

let bootSeq = 0;

/**
 * Boot the relay on a fresh port with isolated temp stores.
 * Returns { port, token, tmpDir, stop } — call stop() in after().
 */
export async function startRelay() {
  bootSeq += 1;
  const port = 4100 + (bootSeq * 7) + Math.floor(Math.random() * 50);
  const tmpDir = mkdtempSync(path.join(tmpdir(), 'relay-test-'));

  const env = {
    ...process.env,
    RELAY_PORT: String(port),
    RELAY_BIND: '127.0.0.1',
    RELAY_AUTH_TOKEN: TOKEN,
    OC_HOST: '127.0.0.1',
    OC_PORT: '1', // unreachable gateway on purpose
    OC_TOKEN: 'test-gateway-token',
    INTEL_FEED_PATH: path.join(tmpDir, 'intel-feed.json'),
    SOCIAL_FEED_PATH: path.join(tmpDir, 'social-feed.json'),
    RECENT_SALES_PATH: path.join(tmpDir, 'recent-sales.json'),
    CONFIRMED_POSTS_PATH: path.join(tmpDir, 'confirmed-posts.json'),
    SCHEDULED_PROMPTS_PATH: path.join(tmpDir, 'scheduled-prompts.json'),
    WORKSPACE_BASE_PATH: tmpDir,
    // schedulers OFF: never set SCHEDULER_ENABLED (do not pass it through)
  };
  delete env.SCHEDULER_ENABLED;

  const child = spawn(process.execPath, [SERVER_JS], {
    cwd: RELAY_DIR,
    env,
    stdio: ['ignore', 'pipe', 'pipe'],
  });

  // Drain output so the child never blocks on a full pipe. Keep stderr tail
  // for debugging if boot fails.
  let stderrTail = '';
  child.stdout.on('data', () => {});
  child.stderr.on('data', (d) => {
    stderrTail = (stderrTail + d.toString()).slice(-4000);
  });

  // Wait for the boot line: "✅ Relay v… listening on http://127.0.0.1:<port>"
  await new Promise((resolve, reject) => {
    const timer = setTimeout(() => {
      cleanup();
      reject(new Error(`relay did not boot within 15s (port ${port})\nstderr tail:\n${stderrTail}`));
    }, 15000);
    const onData = (buf) => {
      const s = buf.toString();
      if (s.includes('listening on')) {
        cleanup();
        resolve();
      }
    };
    const onExit = (code) => {
      cleanup();
      reject(new Error(`relay exited during boot (code ${code})\nstderr tail:\n${stderrTail}`));
    };
    const cleanup = () => {
      clearTimeout(timer);
      child.stdout.off('data', onData);
      child.stderr.off('data', onData);
      child.off('exit', onExit);
    };
    child.stdout.on('data', onData);
    child.stderr.on('data', onData);
    child.on('exit', onExit);
  });

  const stop = async () => {
    if (child.exitCode === null) {
      child.kill('SIGKILL');
      await new Promise((r) => child.once('exit', r));
    }
    try { rmSync(tmpDir, { recursive: true, force: true }); } catch { /* best effort */ }
  };

  return { port, token: TOKEN, tmpDir, stop };
}

/** Fetch JSON with the relay token; returns { status, body, headers }. */
export async function api(port, method, pathname, { body, headers = {} } = {}) {
  const res = await fetch(`http://127.0.0.1:${port}${pathname}`, {
    method,
    headers: {
      'Authorization': `Bearer ${TOKEN}`,
      ...(body !== undefined ? { 'Content-Type': 'application/json' } : {}),
      ...headers,
    },
    body: body !== undefined ? JSON.stringify(body) : undefined,
  });
  let parsed = null;
  const text = await res.text();
  try { parsed = text ? JSON.parse(text) : null; } catch { parsed = text; }
  return { status: res.status, body: parsed, headers: res.headers };
}
