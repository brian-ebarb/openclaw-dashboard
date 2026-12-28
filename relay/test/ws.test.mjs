/**
 * WebSocket upgrade auth on /ws.
 * ws package comes from relay/node_modules (already a dependency).
 */
import { test, after } from 'node:test';
import assert from 'node:assert/strict';
import { createRequire } from 'node:module';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { startRelay, TOKEN } from './helpers.mjs';

const require = createRequire(import.meta.url);
const WebSocket = require(path.join(path.dirname(fileURLToPath(import.meta.url)), '..', 'node_modules', 'ws'));

const relay = await startRelay();
after(() => relay.stop());

/** Connect and resolve once the first message arrives (or reject on error/close). */
function connectOnce(url, { expectFirstMessage = true } = {}) {
  return new Promise((resolve, reject) => {
    const ws = new WebSocket(url);
    const timer = setTimeout(() => {
      ws.terminate();
      reject(new Error('ws handshake/message timed out'));
    }, 5000);
    ws.once('error', (err) => { clearTimeout(timer); ws.terminate(); reject(err); });
    ws.once('unexpected-response', (_req, res) => {
      clearTimeout(timer);
      ws.terminate();
      reject(Object.assign(new Error(`unexpected response ${res.statusCode}`), { statusCode: res.statusCode }));
    });
    if (expectFirstMessage) {
      ws.once('message', (data) => {
        clearTimeout(timer);
        let parsed = null;
        try { parsed = JSON.parse(data.toString()); } catch { /* keep raw */ }
        ws.close();
        resolve({ parsed, raw: data.toString() });
      });
    } else {
      // Only wait for a successful open
      ws.once('open', () => { clearTimeout(timer); ws.close(); resolve({ parsed: null, raw: '' }); });
    }
  });
}

test('WS /ws without token → rejected (401)', async () => {
  await assert.rejects(
    connectOnce(`ws://127.0.0.1:${relay.port}/ws`),
    /401/,
  );
});

test('WS /ws?token=<tok…en and receives initial message', async () => {
  const wsUrl = 'ws://127.0.0.1:' + relay.port + '/ws?token=' + encodeURIComponent(TOKEN);
  const { parsed } = await connectOnce(wsUrl);
  assert.ok(parsed, 'expected a JSON message on connect');
  // Relay pushes GW_STATUS (or GW_STATE) immediately after connect
  assert.ok(['GW_STATUS', 'GW_STATE', 'GW_EVENTS_BATCH'].includes(parsed.type),
    `unexpected first message type: ${parsed.type}`);
});

test('WS /ws with bad token → rejected', async () => {
  await assert.rejects(
    connectOnce(`ws://127.0.0.1:${relay.port}/ws?token=definitely-not-the-token`),
    /401/,
  );
});
