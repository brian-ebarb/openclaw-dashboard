/**
 * Health endpoints — /mc/status and /api/status.
 * Gateway is unreachable by design (OC_PORT=1); relay must still serve.
 */
import { test, after } from 'node:test';
import assert from 'node:assert/strict';
import { startRelay, api } from './helpers.mjs';

const relay = await startRelay();
after(() => relay.stop());

test('GET /mc/status → 200 {ok:true}', async () => {
  const { status, body } = await api(relay.port, 'GET', '/mc/status');
  assert.equal(status, 200);
  assert.equal(body.ok, true);
  assert.equal(body.relay, true);
  assert.equal(body.gateway, false); // gateway unreachable
});

test('GET /api/status → 200 with gateway.wsConnected false-ish', async () => {
  const { status, body } = await api(relay.port, 'GET', '/api/status');
  assert.equal(status, 200);
  assert.equal(body.gateway.wsConnected, false);
  assert.equal(body.relay && typeof body.relay.upSince === 'string', true);
});
