/**
 * Auth gate — RELAY_AUTH_TOKEN enforcement on /api/*, static passthrough,
 * and the /api/auth cookie exchange.
 */
import { test, after } from 'node:test';
import assert from 'node:assert/strict';
import { startRelay, api, TOKEN } from './helpers.mjs';

const relay = await startRelay();
after(() => relay.stop());
const base = () => `http://127.0.0.1:${relay.port}`;

test('no token → 401 on /api/status', async () => {
  const res = await fetch(`${base()}/api/status`);
  assert.equal(res.status, 401);
  const body = await res.json();
  assert.equal(body.ok, false);
});

test('Authorization: Bearer → 200', async () => {
  const res = await fetch(`${base()}/api/status`, {
    headers: { Authorization: 'Bearer ' + TOKEN },
  });
  assert.equal(res.status, 200);
});

test('X-Relay-Token header → 200', async () => {
  const res = await fetch(`${base()}/api/status`, {
    headers: { 'X-Relay-Token': TOKEN },
  });
  assert.equal(res.status, 200);
});

test('wrong token → 401', async () => {
  const res = await fetch(`${base()}/api/status`, {
    headers: { Authorization: 'not-the-real-token' },
  });
  assert.equal(res.status, 401);
});

test('static / → 200 without token (login modal must load)', async () => {
  const res = await fetch(`${base()}/`);
  assert.equal(res.status, 200);
  const html = await res.text();
  assert.match(html, /<html/i);
});

test('POST /api/auth?token=<tok…oken>', async () => {
  const url = base() + '/api/auth?token=' + encodeURIComponent(TOKEN);
  const res = await fetch(url, { method: 'POST' });
  assert.equal(res.status, 200);
  const setCookie = res.headers.getSetCookie?.() || [];
  const raw = setCookie.join('; ');
  assert.match(raw, /relay_token=/);
  assert.match(raw, /HttpOnly/);
  const body = await res.json();
  assert.equal(body.ok, true);
});

test('POST /api/auth with wrong token → 401, no cookie', async () => {
  const res = await fetch(`${base()}/api/auth?token=wrong`, { method: 'POST' });
  assert.equal(res.status, 401);
  const setCookie = res.headers.getSetCookie?.() || [];
  assert.equal(setCookie.length, 0);
});
