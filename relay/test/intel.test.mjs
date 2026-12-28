/**
 * Intel feed CRUD against a temp INTEL_FEED_PATH.
 */
import { test, after } from 'node:test';
import assert from 'node:assert/strict';
import { startRelay, api } from './helpers.mjs';

const relay = await startRelay();
after(() => relay.stop());

test('intel: POST one item → GET returns it → DELETE removes all with that id', async () => {
  const id = 'intel-test-001';

  const post = await api(relay.port, 'POST', '/api/intel', {
    body: { id, title: 'Test lead', summary: 'A test intel item', category: 'sales-lead' },
  });
  assert.equal(post.status, 200);
  assert.equal(post.body.ok, true);

  const get = await api(relay.port, 'GET', '/api/intel');
  assert.equal(get.status, 200);
  const item = get.body.items.find((i) => i.id === id);
  assert.ok(item, 'posted item missing from GET /api/intel');
  assert.equal(item.title, 'Test lead');

  // DELETE removes ALL items with that id (idempotent re-check below)
  const del = await api(relay.port, 'DELETE', `/api/intel/${id}`);
  assert.equal(del.status, 200);
  assert.equal(del.body.ok, true);

  const after = await api(relay.port, 'GET', '/api/intel');
  assert.equal(after.body.items.find((i) => i.id === id), undefined);

  // Second DELETE of the same id → 404 (nothing left to remove)
  const del2 = await api(relay.port, 'DELETE', `/api/intel/${id}`);
  assert.equal(del2.status, 404);
});
