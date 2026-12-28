/**
 * Confirmed posts: POST confirm → GET shows status confirmed → DELETE cancels.
 */
import { test, after } from 'node:test';
import assert from 'node:assert/strict';
import { startRelay, api } from './helpers.mjs';

const relay = await startRelay();
after(() => relay.stop());

test('confirmed-posts: confirm → GET confirmed → DELETE → cancelled', async () => {
  const localId = 'cp-test-local-001';

  const post = await api(relay.port, 'POST', '/api/confirmed-posts', {
    body: {
      localId,
      platform: 'facebook',
      title: 'Test confirmed post',
      content: 'Scheduled content for the test relay.',
      scheduledFor: '2026-12-30T12:00',
    },
  });
  assert.equal(post.status, 200);
  assert.equal(post.body.ok, true);
  assert.equal(post.body.post.status, 'confirmed');
  const id = post.body.post.id;
  assert.ok(id, 'expected a server-assigned id');

  const list = await api(relay.port, 'GET', '/api/confirmed-posts');
  assert.equal(list.status, 200);
  const found = list.body.posts.find((p) => p.id === id);
  assert.ok(found, 'confirmed post missing from list');
  assert.equal(found.status, 'confirmed');

  const del = await api(relay.port, 'DELETE', `/api/confirmed-posts/${id}`);
  assert.equal(del.status, 200);
  assert.equal(del.body.ok, true);

  const afterList = await api(relay.port, 'GET', '/api/confirmed-posts');
  const afterPost = afterList.body.posts.find((p) => p.id === id);
  assert.ok(afterPost, 'post should remain in the store with cancelled status');
  assert.equal(afterPost.status, 'cancelled');
});
