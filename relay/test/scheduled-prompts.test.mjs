/**
 * Scheduled prompts: seeded store → GET list → PATCH enabled:false → DELETE.
 * SCHEDULER_ENABLED is unset, so nothing can ever fire these prompts.
 */
import { test, after } from 'node:test';
import assert from 'node:assert/strict';
import { writeFileSync, readFileSync } from 'node:fs';
import path from 'node:path';
import { startRelay, api } from './helpers.mjs';

// Seed a prompt BEFORE booting: helpers creates the temp dir per relay, so we
// boot first, then overwrite the temp store and re-boot is overkill — instead
// the seeded store is written into the same temp dir the running relay uses
// (each request re-reads the file from disk, so no restart needed).
const relay = await startRelay();
after(() => relay.stop());

const storePath = path.join(relay.tmpDir, 'scheduled-prompts.json');

test('scheduled-prompts: seeded list → PATCH disable → DELETE', async () => {
  // Seed the store the relay reads on every request
  writeFileSync(storePath, JSON.stringify([
    {
      id: 'scp-test-001',
      name: 'Test prompt',
      agentId: 'paul',
      prompt: 'Do the test thing.',
      schedule: { type: 'recurring', days: ['mon'], time: '09:00' },
      enabled: true,
      lastRun: null,
      createdAt: new Date().toISOString(),
    },
  ], null, 2));

  const list = await api(relay.port, 'GET', '/api/scheduled-prompts');
  assert.equal(list.status, 200);
  assert.equal(list.body.prompts.length, 1);
  assert.equal(list.body.prompts[0].id, 'scp-test-001');

  const patch = await api(relay.port, 'PATCH', '/api/scheduled-prompts/scp-test-001', {
    body: { enabled: false },
  });
  assert.equal(patch.status, 200);
  assert.equal(patch.body.ok, true);
  assert.equal(patch.body.prompt.enabled, false);

  // Persisted?
  const onDisk = JSON.parse(readFileSync(storePath, 'utf-8'));
  assert.equal(onDisk[0].enabled, false);

  const del = await api(relay.port, 'DELETE', '/api/scheduled-prompts/scp-test-001');
  assert.equal(del.status, 200);
  assert.equal(del.body.ok, true);

  const afterList = await api(relay.port, 'GET', '/api/scheduled-prompts');
  assert.equal(afterList.body.prompts.length, 0);
});
