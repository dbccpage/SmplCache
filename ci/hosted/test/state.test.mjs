import test from 'node:test';
import assert from 'node:assert/strict';
import { mutateState, readState } from '../lib/state.mjs';
import { emptyState, reserve, finish, RESERVATION } from '../lib/policy.mjs';
import { BlobPreconditionFailedError } from '@vercel/blob';

function storage() {
  let state = emptyState(), version = 0;
  return {
    read: async () => ({ state: structuredClone(state), etag: version ? String(version) : null }),
    write: async (_path, body, options) => {
      await new Promise(resolve => setImmediate(resolve));
      if (options.ifMatch !== (version ? String(version) : undefined)) {
        throw new BlobPreconditionFailedError();
      }
      state = JSON.parse(body); version++;
    },
  };
}

const now = Date.parse('2026-11-12T18:00:00Z');
const first = { sha: 'a'.repeat(40), id: 'a'.repeat(16) };
const second = { sha: 'b'.repeat(40), id: 'b'.repeat(16) };

test('ledger reads bypass compression and refuse weak or missing write validators', async () => {
  const response = etag => ({ statusCode: 200, stream: new Response(JSON.stringify(emptyState())).body, blob: { etag } });
  const result = await readState(async (_path, options) => {
    assert.equal(options.useCache, false);
    assert.equal(options.headers['Accept-Encoding'], 'identity');
    return response('"strong"');
  });
  assert.equal(result.etag, '"strong"');
  for (const etag of ['W/"compressed"', '', undefined]) {
    await assert.rejects(readState(async () => response(etag)), /strong ETag/);
  }
});

test('simultaneous initial deliveries admit one worker and reserve once', async () => {
  const store = storage();
  const outcomes = await Promise.all([first, second, first].map(request =>
    mutateState(state => reserve(state, request, now), store)));
  assert.equal(outcomes.filter(result => result.result === 'reserved').length, 1);
  const { state } = await store.read();
  assert.equal(Object.keys(state.jobs).length, 1);
  assert.equal(state.months['2026-11'].reserved, RESERVATION);
});

test('storage failure or persistent contention never admits a worker', async () => {
  await assert.rejects(mutateState(state => reserve(state, first, now), {
    read: async () => { throw new Error('Unavailable'); }, write: async () => assert.fail('must not write'),
  }), /Unavailable/);
  await assert.rejects(mutateState(state => reserve(state, first, now), {
    read: async () => ({ state: emptyState(), etag: '1' }),
    write: async () => { throw new BlobPreconditionFailedError(); },
  }), /contention/);
});

test('explicit failed-run retry retains evidence and cannot retry a live or successful worker', () => {
  const state = emptyState();
  const job = reserve(state, first, now).job;
  const retry = { ...first, id: 'c'.repeat(16), retry: true };
  assert.equal(reserve(state, retry, now).result, 'existing');
  Object.assign(job, { evidencePath: 'evidence/old', evidenceBytes: 10, provisionedAt: now });
  finish(state, first.sha, now + 1000, 'failed', true);
  assert.equal(reserve(state, { ...retry, retry: false }, now + 2000).result, 'existing');
  assert.equal(reserve(state, retry, now + 2000).result, 'reserved');
  assert.equal(state.history[first.id].evidencePath, 'evidence/old');
  finish(state, first.sha, now + 3000, 'passed', true);
  assert.equal(reserve(state, { ...retry, id: 'd'.repeat(16) }, now + 4000).result, 'existing');
});

test('retained failed attempts count toward the storage admission limit', () => {
  const state = emptyState();
  state.history.old = { evidenceBytes: 220 * 1024 * 1024 };
  assert.equal(reserve(state, first, now).result, 'storage');
  assert.equal(state.active, null);
});
