import test from 'node:test';
import assert from 'node:assert/strict';
import { createHmac } from 'node:crypto';
import { emptyState, reserve, finish, RESERVATION, MONTHLY_COMPUTE_LIMIT, eventCommit, validSignature, validateSummary, sameRepository } from '../lib/policy.mjs';

const now = Date.parse('2026-11-12T18:00:00Z');
const sha = 'a'.repeat(40);
const request = { sha, id: '1234567890abcdef', runId: 'run-1' };

test('signed GitHub events cannot be modified or replayed for another repository', () => {
  const raw = Buffer.from('{"repository":{"full_name":"dbccpage/smplcache"}}');
  const signature = `sha256=${createHmac('sha256', 'secret').update(raw).digest('hex')}`;
  assert.equal(validSignature(raw, signature, 'secret'), true);
  assert.equal(validSignature(Buffer.concat([raw, Buffer.from(' ')]), signature, 'secret'), false);
  assert.equal(validSignature(raw, signature, ''), false);
  assert.equal(validSignature(raw, 'sha256=short', 'secret'), false);
  assert.throws(() => eventCommit('push', { repository: { full_name: 'other/repo' } }));
});

test('fork PRs, drafts, closed PRs and unrelated branches do not execute', () => {
  const payload = { repository: { full_name: 'dbccpage/smplcache' }, action: 'synchronize',
    pull_request: { number: 66, state: 'open', draft: false, head: { sha, repo: { full_name: 'dbccpage/smplcache' } } } };
  assert.deepEqual(eventCommit('pull_request', payload), { sha, pr: 66 });
  const canonical = { repository: { full_name: 'dbccpage/SmplCache' }, action: 'synchronize',
    pull_request: { number: 66, state: 'open', draft: false, head: { sha, repo: { full_name: 'dbccpage/SmplCache' } } } };
  assert.equal(sameRepository('dbccpage/SmplCache'), true);
  assert.equal(sameRepository('dbccpage/other'), false);
  assert.deepEqual(eventCommit('pull_request', canonical), { sha, pr: 66 });
  assert.deepEqual(eventCommit('push', { repository: canonical.repository, ref: 'refs/heads/main', after: sha }), { sha, pr: null });
  for (const change of [{ draft: true }, { state: 'closed' }, { head: { sha, repo: { full_name: 'fork/smplcache' } } }]) {
    assert.equal(eventCommit('pull_request', { ...payload, pull_request: { ...payload.pull_request, ...change } }), null);
  }
  assert.equal(eventCommit('push', { repository: payload.repository, ref: 'refs/heads/unrelated', after: sha }), null);
});

test('one worker, duplicate delivery and monthly budget remain fail closed', () => {
  const state = emptyState();
  assert.equal(reserve(state, request, now).result, 'reserved');
  assert.equal(reserve(state, { ...request, id: 'fedcba0987654321' }, now).result, 'existing');
  assert.equal(reserve(state, { ...request, sha: 'b'.repeat(40) }, now).result, 'busy');
  assert.equal(state.months['2026-11'].reserved, RESERVATION);
  const exhausted = emptyState();
  exhausted.months['2026-11'] = { spent: MONTHLY_COMPUTE_LIMIT, reserved: 0 };
  assert.equal(reserve(exhausted, request, now).result, 'budget');
  assert.equal(exhausted.active, null);
});

test('unconfirmed deletion cannot release concurrency or reservation; finishing twice cannot refund twice', () => {
  const state = emptyState();
  const job = reserve(state, request, now).job;
  job.provisionedAt = now;
  assert.throws(() => finish(state, sha, now + 3_600_000, 'passed', false));
  assert.equal(state.active, sha);
  finish(state, sha, now + 3_600_000, 'passed', true);
  assert.equal(state.active, null);
  assert.equal(state.months['2026-11'].reserved, 0);
  assert.equal(state.months['2026-11'].spent, 0.18);
  finish(state, sha, now + 7_200_000, 'failed', true);
  assert.equal(state.months['2026-11'].spent, 0.18);
  assert.equal(job.state, 'passed');
});

test('a month boundary does not erase an active reservation or charge another month', () => {
  const state = emptyState();
  reserve(state, request, now).job.provisionedAt = now;
  assert.equal(reserve(state, { ...request, sha: 'b'.repeat(40) }, Date.parse('2026-12-01')).result, 'busy');
  finish(state, sha, now + 1000, 'failed', true);
  assert.equal(state.months['2026-12'], undefined);
});

test('probe scope, stale SHA, changed workflow, missing matrix and cleanup failures cannot pass', () => {
  const summary = { head: sha, scope: 'release', passed: true, workflow_sha256: 'hash',
    results: Object.fromEntries(['3.10', '3.11', '3.12', '3.13', 'native'].map(v => [v, {}])) };
  assert.equal(validateSummary(summary, sha, 'hash'), true);
  for (const patch of [{ scope: 'probe' }, { head: 'b'.repeat(40) }, { workflow_sha256: 'other' },
    { results: { native: {} } }, { cleanup_error: 'container remains' }, { passed: false }]) {
    assert.throws(() => validateSummary({ ...summary, ...patch }, sha, 'hash'));
  }
});
