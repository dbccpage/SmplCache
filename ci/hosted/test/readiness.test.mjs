import test from 'node:test';
import assert from 'node:assert/strict';
import { buildReady } from '../lib/readiness.mjs';

const task = (status, seconds = 1, nanos = 0) => ({ name: 'environment-build', status, create_time: { seconds, nanos } });
const workspace = tasks => ({ status: 'RUNNING', environment: { tasks } });

test('SSH-ready worker cannot launch while provider setup is running or unknown', () => {
  for (const value of [null, { status: 'RUNNING' }, workspace([]), workspace([task('running')]),
    workspace([task('pending')]), workspace([task('unknown')])]) assert.equal(buildReady(value), false);
  assert.equal(buildReady(workspace([task('succeeded')])), true);
  assert.equal(buildReady({ ...workspace([task('succeeded')]), status: 'STARTING' }), false);
});

test('latest build must succeed; older success and unrelated tasks do not admit a worker', () => {
  assert.equal(buildReady(workspace([task('running', 2), task('succeeded', 1)])), false);
  assert.equal(buildReady(workspace([task('succeeded', 2), task('running', 1)])), true);
  assert.equal(buildReady(workspace([task('succeeded', 2, 1), task('running', 2, 2)])), false);
  assert.equal(buildReady(workspace([{ name: 'environment-provision', status: 'succeeded' }])), false);
});

test('failed or canceled provider build terminates readiness instead of starting tests', () => {
  for (const status of ['failed', 'canceled']) assert.throws(() => buildReady(workspace([task(status)])), /build failed/);
});
