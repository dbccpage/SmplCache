import test from 'node:test';
import assert from 'node:assert/strict';
import { emptyState, reserve, MONTHLY_COMPUTE_LIMIT } from '../lib/policy.mjs';
import { demoInput, reserveDemo, finishDemo, publicDemo, DEMO_RESERVATION } from '../lib/demo-policy.mjs';
const sha = 'a'.repeat(40), now = Date.parse('2026-11-13T12:00Z');
const input = { action: 'start', id: '1234567890abcdef', amount: '140.25', ownerRunId: 'one' };
test('demo and CI share one admission and one compute budget', () => {
  const state = emptyState();
  assert.equal(reserveDemo(state, input, sha, now).result, 'reserved');
  assert.equal(reserve(state, {sha, id: 'abcdef1234567890'}, now).result, 'busy');
  assert.equal(state.months['2026-11'].reserved, DEMO_RESERVATION);
  assert.equal(reserveDemo(state, {...input, id:'abcdef1234567890'}, sha, now).result, 'busy');
  assert.equal(reserveDemo(state, {...input, ownerRunId:'duplicate'}, sha, now).result, 'busy');
  assert.equal(reserveDemo(state, input, sha, now).result, 'existing');
  assert.throws(() => finishDemo(state, input.id, now + 100, false));
  state.demo.provisionedAt = now;
  finishDemo(state, input.id, now + 3600000, true);
  finishDemo(state, input.id, now + 3600000, true);
  assert.equal(state.active, null);
  assert.equal(state.months['2026-11'].reserved, 0);
  assert.equal(state.months['2026-11'].spent, 0.18);
});
test('budget exhaustion fails closed before provisioning', () => {
  const state = emptyState(); state.months['2026-11'] = {spent:MONTHLY_COMPUTE_LIMIT-.1,reserved:0};
  assert.equal(reserveDemo(state, input, sha, now).result, 'budget');
  assert.equal(state.demo, undefined);
});
test('demo admission accounts for retained CI and demo evidence', () => {
  const state = emptyState(); state.jobs[sha] = {evidenceBytes:251*1024*1024};
  assert.equal(reserveDemo(state,input,sha,now).result,'storage');
  state.jobs = {}; state.demoArtifacts = {old:{bytes:60*1024*1024}};
  assert.equal(reserveDemo(state,input,sha,now).result,'storage');
  assert.equal(state.demo,undefined);
});
test('public status excludes provider details and marks expired sessions offline', () => {
  const state = emptyState(); const job = reserveDemo(state,input,sha,now).job;
  Object.assign(job,{state:'ready',workspaceId:'secret-host',sshFingerprint:'secret-pin'});
  assert.equal(publicDemo(state,now).live,true);
  assert.equal(publicDemo(state,job.deadline).live,false);
  assert.doesNotMatch(JSON.stringify(publicDemo(state,now)),/secret/);
  state.demoRecording = {status:'passed'};
  assert.equal(publicDemo(state,now).reportMode,'recording');
});
test('shell commands cannot be injected through demo input', () => {
  for(const amount of ['1; id','NaN','-1','10000.01','1.001','1e2']) assert.throws(()=>demoInput({...input,amount}));
  assert.throws(()=>demoInput({...input,id:'../file'}));
  assert.throws(()=>demoInput({...input,action:'exec'}));
  assert.equal(demoInput(input).amount,'140.25');
});
