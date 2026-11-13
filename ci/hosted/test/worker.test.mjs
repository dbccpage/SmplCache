import test from 'node:test';
import assert from 'node:assert/strict';
import { allowedSshHost } from '../lib/worker.mjs';
import { sanitizeDiagnostics } from '../lib/diagnostics.mjs';

test('worker SSH accepts Brev relay names and public IPv4, rejecting local or unrelated targets', () => {
  for (const host of ['global.prd.ga.run.brev.nvidia.com', '195.242.31.83']) assert.equal(allowedSshHost(host), true);
  for (const host of [undefined, 'localhost', 'example.com', 'brev.nvidia.com.attacker.com', '127.0.0.1',
    '10.0.0.1', '172.16.0.1', '192.168.0.1', '169.254.169.254', '0.0.0.0', '100.64.0.1',
    '224.0.0.1', '198.18.0.1', '192.0.2.1', '203.0.113.1', '::1']) assert.equal(allowedSshHost(host), false);
});

test('private launch diagnostics redact raw and Git basic-auth credentials and bound size', () => {
  const env = { GITHUB_CI_TOKEN: 'github-secret-token', BREV_API_KEY: 'brev-secret-key' };
  const basic = Buffer.from(`x-access-token:${env.GITHUB_CI_TOKEN}`).toString('base64');
  const text = `${env.GITHUB_CI_TOKEN} ${env.BREV_API_KEY} ${basic}`;
  assert.equal(sanitizeDiagnostics(text, env).toString(), '[REDACTED] [REDACTED] [REDACTED]');
  assert.equal(sanitizeDiagnostics('x'.repeat(3 * 1024 * 1024), env).length, 2 * 1024 * 1024);
});
