import test from 'node:test';
import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { gzipSync } from 'node:zlib';
import tar from 'tar-stream';
import { verifyArchive } from '../lib/worker.mjs';

const sha = 'a'.repeat(40);
const summary = { head: sha, scope: 'release', passed: true, workflow_sha256: 'workflow-hash',
  results: Object.fromEntries(['3.10', '3.11', '3.12', '3.13', 'native'].map(v => [v, {}])) };
const job = { sha, workflowHash: 'workflow-hash' };
async function archive(patch = {}, extra = []) {
  const data = Buffer.from(JSON.stringify(summary));
  const manifest = { 'summary.json': createHash('sha256').update(data).digest('hex') };
  const files = { 'evidence/summary.json': data, 'evidence/sha256.json': JSON.stringify(manifest), 'exit-code': '0\n', ...patch };
  const pack = tar.pack();
  const chunks = [];
  const done = new Promise((resolve, reject) => { pack.on('data', c => chunks.push(c)); pack.on('end', resolve).on('error', reject); });
  for (const [name, body] of Object.entries(files)) pack.entry({ name, type: 'file' }, body);
  for (const entry of extra) pack.entry(entry, entry.type === 'file' ? 'extra' : undefined);
  pack.finalize(); await done;
  return gzipSync(Buffer.concat(chunks));
}

test('complete digest-verified evidence qualifies the exact commit', async () => {
  const result = await verifyArchive(await archive(), job);
  assert.equal(result.entries, 3);
  assert.equal(result.summary.head, sha);
});

test('tampered, unmanifested and unsuccessful service evidence fails', async () => {
  for (const patch of [{ 'evidence/summary.json': '{}' }, { 'evidence/other.log': 'unexpected' },
    { 'exit-code': '1' }, { 'evidence/sha256.json': '{}' }]) {
    await assert.rejects(verifyArchive(await archive(patch), job));
  }
});

test('archive traversal, symlinks and duplicate files fail without extraction', async () => {
  for (const entry of [{ name: '../escape', type: 'file' }, { name: 'link', type: 'symlink', linkname: '/etc/passwd' },
    { name: 'exit-code', type: 'file' }]) {
    await assert.rejects(verifyArchive(await archive({}, [entry]), job));
  }
});
