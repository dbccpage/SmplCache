import { get, put } from '@vercel/blob';
import { emptyState } from './policy.mjs';

const PATH = 'controller/state.json';
export async function readState() {
  const result = await get(PATH, { access: 'private', useCache: false });
  if (!result) return { state: emptyState(), etag: null };
  if (result.statusCode !== 200 || !result.stream) throw new Error('Ledger unavailable');
  return { state: JSON.parse(await new Response(result.stream).text()), etag: result.blob.etag };
}

export async function mutateState(change, storage = { read: readState, write: put }) {
  for (let attempt = 0; attempt < 10; attempt++) {
    const { state, etag } = await storage.read();
    const before = JSON.stringify(state);
    const value = change(state);
    if (JSON.stringify(state) === before) return value;
    try {
      await storage.write(PATH, JSON.stringify(state), {
        access: 'private', addRandomSuffix: false,
        allowOverwrite: Boolean(etag), ...(etag ? { ifMatch: etag } : {}),
        contentType: 'application/json',
      });
      return value;
    } catch (error) {
      if (!['BlobPreconditionFailedError', 'BlobAlreadyExistsError'].includes(error.name)) throw error;
    }
  }
  throw new Error('Ledger contention: admission remains closed');
}

export async function jobFor(sha, id) {
  const { state } = await readState();
  const current = state.jobs[sha];
  const job = current?.id === id ? current : state.history?.[id];
  if (!job || job.id !== id || job.sha !== sha) throw new Error('Job identity mismatch');
  return job;
}

export async function patchJob(sha, id, patch) {
  return mutateState(state => {
    const job = state.jobs[sha];
    if (!job || job.id !== id || job.finished) throw new Error('Job is no longer active');
    Object.assign(job, patch);
    return job;
  });
}
