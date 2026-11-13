import { get, put, BlobPreconditionFailedError } from '@vercel/blob';
import { emptyState } from './policy.mjs';

const PATH = 'controller/state.json';
export async function readState(fetchBlob = get) {
  // Compression changes the HTTP validator to W/"...", which cannot be used
  // for a strong If-Match write. Request the original representation explicitly.
  const result = await fetchBlob(PATH, { access: 'private', useCache: false,
    headers: { 'Accept-Encoding': 'identity' }, abortSignal: AbortSignal.timeout(10_000) });
  if (!result) return { state: emptyState(), etag: null };
  if (result.statusCode !== 200 || !result.stream) throw new Error('Ledger unavailable');
  if (!/^"[^"]+"$/.test(result.blob.etag)) throw new Error('Ledger requires a strong ETag');
  return { state: JSON.parse(await new Response(result.stream).text()), etag: result.blob.etag };
}

export async function mutateState(change, storage = { read: readState, write: put }) {
  const deadline = Date.now() + 60_000;
  for (let attempt = 0; attempt < 10 && Date.now() < deadline; attempt++) {
    const { state, etag } = await storage.read();
    const before = JSON.stringify(state);
    const value = change(state);
    if (JSON.stringify(state) === before) return value;
    try {
      await storage.write(PATH, JSON.stringify(state), {
        access: 'private', addRandomSuffix: false,
        allowOverwrite: Boolean(etag), ...(etag ? { ifMatch: etag } : {}),
        contentType: 'application/json',
        abortSignal: AbortSignal.timeout(10_000),
      });
      return value;
    } catch (error) {
      // SDK error subclasses keep Error.name === 'Error'; use the actual type.
      if (!(error instanceof BlobPreconditionFailedError)) throw error;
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
