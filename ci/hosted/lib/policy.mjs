import { createHmac, timingSafeEqual } from 'node:crypto';

export const REPO = 'dbccpage/smplcache';

// GitHub's canonical full_name keeps the repository's current letter case.
export function sameRepository(fullName) {
  return typeof fullName === 'string' && fullName.toLowerCase() === REPO;
}
export const ORG = 'org-3E3gRlEZXqSh4c5Uw13Bu9lzMHn';
export const TYPE = 'cpu-e2.4vcpu-16gb';
export const CLOUD = 'brev-nebius-prod';
export const DISK_GIB = 100;
export const RATE_CEILING = 0.18;
export const MONTHLY_COMPUTE_LIMIT = 16;
export const RESERVATION = RATE_CEILING * 3;
export const DEADLINE_MS = 120 * 60_000;
export const CLEANUP_DELAY_MS = 135 * 60_000;
export const CONTEXT = 'smplcache/full-linux';

export function assertSha(sha) {
  if (!/^[a-f0-9]{40}$/.test(sha)) throw new Error('Invalid commit SHA');
  return sha;
}

export function validSignature(body, signature, secret) {
  if (!secret || !/^sha256=[a-f0-9]{64}$/.test(signature ?? '')) return false;
  const expected = `sha256=${createHmac('sha256', secret).update(body).digest('hex')}`;
  return timingSafeEqual(Buffer.from(signature), Buffer.from(expected));
}

export function eventCommit(event, payload) {
  if (!sameRepository(payload.repository?.full_name)) throw new Error('Wrong repository');
  if (event === 'push' && payload.ref === 'refs/heads/main' && !payload.deleted) {
    return { sha: assertSha(payload.after), pr: null };
  }
  if (event === 'pull_request' && ['opened', 'reopened', 'synchronize', 'ready_for_review'].includes(payload.action)) {
    const pr = payload.pull_request;
    if (pr.draft || pr.state !== 'open' || !sameRepository(pr.head.repo?.full_name)) return null;
    if (!Number.isSafeInteger(pr.number) || pr.number < 1) throw new Error('Invalid PR');
    return { sha: assertSha(pr.head.sha), pr: pr.number };
  }
  return null;
}

export function emptyState() {
  return { version: 1, active: null, months: {}, jobs: {}, history: {} };
}

// The caller commits this transition with Blob's ETag precondition. A losing
// concurrent request must reread and recompute; it cannot provision a worker.
export function reserve(state, request, now) {
  assertSha(request.sha);
  if (!/^[a-f0-9]{16}$/.test(request.id)) throw new Error('Invalid job ID');
  if (state.version !== 1) throw new Error('Unknown ledger version');
  const previous = state.jobs[request.sha];
  if (previous && (previous.id === request.id || !(request.retry === true && previous.finished && previous.state === 'failed'))) {
    return { result: 'existing', job: previous };
  }
  const evidenceBytes = [...Object.values(state.jobs), ...Object.values(state.history ?? {}), ...Object.values(state.manualRuns ?? {})]
    .reduce((sum, job) => sum + (job.evidenceBytes ?? 0), 0);
  const demoBytes = Object.values(state.demoArtifacts ?? {}).reduce((sum, item) => sum + item.bytes, 0);
  if (evidenceBytes + demoBytes + 64 * 1024 * 1024 > 256 * 1024 * 1024) return { result: 'storage' };
  if (state.active) return { result: 'busy' };
  const month = new Date(now).toISOString().slice(0, 7);
  const ledger = state.months[month] ?? { spent: 0, reserved: 0 };
  if (ledger.spent + ledger.reserved + RESERVATION > MONTHLY_COMPUTE_LIMIT) {
    return { result: 'budget' };
  }
  const job = {
    ...request, month, started: now, deadline: now + DEADLINE_MS,
    cleanupAt: now + CLEANUP_DELAY_MS, state: 'reserved', workspaceId: null,
    instanceName: `smplcache-ci-${request.id}`, reservation: RESERVATION,
  };
  ledger.reserved += RESERVATION;
  if (previous) { state.history ??= {}; state.history[previous.id] = previous; }
  state.months[month] = ledger;
  state.jobs[request.sha] = job;
  state.active = request.sha;
  return { result: 'reserved', job };
}

export function finish(state, sha, now, outcome, deletionVerified) {
  const job = state.jobs[sha];
  if (!job) throw new Error('Unknown job');
  if (job.finished) return job;
  if (!deletionVerified) throw new Error('Deletion must be verified before releasing admission');
  const ledger = state.months[job.month];
  ledger.reserved = Math.max(0, ledger.reserved - job.reservation);
  ledger.spent += job.provisionedAt ? Math.max(0, now - job.provisionedAt) / 3_600_000 * RATE_CEILING : 0;
  job.finished = now;
  job.state = outcome;
  if (state.active === sha) state.active = null;
  return job;
}

export function validateSummary(summary, sha, workflowHash) {
  if (summary.head !== sha || summary.scope !== 'release' || summary.passed !== true ||
      summary.workflow_sha256 !== workflowHash || summary.error || summary.cleanup_error) {
    throw new Error('Release summary does not qualify this commit');
  }
  const keys = Object.keys(summary.results ?? {}).sort();
  if (JSON.stringify(keys) !== JSON.stringify(['3.10', '3.11', '3.12', '3.13', 'native'])) {
    throw new Error('Incomplete release matrix');
  }
  return true;
}
