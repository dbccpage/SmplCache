import { assertSha, MONTHLY_COMPUTE_LIMIT, RATE_CEILING } from './policy.mjs';

export const DEMO_RESERVATION = RATE_CEILING * 2;
export function demoInput(input) {
  if (!input || !['start', 'run', 'stop'].includes(input.action) ||
      !/^[a-f0-9]{16}$/.test(input.id ?? '')) throw new Error('Invalid demo request');
  const amount = input.amount ?? '140.00';
  if (typeof amount !== 'string' || !/^\d{1,5}(\.\d{1,2})?$/.test(amount) || Number(amount) > 10000)
    throw new Error('Invalid amount');
  return { action: input.action, id: input.id, amount };
}

export function reserveDemo(state, request, sha, now) {
  assertSha(sha);
  demoInput({ ...request, action: 'start' });
  if (state.version !== 1) throw new Error('Unknown ledger version');
  if (state.demo?.id === request.id) return { result: state.demo.ownerRunId === request.ownerRunId ? 'existing' : 'busy', job: state.demo };
  if (state.active || (state.demo && !state.demo.finished)) return { result: 'busy' };
  // Leave room for twenty bounded reports, including failed walkthroughs.
  const demoBytes = Object.values(state.demoArtifacts ?? {}).reduce((sum, item) => sum + item.bytes, 0);
  const ciBytes = [...Object.values(state.jobs), ...Object.values(state.history ?? {}), ...Object.values(state.manualRuns ?? {})]
    .reduce((sum, job) => sum + (job.evidenceBytes ?? 0), 0);
  if (demoBytes + 6 * 1024 * 1024 > 64 * 1024 * 1024 || ciBytes + demoBytes + 6 * 1024 * 1024 > 256 * 1024 * 1024)
    return { result: 'storage' };
  const month = new Date(now).toISOString().slice(0, 7);
  const ledger = state.months[month] ?? { spent: 0, reserved: 0 };
  if (ledger.spent + ledger.reserved + DEMO_RESERVATION > MONTHLY_COMPUTE_LIMIT) return { result: 'budget' };
  const job = { id: request.id, ownerRunId: request.ownerRunId, sha, amount: request.amount, month, started: now,
    deadline: now + 60 * 60_000, cleanupAt: now + 65 * 60_000,
    reservation: DEMO_RESERVATION, runCount: 1, state: 'reserved', instanceName: `smplcache-demo-${request.id}` };
  ledger.reserved += DEMO_RESERVATION;
  state.months[month] = ledger;
  state.demo = job;
  state.active = `demo:${job.id}`;
  return { result: 'reserved', job };
}

export function finishDemo(state, id, now, deletionVerified) {
  const job = state.demo;
  if (job?.id !== id) throw new Error('Demo identity changed');
  if (job.finished) return job;
  if (!deletionVerified) throw new Error('Deletion must be verified');
  const ledger = state.months[job.month];
  ledger.reserved = Math.max(0, ledger.reserved - job.reservation);
  ledger.spent += job.provisionedAt ? Math.max(0, now - job.provisionedAt) / 3_600_000 * RATE_CEILING : 0;
  job.finished = now;
  job.state = 'offline';
  if (state.active === `demo:${id}`) state.active = null;
  return job;
}

// No host addresses, provider identity, credentials or private logs leave the controller.
export function publicDemo(state, now = Date.now()) {
  const job = state.demo;
  return { state: job?.state ?? 'offline', id: job?.id ?? null, commit: job?.sha ?? null,
    live: Boolean(job && !job.finished && !job.stopRequested && now < job.deadline && job.state === 'ready'),
    deadline: job?.deadline ?? null, updatedAt: job?.updatedAt ?? null,
    report: job?.report ?? state.demoRecording ?? null, reportMode: job?.report ? 'session' : 'recording', error: job?.error ?? null,
    runPending: Boolean(job?.runPending), deletionVerified: Boolean(job?.finished) };
}
