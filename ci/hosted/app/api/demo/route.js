import { randomBytes } from 'node:crypto';
import { start } from 'workflow/api';
import { authorized } from '../../../lib/auth.mjs';
import { readState, mutateState } from '../../../lib/state.mjs';
import { demoInput, publicDemo, reserveDemo } from '../../../lib/demo-policy.mjs';
import { demoWorkflow } from '../../../lib/demo-workflows.js';

export const runtime = 'nodejs';
export const maxDuration = 300;
function allowed(request) { return authorized(request, process.env.DEMO_PROXY_TOKEN ?? ''); }
export async function GET(request) {
  if (!allowed(request)) return new Response('Unauthorized', { status: 401 });
  return Response.json(publicDemo((await readState()).state), { headers: { 'Cache-Control': 'no-store' } });
}
export async function POST(request) {
  if (!allowed(request)) return new Response('Unauthorized', { status: 401 });
  let input;
  try {
    const raw = await request.text();
    if (Buffer.byteLength(raw) > 1024) throw new Error('Body too large');
    input = demoInput(JSON.parse(raw));
  } catch { return new Response('Invalid request', { status: 400 }); }
  if (input.action === 'start') {
    const { state } = await readState();
    if (state.active) return new Response('A hosted worker is already active. Retry after it stops.', { status: 409 });
    // Inform the presenter of budget refusal immediately. The workflow still
    // performs the authoritative CAS reservation before creating any worker.
    let admission;
    try { admission = reserveDemo(structuredClone(state), input, process.env.DEMO_SOURCE_SHA, Date.now()); }
    catch { return new Response('Demo source is not configured', { status: 503 }); }
    if (admission.result !== 'reserved') return new Response('Demo admission unavailable', { status: 409 });
    const run = await start(demoWorkflow, [input]);
    return Response.json({ accepted: true, runId: run.runId }, { status: 202 });
  }
  const changed = await mutateState(state => {
    const job = state.demo;
    if (job?.id !== input.id || job.finished) return false;
    if (input.action === 'stop') { job.stopRequested = true; return true; }
    if (job.state !== 'ready' || job.stopRequested || job.runPending || job.runCount >= 20 || Date.now() >= job.deadline) return false;
    job.runCount = (job.runCount ?? 1) + 1;
    job.command = { id: randomBytes(8).toString('hex'), amount: input.amount };
    job.runPending = true;
    return true;
  });
  return Response.json({ accepted: changed }, { status: changed ? 202 : 409 });
}
