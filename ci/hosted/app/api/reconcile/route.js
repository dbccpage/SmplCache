import { start } from 'workflow/api';
import { authorized } from '../../../lib/auth.mjs';
import { jobFor } from '../../../lib/state.mjs';
import { cleanupWorkflow } from '../../../lib/workflows.js';

export const runtime = 'nodejs';
export async function POST(request) {
  if (!authorized(request)) return new Response('Unauthorized', { status: 401 });
  let job;
  try { const { sha, id } = await request.json(); job = await jobFor(sha, id); }
  catch { return new Response('Unknown attempt', { status: 400 }); }
  const run = await start(cleanupWorkflow, [job.sha, job.id, Date.now()]);
  return Response.json({ runId: run.runId }, { status: 202 });
}
