import { randomBytes } from 'node:crypto';
import { start } from 'workflow/api';
import { assertSha } from '../../../lib/policy.mjs';
import { releaseWorkflow } from '../../../lib/workflows.js';
import { authorized } from '../../../lib/auth.mjs';

export const runtime = 'nodejs';
export const maxDuration = 300;
export async function POST(request) {
  if (!authorized(request)) {
    return new Response('Unauthorized', { status: 401 });
  }
  let input;
  try {
    input = await request.json();
    assertSha(input.sha);
    if (input.pr != null && (!Number.isSafeInteger(input.pr) || input.pr < 1)) throw new Error('Invalid PR');
  } catch { return new Response('Invalid request', { status: 400 }); }
  const run = await start(releaseWorkflow, [{ sha: input.sha, pr: input.pr ?? null, retry: input.retry === true, id: randomBytes(8).toString('hex') }]);
  return Response.json({ runId: run.runId }, { status: 202 });
}
