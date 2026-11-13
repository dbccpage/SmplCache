import { randomBytes } from 'node:crypto';
import { start } from 'workflow/api';
import { validSignature, eventCommit } from '../../../lib/policy.mjs';
import { releaseWorkflow } from '../../../lib/workflows.js';

export const runtime = 'nodejs';
export const maxDuration = 300;
export async function POST(request) {
  const body = Buffer.from(await request.arrayBuffer());
  if (body.length > 1024 * 1024) return new Response('Payload too large', { status: 413 });
  if (!validSignature(body, request.headers.get('x-hub-signature-256'), process.env.GITHUB_WEBHOOK_SECRET)) {
    return new Response('Unauthorized', { status: 401 });
  }
  let commit;
  try { commit = eventCommit(request.headers.get('x-github-event'), JSON.parse(body)); }
  catch { return new Response('Invalid event', { status: 400 }); }
  if (!commit) return new Response(null, { status: 204 });
  const run = await start(releaseWorkflow, [{ ...commit, id: randomBytes(8).toString('hex') }]);
  return Response.json({ runId: run.runId }, { status: 202 });
}
