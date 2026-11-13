import { authorized } from '../../../lib/auth.mjs';
import { readState } from '../../../lib/state.mjs';

export const runtime = 'nodejs';
export async function GET(request) {
  if (!authorized(request)) return new Response('Unauthorized', { status: 401 });
  return Response.json((await readState()).state, { headers: { 'Cache-Control': 'no-store' } });
}
