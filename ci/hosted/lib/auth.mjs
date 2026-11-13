import { timingSafeEqual } from 'node:crypto';

export function authorized(request, expected = process.env.CI_ADMIN_TOKEN) {
  const supplied = request.headers.get('authorization')?.replace(/^Bearer /, '') ?? '';
  return Boolean(expected) && Buffer.byteLength(supplied) === Buffer.byteLength(expected) &&
    timingSafeEqual(Buffer.from(supplied), Buffer.from(expected));
}
