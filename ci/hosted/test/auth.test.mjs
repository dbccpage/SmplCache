import test from 'node:test';
import assert from 'node:assert/strict';
import { authorized } from '../lib/auth.mjs';

test('admin endpoints fail closed for missing, malformed and non-ASCII credentials', () => {
  const request = token => ({ headers: new Headers({ authorization: `Bearer ${token}` }) });
  assert.equal(authorized(request('secret'), 'secret'), true);
  for (const token of ['', 'secreT', 'éééééé', 'longer-secret']) assert.equal(authorized(request(token), 'secret'), false);
  assert.equal(authorized(request(''), ''), false);
  assert.equal(authorized({ headers: new Headers() }, 'secret'), false);
});
