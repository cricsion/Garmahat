// Client-side unit tests for web/src/queue.ts and web/src/utils.ts.
// Run with `npm run test:web-unit` (tsx). No browser needed: localStorage and
// crypto are stubbed/available in Node.
import assert from 'node:assert/strict';
import { webcrypto } from 'node:crypto';
import { QUEUE_KEY, loadQueue, saveQueue, enqueue, patchEntry, removeEntry, type QueuedMutation } from '../web/src/queue.ts';
import { generateIdempotencyKey, decodeJwtClaims, groupList } from '../web/src/utils.ts';

let failed = 0;
const check = (name: string, fn: () => void) => {
  try { fn(); console.log(`PASS  ${name}`); }
  catch (e: any) { failed++; console.log(`FAIL  ${name} — ${e.message}`); }
};
const UUID_V4 = /^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/;

// localStorage stub
const mem = new Map<string, string>();
(globalThis as any).localStorage = {
  getItem: (k: string) => (mem.has(k) ? mem.get(k)! : null),
  setItem: (k: string, v: string) => { mem.set(k, String(v)); },
  removeItem: (k: string) => { mem.delete(k); },
};

check('loadQueue: empty / corrupt / non-array -> []', () => {
  assert.deepEqual(loadQueue(), []);
  mem.set(QUEUE_KEY, '{not json');
  assert.deepEqual(loadQueue(), []);
  mem.set(QUEUE_KEY, '{"a":1}');
  assert.deepEqual(loadQueue(), []);
});

check('loadQueue: SYNCING entries are normalized to QUEUED (and persisted)', () => {
  const entry: QueuedMutation = { idempotencyKey: 'k1', method: 'POST', path: 'claims', body: {}, createdAt: 't', attempts: 1, status: 'SYNCING', authHeaders: { authorization: 'Bearer x' } };
  saveQueue([entry]);
  const loaded = loadQueue();
  assert.equal(loaded[0].status, 'QUEUED');
  assert.equal(loadQueue()[0].status, 'QUEUED');
});

check('enqueue / patchEntry / removeEntry persist', () => {
  saveQueue([]);
  let q = enqueue([], { idempotencyKey: 'k2', method: 'POST', path: 'claims', body: { a: 1 } });
  assert.equal(q.length, 1);
  assert.equal(JSON.parse(mem.get(QUEUE_KEY)!)[0].idempotencyKey, 'k2');
  q = patchEntry(q, 'k2', { status: 'CONFLICT', lastError: 'x' });
  assert.equal(JSON.parse(mem.get(QUEUE_KEY)!)[0].status, 'CONFLICT');
  q = removeEntry(q, 'k2');
  assert.equal(q.length, 0);
  assert.equal(JSON.parse(mem.get(QUEUE_KEY)!).length, 0);
});

check('enqueue preserves the captured identity fields', () => {
  saveQueue([]);
  const authHeaders = { authorization: 'Bearer x', 'x-demo-user-id': 'vol-2', 'x-demo-role': 'VOLUNTEER' };
  const q = enqueue([], { idempotencyKey: 'k3', role: 'VOLUNTEER', authHeaders, method: 'PATCH', path: 'shelters/S1', body: {} });
  assert.equal(q[0].role, 'VOLUNTEER');
  assert.deepEqual(JSON.parse(mem.get(QUEUE_KEY)!)[0].authHeaders, authHeaders);
});

check('loadQueue drops legacy/corrupt entries but keeps valid ones', () => {
  saveQueue([]);
  mem.set(QUEUE_KEY, JSON.stringify([
    { idempotencyKey: 'legacy', method: 'POST', path: 'claims', body: {}, status: 'QUEUED', authHeader: 'Bearer old' },
    { idempotencyKey: 'bad-header', method: 'POST', path: 'claims', body: {}, status: 'QUEUED', authHeaders: { authorization: 'a\nb' } },
    { idempotencyKey: 'ok', method: 'POST', path: 'claims', body: {}, status: 'QUEUED', authHeaders: { authorization: 'Bearer ok' } },
  ]));
  const q = loadQueue();
  assert.deepEqual(q.map((x) => x.idempotencyKey), ['ok']);
});

check('saveQueue never throws when storage is unavailable', () => {
  const real = (globalThis as any).localStorage;
  (globalThis as any).localStorage = { getItem: () => null, setItem: () => { throw new Error('QuotaExceeded'); }, removeItem: () => {} };
  try { saveQueue([{ idempotencyKey: 'k', method: 'POST', path: 'p', body: {}, createdAt: 't', attempts: 0, status: 'QUEUED' }]); }
  finally { (globalThis as any).localStorage = real; }
});

check('generateIdempotencyKey: uses crypto.randomUUID when available', () => {
  const id = generateIdempotencyKey();
  assert.match(id, UUID_V4);
});

check('generateIdempotencyKey: getRandomValues fallback produces valid unique v4 UUIDs', () => {
  const c: any = globalThis.crypto;
  const realRandomUUID = c.randomUUID;
  Object.defineProperty(c, 'randomUUID', { value: undefined, configurable: true, writable: true }); // simulate non-secure context
  try {
    assert.equal(typeof c.randomUUID, 'undefined');
    const ids = new Set(Array.from({ length: 500 }, () => generateIdempotencyKey()));
    assert.equal(ids.size, 500);
    for (const id of ids) assert.match(id, UUID_V4);
  } finally {
    Object.defineProperty(c, 'randomUUID', { value: realRandomUUID, configurable: true, writable: true });
  }
});

check('decodeJwtClaims: decodes sub/groups, null on garbage', () => {
  const payload = { sub: 'abc', 'cognito:groups': ['VOLUNTEER'], exp: 1 };
  const b64 = Buffer.from(JSON.stringify(payload)).toString('base64url');
  assert.deepEqual(decodeJwtClaims(`h.${b64}.s`), payload);
  assert.equal(decodeJwtClaims('not-a-jwt'), null);
  assert.equal(decodeJwtClaims(null), null);
});

check('groupList: normalizes arrays, strings and bracketed forms', () => {
  assert.deepEqual(groupList(['COORDINATOR', 'VOLUNTEER']), ['COORDINATOR', 'VOLUNTEER']);
  assert.deepEqual(groupList('[COORDINATOR]'), ['COORDINATOR']);
  assert.deepEqual(groupList('COORDINATOR,VOLUNTEER'), ['COORDINATOR', 'VOLUNTEER']);
  assert.deepEqual(groupList('["COORDINATOR"]'), ['COORDINATOR']);
  assert.deepEqual(groupList(undefined), []);
  assert.deepEqual(groupList(''), []);
});

console.log(failed === 0 ? 'WEB UNIT TESTS: PASS' : `WEB UNIT TESTS: FAIL (${failed})`);
process.exit(failed === 0 ? 0 : 1);
