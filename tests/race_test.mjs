// Automated concurrency proof (PLAN §H.2) — dual target.
//
//   API_URL=http://localhost:3001            (default, local server)
//   API_URL=https://<api-id>.execute-api.ap-southeast-2.amazonaws.com \
//     BEARER_TOKEN=<real Cognito JWT>        (live AWS, see scripts/get_demo_token.mjs)
//   BASE_URL=...                             (legacy alias for API_URL)
//
// Fires 20 parallel POST /claims against the race bundle (10 units, version 0),
// asserts 1x 200 / 19x 409 / 0x 500 / finalAvailableQty=0 / version=1, then
// replays the winning Idempotency-Key 3x asserting idempotentReplay=true.
const rawBase = (process.env.API_URL || process.env.BASE_URL || 'http://localhost:3001').replace(/\/$/, '');
const BASE = rawBase.endsWith('/v1') ? rawBase : `${rawBase}/v1`;
const TOKEN = process.env.BEARER_TOKEN || 'demo-volunteer';
const HUB = 'HUB-KOL-01';
const CONCURRENCY = Math.max(2, Number(process.env.CONCURRENCY || 20));
// Optional client-side in-flight cap (a production client's connection pool).
// Default = CONCURRENCY (fire everything at once, per the design). Set
// MAX_INFLIGHT=10 on accounts whose Lambda concurrency cap would throttle.
const MAX_INFLIGHT = Math.max(1, Number(process.env.MAX_INFLIGHT || CONCURRENCY));
let throttledRetries = 0;
const BUNDLE = 'BND-RACE-01';
const HEADERS = { authorization: `Bearer ${TOKEN}`, 'content-type': 'application/json' };

const rows = [];
function check(name, expected, actual, pass) {
  rows.push({ assertion: name, expected, result: String(actual), pass: !!pass });
}

async function getBundle() {
  const r = await fetch(`${BASE}/hubs/${HUB}/bundles?limit=50`, { headers: HEADERS });
  const j = await r.json().catch(() => ({}));
  return (j.items || []).find((b) => b.bundleId === BUNDLE) || null;
}

async function main() {
  console.log(`Race test target: ${BASE}`);
  // Reseed when the local/demo endpoint is available (ALLOW_DEMO_RESET=true).
  // On live AWS this route intentionally does not exist — seed out-of-band
  // (npm run seed) before running, then the precondition check below applies.
  const seedHeaders = { ...HEADERS, 'x-demo-role': 'COORDINATOR', ...(process.env.COORDINATOR_TOKEN ? { authorization: `Bearer ${process.env.COORDINATOR_TOKEN}` } : {}) };
  const seedRes = await fetch(`${BASE}/seed`, { method: 'POST', headers: seedHeaders }).catch(() => null);
  if (seedRes?.ok) console.log('seed: demo data reset via POST /v1/seed');
  else console.log(`seed: POST /v1/seed unavailable (${seedRes ? `HTTP ${seedRes.status}` : 'network error'}) — using existing bundle state`);

  const race = await getBundle();
  if (!race) throw new Error(`race bundle ${BUNDLE} not found at ${BASE}`);
  const preconditionOk = race.availableQty === 10 && race.version === 0;
  check('precondition availableQty/version', '10 / 0', `${race.availableQty} / ${race.version}`, preconditionOk);
  if (!preconditionOk) {
    console.error('Aborting: the race bundle is not 10/0 (reseed with POST /v1/seed or npm run seed first).');
    process.exit(1);
  }

  // Pre-warm one invocation so cold starts don't eat the account's tiny
  // concurrency budget at the start of the storm.
  await fetch(`${BASE}/hubs`, { headers: HEADERS }).catch(() => null);
  // 503/429 = API Gateway / Lambda throttling, not a logic outcome. Retry the
  // SAME idempotent request (identical Idempotency-Key) with exponential
  // backoff + full jitter, up to 4 times, and count the absorbed throttles.
  const send = async (idemKey) => {
    for (let attempt = 0; ; attempt++) {
      const r = await fetch(`${BASE}/claims`, {
        method: 'POST', headers: { ...HEADERS, 'idempotency-key': idemKey },
        body: JSON.stringify({ hubId: HUB, bundleId: BUNDLE, shelterId: 'SHL-HOWRAH-04', itemType: 'BLANKET', requestedQty: 10, expectedVersion: 0, demoMode: true }),
      });
      const body = await r.json().catch(() => ({}));
      if (![503, 429].includes(r.status) || attempt >= 4) return { status: r.status, body, idemKey };
      throttledRetries += 1;
      await new Promise((res) => setTimeout(res, 50 * 2 ** attempt + Math.random() * 50));
    }
  };
  let active = 0; const waiters = [];
  const acquire = () => (active < MAX_INFLIGHT ? (active++, Promise.resolve()) : new Promise((r) => waiters.push(r)));
  const release = () => { active--; const w = waiters.shift(); if (w) { active++; w(); } };
  const fire = async () => { await acquire(); try { return await send(crypto.randomUUID()); } finally { release(); } };

  const outcomes = await Promise.all(Array.from({ length: CONCURRENCY }, fire));
  const n200 = outcomes.filter((o) => o.status === 200).length;
  const n409 = outcomes.filter((o) => o.status === 409).length;
  const n500 = outcomes.filter((o) => o.status >= 500).length;
  const conflictsOk = outcomes.filter((o) => o.status === 409).every((o) => ['STOCK_CONFLICT', 'CONCURRENT_CONTENTION'].includes(o.body.errorCode));
  check('status 200 count', '1', n200, n200 === 1);
  check('status 409 count', String(CONCURRENCY - 1), n409, n409 === CONCURRENCY - 1);
  check('status 500 count', '0', n500, n500 === 0);
  check('409 errorCode', 'STOCK_CONFLICT|CONCURRENT_CONTENTION', conflictsOk ? 'ok' : 'mixed/other', conflictsOk);

  const fin = await getBundle();
  check('finalAvailableQty', '0', fin?.availableQty, fin?.availableQty === 0);
  check('final version', '1', fin?.version, fin?.version === 1);

  // Let the per-user token bucket refill (20 RPS) before the replay phase.
  await new Promise((r) => setTimeout(r, 1500));
  // Idempotency proof: replay the winning key 3 times.
  const winner = outcomes.find((o) => o.status === 200);
  let replayOk = false;
  if (winner) {
    const replays = [];
    for (let i = 0; i < 3; i++) {
      const r = await fetch(`${BASE}/claims`, {
        method: 'POST', headers: { ...HEADERS, 'idempotency-key': winner.idemKey },
        body: JSON.stringify({ hubId: HUB, bundleId: BUNDLE, shelterId: 'SHL-HOWRAH-04', itemType: 'BLANKET', requestedQty: 10, expectedVersion: 0, demoMode: true }),
      });
      replays.push({ status: r.status, body: await r.json().catch(() => ({})) });
    }
    replayOk = replays.every((r) => r.status === 200 && r.body.idempotentReplay === true && r.body.claimId === winner.body.claimId);
    check('idempotentReplay (3x, same claimId)', 'true', replays[0].body.idempotentReplay, replayOk);
  } else {
    check('idempotentReplay (3x, same claimId)', 'true', 'no winner', false);
  }
  const fin2 = await getBundle();
  check('availableQty after replays', '0', fin2?.availableQty, fin2?.availableQty === 0);

  console.log('\n— Race test summary —');
  console.table(rows.map((r) => ({ Assertion: r.assertion, Expected: r.expected, Result: r.result, Pass: r.pass ? '✓' : '✗' })));
  console.log(`\nConcurrency: ${CONCURRENCY} parallel requests (max in flight ${MAX_INFLIGHT}) → ${n200}x 200 OK, ${n409}x 409 Conflict, ${n500}x 5xx final failures`);
  console.log(`Transient 503/429 throttles safely absorbed via idempotent retry: ${throttledRetries}`);
  const failed = rows.filter((r) => !r.pass);
  console.log(`RACE TEST: ${failed.length === 0 ? 'PASS' : `FAIL (${failed.length} assertion(s))`}`);
  process.exit(failed.length === 0 ? 0 : 1);
}
main().catch((e) => { console.error('RACE TEST ERROR:', e.message); process.exit(1); });
