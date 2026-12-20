// Expanded failure-mode verification suite (12 deterministic scenarios).
// API_URL=http://localhost:3001 (default: local server)
// API_URL=https://<api>.execute-api.ap-southeast-2.amazonaws.com BEARER_TOKEN=<cognito jwt>
// Runs 12 deterministic scenarios and exits 0 only if every assertion passes.
const rawBase = (process.env.API_URL || 'http://localhost:3001').replace(/\/$/, '');
const BASE = rawBase.endsWith('/v1') ? rawBase : `${rawBase}/v1`;
const TOKEN = process.env.BEARER_TOKEN || 'demo-volunteer';
const HEAD = { authorization: `Bearer ${TOKEN}`, 'content-type': 'application/json' };
const HUB = 'HUB-KOL-01';
const RACE_BUNDLE = 'BND-RACE-01';
const STAMPEDE_BUNDLE = 'BND-STAMPEDE-01';
const PIN = '4829';
const rows = [];
let failures = 0;
let throttledRetries = 0;
function check(name, expected, actual, pass) {
  if (!pass) failures++;
  rows.push({ assertion: name, expected, result: String(actual), pass: pass ? '✓' : '✗' });
  console.log(`${pass ? 'PASS' : 'FAIL'}  ${name}${pass ? '' : ` (expected ${expected}, got ${actual})`}`);
}
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const req = async (method, path, body, key, user, role) => {
  // 503 = Lambda concurrency throttling (tiny/new AWS accounts), not a logic
  // outcome: retry the SAME idempotent request with jitter until it is served.
  for (let attempt = 0; ; attempt++) {
    const authOverride = role === 'COORDINATOR' && process.env.COORDINATOR_TOKEN ? { authorization: `Bearer ${process.env.COORDINATOR_TOKEN}` } : {};
    const res = await fetch(`${BASE}${path}`, {
      method, headers: { ...HEAD, ...authOverride, ...(user ? { 'x-demo-user-id': user } : {}), ...(role ? { 'x-demo-role': role } : {}), ...(key ? { 'idempotency-key': key } : {}) },
      body: body === undefined ? undefined : JSON.stringify(body),
    });
    const text = await res.text();
    let json = {}; try { json = text ? JSON.parse(text) : {}; } catch { json = { raw: text }; }
    if ([503, 429].includes(res.status) && attempt < 4) {
      throttledRetries += 1;
      await sleep(50 * 2 ** attempt + Math.random() * 50);
      continue;
    }
    return { status: res.status, body: json };
  }
};
const seed = async () => {
  const r = await req('POST', '/seed', undefined, undefined, undefined, 'COORDINATOR');
  if (r.status !== 200) console.log(`(warn) POST /v1/seed unavailable: HTTP ${r.status} — assuming pre-seeded state`);
  return r.status === 200;
};
const bundle = async (id = RACE_BUNDLE, hub = HUB) => (await req('GET', `/hubs/${hub}/bundles?limit=50`)).body.items?.find((b) => b.bundleId === id);
const shelter = async (id) => (await req('GET', `/shelters/${id}`)).body;

async function scenario1() {
  console.log('\nScenario 1: 20-Volunteer concurrency storm');
  await seed();
  const fire = (i) => {
    const idemKey = crypto.randomUUID();
    return req('POST', '/claims', { hubId: HUB, bundleId: RACE_BUNDLE, shelterId: 'SHL-HOWRAH-04', itemType: 'BLANKET', requestedQty: 10, expectedVersion: 0, demoMode: true }, idemKey, `chaos-volunteer-${i}`)
      .then((o) => ({ ...o, idemKey, user: `chaos-volunteer-${i}` }));
  };
  const MAX_INFLIGHT = Math.max(1, Number(process.env.MAX_INFLIGHT || 20));
  let active = 0; const waiters = [];
  const acquire = () => (active < MAX_INFLIGHT ? (active++, Promise.resolve()) : new Promise((r) => waiters.push(r)));
  const release = () => { active--; const w = waiters.shift(); if (w) { active++; w(); } };
  const capped = async (i) => { await acquire(); try { return await fire(i); } finally { release(); } };
  const outcomes = await Promise.all(Array.from({ length: 20 }, (_, i) => capped(i)));
  const n = (s) => outcomes.filter((o) => o.status === s).length;
  const winner = outcomes.find((o) => o.status === 200);
  check('count(200)', 1, n(200), n(200) === 1);
  check('count(409)', 19, n(409), n(409) === 19);
  const n500 = outcomes.filter((o) => o.status >= 500).length;
  check('count(5xx)', 0, n500, n500 === 0);
  const b = await bundle();
  check('bundle.availableQty', 0, b?.availableQty, b?.availableQty === 0);
  const sh = await shelter('SHL-HOWRAH-04');
  check('shelter.BLANKET.inTransit', 10, sh?.demands?.BLANKET?.inTransit, sh?.demands?.BLANKET?.inTransit === 10);
  return winner;
}

async function scenario2(winner) {
  console.log('\nScenario 2: idempotency replay + payload tamper');
  const body = { hubId: HUB, bundleId: RACE_BUNDLE, shelterId: 'SHL-HOWRAH-04', itemType: 'BLANKET', requestedQty: 10, expectedVersion: 0, demoMode: true };
  const replays = [];
  for (let i = 0; i < 3; i++) replays.push(await req('POST', '/claims', body, winner.idemKey, winner.user));
  const ids = new Set(replays.map((r) => r.body.claimId));
  check('3x replay 200', '200,200,200', replays.map((r) => r.status).join(','), replays.every((r) => r.status === 200));
  check('3x idempotentReplay', 'true', replays[0]?.body.idempotentReplay, replays.every((r) => r.body.idempotentReplay === true));
  check('3x identical claimId', winner.body.claimId, [...ids].join(','), ids.size === 1 && ids.has(winner.body.claimId));
  const tampered = await req('POST', '/claims', { ...body, requestedQty: 5 }, winner.idemKey, winner.user);
  check('tampered payload => 422', 422, tampered.status, tampered.status === 422);
  check('tampered errorCode', 'IDEMPOTENCY_KEY_REUSED_WITH_DIFFERENT_PAYLOAD', tampered.body.errorCode, tampered.body.errorCode === 'IDEMPOTENCY_KEY_REUSED_WITH_DIFFERENT_PAYLOAD');
  const b = await bundle();
  check('stock unchanged', 0, b?.availableQty, b?.availableQty === 0);
}

async function scenario3() {
  console.log('\nScenario 3: mid-route reroute + partial drop-off');
  await seed();
  const A = 'SHL-HOWRAH-04';   // delivered 0
  const B = 'SHL-SEALDAH-02';   // delivered 5
  const C = 'SHL-ESPLANADE-01'; // delivered 0
  const claim = await req('POST', '/claims', { hubId: HUB, bundleId: STAMPEDE_BUNDLE, shelterId: A, itemType: 'BLANKET', requestedQty: 10, expectedVersion: 0, demoMode: false }, crypto.randomUUID());
  check('claim 200', 200, claim.status, claim.status === 200);
  const claimId = claim.body.claimId;
  const patched = await req('PATCH', `/shelters/${A}`, { itemType: 'BLANKET', needed: 0, urgency: 'LOW', expectedVersion: (await shelter(A)).version }, undefined, 'chaos-coordinator', 'COORDINATOR');
  check('coordinator needed=0 => rerouteRecommended', true, patched.body.rerouteRecommended, patched.body.rerouteRecommended === true);
  const pickup = await req('POST', `/claims/${claimId}/pickup`, { pickupCode: PIN }, crypto.randomUUID());
  check('pickup 200', 200, pickup.status, pickup.status === 200);
  const reroute = await req('POST', `/claims/${claimId}/reroute`, { targetShelterId: B }, crypto.randomUUID());
  check('reroute 200', 200, reroute.status, reroute.status === 200);
  const partial = await req('POST', `/claims/${claimId}/dropoff`, { deliveredQty: 7, notes: 'warden took 7' }, crypto.randomUUID());
  check('partial dropoff => PARTIALLY_DELIVERED', 'PARTIALLY_DELIVERED', partial.body.status, partial.body.status === 'PARTIALLY_DELIVERED');
  check('partial remainderQty', 3, partial.body.remainderQty, partial.body.remainderQty === 3);
  const reassign = await req('POST', `/claims/${claimId}/reassign-remainder`, { targetShelterId: C }, crypto.randomUUID());
  check('reassign 200', 200, reassign.status, reassign.status === 200);
  const childId = reassign.body.childClaimId;
  const child = await req('POST', `/claims/${childId}/dropoff`, { deliveredQty: 3, notes: 'delivered to C' }, crypto.randomUUID());
  check('child dropoff 200', 200, child.status, child.status === 200);
  const a = await shelter(A); const b = await shelter(B); const c = await shelter(C);
  check('Shelter A inTransit', 0, a?.demands?.BLANKET?.inTransit, a?.demands?.BLANKET?.inTransit === 0);
  check('Shelter A remainingDemand', 0, a?.demands?.BLANKET?.remainingDemand, a?.demands?.BLANKET?.remainingDemand === 0);
  check('Shelter B delivered', 7, b?.demands?.BLANKET?.delivered, b?.demands?.BLANKET?.delivered === 7);
  check('Shelter C delivered', 3, c?.demands?.BLANKET?.delivered, c?.demands?.BLANKET?.delivered === 3);
  const parent = await req('GET', `/claims/${claimId}`);
  const childClaim = await req('GET', `/claims/${childId}`);
  check('parent DELIVERED', 'DELIVERED', parent.body.status, parent.body.status === 'DELIVERED');
  check('child DELIVERED', 'DELIVERED', childClaim.body.status, childClaim.body.status === 'DELIVERED');
}

async function scenario4() {
  console.log('\nScenario 4: pickup vs lease-expiry race + invariant');
  await seed();
  const claim = await req('POST', '/claims', { hubId: HUB, bundleId: STAMPEDE_BUNDLE, shelterId: 'SHL-HOWRAH-04', itemType: 'BLANKET', requestedQty: 10, expectedVersion: 0, demoMode: true }, crypto.randomUUID());
  check('claim 200', 200, claim.status, claim.status === 200);
  const { claimId, leaseExpiresAt } = claim.body;
  const wait = Date.parse(leaseExpiresAt) - Date.now() - 40;
  if (wait > 0) await sleep(wait);
  const pickup = req('POST', `/claims/${claimId}/pickup`, { pickupCode: PIN }, crypto.randomUUID()); // races the SFN/local timer
  const picked = await pickup;
  check('pickup no 500', true, picked.status, picked.status < 500);
  check('pickup participated (200 or lease/status conflict)', '200|LEASE_EXPIRED|CLAIM_TERMINAL',
    `${picked.status}:${picked.body.errorCode || picked.body.status || ''}`,
    picked.status === 200 || ['LEASE_EXPIRED', 'CLAIM_TERMINAL'].includes(picked.body.errorCode));
  // SFN rollback is async (wait + invoke + DynamoDB): poll for a settled status.
  let final = await req('GET', `/claims/${claimId}`);
  for (let i = 0; i < 20 && !['PICKED_UP', 'EXPIRED'].includes(final.body.status); i++) {
    await sleep(1000);
    final = await req('GET', `/claims/${claimId}`);
  }
  check('exactly one winner (PICKED_UP|EXPIRED)', 'one of', final.body.status, ['PICKED_UP', 'EXPIRED'].includes(final.body.status));
  const inv = await req('GET', '/system/invariant', undefined, undefined, 'chaos-coordinator', 'COORDINATOR');
  check('invariant balanced', true, inv.body.balanced, inv.body.balanced === true);
  check('invariant totalDrift', 0, inv.body.totalDrift, inv.body.totalDrift === 0);
}

async function claimAs(user, bundleId, shelterId, itemType, qty, expectedVersion, demoMode = false) {
  return req('POST', '/claims', { hubId: HUB, bundleId, shelterId, itemType, requestedQty: qty, expectedVersion, demoMode }, crypto.randomUUID(), user);
}
const quotaOf = async (user) => (await req('GET', '/snapshot', undefined, undefined, user)).body.quota;

async function scenario5() {
  console.log('\nScenario 5: anti-hoarding quota enforcement');
  await seed();
  const c1 = await claimAs('quota-vol', RACE_BUNDLE, 'SHL-HOWRAH-04', 'BLANKET', 10, 0);
  const c2 = await claimAs('quota-vol', STAMPEDE_BUNDLE, 'SHL-HOWRAH-04', 'BLANKET', 10, 0);
  check('claims 1 & 2 => 200', '200,200', `${c1.status},${c2.status}`, c1.status === 200 && c2.status === 200);
  const [c3, c4] = await Promise.all([
    claimAs('quota-vol', 'BND-20261217-01', 'SHL-HOWRAH-04', 'BLANKET', 5, 4),
    claimAs('quota-vol', 'BND-20261217-01', 'SHL-HOWRAH-04', 'BLANKET', 5, 4),
  ]);
  check('claims 3 & 4 => 409', '409,409', `${c3.status},${c4.status}`, c3.status === 409 && c4.status === 409);
  check('quota errorCode', 'VOLUNTEER_QUOTA_EXCEEDED', c3.body.errorCode, c3.body.errorCode === 'VOLUNTEER_QUOTA_EXCEEDED' && c4.body.errorCode === 'VOLUNTEER_QUOTA_EXCEEDED');
  const q = await quotaOf('quota-vol');
  check('activeClaimCount', 2, q?.activeClaimCount, q?.activeClaimCount === 2);
  check('activeQtyHeld', 20, q?.activeQtyHeld, q?.activeQtyHeld === 20);
}

async function scenario6() {
  console.log('\nScenario 6: cold-wave surge ConditionCheck lock');
  await seed();
  const surv = { body: (await req('GET', '/snapshot', undefined, undefined, 'chaos-coordinator', 'COORDINATOR')).body.config || { version: 0 } };
  const on = await req('PATCH', '/system/config', { surgeMode: true, surgeReason: 'IMD cold wave', expectedVersion: surv.body.version }, undefined, 'chaos-coordinator', 'COORDINATOR');
  check('surge enabled', true, on.body.surgeMode, on.body.surgeMode === true);
  const low = await claimAs('surge-vol', 'BND-20261217-01', 'SHL-PARKCIRCUS-01', 'BLANKET', 3, 4);
  check('LOW shelter => 409', 409, low.status, low.status === 409);
  check('surge errorCode', 'SURGE_MODE_CRITICAL_ONLY', low.body.errorCode, low.body.errorCode === 'SURGE_MODE_CRITICAL_ONLY');
  const b = await bundle('BND-20261217-01');
  check('bundle stock untouched (50 @ version 4)', '50/4', `${b?.availableQty}/${b?.version}`, b?.availableQty === 50 && b?.version === 4);
  const crit = await claimAs('surge-vol', 'BND-20261217-01', 'SHL-HOWRAH-04', 'BLANKET', 3, 4);
  check('CRITICAL shelter => 200', 200, crit.status, crit.status === 200);
  const off = await req('PATCH', '/system/config', { surgeMode: false, expectedVersion: on.body.version }, undefined, 'chaos-coordinator', 'COORDINATOR');
  check('surge disabled', false, off.body.surgeMode, off.body.surgeMode === false);
}

async function scenario7() {
  console.log('\nScenario 7: graceful cancel + peer hand-off + dual invariants');
  await seed();
  const c = await claimAs('handoff-A', RACE_BUNDLE, 'SHL-HOWRAH-04', 'BLANKET', 10, 0);
  check('claim A 200', 200, c.status, c.status === 200);
  const cancel = await req('POST', `/claims/${c.body.claimId}/cancel`, { reason: 'flat tire' }, crypto.randomUUID(), 'handoff-A');
  check('cancel 200', 'CANCELLED', cancel.body.status, cancel.status === 200 && cancel.body.status === 'CANCELLED');
  const restored = await bundle(RACE_BUNDLE);
  check('stock restored after cancel', 10, restored?.availableQty, restored?.availableQty === 10);
  const qA0 = await quotaOf('handoff-A');
  check('A reliability after cancel', 100, qA0?.reliabilityScore, qA0?.reliabilityScore === 100);

  const c2 = await claimAs('handoff-A', RACE_BUNDLE, 'SHL-HOWRAH-04', 'BLANKET', 10, restored.version);
  check('re-claim 200', 200, c2.status, c2.status === 200);
  const pick = await req('POST', `/claims/${c2.body.claimId}/pickup`, { pickupCode: PIN }, crypto.randomUUID(), 'handoff-A');
  check('pickup 200', 200, pick.status, pick.status === 200);
  const ho = await req('POST', `/claims/${c2.body.claimId}/handoff/initiate`, {}, undefined, 'handoff-A');
  check('handoff code issued', '6 digits', ho.body.handoffCode, /^\d{6}$/.test(String(ho.body.handoffCode)));
  const acc = await req('POST', `/claims/${c2.body.claimId}/handoff/accept`, { handoffCode: ho.body.handoffCode }, crypto.randomUUID(), 'handoff-B');
  check('B accepts handoff', 200, acc.status, acc.status === 200);
  const qA = await quotaOf('handoff-A');
  const qB = await quotaOf('handoff-B');
  check('A quota decremented', 0, qA?.activeClaimCount, qA?.activeClaimCount === 0);
  check('B quota incremented', 1, qB?.activeClaimCount, qB?.activeClaimCount === 1);
  const drop = await req('POST', `/claims/${c2.body.claimId}/dropoff`, { deliveredQty: 10 }, crypto.randomUUID(), 'handoff-B');
  check('B dropoff 200', 200, drop.status, drop.status === 200);
  const inv = await req('GET', '/system/invariant', undefined, undefined, 'chaos-coordinator', 'COORDINATOR');
  check('stockDrift', 0, inv.body.stockDrift, inv.body.stockDrift === 0);
  check('custodyDrift', 0, inv.body.custodyDrift, inv.body.custodyDrift === 0);
  check('balanced', true, inv.body.balanced, inv.body.balanced === true);
}


async function scenario8() {
  console.log('\nScenario 8: lease extension + expiry re-check');
  await seed();
  const c = await claimAs('extend-vol', RACE_BUNDLE, 'SHL-HOWRAH-04', 'BLANKET', 10, 0, true);
  check('claim (demo lease) 200', 200, c.status, c.status === 200);
  const originalLease = c.body.leaseExpiresAt;
  const e1 = await req('POST', `/claims/${c.body.claimId}/extend`, {}, crypto.randomUUID(), 'extend-vol');
  check('1st extend 200', 200, e1.status, e1.status === 200);
  check('extensionCount', 1, e1.body.extensionCount, e1.body.extensionCount === 1);
  const e2 = await req('POST', `/claims/${c.body.claimId}/extend`, {}, crypto.randomUUID(), 'extend-vol');
  check('2nd extend 409', 409, e2.status, e2.status === 409);
  check('limit errorCode', 'LEASE_EXTENSION_LIMIT_REACHED', e2.body.errorCode, e2.body.errorCode === 'LEASE_EXTENSION_LIMIT_REACHED');
  const untilOriginal = Math.max(0, Date.parse(originalLease) - Date.now()) + 1200;
  if (untilOriginal < 60000) await sleep(untilOriginal); // past the ORIGINAL deadline (bounded)
  const mid = await req('GET', `/claims/${c.body.claimId}`, undefined, undefined, 'extend-vol');
  check('still CLAIMED past original deadline', 'CLAIMED', mid.body.status, mid.body.status === 'CLAIMED');
  let fin = mid;
  for (let i = 0; i < 45 && fin.body.status !== 'EXPIRED'; i++) { await sleep(1000); fin = await req('GET', `/claims/${c.body.claimId}`, undefined, undefined, 'extend-vol'); }
  check('rolled back after extended lease', 'EXPIRED', fin.body.status, fin.body.status === 'EXPIRED');
}

async function scenario9() {
  console.log('\nScenario 9: inter-hub double-entry transfer');
  await seed();
  const b0 = await bundle('BND-20261217-03', 'HUB-KOL-02');
  const a0 = await bundle('BND-20261217-01', 'HUB-KOL-01');
  const key = crypto.randomUUID();
  const body = { sourceHubId: 'HUB-KOL-02', sourceBundleId: 'BND-20261217-03', targetHubId: 'HUB-KOL-01', targetBundleId: 'BND-20261217-01', itemType: 'BLANKET', qty: 10 };
  const d = await req('POST', '/transfers', body, key, 'chaos-coordinator', 'COORDINATOR');
  check('dispatch 200', 200, d.status, d.status === 200);
  const inv1 = await req('GET', '/system/invariant', undefined, undefined, 'chaos-coordinator', 'COORDINATOR');
  check('mid-transit stockDrift', 0, inv1.body.stockDrift, inv1.body.stockDrift === 0);
  check('mid-transit transferInTransit', 10, inv1.body.totals?.transferInTransitQty, inv1.body.totals?.transferInTransitQty === 10);
  const key2 = crypto.randomUUID();
  const recv = await req('POST', `/transfers/${d.body.transferId}/receive`, {}, key2, 'chaos-coordinator', 'COORDINATOR');
  check('receive 200', 200, recv.status, recv.status === 200);
  const b1 = await bundle('BND-20261217-03', 'HUB-KOL-02');
  const a1 = await bundle('BND-20261217-01', 'HUB-KOL-01');
  check('source hub totalQty -10', b0.totalQty - 10, b1?.totalQty, b1?.totalQty === b0.totalQty - 10);
  check('target hub totalQty +10', a0.totalQty + 10, a1?.totalQty, a1?.totalQty === a0.totalQty + 10);
  const dup = await req('POST', `/transfers/${d.body.transferId}/receive`, {}, key2, 'chaos-coordinator', 'COORDINATOR');
  check('duplicate receive replays 200', 200, dup.status, dup.status === 200);
  const inv2 = await req('GET', '/system/invariant', undefined, undefined, 'chaos-coordinator', 'COORDINATOR');
  check('post-receive stockDrift', 0, inv2.body.stockDrift, inv2.body.stockDrift === 0);
  check('post-receive transferInTransit', 0, inv2.body.totals?.transferInTransitQty, inv2.body.totals?.transferInTransitQty === 0);
}

async function scenario10() {
  console.log('\nScenario 10: shelter evacuation saga');
  await seed();
  const c1 = await claimAs('evac-vol', RACE_BUNDLE, 'SHL-HOWRAH-04', 'BLANKET', 10, 0, false);
  const c2 = await claimAs('evac-vol', STAMPEDE_BUNDLE, 'SHL-HOWRAH-04', 'BLANKET', 10, 0, false);
  check('2 claims 200', '200,200', `${c1.status},${c2.status}`, c1.status === 200 && c2.status === 200);
  const ver = (await shelter('SHL-HOWRAH-04')).version;
  const close = await req('POST', '/shelters/SHL-HOWRAH-04/close', { reason: 'Flooding / power loss', expectedVersion: ver, autoReroute: true }, crypto.randomUUID(), 'chaos-coordinator', 'COORDINATOR');
  check('close 200', 200, close.status, close.status === 200);
  check('totalAffected', 2, close.body.summary?.totalAffected, close.body.summary?.totalAffected === 2);
  check('reroute report consistent', 'sum==affected & manual claims flagged', `${close.body.summary?.rerouted || 0}+${close.body.summary?.needsManualAction || 0}`,
    (close.body.summary?.rerouted || 0) + (close.body.summary?.needsManualAction || 0) === 2
    && (close.body.results || []).filter((r) => r.outcome === 'NEEDS_MANUAL_ACTION').length === (close.body.summary?.needsManualAction || 0)
    && (close.body.results || []).filter((r) => r.outcome === 'REROUTED').length === (close.body.summary?.rerouted || 0));
  const blocked = await claimAs('evac-vol2', 'BND-20261217-01', 'SHL-HOWRAH-04', 'BLANKET', 5, 4, true);
  check('new claim 409', 409, blocked.status, blocked.status === 409);
  check('SHELTER_CLOSED errorCode', 'SHELTER_CLOSED', blocked.body.errorCode, blocked.body.errorCode === 'SHELTER_CLOSED');
  const inv = await req('GET', '/system/invariant', undefined, undefined, 'chaos-coordinator', 'COORDINATOR');
  check('stockDrift', 0, inv.body.stockDrift, inv.body.stockDrift === 0);
  check('custodyDrift', 0, inv.body.custodyDrift, inv.body.custodyDrift === 0);
  const ver2 = (await shelter('SHL-HOWRAH-04')).version;
  const re = await req('POST', '/shelters/SHL-HOWRAH-04/reopen', { expectedVersion: ver2 }, crypto.randomUUID(), 'chaos-coordinator', 'COORDINATOR');
  check('reopen 200', 200, re.status, re.status === 200);
  check('reopened status OPEN', 'OPEN', re.body.status, re.body.status === 'OPEN');
}

async function scenario11() {
  console.log('\nScenario 11: hash-chain tamper detection + time-travel replay');
  await seed();
  // Exercise operational event types BEFORE checking the projection: a fold
  // bug in CLAIM_LOCKED/PICKED_UP/PARTIAL_DROPOFF must be able to fail here.
  const tc = await claimAs('tt-vol', RACE_BUNDLE, 'SHL-HOWRAH-04', 'BLANKET', 10, 0, false);
  await req('POST', `/claims/${tc.body.claimId}/pickup`, { pickupCode: PIN }, crypto.randomUUID(), 'tt-vol');
  await req('POST', `/claims/${tc.body.claimId}/dropoff`, { deliveredQty: 7 }, crypto.randomUUID(), 'tt-vol');
  const v1 = await req('GET', '/audit/verify', undefined, undefined, 'chaos-coordinator', 'COORDINATOR');
  check('clean verify verified', true, v1.body.verified, v1.body.verified === true);
  const tl = await req('GET', '/system/timeline', undefined, undefined, 'chaos-coordinator', 'COORDINATOR');
  check('timeline projectionDrift', 0, tl.body.projectionDrift, tl.body.projectionDrift === 0);
  check('timeline has frames', '> 0', tl.body.frames?.length, (tl.body.frames?.length || 0) > 0);
  check('timeline replayed operational events', '> 8', tl.body.frames?.length, (tl.body.frames?.length || 0) > 8);
  const tamper = await req('POST', '/ops/audit/simulate-tamper', {}, undefined, 'chaos-coordinator', 'COORDINATOR');
  check('simulate-tamper 200', 200, tamper.status, tamper.status === 200);
  const verifyAfterTamper = await req('GET', '/audit/verify', undefined, undefined, 'chaos-coordinator', 'COORDINATOR');
  check('post-tamper verified false', false, verifyAfterTamper.body.verified, verifyAfterTamper.body.verified === false);
  check('tampered seq detected', 2, verifyAfterTamper.body.tamperedEvents?.[0]?.seq, verifyAfterTamper.body.tamperedEvents?.[0]?.seq === 2);
  const inv = await req('GET', '/system/invariant', undefined, undefined, 'chaos-coordinator', 'COORDINATOR');
  check('stockDrift after tamper', 0, inv.body.stockDrift, inv.body.stockDrift === 0);
  check('custodyDrift after tamper', 0, inv.body.custodyDrift, inv.body.custodyDrift === 0);
}

async function waitFor(fn, label, tries = 10, ms = 500) {
  let v;
  for (let i = 0; i < tries; i++) { v = await fn(); if (v) return v; await sleep(ms); }
  return v;
}

async function scenario12() {
  console.log('\nScenario 12: inventory + ops round-trip');
  await seed();
  const c = await req('POST', '/hubs/HUB-KOL-01/bundles', { itemType: 'JACKET', qty: 12, sizeMix: '6M / 6L' }, crypto.randomUUID(), 'chaos-coordinator', 'COORDINATOR');
  check('create bundle 200', 200, c.status, c.status === 200);
  const restock = await req('POST', `/hubs/HUB-KOL-01/bundles/${c.body.bundleId}/restock`, { addedQty: 5, sourceNote: 'Rotary drop-off' }, crypto.randomUUID(), 'chaos-coordinator', 'COORDINATOR');
  check('restock 200', 200, restock.status, restock.status === 200);
  check('restock totalQty 17', 17, restock.body.totalQty, restock.body.totalQty === 17);
  const rec = await req('GET', '/dispatch/recommendations?limit=3');
  check('recommendations non-empty', '> 0', rec.body.items?.length, (rec.body.items?.length || 0) > 0);

  const d = await req('POST', '/transfers', { sourceHubId: 'HUB-KOL-02', sourceBundleId: 'BND-20261217-03', targetHubId: 'HUB-KOL-01', targetBundleId: 'BND-20261217-01', itemType: 'BLANKET', qty: 4 }, crypto.randomUUID(), 'chaos-coordinator', 'COORDINATOR');
  check('transfer dispatch 200', 200, d.status, d.status === 200);
  const cancel = await req('POST', `/transfers/${d.body.transferId}/cancel`, {}, crypto.randomUUID(), 'chaos-coordinator', 'COORDINATOR');
  check('transfer cancel => CANCELLED', 'CANCELLED', cancel.body.status, cancel.body.status === 'CANCELLED');

  const inj = await req('POST', '/ops/dlq/inject-fault', {}, undefined, 'chaos-coordinator', 'COORDINATOR');
  check('inject-fault 200', 200, inj.status, inj.status === 200);
  const before = await waitFor(async () => { const r = await req('GET', '/ops/dlq', undefined, undefined, 'chaos-coordinator', 'COORDINATOR'); return (r.body.depth || 0) > 0 ? r.body.depth : 0; }, 'dlq depth');
  check('DLQ depth > 0', '> 0', before, (before || 0) > 0);
  // SQS is eventually consistent: the message can be counted but not yet
  // receivable, so retry the idempotent replay until one message is processed.
  const rep = await waitFor(async () => {
    const r = await req('POST', '/ops/dlq/replay', { replayAll: true }, undefined, 'chaos-coordinator', 'COORDINATOR');
    return (r.body.replayed || 0) >= 1 ? r : (r.status === 200 ? null : r);
  }, 'dlq replay', 8, 1000);
  check('DLQ replay 200', 200, rep?.status, rep?.status === 200);
  check('DLQ replay processed >= 1', '>= 1', rep?.body?.replayed, (rep?.body?.replayed || 0) >= 1);
  const after = await waitFor(async () => { const r = await req('GET', '/ops/dlq', undefined, undefined, 'chaos-coordinator', 'COORDINATOR'); return (r.body.depth || 0) < (before || 1) ? r.body.depth : null; }, 'dlq drained');
  check('DLQ drained', 'lower than before', after ?? 'unchanged', (before || 0) > 0 && after !== null && after < before);
  const inv = await req('GET', '/system/invariant', undefined, undefined, 'chaos-coordinator', 'COORDINATOR');
  check('invariant balanced after ops', true, inv.body.balanced, inv.body.balanced === true);
}

async function main() {
  console.log(`Chaos suite target: ${BASE}`);
  await req('GET', '/hubs').catch(() => null); // pre-warm one invocation
  const winner = await scenario1();
  if (winner) await scenario2(winner); else check('scenario 2 skipped', 'a winner from scenario 1', 'none', false);
  await sleep(1500);
  await sleep(1500); await scenario3();
  await sleep(1500); await scenario4();
  await sleep(1500); await scenario5();
  await sleep(1500); await scenario6();
  await sleep(1500); await scenario7();
  await sleep(1500); await scenario8();
  await sleep(1500); await scenario9();
  await sleep(1500); await scenario10();
  await sleep(1500); await scenario11();
  await sleep(1500); await scenario12();
  console.log('\n— Chaos suite summary —');
  console.table(rows.map((r) => ({ Assertion: r.assertion, Expected: r.expected, Result: r.result, Pass: r.pass })));
  console.log(`Transient 503/429 throttles absorbed via idempotent retry: ${throttledRetries}`);
  console.log(`CHAOS SUITE: ${failures === 0 ? 'PASS' : `FAIL (${failures} assertion(s))`}`);
  process.exit(failures === 0 ? 0 : 1);
}
main().catch((e) => { console.error('CHAOS SUITE ERROR:', e.message); process.exit(1); });
