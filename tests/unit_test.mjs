// Pure-function unit tests (CI "Unit Tests" stage).
const { computeAuditEventHash, ceilToSecondIso } = await import('../build/lib/auditChain.js');
const { encodeToken, decodeToken } = await import('../build/lib/domain.js');
const { classifyRecord, executionArnFor } = await import('../build/lambdas/streamRelay.js');
const { createHash } = await import('node:crypto');

let failed = 0;
const check = (name, cond, detail = '') => { console.log(`${cond ? 'PASS' : 'FAIL'}  ${name}${detail ? ` — ${detail}` : ''}`); if (!cond) failed++; };

// computeAuditEventHash: exact canonical formula
const input = { prevHash: 'GENESIS', pk: 'CLAIM#C1', seq: 1, eventType: 'CLAIM_LOCKED', entityId: 'C1', actorId: 'u1', itemType: 'BLANKET', deltaQty: 10, createdAt: '2026-12-18T00:00:00.000Z' };
const canonical = ['GENESIS', 'CLAIM#C1', '1', 'CLAIM_LOCKED', 'C1', 'u1', 'BLANKET', '10', '2026-12-18T00:00:00.000Z'].map((f) => `${f.length}:${f}`).join('');
check('audit hash = sha256(length-prefixed canonical)', computeAuditEventHash(input) === createHash('sha256').update(canonical).digest('hex'));
check('audit hash changes with seq', computeAuditEventHash({ ...input, seq: 2 }) !== computeAuditEventHash(input));
check('audit hash null itemType == empty', computeAuditEventHash({ ...input, itemType: null }) === computeAuditEventHash({ ...input, itemType: '' }));

// ceilToSecondIso rounds UP to whole seconds
check('ceil .000 unchanged', ceilToSecondIso('2026-12-18T00:00:00.000Z') === '2026-12-18T00:00:00.000Z');
check('ceil .430 -> next second', ceilToSecondIso('2026-12-18T00:00:00.430Z') === '2026-12-18T00:00:01.000Z');
check('ceil invalid passthrough', ceilToSecondIso('nope') === 'nope');

// cursor tokens round-trip
const token = encodeToken({ offset: 42, hubId: 'HUB-KOL-01' });
check('token round-trip', JSON.stringify(decodeToken(token)) === JSON.stringify({ offset: 42, hubId: 'HUB-KOL-01' }));
check('invalid token -> null', decodeToken('!!!') === null);

// StreamRelay classification
const SM = 'arn:aws:states:ap-southeast-2:1:stateMachine:wd';
check('insert CLAIMED starts', classifyRecord('INSERT', null, { entityType: 'Claim', SK: 'META', claimId: 'C', status: 'CLAIMED', waitSeconds: 25 }, SM)?.action === 'start');
check('insert PICKED_UP (child) ignored', classifyRecord('INSERT', null, { entityType: 'Claim', SK: 'META', claimId: 'C', status: 'PICKED_UP' }, SM) === null);
check('CLAIMED->PICKED_UP stops', classifyRecord('MODIFY', { status: 'CLAIMED' }, { entityType: 'Claim', SK: 'META', claimId: 'C', status: 'PICKED_UP' }, SM)?.action === 'stop');
check('CLAIMED->CANCELLED stops', classifyRecord('MODIFY', { status: 'CLAIMED' }, { entityType: 'Claim', SK: 'META', claimId: 'C', status: 'CANCELLED' }, SM)?.action === 'stop');
check('execution ARN derivation', executionArnFor(SM, 'C') === 'arn:aws:states:ap-southeast-2:1:execution:wd:C');

console.log(failed === 0 ? 'UNIT TESTS: PASS' : `UNIT TESTS: FAIL (${failed})`);
process.exit(failed === 0 ? 0 : 1);
