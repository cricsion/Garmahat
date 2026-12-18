import { json, HttpError, errorBody, parseBody, requireIdempotencyKey, isIntIn } from '../lib/http.js';
import { getAuth } from '../lib/auth.js';
import { rateLimitExceeded } from '../lib/ratelimit.js';
import { newClaimId, nowIso, leaseSeconds, leaseExpiry, requestHash } from '../lib/domain.js';

const replayOf = (record: any) => json(record.statusCode || 200, { ...record.responseBody, idempotentReplay: true });
const mismatch = () => json(422, {
  errorCode: 'IDEMPOTENCY_KEY_REUSED_WITH_DIFFERENT_PAYLOAD',
  message: 'Idempotency-Key was already used with a different request payload.',
});
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

// POST /v1/claims — PLAN v2 §3.1 / §7 (2 server-side retries on contention only).
export async function claimHandler(event: any, ctx: any = {}) {
  const store = ctx.store;
  const startedAt = Date.now();
  const auth = getAuth(event);
  const h = event?.headers || {};
  const idemKeyForAudit = h['idempotency-key'] || h['Idempotency-Key'] || null;
  try {
    if (!auth.userId) throw new HttpError(401, 'UNAUTHENTICATED', 'Missing or invalid credentials.');
    const limited = rateLimitExceeded(auth, event);
    if (limited) return json(limited.status, limited.body);
    const idemKey = `${auth.userId}:${requireIdempotencyKey(event)}`; // per-caller scope: no cross-user replay
    const body = parseBody(event);
    const { hubId, bundleId, shelterId, requestedQty, expectedVersion } = body;
    const itemType = body.itemType || 'BLANKET';
    // demoMode shortens the lease; ignore it unless the stack is a demo stack.
    const demoMode = body.demoMode === true && process.env.ALLOW_DEMO_AUTH === 'true';
    if (!hubId || !bundleId || !shelterId) throw new HttpError(400, 'VALIDATION', 'hubId, bundleId and shelterId are required.');
    if (!['BLANKET', 'JACKET', 'THERMAL_KIT'].includes(itemType)) throw new HttpError(400, 'VALIDATION', 'itemType must be BLANKET, JACKET or THERMAL_KIT.');
    if (!isIntIn(requestedQty, 1, 100)) throw new HttpError(400, 'VALIDATION', 'requestedQty must be an integer between 1 and 100.');
    if (!isIntIn(expectedVersion, 0)) throw new HttpError(400, 'VALIDATION', 'expectedVersion must be an integer >= 0.');

    const hash = requestHash({ route: 'POST /v1/claims', ...body });
    const prior = await store.getIdem(idemKey);
    if (prior) {
      if (prior.requestHash !== hash) return mismatch();
      try { await store.putReplayAudit?.({ idemKey, actorId: auth.userId, actorRole: auth.role, route: 'POST /v1/claims', latencyMs: Date.now() - startedAt }); } catch { /* audit is best-effort */ }
      return replayOf(prior);
    }

    const claim = {
      claimId: newClaimId(), volunteerId: auth.userId, actorRole: auth.role, hubId, bundleId, shelterId, itemType,
      qty: requestedQty, status: 'CLAIMED', demoMode, waitSeconds: leaseSeconds(demoMode),
      leaseExpiresAt: leaseExpiry(demoMode), createdAt: nowIso(), updatedAt: nowIso(), sfnExecutionArn: null,
    };
    const responseBody = {
      claimId: claim.claimId, status: 'CLAIMED', hubId, bundleId, shelterId, itemType,
      claimedQty: requestedQty, leaseExpiresAt: claim.leaseExpiresAt, idempotentReplay: false,
    };

    let tx: any;
    for (let attempt = 0; attempt <= 2; attempt++) {
      tx = await store.createClaimTx({ idemKey, hash, claim, requestedQty, expectedVersion, responseBody });
      if (tx.outcome !== 'contention') break;
      if (attempt < 2) await sleep(40 + Math.floor(Math.random() * 80)); // full jitter 40-120ms
    }

    if (tx.outcome === 'created') {
      ctx.onClaimCreated?.(tx.claim);
      return json(200, responseBody);
    }
    if (tx.outcome === 'replay') {
      try { await store.putReplayAudit?.({ idemKey, actorId: auth.userId, actorRole: auth.role, route: 'POST /v1/claims', latencyMs: Date.now() - startedAt }); } catch { /* audit is best-effort */ }
      return replayOf(tx.record);
    }
    if (tx.outcome === 'mismatch') return mismatch();
    if (tx.outcome === 'notFound') {
      throw new HttpError(404, tx.what === 'shelter' ? 'SHELTER_NOT_FOUND' : 'BUNDLE_NOT_FOUND',
        tx.what === 'shelter' ? `Shelter ${shelterId} not found.` : `Bundle ${bundleId} at ${hubId} not found.`);
    }

    // Best-effort 409 audit (outside the transaction; never fails the response).
    const audit = async (errorCode: string) => {
      try { await store.putConflictAudit?.({ bundleId, errorCode, actorId: auth.userId, actorRole: auth.role, itemType, latencyMs: Date.now() - startedAt }); }
      catch { /* logging throttles must not change the 409 */ }
    };
    if (tx.outcome === 'demandExceeded') {
      await audit('SHELTER_DEMAND_EXCEEDED');
      return json(409, {
        errorCode: 'SHELTER_DEMAND_EXCEEDED',
        message: 'Shelter remaining demand is lower than requested.',
        currentRemainingDemand: tx.currentRemainingDemand,
        suggestedShelters: tx.suggestedShelters || [],
      });
    }
    if (tx.outcome === 'quotaExceeded') {
      await audit('VOLUNTEER_QUOTA_EXCEEDED');
      return json(409, {
        errorCode: 'VOLUNTEER_QUOTA_EXCEEDED',
        message: 'Active claim quota reached (anti-hoarding): max 2 claims / 25 items.',
        maxActiveClaims: 2, maxActiveQty: 25,
        currentActiveClaims: tx.currentActiveClaims, currentActiveQty: tx.currentActiveQty,
      });
    }
    if (tx.outcome === 'shelterClosed') {
      await audit('SHELTER_CLOSED');
      return json(409, {
        errorCode: 'SHELTER_CLOSED',
        message: 'Shelter is closed (evacuation) and cannot accept new claims.',
      });
    }
    if (tx.outcome === 'surgeBlocked') {
      await audit('SURGE_MODE_CRITICAL_ONLY');
      return json(409, {
        errorCode: 'SURGE_MODE_CRITICAL_ONLY',
        message: 'Cold-Wave Surge active: only HIGH and CRITICAL shelters may be claimed.',
      });
    }
    if (tx.outcome === 'contention') {
      await audit('CONCURRENT_CONTENTION');
      return json(409, {
        errorCode: 'CONCURRENT_CONTENTION',
        message: 'Concurrent contention on the bundle or shelter; retry shortly.',
        currentAvailableQty: tx.currentAvailableQty, currentVersion: tx.currentVersion,
      });
    }
    await audit('STOCK_CONFLICT');
    return json(409, {
      errorCode: 'STOCK_CONFLICT',
      message: 'Bundle inventory changed or insufficient stock.',
      currentAvailableQty: tx.currentAvailableQty, currentVersion: tx.currentVersion,
    });
  } catch (e: any) {
    if (e instanceof HttpError) return json(e.status, errorBody(e));
    if (e?.name === 'ValidationException') return json(400, { errorCode: 'VALIDATION', message: String(e.message).slice(0, 300) });
    console.error(JSON.stringify({ outcome: 'claim_error', idempotencyKey: idemKeyForAudit, error: String(e), stack: e.stack }));
    return json(500, { errorCode: 'INTERNAL', message: 'Internal error.' });
  }
}
