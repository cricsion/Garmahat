import { json, HttpError, errorBody, parseBody, requireIdempotencyKey, segmentsOf, isIntIn } from '../lib/http.js';
import { getAuth } from '../lib/auth.js';
import { rateLimitExceeded } from '../lib/ratelimit.js';
import { nowIso, newClaimId, requestHash } from '../lib/domain.js';

const replayOf = (r: any) => json(r.statusCode || 200, { ...r.responseBody, idempotentReplay: true });
const method = (event: any) => String(event?.requestContext?.http?.method || event?.httpMethod || 'POST').toUpperCase();
const mismatch = () => json(422, { errorCode: 'IDEMPOTENCY_KEY_REUSED_WITH_DIFFERENT_PAYLOAD', message: 'Idempotency-Key was already used with a different request payload.' });
const conflict = (code: string, msg: string, extra: any = {}) => json(409, { errorCode: code, message: msg, ...extra });

async function guardOwnership(store: any, claimId: string, auth: any) {
  const claim = await store.getClaim(claimId);
  if (!claim) throw new HttpError(404, 'CLAIM_NOT_FOUND', `Claim ${claimId} not found.`);
  if (auth.role !== 'COORDINATOR' && claim.volunteerId !== auth.userId) {
    throw new HttpError(403, 'FORBIDDEN', 'Only the claiming volunteer or a coordinator can do this.');
  }
  return claim;
}

// POST /v1/hubs/{hubId}/bundles[ /{bundleId}/restock] — coordinator only.
async function hubBundleCommand(event: any, store: any, auth: any, seg: string[]) {
  const hubId = decodeURIComponent(seg[2]);
  if (auth.role !== 'COORDINATOR') throw new HttpError(403, 'FORBIDDEN', 'COORDINATOR role required.');
  const idemKey = `${auth.userId}:${requireIdempotencyKey(event)}`;
  const body = parseBody(event);
  if (seg.length === 4) {
    const { itemType = 'BLANKET', qty, sizeMix } = body;
    if (!['BLANKET', 'JACKET', 'THERMAL_KIT'].includes(itemType)) throw new HttpError(400, 'VALIDATION', 'itemType must be BLANKET, JACKET or THERMAL_KIT.');
    if (!isIntIn(qty, 1, 500)) throw new HttpError(400, 'VALIDATION', 'qty must be an integer between 1 and 500.');
    const now = nowIso();
    const bundle = {
      hubId, bundleId: `BND-${Date.now().toString(36).toUpperCase()}-${Math.floor(Math.random() * 1e4).toString().padStart(4, '0')}`,
      itemType, sizeMix: sizeMix ? String(sizeMix).slice(0, 80) : null, totalQty: qty, availableQty: qty,
      version: 0, status: 'AVAILABLE', updatedAt: now,
    };
    const hash = requestHash({ route: 'POST /v1/hubs/{hubId}/bundles', hubId, ...body });
    const responseBody = { ...bundle };
    const tx = await store.createBundleTx({ idemKey, hash, bundle, actorId: auth.userId, actorRole: auth.role, responseBody });
    if (tx.outcome === 'created') return json(200, responseBody);
    if (tx.outcome === 'replay') return replayOf(tx.record);
    if (tx.outcome === 'mismatch') return mismatch();
    if (tx.outcome === 'notFound') throw new HttpError(404, 'HUB_NOT_FOUND', `Hub ${hubId} not found.`);
    if (tx.outcome === 'exists') return conflict('BUNDLE_EXISTS', 'Bundle already exists.');
    return conflict('CONCURRENT_CONTENTION', 'Concurrent contention; retry shortly.');
  }
  if (seg.length === 6 && seg[5] === 'restock') {
    const bundleId = decodeURIComponent(seg[4]);
    const { addedQty, sourceNote } = body;
    if (!isIntIn(addedQty, 1, 500)) throw new HttpError(400, 'VALIDATION', 'addedQty must be an integer between 1 and 500.');
    const hash = requestHash({ route: 'POST /v1/hubs/{hubId}/bundles/{bundleId}/restock', hubId, bundleId, ...body });
    const responseBody = { hubId, bundleId, addedQty };
    const tx = await store.restockTx({ hubId, bundleId, addedQty, idemKey, hash, actorId: auth.userId, actorRole: auth.role, responseBody });
    if (tx.outcome === 'ok') {
      const out = { ...tx.bundle, sourceNote: sourceNote ? String(sourceNote).slice(0, 120) : null };
      await store.updateIdem(idemKey, hash, 200, out).catch(() => null);
      return json(200, out);
    }
    if (tx.outcome === 'replay') return replayOf(tx.record);
    if (tx.outcome === 'mismatch') return mismatch();
    if (tx.outcome === 'notFound') throw new HttpError(404, 'BUNDLE_NOT_FOUND', `Bundle ${bundleId} not found at ${hubId}.`);
    return conflict('CONCURRENT_CONTENTION', 'Concurrent contention; retry shortly.');
  }
  throw new HttpError(404, 'NOT_FOUND', 'Unknown hub bundle command.');
}

// POST /v1/claims/{claimId}/{pickup|dropoff|reroute|reassign-remainder|return-remainder}
export async function lifecycleHandler(event: any, ctx: any = {}) {
  const store = ctx.store;
  const seg = segmentsOf(event); // v1 claims {id} {action}
  const claimId = seg[2];
  const action = seg[3];
  if (seg[1] === 'transfers') {
    try {
      const auth = getAuth(event);
      if (!auth.userId) throw new HttpError(401, 'UNAUTHENTICATED', 'Missing or invalid credentials.');
      if (auth.role !== 'COORDINATOR') throw new HttpError(403, 'FORBIDDEN', 'COORDINATOR role required.');
      const limited = rateLimitExceeded(auth, event);
      if (limited) return json(limited.status, limited.body);
      const idemKey = `${auth.userId}:${requireIdempotencyKey(event)}`;
      const body = parseBody(event);
      if (seg.length === 2 && method(event) === 'POST') {
        const { sourceHubId, sourceBundleId, targetHubId, targetBundleId, itemType = 'BLANKET', qty } = body;
        if (!sourceHubId || !sourceBundleId || !targetHubId || !targetBundleId) throw new HttpError(400, 'VALIDATION', 'source/target hub and bundle IDs are required.');
        if (!['BLANKET', 'JACKET', 'THERMAL_KIT'].includes(itemType)) throw new HttpError(400, 'VALIDATION', 'itemType must be BLANKET, JACKET or THERMAL_KIT.');
        if (!(await store.getHub(targetHubId))) throw new HttpError(404, 'HUB_NOT_FOUND', `Target hub ${targetHubId} not found.`);
        if (sourceHubId === targetHubId || sourceBundleId === targetBundleId) throw new HttpError(400, 'INVALID_TRANSFER_ROUTE', 'Source and target must differ.');
        if (!isIntIn(qty, 1, 500)) throw new HttpError(400, 'VALIDATION', 'qty must be an integer between 1 and 500.');
        const transferId = `TRF-${Date.now().toString(36).toUpperCase()}-${Math.floor(Math.random() * 1e4)}`;
        const transfer = { transferId, sourceHubId, sourceBundleId, targetHubId, targetBundleId, itemType, qty, createdBy: auth.userId };
        const hash = requestHash({ route: 'POST /v1/transfers', ...body });
        const responseBody = { ...transfer, status: 'IN_TRANSIT' };
        const tx = await store.dispatchTransferTx({ idemKey, hash, transfer, actorId: auth.userId, actorRole: auth.role, responseBody });
        if (tx.outcome === 'created') return json(200, responseBody);
        if (tx.outcome === 'replay') return replayOf(tx.record);
        if (tx.outcome === 'mismatch') return mismatch();
        if (tx.outcome === 'notFound') throw new HttpError(404, 'BUNDLE_NOT_FOUND', 'Source bundle not found.');
        if (tx.outcome === 'contention') return conflict('CONCURRENT_CONTENTION', 'Concurrent contention on the source bundle; retry shortly.');
        return conflict('INSUFFICIENT_TRANSFER_STOCK', 'Source bundle lacks stock or item type mismatch.');
      }
      const transferId = seg[2];
      const op = seg[3];
      const hash = requestHash({ route: `POST /v1/transfers/{transferId}/${op}`, transferId, ...body });
      if (op === 'receive') {
        const responseBody = { transferId, status: 'COMPLETED' };
        const tx = await store.receiveTransferTx({ transferId, idemKey, hash, actorId: auth.userId, actorRole: auth.role, responseBody });
        if (tx.outcome === 'ok') {
          await store.updateIdem(idemKey, hash, 200, { ...tx.transfer }).catch(() => null);
          return json(200, { ...tx.transfer });
        }
        if (tx.outcome === 'replay') return replayOf(tx.record);
        if (tx.outcome === 'mismatch') return mismatch();
        if (tx.outcome === 'notFound') throw new HttpError(404, 'TRANSFER_NOT_FOUND', 'Transfer not found.');
        if (tx.outcome === 'targetHubMissing') throw new HttpError(404, 'HUB_NOT_FOUND', 'Target hub no longer exists.');
        if (tx.outcome === 'targetMissing') throw new HttpError(404, 'BUNDLE_NOT_FOUND', `Target bundle ${tx.targetBundleId || ''} not found at ${tx.targetHubId || ''}`);
        if (tx.outcome === 'targetMismatch') return conflict('TARGET_ITEMTYPE_MISMATCH', 'Target bundle holds a different itemType.');
        if (tx.outcome === 'insufficientTotal') return conflict('SOURCE_TOTAL_EXHAUSTED', 'Source totalQty is below the transfer qty.');
        if (tx.outcome === 'contention') return conflict('CONCURRENT_CONTENTION', 'Concurrent contention on the transfer; retry shortly.');
        return conflict('TRANSFER_NOT_IN_TRANSIT', `Transfer is not IN_TRANSIT.`);
      }
      if (op === 'cancel') {
        const responseBody = { transferId, status: 'CANCELLED' };
        const tx = await store.cancelTransferTx({ transferId, idemKey, hash, actorId: auth.userId, actorRole: auth.role, responseBody });
        if (tx.outcome === 'ok') {
          await store.updateIdem(idemKey, hash, 200, { ...tx.transfer }).catch(() => null);
          return json(200, { ...tx.transfer });
        }
        if (tx.outcome === 'replay') return replayOf(tx.record);
        if (tx.outcome === 'mismatch') return mismatch();
        if (tx.outcome === 'notFound') throw new HttpError(404, 'TRANSFER_NOT_FOUND', 'Transfer not found.');
        if (tx.outcome === 'contention') return conflict('CONCURRENT_CONTENTION', 'Concurrent contention on the transfer; retry shortly.');
        return conflict('TRANSFER_NOT_IN_TRANSIT', 'Transfer is not IN_TRANSIT.');
      }
      throw new HttpError(404, 'NOT_FOUND', 'Unknown transfer command.');
    } catch (e: any) {
      if (e instanceof HttpError) return json(e.status, errorBody(e));
      if (e?.name === 'ValidationException') return json(400, { errorCode: 'VALIDATION', message: String(e.message).slice(0, 300) });
      console.error(JSON.stringify({ outcome: 'transfer_error', error: String(e), stack: e.stack }));
      return json(500, { errorCode: 'INTERNAL', message: 'Internal error.' });
    }
  }
  if (seg[1] === 'shelters' && method(event) === 'POST' && (seg[3] === 'close' || seg[3] === 'reopen')) {
    try {
      const auth = getAuth(event);
      if (!auth.userId) throw new HttpError(401, 'UNAUTHENTICATED', 'Missing or invalid credentials.');
      if (auth.role !== 'COORDINATOR') throw new HttpError(403, 'FORBIDDEN', 'COORDINATOR role required.');
      const limited = rateLimitExceeded(auth, event);
      if (limited) return json(limited.status, limited.body);
      const idemKey = `${auth.userId}:${requireIdempotencyKey(event)}`;
      const body = parseBody(event);
      const shelterId = decodeURIComponent(seg[2]);
      if (body.expectedVersion !== undefined && !isIntIn(body.expectedVersion, 0)) throw new HttpError(400, 'VALIDATION', 'expectedVersion must be an integer >= 0.');
      if (seg[3] === 'close') {
        const hash = requestHash({ route: 'POST /v1/shelters/{id}/close', shelterId, ...body });
        const tx = await store.closeShelterTx({ shelterId, idemKey, hash, reason: body.reason === undefined ? undefined : String(body.reason).slice(0, 2000), expectedVersion: body.expectedVersion, autoReroute: body.autoReroute !== false, actorId: auth.userId, actorRole: auth.role });
        if (tx.outcome === 'ok') return json(200, { shelterId, status: tx.shelter?.status ?? 'CLOSED', summary: tx.summary, results: tx.results });
        if (tx.outcome === 'sagaIncomplete') return json(409, { errorCode: 'SHELTER_SAGA_INCOMPLETE', message: 'Shelter is closed but the reroute saga did not finish; retry the close with a new Idempotency-Key or reroute the claims manually.', shelterId });
        if (tx.outcome === 'replay') return replayOf(tx.record);
        if (tx.outcome === 'mismatch') return mismatch();
        if (tx.outcome === 'notFound') throw new HttpError(404, 'SHELTER_NOT_FOUND', 'Shelter not found.');
        if (tx.outcome === 'versionConflict') return json(409, { errorCode: 'VERSION_CONFLICT', message: 'Shelter changed; refresh and retry.', currentVersion: tx.currentVersion });
        return conflict('SHELTER_ALREADY_CLOSED', 'Shelter is already closed.');
      }
      const hash = requestHash({ route: 'POST /v1/shelters/{id}/reopen', shelterId, ...body });
      const tx = await store.reopenShelterTx({ shelterId, idemKey, hash, expectedVersion: body.expectedVersion, actorId: auth.userId, actorRole: auth.role });
      if (tx.outcome === 'ok') return json(200, tx.shelter);
      if (tx.outcome === 'replay') return replayOf(tx.record);
      if (tx.outcome === 'mismatch') return mismatch();
      if (tx.outcome === 'notFound') throw new HttpError(404, 'SHELTER_NOT_FOUND', 'Shelter not found.');
      if (tx.outcome === 'versionConflict') return json(409, { errorCode: 'VERSION_CONFLICT', message: 'Shelter changed; refresh and retry.', currentVersion: tx.currentVersion });
      return conflict('SHELTER_NOT_CLOSED', 'Shelter is not closed.');
    } catch (e: any) {
      if (e instanceof HttpError) return json(e.status, errorBody(e));
      if (e instanceof URIError) return json(400, { errorCode: 'INVALID_PATH', message: 'Malformed path parameter.' });
      console.error(JSON.stringify({ outcome: 'shelter_command_error', error: String(e), stack: e.stack }));
      return json(500, { errorCode: 'INTERNAL', message: 'Internal error.' });
    }
  }
  if (seg[1] === 'ops' && seg[2] === 'audit' && seg[3] === 'simulate-tamper') {
    try {
      const auth = getAuth(event);
      if (!auth.userId) throw new HttpError(401, 'UNAUTHENTICATED', 'Missing or invalid credentials.');
      if (auth.role !== 'COORDINATOR') throw new HttpError(403, 'FORBIDDEN', 'COORDINATOR role required.');
      const limited = rateLimitExceeded(auth, event);
      if (limited) return json(limited.status, limited.body);
      if (process.env.ALLOW_DEMO_RESET !== 'true') return json(403, { errorCode: 'DEMO_RESET_DISABLED', message: 'Set ALLOW_DEMO_RESET=true to simulate tampering.' });
      return json(200, await store.simulateTamper());
    } catch (e: any) {
      if (e instanceof HttpError) return json(e.status, errorBody(e));
      console.error(JSON.stringify({ outcome: 'tamper_error', error: String(e), stack: e.stack }));
      return json(500, { errorCode: 'INTERNAL', message: 'Internal error.' });
    }
  }
  if (seg[1] === 'system' && seg[2] === 'config') {
    try {
      const auth = getAuth(event);
      if (!auth.userId) throw new HttpError(401, 'UNAUTHENTICATED', 'Missing or invalid credentials.');
      if (auth.role !== 'COORDINATOR') throw new HttpError(403, 'FORBIDDEN', 'COORDINATOR role required.');
      const limited = rateLimitExceeded(auth, event);
      if (limited) return json(limited.status, limited.body);
      const body = parseBody(event);
      if (typeof body.surgeMode !== 'boolean') throw new HttpError(400, 'VALIDATION', 'surgeMode (boolean) is required.');
      if (body.expectedVersion !== undefined && !isIntIn(body.expectedVersion, 0)) throw new HttpError(400, 'VALIDATION', 'expectedVersion must be an integer >= 0.');
      const r = await store.updateConfig({ surgeMode: body.surgeMode, surgeReason: body.surgeReason === undefined ? undefined : String(body.surgeReason).slice(0, 1000), expectedVersion: body.expectedVersion, actorId: auth.userId, actorRole: auth.role });
      if (r.outcome === 'versionConflict') return json(409, { errorCode: 'VERSION_CONFLICT', message: 'Config changed; refresh and retry.', currentVersion: r.currentVersion });
      return json(200, r.config);
    } catch (e: any) {
      if (e instanceof HttpError) return json(e.status, errorBody(e));
      console.error(JSON.stringify({ outcome: 'config_error', error: String(e), stack: e.stack }));
      return json(500, { errorCode: 'INTERNAL', message: 'Internal error.' });
    }
  }
  if (seg[1] === 'ops' && seg[2] === 'dlq') {
    try {
      const auth = getAuth(event);
      if (!auth.userId) throw new HttpError(401, 'UNAUTHENTICATED', 'Missing or invalid credentials.');
      if (auth.role !== 'COORDINATOR') throw new HttpError(403, 'FORBIDDEN', 'COORDINATOR role required.');
      const limited = rateLimitExceeded(auth, event);
      if (limited) return json(limited.status, limited.body);
      if (seg[3] === 'replay') {
        const body = parseBody(event);
        if (body.replayAll !== undefined && typeof body.replayAll !== 'boolean') return json(400, { errorCode: 'VALIDATION', message: 'replayAll must be a boolean.' });
        const r = await store.dlqReplay({ messageId: body.messageId, replayAll: body.replayAll === true, actorId: auth.userId, actorRole: auth.role });
        if (r.outcome === 'notFound') return json(404, { errorCode: 'DLQ_EMPTY', message: 'No matching DLQ message.' });
        return json(200, r);
      }
      if (seg[3] === 'inject-fault') {
        if (process.env.ALLOW_DEMO_RESET !== 'true') return json(403, { errorCode: 'DEMO_RESET_DISABLED', message: 'Set ALLOW_DEMO_RESET=true to inject synthetic faults.' });
        const body = parseBody(event);
        return json(200, await store.dlqInjectFault({ payload: body.payload }));
      }
      throw new HttpError(404, 'NOT_FOUND', 'Unknown DLQ command.');
    } catch (e: any) {
      if (e instanceof HttpError) return json(e.status, errorBody(e));
      console.error(JSON.stringify({ outcome: 'dlq_command_error', error: String(e), stack: e.stack }));
      return json(500, { errorCode: 'INTERNAL', message: 'Internal error.' });
    }
  }
  if (seg[1] === 'hubs') {
    try {
      const auth = getAuth(event);
      if (!auth.userId) throw new HttpError(401, 'UNAUTHENTICATED', 'Missing or invalid credentials.');
      const limited = rateLimitExceeded(auth, event);
      if (limited) return json(limited.status, limited.body);
      return await hubBundleCommand(event, store, auth, seg);
    } catch (e: any) {
      if (e instanceof HttpError) return json(e.status, errorBody(e));
      if (e instanceof URIError) return json(400, { errorCode: 'INVALID_PATH', message: 'Malformed path parameter.' });
      if (e?.name === 'ValidationException') return json(400, { errorCode: 'VALIDATION', message: String(e.message).slice(0, 300) });
      console.error(JSON.stringify({ outcome: 'hub_command_error', error: String(e), stack: e.stack }));
      return json(500, { errorCode: 'INTERNAL', message: 'Internal error.' });
    }
  }
  try {
    const auth = getAuth(event);
    if (!auth.userId) throw new HttpError(401, 'UNAUTHENTICATED', 'Missing or invalid credentials.');
    const limited = rateLimitExceeded(auth, event);
    if (limited) return json(limited.status, limited.body);
    // handoff/initiate is a code generator, not a charge-like mutation: the
    // (no Idempotency-Key is required for initiate).
    const isHandoffInitiate = action === 'handoff' && seg[4] === 'initiate';
    const idemKey = isHandoffInitiate ? null : `${auth.userId}:${requireIdempotencyKey(event)}`;
    const body = parseBody(event);
    const hash = requestHash({ route: `POST /v1/claims/{claimId}/${action}/${seg[4] || ''}`, claimId, ...body });
    if (idemKey) {
      const prior = await store.getIdem(idemKey);
      if (prior) return prior.requestHash !== hash ? mismatch() : replayOf(prior);
    }
    // handoff/accept is for the *rescuing* volunteer: no claimant-ownership guard.
    const isHandoffAccept = action === 'handoff' && seg[4] === 'accept';
    const claim = isHandoffAccept
      ? await store.getClaim(claimId)
      : await guardOwnership(store, claimId, auth);
    if (!claim) throw new HttpError(404, 'CLAIM_NOT_FOUND', `Claim ${claimId} not found.`);
    const itemType = claim.itemType || 'BLANKET';

    if (action === 'pickup') {
      const pin = body.pickupCode;
      if (!pin || !/^\d{4}$/.test(String(pin))) throw new HttpError(400, 'VALIDATION', 'pickupCode must be a 4-digit PIN.');
      const pickedUpAt = nowIso();
      const responseBody = { claimId, status: 'PICKED_UP', pickedUpAt };
      const tx = await store.pickupTx({ claimId, idemKey, hash, pin: String(pin), actorId: auth.userId, actorRole: auth.role, responseBody });
      return mapTx(tx, responseBody, { expired: 'LEASE_EXPIRED', terminal: 'CLAIM_TERMINAL', alreadyPickedUp: 'CLAIM_ALREADY_PICKED_UP' });
    }

    if (action === 'dropoff') {
      const { deliveredQty } = body;
      const notes = String(body.notes ?? '').slice(0, 2000);
      if (!isIntIn(deliveredQty, 1, 100)) throw new HttpError(400, 'VALIDATION', 'deliveredQty must be an integer between 1 and 100.');
      const deliveredAt = nowIso();
      const tx = await store.dropoffTx({ claimId, idemKey, hash, deliveredQty, notes: String(notes ?? ''), actorId: auth.userId, actorRole: auth.role, responseBody: { claimId, status: deliveredQty === claim.qty ? 'DELIVERED' : 'PARTIALLY_DELIVERED', deliveredAt, deliveredQty, remainderQty: claim.qty - deliveredQty } });
      if (tx.outcome === 'ok') {
        return json(200, {
          claimId, status: tx.claim.status, deliveredAt,
          deliveredQty: tx.claim.deliveredQty, remainderQty: tx.claim.remainderQty,
        });
      }
      return mapTx(tx, null, { expired: 'LEASE_EXPIRED', terminal: 'CLAIM_TERMINAL', notPickedUp: 'CLAIM_NOT_PICKED_UP' });
    }

    if (action === 'reroute') {
      const targetShelterId = body.targetShelterId;
      if (!targetShelterId) throw new HttpError(400, 'VALIDATION', 'targetShelterId is required.');
      if (targetShelterId === claim.shelterId) throw new HttpError(400, 'SAME_SHELTER_REROUTE', 'Target shelter equals current shelter.');
      const responseBody = { claimId, status: claim.status, shelterId: targetShelterId, rerouteCount: (claim.rerouteCount || 0) + 1 };
      const tx = await store.rerouteTx({ claimId, targetShelterId, idemKey, hash, actorId: auth.userId, actorRole: auth.role, responseBody, pinOwner: auth.role !== 'COORDINATOR' });
      if (tx.outcome === 'ok') return json(200, { ...tx.claim, idempotentReplay: false });
      if (tx.outcome === 'sameShelter') return json(400, { errorCode: 'SAME_SHELTER_REROUTE', message: 'Target shelter equals current shelter.' });
      return mapTx(tx, null, { notReroutable: 'CLAIM_NOT_REROUTABLE', demandExceeded: 'TARGET_SHELTER_DEMAND_EXCEEDED', contention: 'CONCURRENT_CONTENTION', targetClosed: 'TARGET_SHELTER_CLOSED' });
    }

    if (action === 'reassign-remainder') {
      const targetShelterId = body.targetShelterId;
      if (!targetShelterId) throw new HttpError(400, 'VALIDATION', 'targetShelterId is required.');
      if (targetShelterId === claim.shelterId) throw new HttpError(400, 'SAME_SHELTER_REROUTE', 'Target shelter equals current shelter.');
      const childClaim = {
        claimId: newClaimId(), volunteerId: claim.volunteerId, hubId: claim.hubId, bundleId: claim.bundleId,
        shelterId: targetShelterId, itemType, qty: claim.remainderQty, status: 'PICKED_UP',
        deliveredQty: 0, remainderQty: 0, parentClaimId: claimId, rerouteCount: 0,
        leaseExpiresAt: null, waitSeconds: 0, demoMode: !!claim.demoMode,
        createdAt: nowIso(), updatedAt: nowIso(), sfnExecutionArn: null,
      };
      const responseBody = { claimId, childClaimId: childClaim.claimId, status: 'DELIVERED', resolvedVia: 'reassigned' };
      const tx = await store.reassignTx({ claimId, targetShelterId, childClaim, idemKey, hash, actorId: auth.userId, actorRole: auth.role, responseBody });
      if (tx.outcome === 'ok') return json(200, responseBody);
      return mapTx(tx, null, { notReroutable: 'CLAIM_NOT_REROUTABLE', demandExceeded: 'TARGET_SHELTER_DEMAND_EXCEEDED', contention: 'CONCURRENT_CONTENTION' });
    }

    if (action === 'cancel') {
      const responseBody = { claimId, status: 'CANCELLED', cancelledAt: nowIso() };
      const tx = await store.cancelTx({ claimId, idemKey, hash, reason: String(body.reason ?? '').slice(0, 2000), actorId: auth.userId, actorRole: auth.role, responseBody });
      if (tx.outcome === 'ok') return json(200, responseBody);
      if (tx.outcome === 'notClaimed') {
        return conflict('CANNOT_CANCEL_NON_CLAIMED', 'Picked-up blankets must be handed off to another volunteer or returned to hub.', { currentStatus: tx.status });
      }
      return mapTx(tx, null, {});
    }

    if (action === 'handoff' && seg[4] === 'initiate') {
      const r = await store.handoffInitiate({ claimId, actorId: auth.userId, actorRole: auth.role, pinOwner: auth.role !== 'COORDINATOR' });
      if (r.outcome === 'ok') return json(200, { claimId, handoffCode: r.handoffCode, handoffExpiresAt: r.handoffExpiresAt });
      if (r.outcome === 'notFound') throw new HttpError(404, 'CLAIM_NOT_FOUND', 'Claim not found.');
      return conflict('CLAIM_NOT_PICKED_UP', 'Only PICKED_UP claims can be handed off.');
    }

    if (action === 'handoff' && seg[4] === 'accept') {
      const code = body.handoffCode;
      if (!code || !/^\d{6}$/.test(String(code))) throw new HttpError(400, 'VALIDATION', 'handoffCode must be 6 digits.');
      const responseBody = { claimId, status: 'PICKED_UP', volunteerId: auth.userId, idempotentReplay: false };
      const tx = await store.handoffAccept({ claimId, idemKey, hash, code: String(code), toVolunteerId: auth.userId, actorRole: auth.role, responseBody });
      if (tx.outcome === 'ok') return json(200, { claimId, status: tx.claim.status, volunteerId: tx.claim.volunteerId, handoffCount: tx.claim.handoffCount });
      if (tx.outcome === 'replay') return replayOf(tx.record);
      if (tx.outcome === 'mismatch') return mismatch();
      if (tx.outcome === 'selfHandoff') return json(400, { errorCode: 'SELF_HANDOFF_NOT_ALLOWED', message: 'You already hold this claim.' });
      if (tx.outcome === 'invalidCode') return json(403, { errorCode: 'INVALID_OR_EXPIRED_HANDOFF_CODE', message: 'Hand-off code is wrong or expired.' });
      if (tx.outcome === 'quotaExceeded') return conflict('VOLUNTEER_QUOTA_EXCEEDED', 'Active claim quota reached.', { maxActiveClaims: 2, maxActiveQty: 25, currentActiveClaims: tx.currentActiveClaims, currentActiveQty: tx.currentActiveQty });
      return json(404, { errorCode: 'CLAIM_NOT_FOUND', message: 'Claim not found.' });
    }

    if (action === 'extend') {
      const responseBody = { claimId, status: 'CLAIMED', extensionCount: (claim.extensionCount || 0) + 1, leaseExpiresAt: null };
      const tx = await store.extendTx({ claimId, idemKey, hash, actorId: auth.userId, actorRole: auth.role, responseBody });
      if (tx.outcome === 'ok') return json(200, { claimId, status: 'CLAIMED', extensionCount: tx.claim.extensionCount, leaseExpiresAt: tx.claim.leaseExpiresAt });
      if (tx.outcome === 'limitReached') return conflict('LEASE_EXTENSION_LIMIT_REACHED', 'Lease already extended once (MAX_EXTENSIONS = 1).');
      if (tx.outcome === 'expired') return conflict('LEASE_ALREADY_EXPIRED', 'Lease already expired; stock has been returned.');
      if (tx.outcome === 'notClaimed' && tx.status === 'EXPIRED') return conflict('LEASE_ALREADY_EXPIRED', 'Lease already expired; stock has been returned.');
      if (tx.outcome === 'notClaimed') return conflict('CLAIM_NOT_CLAIMED', 'Only CLAIMED leases can be extended.', { currentStatus: tx.status });
      return mapTx(tx, null, {});
    }

    if (action === 'return-remainder') {
      const pin = body.pickupPin;
      const responseBody = { claimId, status: 'DELIVERED', resolvedVia: 'returned' };
      const tx = await store.returnTx({ claimId, idemKey, hash, pin: pin ? String(pin) : '', isCoordinator: auth.role === 'COORDINATOR', actorId: auth.userId, actorRole: auth.role, responseBody });
      if (tx.outcome === 'ok') return json(200, responseBody);
      return mapTx(tx, null, { notReroutable: 'CLAIM_NOT_REROUTABLE', pinMismatch: 'INVALID_PICKUP_CODE', contention: 'CONCURRENT_CONTENTION' });
    }

    throw new HttpError(404, 'NOT_FOUND', 'Unknown lifecycle action.');
  } catch (e: any) {
    if (e instanceof HttpError) return json(e.status, errorBody(e));
    if (e?.name === 'ValidationException') return json(400, { errorCode: 'VALIDATION', message: String(e.message).slice(0, 300) });
    if (e instanceof URIError) return json(400, { errorCode: 'INVALID_PATH', message: 'Malformed path parameter.' });
    console.error(JSON.stringify({ outcome: 'lifecycle_error', error: String(e), stack: e.stack }));
    return json(500, { errorCode: 'INTERNAL', message: 'Internal error.' });
  }
}

function mapTx(tx: any, okBody: any, codes: Record<string, string>) {
  if (tx.outcome === 'ok') return json(200, okBody ?? tx.responseBody);
  if (tx.outcome === 'replay') return replayOf(tx.record);
  if (tx.outcome === 'mismatch') return mismatch();
  if (tx.outcome === 'notFound') return json(404, { errorCode: tx.what === 'targetShelter' ? 'SHELTER_NOT_FOUND' : 'CLAIM_NOT_FOUND', message: 'Not found.' });
  if (tx.outcome === 'pinMismatch') return json(403, { errorCode: 'INVALID_PICKUP_CODE', message: 'Incorrect pickup PIN.' });
  if (tx.outcome === 'pinLocked') return json(429, { errorCode: 'PICKUP_PIN_LOCKED', message: 'Too many incorrect pickup PIN attempts; ask hub staff to verify the claim.' });
  if (tx.outcome === 'invalidQty') return json(400, { errorCode: 'VALIDATION', message: 'deliveredQty exceeds claimed quantity.' });
  if (tx.outcome === 'demandExceeded') return conflict('TARGET_SHELTER_DEMAND_EXCEEDED', 'Target shelter remaining demand is too low.', { currentRemainingDemand: tx.currentRemainingDemand });
  if (tx.outcome === 'contention') return conflict('CONCURRENT_CONTENTION', 'Concurrent contention; retry shortly.');
  if (tx.outcome === 'targetClosed') return conflict('TARGET_SHELTER_CLOSED', 'Target shelter is closed (evacuation).');
  const code = codes[tx.outcome] || 'CONFLICT';
  const msg = tx.outcome === 'expired' ? 'Claim already expired and returned to stock.'
    : tx.outcome === 'terminal' ? 'Claim is in a terminal state.'
    : tx.outcome === 'notPickedUp' ? 'Claim must be PICKED_UP before this action.'
    : tx.outcome === 'notReroutable' ? 'Claim is not in a reroutable/resolvable state.'
    : tx.outcome === 'contention' ? 'Concurrent contention; retry shortly.'
    : 'Conflict.';
  return conflict(code, msg);
}

// Lease rollback — invoked by Step Functions (prod) or the local timer.
// DynamoDB commit happens first; SNS alert is best-effort afterwards.
export async function leaseRollbackHandler(event: any, ctx: any = {}) {
  const store = ctx.store;
  const claimId = event?.claimId || event?.detail?.claimId;
  const result = await store.rollbackClaim(claimId);
  if (result.outcome === 'rolledBack' && ctx.publishAlert) {
    try { await ctx.publishAlert(result.claim); }
    catch (e: any) { console.error(JSON.stringify({ outcome: 'alert_publish_failed', claimId, error: String(e) })); }
  }
  return { claimId, outcome: result.outcome };
}
