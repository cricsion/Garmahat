import { buildSeed } from '../lib/seedData.js';
import { randomInt } from 'node:crypto';
import { nowIso, newEventId, newUlid, encodeToken, decodeToken } from '../lib/domain.js';
import { computeAuditEventHash, matchesAuditHash, ceilToSecondIso } from '../lib/auditChain.js';

const bkey = (h: string, b: string) => `${h}|${b}`;
export const ITEM_TYPES = ['BLANKET', 'JACKET', 'THERMAL_KIT'];
const URGENCY_RANK: Record<string, number> = { CRITICAL: 4, HIGH: 3, MEDIUM: 2, LOW: 1 };

function syncLegacy(s: any) {
  s.neededBlankets = s.demands.BLANKET.needed;
  s.deliveredBlankets = s.demands.BLANKET.delivered;
}
function demandOf(s: any, itemType: string) {
  return s.demands[itemType] || { needed: 0, inTransit: 0, delivered: 0, remainingDemand: 0 };
}

// In-memory store implementing the single-table shapes.
// Every mutating method runs synchronously between check and write, which
// makes it atomic in Node's single thread (local analogue of DynamoDB
// TransactWriteItems + ConditionExpressions).
export class LocalStore {
  hubs!: Map<string, any>; bundles!: Map<string, any>; shelters!: Map<string, any>;
  claims!: Map<string, any>; idem!: Map<string, any>; alerts!: any[]; auditLog!: any[];
  quotas!: Map<string, any>; config!: any; dlq!: any[]; transfers!: Map<string, any>; seedEpochId!: string;
  chainHeads!: Map<string, { seq: number; hash: string }>;
  hubPinAttempts!: Map<string, number>;
  constructor() { this.reset(); }
  reset() {
    const s = buildSeed();
    this.hubs = new Map(s.hubs.map((h: any) => [h.hubId, { ...h }]));
    this.bundles = new Map(s.bundles.map((b: any) => [bkey(b.hubId, b.bundleId), { ...b }]));
    this.shelters = new Map(s.shelters.map((x: any) => [x.shelterId, { ...x, demands: JSON.parse(JSON.stringify(x.demands)) }]));
    this.claims = new Map();
    this.idem = new Map();
    this.alerts = [];
    this.auditLog = [];
    this.quotas = new Map();
    this.transfers = new Map();
    this.chainHeads = new Map();
    this.hubPinAttempts = new Map();
    this.seedEpochId = newUlid();
    this.config = { surgeMode: false, minUrgencyDuringSurge: 'HIGH', surgeReason: null, currentSeedEpochId: this.seedEpochId, version: 0, updatedAt: nowIso(), updatedBy: null };
    this.dlq = [];
    // one SEED_BASELINE per seeded bundle so CQRS replay starts clean.
    for (const b of s.bundles) {
      this.audit(`SYSTEM#SEED-${b.bundleId}`, 'SEED_BASELINE', 'system', { seedEpochId: this.seedEpochId, baselineQty: b.totalQty }, { entityId: b.bundleId, itemType: b.itemType, deltaQty: b.totalQty });
    }
  }
  async getConfig() { return { ...this.config }; }
  async updateConfig({ surgeMode, surgeReason, expectedVersion, actorId, actorRole }: any) {
    if (expectedVersion !== undefined && expectedVersion !== null && this.config.version !== expectedVersion) {
      return { outcome: 'versionConflict', currentVersion: this.config.version };
    }
    this.config.surgeMode = !!surgeMode;
    this.config.surgeReason = surgeReason ?? null;
    this.config.version += 1;
    this.config.updatedAt = nowIso();
    this.config.updatedBy = actorId;
    this.audit('SYSTEM#CONFIG', surgeMode ? 'SURGE_MODE_ENABLED' : 'SURGE_MODE_DISABLED', actorId, { surgeReason }, { actorRole, entityId: 'CONFIG' });
    return { outcome: 'ok', config: { ...this.config } };
  }
  #quota(userId: string) {
    if (!this.quotas.has(userId)) {
      this.quotas.set(userId, { userId, activeClaimCount: 0, activeQtyHeld: 0, deliveredCount: 0, expiredCount: 0, cancelledCount: 0, handoffCount: 0, updatedAt: nowIso() });
    }
    return this.quotas.get(userId);
  }
  async listVolunteerQuotas() {
    return [...this.quotas.values()].map((q) => ({ ...q, reliabilityScore: Math.max(0, Math.min(100, 100 + 5 * q.deliveredCount - 20 * q.expiredCount)) }));
  }
  async getQuota(userId: string) {
    // Pure read: creating a row here would change the snapshot payload (and its
    // ETag) between two identical polls.
    const q = this.quotas.get(userId) || { userId, activeClaimCount: 0, activeQtyHeld: 0, deliveredCount: 0, expiredCount: 0, cancelledCount: 0, handoffCount: 0, updatedAt: null };
    const reliabilityScore = Math.max(0, Math.min(100, 100 + 5 * q.deliveredCount - 20 * q.expiredCount));
    return { ...q, reliabilityScore };
  }
  audit(entityKey: string, eventType: string, actorId: string, metadata: any = {}, extra: any = {}) {
    const createdAt = nowIso();
    const chainExempt = !!extra.chainExempt;
    const pk = chainExempt ? (extra.auditPk || 'TELEMETRY#CONFLICT') : entityKey;
    const prior = chainExempt ? null : [...this.auditLog].reverse().find((e) => e.entityKey === pk && !e.chainExempt);
    const seq = chainExempt ? null : (prior?.seq || 0) + 1;
    const prevHash = chainExempt ? null : (prior?.eventHash || 'GENESIS');
    const entityId = extra.entityId ?? entityKey.replace(/^CLAIM#/, '').replace(/^SYSTEM#/, '').replace(/^TRANSFER#/, '');
    const itemType = extra.itemType ?? metadata.itemType ?? null;
    const deltaQty = extra.deltaQty ?? metadata.deltaQty ?? 0;
    const eventHash = chainExempt ? null : computeAuditEventHash({ prevHash, pk, seq, eventType, entityId, actorId, itemType, deltaQty, createdAt });
    const ev = {
      eventId: newEventId(), entityKey: pk,
      claimId: extra.claimId ?? (entityKey.startsWith('CLAIM#') ? entityKey.slice(6) : null),
      entityId, eventType, actorId, actorRole: extra.actorRole ?? null,
      itemType, deltaQty, latencyMs: extra.latencyMs ?? null,
      timestamp: createdAt, createdAt, metadata,
      seq, prevHash, eventHash, chainExempt, seedEpochId: this.seedEpochId,
    };
    if (!chainExempt && eventHash) this.chainHeads.set(pk, { seq: seq as number, hash: eventHash });
    this.auditLog.push(ev);
    return ev;
  }
  #idemLookup(key: string, hash: string) {
    const rec = this.idem.get(key);
    if (!rec) return null;
    return rec.requestHash !== hash ? { outcome: 'mismatch', record: rec } : { outcome: 'replay', record: rec };
  }
  #putIdem(key: string, hash: string, statusCode: number, responseBody: any) {
    this.idem.set(key, { key, requestHash: hash, statusCode, responseBody, createdAt: nowIso(), ttlEpoch: Math.floor(Date.now() / 1000) + 86400 });
  }
  #suggested(shelterIdExclude: string, itemType: string, qty: number) {
    return [...this.shelters.values()]
      .filter((s) => s.shelterId !== shelterIdExclude && demandOf(s, itemType).remainingDemand >= qty)
      .sort((a, b) => (URGENCY_RANK[b.urgency] - URGENCY_RANK[a.urgency]) || (demandOf(b, itemType).remainingDemand - demandOf(a, itemType).remainingDemand))
      .slice(0, 3)
      .map((s) => ({ shelterId: s.shelterId, name: s.name, urgency: s.urgency, remainingDemand: demandOf(s, itemType).remainingDemand }));
  }

  async updateIdem(idemKey: string, hash: string, statusCode: number, responseBody: any) {
    this.#putIdem(idemKey, hash, statusCode, responseBody);
  }
  async getIdem(key: string) { return this.idem.get(key) || null; }
  async getBundle(hubId: string, bundleId: string) { const b = this.bundles.get(bkey(hubId, bundleId)); return b ? { ...b } : null; }
  async listBundles(hubId: string, { status, itemType, limit = 20, token }: any = {}) {
    const items = [...this.bundles.values()]
      .filter((b) => b.hubId === hubId && (!status || b.status === status) && (!itemType || b.itemType === itemType))
      .sort((a, b) => a.bundleId.localeCompare(b.bundleId));
    let startIdx = 0;
    if (token) {
      const k = decodeToken(token);
      if (!k || k.hubId !== hubId || typeof k.after !== 'string') throw new Error('BAD_NEXT_TOKEN');
      // Cursor on the last returned bundleId: pages stay correct even when
      // earlier items leave the filtered set between requests.
      startIdx = items.findIndex((b) => b.bundleId > k.after);
      if (startIdx === -1) startIdx = items.length;
    }
    const page = items.slice(startIdx, startIdx + limit);
    const next = startIdx + limit < items.length ? encodeToken({ hubId, after: page[page.length - 1].bundleId }) : null;
    return { items: page.map((b) => ({ ...b })), nextToken: next };
  }
  async listBundlesAll() { return [...this.bundles.values()].map((b) => ({ ...b })); }
  async listHubs() { return [...this.hubs.values()].map((h) => ({ ...h })); }
  async getHub(hubId: string) { const h = this.hubs.get(hubId); return h ? { ...h } : null; }
  async listShelters() { return [...this.shelters.values()].map((s) => ({ ...s, demands: JSON.parse(JSON.stringify(s.demands)) })); }
  async getShelter(id: string) { const s = this.shelters.get(id); return s ? { ...s, demands: JSON.parse(JSON.stringify(s.demands)) } : null; }
  async getClaim(id: string) { const c = this.claims.get(id); return c ? { ...c } : null; }
  async listClaims({ volunteerId, status, shelterId }: any = {}) {
    return [...this.claims.values()]
      .filter((c) => (!volunteerId || c.volunteerId === volunteerId) && (!status || c.status === status) && (!shelterId || c.shelterId === shelterId))
      .sort((a, b) => b.createdAt.localeCompare(a.createdAt)).map((c) => ({ ...c }));
  }
  async getAlerts() { return [...this.alerts].reverse(); }
  async putConflictAudit({ bundleId, errorCode, actorId, actorRole, itemType, latencyMs }: any) {
    this.audit(`SYSTEM#${bundleId}`, 'CONFLICT_409', actorId, { errorCode, bundleId }, { actorRole, itemType, entityId: bundleId, latencyMs, chainExempt: true });
  }
  async putReplayAudit({ idemKey, actorId, actorRole, route, latencyMs }: any) {
    this.audit(`SYSTEM#${idemKey}`, 'IDEMPOTENT_REPLAY', actorId, { route, idemKey }, { actorRole, entityId: idemKey, latencyMs, chainExempt: true, auditPk: 'TELEMETRY#REPLAY' });
  }

  // — atomic bundle decrement + shelter demand guard + claim + idem + audit.
  async createClaimTx({ idemKey, hash, claim, requestedQty, expectedVersion, responseBody, isPriority }: any) {
    const prior = this.#idemLookup(idemKey, hash);
    if (prior) return prior;
    const b = this.bundles.get(bkey(claim.hubId, claim.bundleId));
    if (!b) return { outcome: 'notFound', what: 'bundle' };
    const s = this.shelters.get(claim.shelterId);
    if (!s) return { outcome: 'notFound', what: 'shelter' };
    const itemType = claim.itemType || 'BLANKET';
    const priority = isPriority === undefined ? ['HIGH', 'CRITICAL'].includes(String(s.urgency)) : !!isPriority;
    // One documented 409 precedence shared with DynamoStore:
    // idem -> shelterClosed -> quota -> surge -> demand -> bundle.
    if (s.status === 'CLOSED') return { outcome: 'shelterClosed' };
    const qu = this.quotas.get(claim.volunteerId) || { userId: claim.volunteerId, activeClaimCount: 0, activeQtyHeld: 0, deliveredCount: 0, expiredCount: 0, cancelledCount: 0, handoffCount: 0, updatedAt: null };
    if (qu.activeClaimCount >= 2 || qu.activeQtyHeld + requestedQty > 25) {
      return { outcome: 'quotaExceeded', currentActiveClaims: qu.activeClaimCount, currentActiveQty: qu.activeQtyHeld };
    }
    // Cold-Wave Surge: LOW/MEDIUM shelters are blocked while surge is active.
    if (this.config.surgeMode && !priority) {
      return { outcome: 'surgeBlocked' };
    }
    const d = demandOf(s, itemType);
    if (d.remainingDemand < requestedQty) {
      return { outcome: 'demandExceeded', currentRemainingDemand: d.remainingDemand, suggestedShelters: this.#suggested(claim.shelterId, itemType, requestedQty) };
    }
    if (b.version !== expectedVersion || b.availableQty < requestedQty || (b.itemType || 'BLANKET') !== itemType) {
      return { outcome: 'conflict', currentAvailableQty: b.availableQty, currentVersion: b.version };
    }
    b.availableQty -= requestedQty; b.version += 1; b.updatedAt = nowIso();
    b.status = b.availableQty > 0 ? 'AVAILABLE' : 'DEPLETED';
    d.inTransit += requestedQty; d.remainingDemand -= requestedQty;
    s.demands[itemType] = d; s.version = (s.version || 0) + 1; s.updatedAt = nowIso(); syncLegacy(s);
    const qrow = this.#quota(claim.volunteerId);
    qrow.activeClaimCount += 1; qrow.activeQtyHeld += requestedQty; qrow.updatedAt = nowIso();
    this.claims.set(claim.claimId, { ...claim, itemType, deliveredQty: 0, remainderQty: 0, parentClaimId: null, rerouteCount: 0 });
    this.#putIdem(idemKey, hash, 200, responseBody);
    this.audit(`CLAIM#${claim.claimId}`, 'CLAIM_LOCKED', claim.volunteerId, { qty: requestedQty }, { actorRole: claim.actorRole ?? null, itemType, deltaQty: requestedQty });
    return { outcome: 'created', claim: { ...claim, itemType } };
  }

  async pickupTx({ claimId, idemKey, hash, pin, actorId, actorRole, responseBody }: any) {
    const prior = this.#idemLookup(idemKey, hash);
    if (prior) return prior;
    const c = this.claims.get(claimId);
    if (!c) return { outcome: 'notFound' };
    if (c.status === 'EXPIRED') return { outcome: 'expired' };
    if (c.status === 'DELIVERED') return { outcome: 'terminal' };
    if (c.status === 'PARTIALLY_DELIVERED') return { outcome: 'terminal' };
    if (c.status !== 'CLAIMED') return { outcome: 'alreadyPickedUp' };
    const pinKey = `${c.hubId}#${c.volunteerId}`;
    const hub = this.hubs.get(c.hubId);
    if (!hub || String(pin) !== String(hub.pickupPin)) {
      const n = (this.hubPinAttempts.get(pinKey) || 0) + 1;
      this.hubPinAttempts.set(pinKey, n);
      return { outcome: n >= 10 ? 'pinLocked' : 'pinMismatch' };
    }
    this.hubPinAttempts.delete(pinKey);
    c.status = 'PICKED_UP'; c.pickedUpAt = responseBody.pickedUpAt; c.updatedAt = nowIso();
    this.#putIdem(idemKey, hash, 200, responseBody);
    this.audit(`CLAIM#${claimId}`, 'PICKED_UP', actorId, {}, { actorRole, itemType: c.itemType || 'BLANKET' });
    return { outcome: 'ok', claim: { ...c }, responseBody };
  }

  // — full or PARTIALLY_DELIVERED with atomic remainder handling.
  async dropoffTx({ claimId, idemKey, hash, deliveredQty, notes, actorId, actorRole, responseBody }: any) {
    const prior = this.#idemLookup(idemKey, hash);
    if (prior) return prior;
    const c = this.claims.get(claimId);
    if (!c) return { outcome: 'notFound' };
    if (c.status === 'EXPIRED') return { outcome: 'expired' };
    if (c.status === 'DELIVERED' || c.status === 'PARTIALLY_DELIVERED') return { outcome: c.status === 'DELIVERED' ? 'terminal' : 'notPickedUp' };
    if (c.status !== 'PICKED_UP') return { outcome: 'notPickedUp' };
    if (!Number.isInteger(deliveredQty) || deliveredQty < 1 || deliveredQty > c.qty) return { outcome: 'invalidQty' };
    const itemType = c.itemType || 'BLANKET';
    const rem = c.qty - deliveredQty;
    const s = this.shelters.get(c.shelterId);
    c.deliveredQty = deliveredQty; c.remainderQty = rem; c.deliveredAt = responseBody.deliveredAt;
    c.notes = notes || c.notes || ''; c.updatedAt = nowIso();
    c.status = rem === 0 ? 'DELIVERED' : 'PARTIALLY_DELIVERED';
    const qu = this.#quota(c.volunteerId);
    if (rem === 0) { qu.activeClaimCount -= 1; qu.activeQtyHeld -= c.qty; qu.deliveredCount += 1; }
    else { qu.activeQtyHeld -= deliveredQty; }
    qu.updatedAt = nowIso();
    if (s) {
      s.lastDeliveredAt = nowIso();
      const d = demandOf(s, itemType);
      d.inTransit -= c.qty; d.delivered += deliveredQty; d.remainingDemand += rem;
      s.demands[itemType] = d; s.version = (s.version || 0) + 1; s.updatedAt = nowIso(); syncLegacy(s);
    }
    this.#putIdem(idemKey, hash, 200, responseBody);
    this.audit(`CLAIM#${claimId}`, rem === 0 ? 'DELIVERED' : 'PARTIAL_DROPOFF', actorId, { deliveredQty, remainderQty: rem, notes: notes || '' }, { actorRole, itemType, deltaQty: deliveredQty });
    return { outcome: 'ok', claim: { ...c }, responseBody };
  }

  async rerouteTx({ claimId, targetShelterId, idemKey, hash, actorId, actorRole, responseBody }: any) {
    const prior = this.#idemLookup(idemKey, hash);
    if (prior) return prior;
    const c = this.claims.get(claimId);
    if (!c) return { outcome: 'notFound' };
    if (!['CLAIMED', 'PICKED_UP'].includes(c.status)) return { outcome: 'notReroutable' };
    const target = this.shelters.get(targetShelterId);
    if (!target) return { outcome: 'notFound', what: 'targetShelter' };
    const itemType = c.itemType || 'BLANKET';
    if (target.status === 'CLOSED') return { outcome: 'targetClosed' };
    const td = demandOf(target, itemType);
    if (td.remainingDemand < c.qty) return { outcome: 'demandExceeded', currentRemainingDemand: td.remainingDemand };
    const old = this.shelters.get(c.shelterId);
    if (old) { const od = demandOf(old, itemType); od.inTransit -= c.qty; od.remainingDemand += c.qty; old.demands[itemType] = od; old.version = (old.version || 0) + 1; old.updatedAt = nowIso(); syncLegacy(old); }
    td.inTransit += c.qty; td.remainingDemand -= c.qty; target.demands[itemType] = td; target.version = (target.version || 0) + 1; target.updatedAt = nowIso(); syncLegacy(target);
    const fromShelterId = c.shelterId;
    c.shelterId = targetShelterId; c.rerouteCount = (c.rerouteCount || 0) + 1; c.updatedAt = nowIso();
    this.#putIdem(idemKey, hash, 200, responseBody);
    this.audit(`CLAIM#${claimId}`, 'MID_ROUTE_REROUTE', actorId, { fromShelterId, toShelterId: targetShelterId, qty: c.qty }, { actorRole, itemType });
    return { outcome: 'ok', claim: { ...c }, responseBody };
  }

  async reassignTx({ claimId, targetShelterId, childClaim, idemKey, hash, actorId, actorRole, responseBody }: any) {
    const prior = this.#idemLookup(idemKey, hash);
    if (prior) return prior;
    const c = this.claims.get(claimId);
    if (!c) return { outcome: 'notFound' };
    if (c.status !== 'PARTIALLY_DELIVERED' || !(c.remainderQty > 0)) return { outcome: 'notReroutable' };
    const target = this.shelters.get(targetShelterId);
    if (!target) return { outcome: 'notFound', what: 'targetShelter' };
    const itemType = c.itemType || 'BLANKET';
    if (target.status === 'CLOSED') return { outcome: 'targetClosed' };
    const td = demandOf(target, itemType);
    if (td.remainingDemand < c.remainderQty) return { outcome: 'demandExceeded', currentRemainingDemand: td.remainingDemand };
    const rem = c.remainderQty;
    td.inTransit += rem; td.remainingDemand -= rem; target.demands[itemType] = td; target.version = (target.version || 0) + 1; target.updatedAt = nowIso(); syncLegacy(target);
    c.status = 'DELIVERED'; c.resolvedVia = 'reassigned'; c.remainderQty = 0; c.updatedAt = nowIso();
    this.claims.set(childClaim.claimId, { ...childClaim });
    this.#putIdem(idemKey, hash, 200, responseBody);
    this.audit(`CLAIM#${claimId}`, 'REMAINDER_REASSIGNED', actorId, { targetShelterId, remainderQty: rem, childClaimId: childClaim.claimId }, { actorRole, itemType, deltaQty: rem });
    return { outcome: 'ok', claim: { ...c }, childClaim: { ...childClaim }, responseBody };
  }

  async returnTx({ claimId, idemKey, hash, pin, isCoordinator, actorId, actorRole, responseBody }: any) {
    const prior = this.#idemLookup(idemKey, hash);
    if (prior) return prior;
    const c = this.claims.get(claimId);
    if (!c) return { outcome: 'notFound' };
    if (c.status !== 'PARTIALLY_DELIVERED' || !(c.remainderQty > 0)) return { outcome: 'notReroutable' };
    if (!isCoordinator) {
      const hub = this.hubs.get(c.hubId);
      if (!hub || String(pin) !== String(hub.pickupPin)) return { outcome: 'pinMismatch' };
    }
    const rem = c.remainderQty;
    const b = this.bundles.get(bkey(c.hubId, c.bundleId));
    const qu = this.#quota(c.volunteerId);
    qu.activeClaimCount -= 1; qu.activeQtyHeld -= rem; qu.updatedAt = nowIso();
    c.status = 'DELIVERED'; c.resolvedVia = 'returned'; c.remainderQty = 0; c.updatedAt = nowIso();
    if (b) { b.availableQty += rem; b.version += 1; b.updatedAt = nowIso(); b.status = b.availableQty > 0 ? 'AVAILABLE' : 'DEPLETED'; }
    this.#putIdem(idemKey, hash, 200, responseBody);
    this.audit(`CLAIM#${claimId}`, 'REMAINDER_RETURNED_TO_HUB', actorId, { remainderQty: rem }, { actorRole, itemType: c.itemType || 'BLANKET', deltaQty: rem });
    return { outcome: 'ok', claim: { ...c }, responseBody };
  }

  async rollbackClaim(claimId: string) {
    const c = this.claims.get(claimId);
    if (!c) return { outcome: 'notFound' };
    if (c.status !== 'CLAIMED') return { outcome: 'noop', claim: { ...c } };
    if (c.leaseExpiresAt && c.leaseExpiresAt > nowIso()) return { outcome: 'leaseStillActive', claim: { ...c } };
    const itemType = c.itemType || 'BLANKET';
    const b = this.bundles.get(bkey(c.hubId, c.bundleId));
    const s = this.shelters.get(c.shelterId); // current shelter (post-reroute) —
    c.status = 'EXPIRED'; c.updatedAt = nowIso();
    const qu = this.#quota(c.volunteerId);
    qu.activeClaimCount -= 1; qu.activeQtyHeld -= c.qty; qu.expiredCount += 1; qu.updatedAt = nowIso();
    if (b) { b.availableQty += c.qty; b.version += 1; b.updatedAt = nowIso(); b.status = b.availableQty > 0 ? 'AVAILABLE' : 'DEPLETED'; }
    if (s) { const d = demandOf(s, itemType); d.inTransit -= c.qty; d.remainingDemand += c.qty; s.demands[itemType] = d; s.version = (s.version || 0) + 1; s.updatedAt = nowIso(); syncLegacy(s); }
    this.audit(`CLAIM#${claimId}`, 'SFN_LEASE_ROLLBACK', 'lease-watchdog', { qty: c.qty, shelterId: c.shelterId }, { actorRole: 'SYSTEM', itemType, deltaQty: c.qty });
    this.alerts.push({ type: 'LEASE_EXPIRED', claimId, hubId: c.hubId, bundleId: c.bundleId, qty: c.qty, shelterId: c.shelterId, at: nowIso(), message: `Lease expired for claim ${claimId}; ${c.qty} items returned to ${c.hubId} stock (shelter ${c.shelterId} demand restored).` });
    return { outcome: 'rolledBack', claim: { ...c } };
  }

  async updateShelterTx(id: string, { itemType = 'BLANKET', needed, urgency, expectedVersion, actorId, actorRole }: any) {
    const s = this.shelters.get(id);
    if (!s) return { outcome: 'notFound' };
    if (s.status === 'CLOSED') return { outcome: 'shelterClosed' };
    if (expectedVersion !== undefined && expectedVersion !== null && s.version !== expectedVersion) {
      return { outcome: 'versionConflict', currentVersion: s.version };
    }
    const d = demandOf(s, itemType);
    if (needed !== undefined && needed < d.delivered) return { outcome: 'neededBelowDelivered', delivered: d.delivered };
    const delta = needed !== undefined ? needed - d.needed : 0;
    if (needed !== undefined) d.needed = needed;
    d.remainingDemand += delta;
    s.demands[itemType] = d;
    if (urgency !== undefined) s.urgency = urgency;
    s.version = (s.version || 0) + 1; s.updatedAt = nowIso(); syncLegacy(s);
    const affectedActiveClaimsCount = [...this.claims.values()].filter((c) => c.shelterId === id && ['CLAIMED', 'PICKED_UP'].includes(c.status)).length;
    this.audit(`SYSTEM#${id}`, 'SHELTER_DEMAND_UPDATED', actorId || 'unknown', { itemType, needed, urgency, delta }, { actorRole, itemType, entityId: id, deltaQty: delta });
    return { outcome: 'ok', shelter: { ...s, demands: JSON.parse(JSON.stringify(s.demands)) }, rerouteRecommended: d.remainingDemand < 0, affectedActiveClaimsCount };
  }
  // legacy alias (v1 PATCH path used updateShelter(id, patch))
  async updateShelter(id: string, patch: any) {
    const r = await this.updateShelterTx(id, {
      itemType: patch.itemType || 'BLANKET',
      needed: patch.needed ?? patch.neededBlankets,
      urgency: patch.urgency, expectedVersion: patch.expectedVersion,
      actorId: patch.actorId, actorRole: patch.actorRole,
    });
    return r.outcome === 'ok' ? r.shelter : null;
  }

  async createBundleTx({ idemKey, hash, bundle, actorId, actorRole, responseBody }: any) {
    const prior = this.#idemLookup(idemKey, hash);
    if (prior) return prior;
    if (!this.hubs.has(bundle.hubId)) return { outcome: 'notFound', what: 'hub' };
    if (this.bundles.has(bkey(bundle.hubId, bundle.bundleId))) return { outcome: 'exists' };
    this.bundles.set(bkey(bundle.hubId, bundle.bundleId), { ...bundle });
    this.#putIdem(idemKey, hash, 200, responseBody);
    this.audit(`SYSTEM#${bundle.bundleId}`, 'BUNDLE_CREATED', actorId, { bundleId: bundle.bundleId, qty: bundle.totalQty }, { actorRole, itemType: bundle.itemType, entityId: bundle.bundleId, deltaQty: bundle.totalQty });
    return { outcome: 'created', bundle: { ...bundle } };
  }

  async restockTx({ hubId, bundleId, addedQty, idemKey, hash, actorId, actorRole, responseBody }: any) {
    const prior = this.#idemLookup(idemKey, hash);
    if (prior) return prior;
    const b = this.bundles.get(bkey(hubId, bundleId));
    if (!b) return { outcome: 'notFound', what: 'bundle' };
    b.totalQty += addedQty; b.availableQty += addedQty; b.version += 1; b.updatedAt = nowIso(); b.status = 'AVAILABLE';
    this.#putIdem(idemKey, hash, 200, responseBody);
    this.audit(`SYSTEM#${bundleId}`, 'BUNDLE_RESTOCKED', actorId, { bundleId, addedQty }, { actorRole, itemType: b.itemType || 'BLANKET', entityId: bundleId, deltaQty: addedQty });
    return { outcome: 'ok', bundle: { ...b }, responseBody };
  }

  async listAudit({ limit = 25, token }: any = {}) {
    const rev = [...this.auditLog].reverse();
    let start = 0;
    if (token) {
      const k = decodeToken(token);
      if (!k || typeof k.after !== 'string') throw new Error('BAD_NEXT_TOKEN');
      const idx = rev.findIndex((e) => e.eventId === k.after);
      start = idx === -1 ? rev.length : idx + 1;
    }
    const items = rev.slice(start, start + limit);
    const next = start + limit < rev.length ? encodeToken({ after: items[items.length - 1].eventId }) : null;
    return { items, nextToken: next };
  }


  // — one-time fog-delay lease extension.
  async extendTx({ claimId, idemKey, hash, actorId, actorRole, responseBody }: any) {
    const prior = this.#idemLookup(idemKey, hash);
    if (prior) return prior;
    const c = this.claims.get(claimId);
    if (!c) return { outcome: 'notFound' };
    if (c.status !== 'CLAIMED') return { outcome: 'notClaimed', status: c.status };
    if (!c.leaseExpiresAt || c.leaseExpiresAt <= nowIso()) return { outcome: 'expired' };
    if ((c.extensionCount || 0) >= 1) return { outcome: 'limitReached' };
    const secs = c.demoMode ? Number(process.env.DEMO_EXTENSION_SECONDS || 15) : 900;
    c.leaseExpiresAt = new Date(Date.parse(c.leaseExpiresAt) + secs * 1000).toISOString();
    c.extensionCount = (c.extensionCount || 0) + 1;
    c.updatedAt = nowIso();
    responseBody.leaseExpiresAt = c.leaseExpiresAt;
    responseBody.extensionCount = c.extensionCount;
    this.#putIdem(idemKey, hash, 200, responseBody);
    this.audit(`CLAIM#${claimId}`, 'LEASE_EXTENDED', actorId, { extensionSeconds: secs }, { actorRole, itemType: c.itemType || 'BLANKET' });
    return { outcome: 'ok', claim: { ...c }, responseBody };
  }

  // watchdog step (CHECK_AND_ROLLBACK): the SFN Choice loop equivalent.
  async checkAndRollback({ claimId, loopCount = 0, attempt = 0 }: any): Promise<any> {
    const c = await this.getClaim(claimId); // ConsistentRead
    if (!c || c.status !== 'CLAIMED') return { action: 'DONE', checkAt: null, loopCount };
    if (c.leaseExpiresAt > nowIso()) return { action: 'WAIT_AGAIN', checkAt: ceilToSecondIso(c.leaseExpiresAt), loopCount: loopCount + 1 };
    const r: any = await this.rollbackClaim(claimId);
    if (r.outcome === 'rolledBack') return { action: 'DONE', checkAt: null, loopCount, rolledBack: true, claim: r.claim };
    if (r.outcome === 'leaseStillActive') return { action: 'WAIT_AGAIN', checkAt: ceilToSecondIso(r.claim.leaseExpiresAt), loopCount: loopCount + 1 };
    const fresh = await this.getClaim(claimId);
    if (fresh?.status === 'CLAIMED') {
      if (fresh.leaseExpiresAt > nowIso()) return { action: 'WAIT_AGAIN', checkAt: ceilToSecondIso(fresh.leaseExpiresAt), loopCount: loopCount + 1 };
      // Internal rollback retries are bounded here and do NOT consume the
      // Step Functions loopCount budget; if still contended, wait again.
      if (attempt < 3) return this.checkAndRollback({ claimId, loopCount, attempt: attempt + 1 });
      return { action: 'WAIT_AGAIN', checkAt: ceilToSecondIso(new Date(Date.now() + 1000).toISOString()), loopCount: loopCount + 1 };
    }
    return { action: 'DONE', checkAt: null, loopCount };
  }

  // — graceful cancellation: releases stock, shelter demand and quota.
  async cancelTx({ claimId, idemKey, hash, reason, actorId, actorRole, responseBody }: any) {
    const prior = this.#idemLookup(idemKey, hash);
    if (prior) return prior;
    const c = this.claims.get(claimId);
    if (!c) return { outcome: 'notFound' };
    if (c.status !== 'CLAIMED') return { outcome: 'notClaimed', status: c.status };
    const itemType = c.itemType || 'BLANKET';
    const b = this.bundles.get(bkey(c.hubId, c.bundleId));
    const s = this.shelters.get(c.shelterId);
    const qu = this.#quota(c.volunteerId);
    c.status = 'CANCELLED'; c.cancelledAt = nowIso(); c.cancelReason = reason || ''; c.updatedAt = nowIso();
    if (b) { b.availableQty += c.qty; b.version += 1; b.updatedAt = nowIso(); b.status = b.availableQty > 0 ? 'AVAILABLE' : 'DEPLETED'; }
    if (s) { const d = demandOf(s, itemType); d.inTransit -= c.qty; d.remainingDemand += c.qty; s.demands[itemType] = d; s.version = (s.version || 0) + 1; s.updatedAt = nowIso(); syncLegacy(s); }
    qu.activeClaimCount -= 1; qu.activeQtyHeld -= c.qty; qu.cancelledCount += 1; qu.updatedAt = nowIso(); // 0 reliability penalty
    this.#putIdem(idemKey, hash, 200, responseBody);
    this.audit(`CLAIM#${claimId}`, 'CLAIM_CANCELLED_GRACEFULLY', actorId, { reason: reason || '' }, { actorRole, itemType, deltaQty: c.qty });
    return { outcome: 'ok', claim: { ...c }, responseBody };
  }

  // — peer-to-peer mid-route custody transfer.
  async handoffInitiate({ claimId, actorId, actorRole, pinOwner = true }: any) {
    const c = this.claims.get(claimId);
    if (!c) return { outcome: 'notFound' };
    if (c.status !== 'PICKED_UP') return { outcome: 'notPickedUp' };
    if (pinOwner && c.volunteerId !== actorId) return { outcome: 'notOwner' };
    const code = String(randomInt(100000, 1000000));
    c.handoffCode = code;
    c.handoffAttempts = 0;
    c.handoffExpiresAt = new Date(Date.now() + 600000).toISOString();
    c.updatedAt = nowIso();
    this.audit(`CLAIM#${claimId}`, 'CLAIM_HANDOFF_INITIATED', actorId, {}, { actorRole, itemType: c.itemType || 'BLANKET' });
    return { outcome: 'ok', claimId, handoffCode: code, handoffExpiresAt: c.handoffExpiresAt, volunteerId: c.volunteerId };
  }
  async handoffAccept({ claimId, idemKey, hash, code, toVolunteerId, actorRole, responseBody }: any) {
    const prior = this.#idemLookup(idemKey, hash);
    if (prior) return prior;
    const c = this.claims.get(claimId);
    if (!c) return { outcome: 'notFound' };
    if (c.volunteerId === toVolunteerId) return { outcome: 'selfHandoff' };
    if (c.status !== 'PICKED_UP' || !c.handoffCode || c.handoffCode !== String(code) || Date.parse(c.handoffExpiresAt) <= Date.now()) {
      c.handoffAttempts = (c.handoffAttempts || 0) + 1;
      if (c.handoffAttempts >= 10) { delete c.handoffCode; delete c.handoffExpiresAt; }
      return { outcome: 'invalidCode' };
    }
    const to = this.#quota(toVolunteerId);
    if (to.activeClaimCount >= 2 || to.activeQtyHeld + c.qty > 25) {
      return { outcome: 'quotaExceeded', currentActiveClaims: to.activeClaimCount, currentActiveQty: to.activeQtyHeld };
    }
    const from = this.#quota(c.volunteerId);
    from.activeClaimCount -= 1; from.activeQtyHeld -= c.qty; from.handoffCount += 1; from.updatedAt = nowIso();
    to.activeClaimCount += 1; to.activeQtyHeld += c.qty; to.updatedAt = nowIso();
    const fromVolunteerId = c.volunteerId;
    c.volunteerId = toVolunteerId;
    c.handoffCount = (c.handoffCount || 0) + 1;
    delete c.handoffCode; delete c.handoffExpiresAt;
    c.updatedAt = nowIso();
    this.#putIdem(idemKey, hash, 200, responseBody);
    this.audit(`CLAIM#${claimId}`, 'CLAIM_HANDOFF_COMPLETED', toVolunteerId, { fromVolunteerId, toVolunteerId, qty: c.qty }, { actorRole, itemType: c.itemType || 'BLANKET' });
    return { outcome: 'ok', claim: { ...c }, responseBody };
  }

  // local DLQ analogue.
  async dlqPeek() {
    return { depth: this.dlq.length, messages: this.dlq.map((m) => ({ messageId: m.messageId, body: m.body, at: m.at })) };
  }
  async dlqInjectFault({ payload }: any = {}) {
    const messageId = `dlq-${Date.now().toString(36)}-${Math.floor(Math.random() * 1e4)}`;
    const body = payload || { Records: [{ eventName: 'INSERT', dynamodb: { NewImage: { PK: { S: 'CLAIM#SYNTHETIC' }, SK: { S: 'META' }, entityType: { S: 'Claim' }, claimId: { S: 'CLM-SYNTHETIC-FAULT' } } } }] };
    this.dlq.push({ messageId, body, at: nowIso() });
    return { messageId, depth: this.dlq.length };
  }
  async dlqReplay({ messageId, replayAll, actorId, actorRole }: any) {
    const targets = replayAll ? [...this.dlq] : this.dlq.filter((m) => m.messageId === messageId);
    if (!targets.length) return { outcome: 'notFound', replayed: 0 };
    const results: any[] = [];
    for (const m of targets) {
      let claimId: string | null = null;
      try {
        const rec = m.body?.Records?.[0];
        claimId = rec?.dynamodb?.NewImage?.claimId?.S || rec?.dynamodb?.NewImage?.claimId || m.body?.claimId || null;
      } catch { claimId = null; }
      let result = 'no-op';
      if (claimId) {
        const r = await this.rollbackClaim(claimId);
        result = r.outcome;
        if (r.outcome === 'leaseStillActive') {
          // The in-process lease timer is still the recovery mechanism: keep it.
          results.push({ messageId: m.messageId, claimId, result: 'lease_active_message_kept', deleted: false });
          continue;
        }
      } else {
        results.push({ messageId: m.messageId, claimId, result: 'unparseable_message_kept', deleted: false });
        continue;
      }
      this.dlq = this.dlq.filter((x) => x.messageId !== m.messageId);
      this.audit(`SYSTEM#${m.messageId}`, 'DLQ_MESSAGE_REPLAYED', actorId, { messageId: m.messageId, claimId, result }, { actorRole, entityId: m.messageId });
      results.push({ messageId: m.messageId, claimId, result, deleted: true });
    }
    return { outcome: 'ok', replayed: results.filter((r) => r.deleted).length, results };
  }


  // — two-phase inter-hub transfer (double-entry).
  async dispatchTransferTx({ idemKey, hash, transfer, actorId, actorRole, responseBody }: any) {
    const prior = this.#idemLookup(idemKey, hash);
    if (prior) return prior;
    if (this.transfers.has(transfer.transferId)) return { outcome: 'exists' };
    const b = this.bundles.get(bkey(transfer.sourceHubId, transfer.sourceBundleId));
    if (!b) return { outcome: 'notFound', what: 'sourceBundle' };
    if (b.availableQty < transfer.qty || (b.itemType || 'BLANKET') !== transfer.itemType) return { outcome: 'insufficient' };
    b.availableQty -= transfer.qty; b.version += 1; b.updatedAt = nowIso();
    b.status = b.availableQty > 0 ? 'AVAILABLE' : 'DEPLETED';
    const stored = { ...transfer, status: 'IN_TRANSIT', completedAt: null, cancelledAt: null, createdAt: nowIso() };
    this.transfers.set(transfer.transferId, stored);
    this.#putIdem(idemKey, hash, 200, responseBody);
    this.audit(`TRANSFER#${transfer.transferId}`, 'TRANSFER_DISPATCHED', actorId, { qty: transfer.qty }, { actorRole, itemType: transfer.itemType, entityId: transfer.transferId, deltaQty: transfer.qty });
    return { outcome: 'created', transfer: { ...stored } };
  }
  async receiveTransferTx({ transferId, idemKey, hash, actorId, actorRole, responseBody }: any) {
    const prior = this.#idemLookup(idemKey, hash);
    if (prior) return prior;
    const tr = this.transfers.get(transferId);
    if (!tr) return { outcome: 'notFound' };
    if (tr.status !== 'IN_TRANSIT') return { outcome: 'notInTransit', status: tr.status };
    const src = this.bundles.get(bkey(tr.sourceHubId, tr.sourceBundleId));
    if (!src || src.totalQty < tr.qty) return { outcome: 'insufficientTotal' };
    let tgt = tr.targetBundleId === 'NEW' ? null : this.bundles.get(bkey(tr.targetHubId, tr.targetBundleId));
    if (tr.status !== 'IN_TRANSIT') return { outcome: 'notInTransit', status: tr.status };
    if (!tgt && tr.targetBundleId !== 'NEW') return { outcome: 'targetMissing' };
    if (tgt && (tgt.itemType || 'BLANKET') !== tr.itemType) return { outcome: 'targetMismatch' };
    src.totalQty -= tr.qty; src.version += 1; src.updatedAt = nowIso();
    if (!tgt) {
      tgt = { hubId: tr.targetHubId, bundleId: tr.targetBundleId === 'NEW' ? `BND-${Date.now().toString(36).toUpperCase()}-${Math.floor(Math.random() * 1e6).toString(36).toUpperCase()}` : tr.targetBundleId, itemType: tr.itemType, sizeMix: null, totalQty: 0, availableQty: 0, version: 0, status: 'AVAILABLE', updatedAt: nowIso() };
      this.bundles.set(bkey(tgt.hubId, tgt.bundleId), tgt);
    } else tgt.version += 1;
    tgt.totalQty += tr.qty; tgt.availableQty += tr.qty; tgt.version += 1; tgt.status = 'AVAILABLE'; tgt.updatedAt = nowIso();
    tr.status = 'COMPLETED'; tr.completedAt = nowIso(); tr.targetBundleId = tgt.bundleId;
    this.#putIdem(idemKey, hash, 200, responseBody);
    this.audit(`TRANSFER#${transferId}`, 'TRANSFER_RECEIVED', actorId, { qty: tr.qty }, { actorRole, itemType: tr.itemType, entityId: transferId, deltaQty: tr.qty });
    return { outcome: 'ok', transfer: { ...tr } };
  }
  async cancelTransferTx({ transferId, idemKey, hash, actorId, actorRole, responseBody }: any) {
    const prior = this.#idemLookup(idemKey, hash);
    if (prior) return prior;
    const tr = this.transfers.get(transferId);
    if (!tr) return { outcome: 'notFound' };
    if (tr.status !== 'IN_TRANSIT') return { outcome: 'notInTransit', status: tr.status };
    const b = this.bundles.get(bkey(tr.sourceHubId, tr.sourceBundleId));
    if (b) { b.availableQty += tr.qty; b.version += 1; b.status = 'AVAILABLE'; b.updatedAt = nowIso(); }
    tr.status = 'CANCELLED'; tr.cancelledAt = nowIso();
    this.#putIdem(idemKey, hash, 200, responseBody);
    this.audit(`TRANSFER#${transferId}`, 'TRANSFER_CANCELLED', actorId, { qty: tr.qty }, { actorRole, itemType: tr.itemType, entityId: transferId, deltaQty: tr.qty });
    return { outcome: 'ok', transfer: { ...tr } };
  }
  async listTransfers({ status }: any = {}) {
    return [...this.transfers.values()].filter((x) => !status || x.status === status).sort((a, b) => b.createdAt.localeCompare(a.createdAt)).map((x) => ({ ...x }));
  }

  // — evacuation/closure saga.
  async closeShelterTx({ shelterId, idemKey, hash, reason, expectedVersion, autoReroute, actorId, actorRole }: any) {
    const prior = this.#idemLookup(idemKey, hash);
    if (prior) {
      // Bare "CLOSED" replay would claim a saga result we never produced.
      if (prior.outcome === 'replay' && !prior.record.responseBody?.summary) return { outcome: 'sagaIncomplete', record: prior.record };
      return prior;
    }
    const s = this.shelters.get(shelterId);
    if (!s) return { outcome: 'notFound' };
    if (expectedVersion !== undefined && expectedVersion !== null && s.version !== expectedVersion) return { outcome: 'versionConflict', currentVersion: s.version };
    if (s.status === 'CLOSED') return { outcome: 'alreadyClosed' };
    const preCloseNeeded: any = {};
    for (const it of ITEM_TYPES) { preCloseNeeded[it] = demandOf(s, it).needed; s.demands[it].remainingDemand = 0; }
    s.status = 'CLOSED'; s.closedReason = reason || ''; s.closedAt = nowIso(); s.preCloseNeeded = preCloseNeeded;
    s.version = (s.version || 0) + 1; s.updatedAt = nowIso();
    const responseBody = { shelterId, status: 'CLOSED' };
    this.#putIdem(idemKey, hash, 200, responseBody);
    this.audit(`SYSTEM#${shelterId}`, 'SHELTER_CLOSED_EMERGENCY', actorId, { reason: reason || '' }, { actorRole, entityId: shelterId });
    const results: any[] = [];
    const active = [...this.claims.values()].filter((c) => c.shelterId === shelterId && ['CLAIMED', 'PICKED_UP'].includes(c.status));
    try {
      if (autoReroute) {
        for (const c of active) {
          const itemType = c.itemType || 'BLANKET';
          const cand = [...this.shelters.values()]
            .filter((x) => x.status !== 'CLOSED' && x.shelterId !== shelterId && demandOf(x, itemType).remainingDemand >= c.qty)
            .filter((x) => !this.config.surgeMode || ['HIGH', 'CRITICAL'].includes(x.urgency))
            .sort((a, b) => (URGENCY_RANK[b.urgency] - URGENCY_RANK[a.urgency]) || (demandOf(b, itemType).remainingDemand - demandOf(a, itemType).remainingDemand));
          const target = cand[0];
          if (target) {
            const od = demandOf(s, itemType); od.inTransit -= c.qty; s.demands[itemType] = od; s.version = (s.version || 0) + 1;
            const td = demandOf(target, itemType); td.inTransit += c.qty; td.remainingDemand -= c.qty; target.demands[itemType] = td; target.version = (target.version || 0) + 1; target.updatedAt = nowIso(); syncLegacy(target);
            const from = c.shelterId; c.shelterId = target.shelterId; c.rerouteCount = (c.rerouteCount || 0) + 1; c.manualActionRequired = false; c.manualActionReason = null; c.updatedAt = nowIso();
            this.audit(`CLAIM#${c.claimId}`, 'MID_ROUTE_REROUTE', actorId, { fromShelterId: from, toShelterId: target.shelterId, qty: c.qty, saga: 'SHELTER_CLOSED' }, { actorRole, itemType });
            results.push({ claimId: c.claimId, outcome: 'REROUTED', targetShelterId: target.shelterId });
          } else {
            c.manualActionRequired = true; c.manualActionReason = 'SHELTER_CLOSED_NO_CAPACITY'; c.updatedAt = nowIso();
            results.push({ claimId: c.claimId, outcome: 'NEEDS_MANUAL_ACTION', reason: 'SHELTER_CLOSED_NO_CAPACITY' });
          }
        }
      } else {
        for (const c of active) {
          c.manualActionRequired = true; c.manualActionReason = 'SHELTER_CLOSED_AUTOREROUTE_DISABLED'; c.updatedAt = nowIso();
          results.push({ claimId: c.claimId, outcome: 'NEEDS_MANUAL_ACTION', reason: 'SHELTER_CLOSED_AUTOREROUTE_DISABLED' });
        }
      }
    } catch (e: any) {
      for (const c of active) {
        if (results.some((r) => r.claimId === c.claimId)) continue;
        c.manualActionRequired = true; c.manualActionReason = 'SHELTER_CLOSED_REROUTE_FAILED'; c.updatedAt = nowIso();
        results.push({ claimId: c.claimId, outcome: 'NEEDS_MANUAL_ACTION', reason: 'SHELTER_CLOSED_REROUTE_FAILED' });
      }
      console.error(JSON.stringify({ outcome: 'saga_phase2_error', shelterId, error: String(e) }));
    }
    syncLegacy(s);
    const shelterOut = { ...s, demands: JSON.parse(JSON.stringify(s.demands)) };
    const summary = { totalAffected: active.length, rerouted: results.filter((r) => r.outcome === 'REROUTED').length, needsManualAction: results.filter((r) => r.outcome === 'NEEDS_MANUAL_ACTION').length };
    this.#putIdem(idemKey, hash, 200, { shelterId, status: shelterOut.status, summary, results });
    return { outcome: 'ok', shelter: shelterOut, summary, results };
  }
  async reopenShelterTx({ shelterId, idemKey, hash, expectedVersion, actorId, actorRole }: any) {
    const prior = this.#idemLookup(idemKey, hash);
    if (prior) return prior;
    const s = this.shelters.get(shelterId);
    if (!s) return { outcome: 'notFound' };
    if (s.status !== 'CLOSED') return { outcome: 'notClosed' };
    if (expectedVersion !== undefined && expectedVersion !== null && s.version !== expectedVersion) return { outcome: 'versionConflict', currentVersion: s.version };
    for (const it of ITEM_TYPES) {
      const d = demandOf(s, it);
      if (s.preCloseNeeded && s.preCloseNeeded[it] !== undefined) d.needed = s.preCloseNeeded[it];
      d.remainingDemand = d.needed - d.inTransit - d.delivered;
      s.demands[it] = d;
    }
    s.status = 'OPEN'; s.closedAt = null; s.closedReason = null; s.preCloseNeeded = null;
    s.version = (s.version || 0) + 1; s.updatedAt = nowIso(); syncLegacy(s);
    this.#putIdem(idemKey, hash, 200, { shelterId, status: 'OPEN' });
    this.audit(`SYSTEM#${shelterId}`, 'SHELTER_REOPENED', actorId, {}, { actorRole, entityId: shelterId });
    return { outcome: 'ok', shelter: { ...s, demands: JSON.parse(JSON.stringify(s.demands)) } };
  }

  // — verification, time travel, tamper demo.
  async verifyAudit({ entityKey }: any = {}) {
    const chained = this.auditLog.filter((e) => !e.chainExempt);
    const pks: string[] = entityKey ? [entityKey] : [...new Set([...this.chainHeads.keys(), ...chained.map((e) => e.entityKey)])];
    const tamperedEvents: any[] = [];
    let eventsChecked = 0;
    let unverifiableEvents = 0;
    for (const pk of pks) {
      const unverifiable = this.auditLog.filter((e) => e.entityKey === pk && !e.chainExempt && (typeof e.seq !== 'number' || typeof e.eventHash !== 'string')).length;
      unverifiableEvents += unverifiable;
      const chain = chained.filter((e) => e.entityKey === pk && typeof e.seq === 'number' && typeof e.eventHash === 'string').sort((a, b) => a.seq - b.seq);
      if (chain.length && chain[0].seq !== 1) tamperedEvents.push({ pk, sk: `EVENT#${chain[0].eventId}`, seq: chain[0].seq, reason: 'MISSING_PREFIX_EVENT' });
      const head = this.chainHeads.get(pk);
      const tail = chain[chain.length - 1];
      if (head && !tail) tamperedEvents.push({ pk, seq: head.seq, reason: 'MISSING_CHAIN_EVENTS' });
      else if (!head && tail) tamperedEvents.push({ pk, sk: `EVENT#${tail.eventId}`, seq: tail.seq, reason: 'MISSING_HEAD' });
      else if (head && tail && (head.seq !== tail.seq || head.hash !== tail.eventHash)) tamperedEvents.push({ pk, sk: `EVENT#${tail.eventId}`, seq: tail.seq, reason: 'HEAD_MISMATCH', storedHash: tail.eventHash, headSeq: head.seq });
      for (let i = 0; i < chain.length; i++) {
        const e = chain[i]; eventsChecked++;
        const prev = i > 0 ? chain[i - 1] : null;
        if (prev && e.seq !== prev.seq + 1) tamperedEvents.push({ pk, sk: `EVENT#${e.eventId}`, seq: e.seq, reason: 'SEQ_GAP' });
        if (prev && e.prevHash !== prev.eventHash) tamperedEvents.push({ pk, sk: `EVENT#${e.eventId}`, seq: e.seq, reason: 'PREV_HASH_MISMATCH' });
        if (!prev && e.seq === 1 && e.prevHash !== 'GENESIS') tamperedEvents.push({ pk, sk: `EVENT#${e.eventId}`, seq: e.seq, reason: 'MISSING_GENESIS' });
        const recomputedHash = computeAuditEventHash({ prevHash: e.prevHash, pk: e.entityKey, seq: e.seq, eventType: e.eventType, entityId: e.entityId, actorId: e.actorId, itemType: e.itemType, deltaQty: e.deltaQty, createdAt: e.createdAt });
        if (!matchesAuditHash({ prevHash: e.prevHash, pk: e.entityKey, seq: e.seq, eventType: e.eventType, entityId: e.entityId, actorId: e.actorId, itemType: e.itemType, deltaQty: e.deltaQty, createdAt: e.createdAt }, e.eventHash)) {
          tamperedEvents.push({ pk, sk: `EVENT#${e.eventId}`, seq: e.seq, reason: 'HASH_MISMATCH', storedHash: e.eventHash, recomputedHash });
        }
      }
    }
    return { verified: tamperedEvents.length === 0, chainsChecked: pks.length, eventsChecked, unverifiableEvents, tamperedEvents, verifiedAt: nowIso() };
  }
  async getTimeline({ limit = 250 }: any = {}) {
    const evs = this.auditLog.filter((e) => e.seedEpochId === this.seedEpochId); // fold all, truncate after
    const totals: any = { totalQty: 0, availableQty: 0, inTransitQty: 0, remainderHeldQty: 0, transferInTransitQty: 0, deliveredQty: 0 };
    const frames: any[] = [];
    evs.forEach((e, idx) => {
      const d: any = { totalQty: 0, availableQty: 0, inTransitQty: 0, remainderHeldQty: 0, transferInTransitQty: 0, deliveredQty: 0 };
      const q = Number(e.deltaQty || 0);
      switch (e.eventType) {
        case 'SEED_BASELINE': case 'BUNDLE_CREATED': case 'BUNDLE_RESTOCKED': d.totalQty = q; d.availableQty = q; break;
        case 'CLAIM_LOCKED': d.availableQty = -q; d.inTransitQty = q; break;
        case 'CLAIM_CANCELLED_GRACEFULLY': case 'SFN_LEASE_ROLLBACK': d.availableQty = q; d.inTransitQty = -q; break;
        case 'DELIVERED': d.inTransitQty = -q; d.deliveredQty = q; break;
        case 'PARTIAL_DROPOFF': { const del = Number(e.metadata?.deliveredQty || 0); const rem = Number(e.metadata?.remainderQty || 0); d.inTransitQty = -(del + rem); d.remainderHeldQty = rem; d.deliveredQty = del; break; }
        case 'REMAINDER_REASSIGNED': d.inTransitQty = q; d.remainderHeldQty = -q; break;
        case 'REMAINDER_RETURNED_TO_HUB': d.availableQty = q; d.remainderHeldQty = -q; break;
        case 'TRANSFER_DISPATCHED': d.availableQty = -q; d.transferInTransitQty = q; break;
        case 'TRANSFER_RECEIVED': case 'TRANSFER_CANCELLED': d.availableQty = q; d.transferInTransitQty = -q; break;
      }
      for (const k of Object.keys(totals)) totals[k] += d[k];
      frames.push({ seqIndex: idx, at: e.createdAt, eventType: e.eventType, label: e.eventType.replaceAll('_', ' ').toLowerCase(), totals: { ...totals } });
    });
    const live = await this.getInvariant();
    const keys = ['totalQty', 'availableQty', 'inTransitQty', 'remainderHeldQty', 'transferInTransitQty', 'deliveredQty'];
    const projectionDrift = keys.reduce((acc, k) => acc + Math.abs(((totals as any)[k] || 0) - ((live.totals as any)[k] || 0)), 0);
    return { seedEpochId: this.seedEpochId, projectionDrift, projectionBalanced: projectionDrift === 0, frames: frames.slice(-limit) };
  }
  async simulateTamper() {
    let chain = this.auditLog.filter((e) => e.entityKey === 'SYSTEM#TAMPER-DEMO');
    if (chain.length < 2) {
      this.audit('SYSTEM#TAMPER-DEMO', 'TAMPER_DEMO_BASELINE', 'demo', {}, { entityId: 'TAMPER-DEMO' });
      this.audit('SYSTEM#TAMPER-DEMO', 'TAMPER_DEMO_EVENT', 'demo', {}, { entityId: 'TAMPER-DEMO' });
      chain = this.auditLog.filter((e) => e.entityKey === 'SYSTEM#TAMPER-DEMO');
    }
    const second = chain[1];
    second.deltaQty = (second.deltaQty || 0) + 5; // deliberately NOT recomputing eventHash
    return { tampered: true, pk: 'SYSTEM#TAMPER-DEMO', seq: second.seq };
  }

  async getInvariant() {
    const byItemType: Record<string, any> = {};
    for (const t of ITEM_TYPES) byItemType[t] = { totalQty: 0, availableQty: 0, inTransitQty: 0, remainderHeldQty: 0, transferInTransitQty: 0, deliveredQty: 0, drift: 0 };
    for (const b of this.bundles.values()) {
      const r = byItemType[b.itemType || 'BLANKET'];
      r.totalQty += b.totalQty; r.availableQty += b.availableQty;
    }
    for (const c of this.claims.values()) {
      const r = byItemType[c.itemType || 'BLANKET'];
      if (c.status === 'CLAIMED' || c.status === 'PICKED_UP') r.inTransitQty += c.qty;
      else if (c.status === 'PARTIALLY_DELIVERED') r.remainderHeldQty += c.remainderQty || 0;
    }
    for (const s of this.shelters.values()) {
      for (const t of ITEM_TYPES) byItemType[t].deliveredQty += demandOf(s, t).delivered;
    }
    for (const tr of this.transfers.values()) {
      if (tr.status === 'IN_TRANSIT') byItemType[tr.itemType || 'BLANKET'].transferInTransitQty += tr.qty;
    }
    const totals = { totalQty: 0, availableQty: 0, inTransitQty: 0, remainderHeldQty: 0, transferInTransitQty: 0, deliveredQty: 0 };
    let totalDrift = 0;
    for (const t of ITEM_TYPES) {
      const r = byItemType[t];
      r.drift = r.totalQty - (r.availableQty + r.inTransitQty + r.remainderHeldQty + r.transferInTransitQty + r.deliveredQty);
      totalDrift += Math.abs(r.drift);
      totals.totalQty += r.totalQty; totals.availableQty += r.availableQty;
      totals.inTransitQty += r.inTransitQty; totals.remainderHeldQty += r.remainderHeldQty;
      totals.transferInTransitQty += r.transferInTransitQty; totals.deliveredQty += r.deliveredQty;
    }
    // Custody invariant: volunteer-held totals must equal live claim custody.
    let shelterDemandDrift = 0;
    for (const s of this.shelters.values()) {
      if (s.status === 'CLOSED') continue;
      for (const it of ITEM_TYPES) {
        const d = demandOf(s, it);
        shelterDemandDrift += Math.abs((d.remainingDemand || 0) - ((d.needed || 0) - (d.inTransit || 0) - (d.delivered || 0)));
      }
    }
    let activeQtyHeld = 0;
    for (const q of this.quotas.values()) activeQtyHeld += q.activeQtyHeld;
    const custodyClaimQty = totals.inTransitQty + totals.remainderHeldQty;
    const custodyDrift = activeQtyHeld - custodyClaimQty;
    return { balanced: totalDrift === 0 && custodyDrift === 0 && shelterDemandDrift === 0, totalDrift, stockDrift: totalDrift, custodyDrift, shelterDemandDrift, checkedAt: nowIso(), totals, byItemType };
  }

  async getSnapshotData() {
    const rev = [...this.auditLog].reverse().slice(0, 25);
    return {
      hubs: await this.listHubs(),
      bundles: await this.listBundlesAll(),
      shelters: await this.listShelters(),
      activeClaims: [...this.claims.values()].filter((c) => ['CLAIMED', 'PICKED_UP', 'PARTIALLY_DELIVERED'].includes(c.status)).map((c) => ({ ...c })),
      audit: rev,
      invariant: await this.getInvariant(),
      alerts: await this.getAlerts(),
      config: await this.getConfig(),
      volunteers: await this.listVolunteerQuotas(),
    };
  }
}
