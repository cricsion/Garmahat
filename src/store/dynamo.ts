import { TransactWriteCommand } from '@aws-sdk/lib-dynamodb';
import { NodeHttpHandler } from '@aws-sdk/node-http-handler';
import { buildSeed } from '../lib/seedData.js';
import { nowIso, newEventId, newUlid, encodeToken, decodeToken } from '../lib/domain.js';
import { computeAuditEventHash, matchesAuditHash, ceilToSecondIso } from '../lib/auditChain.js';

// DynamoDB single-table implementation (+ ). Loaded only when
// TABLE_NAME is set (AWS Lambda / SAM or DynamoDB Local).
let _doc: any = null;
async function doc() {
  if (_doc) return _doc;
  const { DynamoDBDocumentClient } = await import('@aws-sdk/lib-dynamodb');
  const { DynamoDB } = await import('@aws-sdk/client-dynamodb');
  _doc = DynamoDBDocumentClient.from(new DynamoDB({
    region: process.env.AWS_REGION || 'ap-southeast-2',
    maxAttempts: 3, // SDK default exponential backoff + jitter
    requestHandler: new NodeHttpHandler({ connectionTimeout: 1000, socketTimeout: 2000 }),
    ...(process.env.DYNAMODB_ENDPOINT ? { endpoint: process.env.DYNAMODB_ENDPOINT } : {}),
  }) as any);
  if (process.env.AWS_LAMBDA_FUNCTION_NAME) {
    try {
      const { captureAWSv3Client } = await import('aws-xray-sdk-core');
      captureAWSv3Client(_doc as any);
    } catch { /* tracing must never break the request path */ }
  }
  return _doc;
}

const TABLE = () => process.env.TABLE_NAME || 'GarmahatCore';
const cursorKey = (token: string, opts: { pk?: string; index?: 'GSI2' } = {}) => {
  const k = decodeToken(token);
  if (!k || typeof k !== 'object' || typeof k.PK !== 'string' || typeof k.SK !== 'string') throw new Error('BAD_NEXT_TOKEN');
  if (opts.pk && k.PK !== opts.pk) throw new Error('BAD_NEXT_TOKEN'); // exact partition match
  if (opts.index === 'GSI2' && (typeof k.GSI2PK !== 'string' || typeof k.GSI2SK !== 'string')) throw new Error('BAD_NEXT_TOKEN');
  return k;
};
export const ITEM_TYPES = ['BLANKET', 'JACKET', 'THERMAL_KIT'];
const URGENCY_RANK: Record<string, number> = { CRITICAL: 4, HIGH: 3, MEDIUM: 2, LOW: 1 };
const TW = (x: any) => new TransactWriteCommand(x);
const isCancelled = (e: any) => e?.name === 'TransactionCanceledException';
const reasonCode = (e: any, i: number) => e?.CancellationReasons?.[i]?.Code;

const strip = (i: any, keys: string[] = []) => {
  const out = { ...i };
  for (const k of ['PK', 'SK', 'GSI1PK', 'GSI1SK', 'GSI2PK', 'GSI2SK', 'entityType', ...keys]) delete out[k];
  return out;
};
const bundleItem = (b: any) => ({
  PK: `HUB#${b.hubId}`, SK: `BUNDLE#${b.bundleId}`,
  GSI1PK: `STATUS#${b.status}`, GSI1SK: `HUB#${b.hubId}#${b.bundleId}`,
  GSI2PK: `ITEMTYPE#${b.itemType || 'BLANKET'}`, GSI2SK: `HUB#${b.hubId}#${b.bundleId}`,
  entityType: 'Bundle', hubId: b.hubId, bundleId: b.bundleId, itemType: b.itemType || 'BLANKET',
  sizeMix: b.sizeMix ?? null, totalQty: b.totalQty, availableQty: b.availableQty,
  version: b.version, status: b.status, updatedAt: b.updatedAt,
});
const fromBundle = (i: any) => i && strip(i);
const shelterItem = (s: any) => ({
  PK: `SHELTER#${s.shelterId}`, SK: 'META', GSI1PK: `URGENCY#${s.urgency}`, GSI1SK: `SHELTER#${s.shelterId}`,
  GSI2PK: 'ENTITY#SHELTER', GSI2SK: s.shelterId, entityType: 'Shelter', ...s,
});
const transferItem = (tr: any) => ({
  PK: `TRANSFER#${tr.transferId}`, SK: 'META', GSI1PK: 'ENTITY#TRANSFER', GSI1SK: `CREATED#${tr.createdAt}`,
  GSI2PK: `TRANSFER_STATUS#${tr.status}`, GSI2SK: tr.transferId, entityType: 'Transfer', ...tr,
});
const hubItem = (h: any) => ({ PK: `HUB#${h.hubId}`, SK: 'META', entityType: 'Hub', ...h });
const claimItem = (c: any) => ({
  PK: `CLAIM#${c.claimId}`, SK: 'META', GSI1PK: `VOLUNTEER#${c.volunteerId}`,
  GSI1SK: `CREATED#${c.createdAt}`, GSI2PK: `SHELTER#${c.shelterId}`, GSI2SK: `STATUS#${c.status}#${c.claimId}`,
  entityType: 'Claim', ...c,
  deliveredQty: c.deliveredQty ?? 0, remainderQty: c.remainderQty ?? 0,
  parentClaimId: c.parentClaimId ?? null, rerouteCount: c.rerouteCount ?? 0,
  sfnExecutionArn: c.sfnExecutionArn || null,
});
const fromClaim = (i: any) => i && strip(i);
const idemItem = (key: string, hash: string, statusCode: number, responseBody: any) => ({
  PK: `IDEM#${key}`, SK: 'META', entityType: 'Idempotency', requestHash: hash, statusCode, responseBody,
  ttlEpoch: Math.floor(Date.now() / 1000) + 86400,
});
// fork guard: every transaction that writes a chained AuditEvent also
// conditionally advances this aggregate's AUDIT#HEAD. Two concurrent writers
// for one aggregate can't both pass (the loser's whole transaction is
// cancelled), which is what keeps the hash chain linear.
function headGuard(ev: any) {
  return { Update: {
    TableName: TABLE(), Key: { PK: ev.entityKey, SK: 'AUDIT#HEAD' },
    UpdateExpression: 'SET #seq = :nextSeq, #hash = :nextHash, updatedAt = :t',
    ConditionExpression: 'attribute_not_exists(#seq) OR #seq = :expSeq',
    ExpressionAttributeNames: { '#seq': 'seq', '#hash': 'hash' },
    ExpressionAttributeValues: { ':nextSeq': ev.seq, ':nextHash': ev.eventHash, ':expSeq': (ev.seq || 1) - 1, ':t': nowIso() },
  } };
}
const auditItem = (entityKey: string, ev: any) => ({
  PK: entityKey, SK: `EVENT#${ev.eventId}`, GSI2PK: 'AUDIT#GLOBAL', GSI2SK: ev.eventId,
  entityType: 'AuditEvent', ...ev,
});
function makeAudit(entityKey: string, eventType: string, actorId: string, metadata: any = {}, extra: any = {}) {
  const ts = nowIso();
  // DocumentClient cannot marshal undefined: normalize once, centrally.
  metadata = JSON.parse(JSON.stringify(metadata ?? {}));
  extra = Object.fromEntries(Object.entries(extra ?? {}).filter(([, v]) => v !== undefined));
  return {
    eventId: newEventId(), claimId: extra.claimId ?? (entityKey.startsWith('CLAIM#') ? entityKey.slice(6) : null),
    entityId: extra.entityId ?? entityKey.replace(/^CLAIM#/, '').replace(/^SYSTEM#/, ''),
    eventType, actorId, actorRole: extra.actorRole ?? null, itemType: extra.itemType ?? metadata.itemType ?? null,
    deltaQty: extra.deltaQty ?? metadata.deltaQty ?? 0, latencyMs: extra.latencyMs ?? null,
    timestamp: ts, createdAt: ts, metadata,
  };
}
const demandOf = (s: any, t: string) => s?.demands?.[t] || { needed: 0, inTransit: 0, delivered: 0, remainingDemand: 0 };

// canonical hash-chain fields on a non-exempt audit event.
function chainEvent(ev: any, pk: string, seq: number, prevHash: string) {
  ev.seq = seq; ev.prevHash = prevHash; ev.entityKey = pk;
  ev.eventHash = computeAuditEventHash({
    prevHash, pk, seq, eventType: ev.eventType, entityId: ev.entityId, actorId: ev.actorId,
    itemType: ev.itemType, deltaQty: ev.deltaQty, createdAt: ev.createdAt,
  });
  return ev;
}

export class DynamoStore {
  localAlerts: any[] = [];
  async _send(cmd: any) { return (await doc()).send(cmd); }
  async _lib() { return import('@aws-sdk/lib-dynamodb'); }
  // Drain every page of a Query/Scan so >1 MB results are never truncated.
  async _collect(send: (startKey: any) => Promise<any>) {
    const items: any[] = [];
    let startKey: any = undefined;
    do {
      const r = await send(startKey);
      items.push(...(r.Items || []));
      startKey = r.LastEvaluatedKey;
    } while (startKey);
    return items;
  }
  seedEpochId: string | null = null;
  async _epoch() {
    // Always read the config: warm Lambda containers must not keep a stale
    // epoch after POST /seed rotates it (else timeline replay drops events).
    const epoch = (await this.getConfig()).currentSeedEpochId || 'EPOCH-0';
    this.seedEpochId = epoch;
    return epoch;
  }
  // Reads the latest chained event of the aggregate (single-table Query,
  // descending) and returns the next seq/prevHash. Concurrency note: two
  // simultaneous writers on the SAME aggregate could fork the chain; the
  // verifier would flag that as a gap, which is the intended tamper signal.
  async _chainHead(pk: string) {
    const { GetCommand, QueryCommand } = await this._lib();
    // AUDIT#HEAD is maintained in the same transaction as every chained event,
    // so it is authoritative. SK order is NOT: ULIDs generated in the same
    // millisecond can sort below an earlier event and would wedge the chain.
    const h = await this._send(new GetCommand({ TableName: TABLE(), Key: { PK: pk, SK: 'AUDIT#HEAD' }, ConsistentRead: true }));
    if (h.Item && typeof h.Item.seq === 'number') return { seq: h.Item.seq + 1, prevHash: h.Item.hash };
    const r = await this._send(new QueryCommand({
      TableName: TABLE(), KeyConditionExpression: 'PK = :pk',
      ExpressionAttributeValues: { ':pk': pk }, ScanIndexForward: false, Limit: 25, ConsistentRead: true,
    }));
    const prior = (r.Items || []).filter((i: any) => i.eventType && !i.chainExempt)
      .reduce((m: any, i: any) => (!m || (i.seq || 0) > (m.seq || 0) ? i : m), null);
    return { seq: (prior?.seq || 0) + 1, prevHash: prior?.eventHash || 'GENESIS' };
  }
  // A cancelled transaction might have lost only the idempotency Put: the
  // request may have already succeeded under this key. Re-check before
  // mapping the domain reason so concurrent duplicates replay instead of 4xx.
  async _idemAfterCancel(idemKey: string, hash: string) {
    const again = await this.getIdem(idemKey);
    if (!again) return null;
    return again.requestHash !== hash ? { outcome: 'mismatch', record: again } : { outcome: 'replay', record: again };
  }
  // The status written by a dispatch is derived from a pre-read; another
  // writer may have changed stock since. Reconcile it conditionally.
  async _reconcileBundleStatus(hubId: string, bundleId: string) {
    try {
      const fresh = await this.getBundle(hubId, bundleId);
      if (!fresh) return;
      const st = fresh.availableQty > 0 ? 'AVAILABLE' : 'DEPLETED';
      if (fresh.status === st) return;
      const { UpdateCommand } = await this._lib();
      await this._send(new UpdateCommand({
        TableName: TABLE(), Key: { PK: `HUB#${hubId}`, SK: `BUNDLE#${bundleId}` },
        UpdateExpression: 'SET #s = :st, GSI1PK = :g',
        ExpressionAttributeNames: { '#s': 'status' },
        ExpressionAttributeValues: { ':st': st, ':g': `STATUS#${st}`, ':v': fresh.version },
        ConditionExpression: '#v = :v'.replace('#v', 'version'),
      }));
    } catch { /* best effort: the next stock mutation reconciles it */ }
  }
  async _chainedAudit(entityKey: string, eventType: string, actorId: string, metadata: any = {}, extra: any = {}) {
    const ev: any = makeAudit(entityKey, eventType, actorId, metadata, extra);
    ev.seedEpochId = await this._epoch();
    if (extra.chainExempt) { ev.chainExempt = true; ev.entityKey = 'TELEMETRY#CONFLICT'; return ev; }
    const head = await this._chainHead(entityKey);
    return chainEvent(ev, entityKey, head.seq, head.prevHash);
  }

  async updateIdem(idemKey: string, hash: string, statusCode: number, responseBody: any) {
    const { PutCommand } = await this._lib();
    await this._send(new PutCommand({ TableName: TABLE(), Item: idemItem(idemKey, hash, statusCode, responseBody) }));
  }
  async getIdem(key: string) {
    const { GetCommand } = await this._lib();
    const r = await this._send(new GetCommand({ TableName: TABLE(), Key: { PK: `IDEM#${key}`, SK: 'META' }, ConsistentRead: true }));
    return r.Item ? { key, requestHash: r.Item.requestHash, statusCode: r.Item.statusCode, responseBody: r.Item.responseBody } : null;
  }
  async getBundle(hubId: string, bundleId: string) {
    const { GetCommand } = await this._lib();
    const r = await this._send(new GetCommand({ TableName: TABLE(), Key: { PK: `HUB#${hubId}`, SK: `BUNDLE#${bundleId}` }, ConsistentRead: true }));
    return fromBundle(r.Item);
  }
  async listBundles(hubId: string, { status, itemType, limit = 20, token }: any = {}) {
    // Page on the FILTERED stream: stop exactly at the limit and hand back the
    // last returned item as the cursor so no matching bundle is ever dropped.
    const { QueryCommand } = await this._lib();
    const items: any[] = [];
    let startKey: any = token ? cursorKey(token, { pk: `HUB#${hubId}` }) : undefined;
    for (;;) {
      const r = await this._send(new QueryCommand({
        TableName: TABLE(), KeyConditionExpression: 'PK = :pk AND begins_with(SK, :sk)',
        ExpressionAttributeValues: { ':pk': `HUB#${hubId}`, ':sk': 'BUNDLE#' },
        ExclusiveStartKey: startKey,
      }));
      for (const it of r.Items || []) {
        const b = fromBundle(it);
        if ((!status || b.status === status) && (!itemType || b.itemType === itemType)) items.push(b);
        if (items.length === limit) {
          const more = (r.Items || []).indexOf(it) < (r.Items || []).length - 1 || !!r.LastEvaluatedKey;
          return { items, nextToken: more ? encodeToken({ PK: it.PK, SK: it.SK }) : null };
        }
      }
      if (!r.LastEvaluatedKey) return { items, nextToken: null };
      startKey = r.LastEvaluatedKey;
    }
  }
  async listBundlesAll() {
    const { ScanCommand } = await this._lib();
    const items = await this._collect((k) => this._send(new ScanCommand({ TableName: TABLE(), FilterExpression: 'entityType = :t', ExpressionAttributeValues: { ':t': 'Bundle' }, ExclusiveStartKey: k })));
    return items.map(fromBundle);
  }
  async listHubs() {
    const { ScanCommand } = await this._lib();
    const items = await this._collect((k) => this._send(new ScanCommand({ TableName: TABLE(), FilterExpression: 'entityType = :t', ExpressionAttributeValues: { ':t': 'Hub' }, ExclusiveStartKey: k })));
    return items.map((i: any) => strip(i));
  }
  async getHub(hubId: string) {
    const { GetCommand } = await this._lib();
    const r = await this._send(new GetCommand({ TableName: TABLE(), Key: { PK: `HUB#${hubId}`, SK: 'META' } }));
    return r.Item ? strip(r.Item) : null;
  }
  async listShelters() {
    const { ScanCommand } = await this._lib();
    const items = await this._collect((k) => this._send(new ScanCommand({ TableName: TABLE(), FilterExpression: 'entityType = :t', ExpressionAttributeValues: { ':t': 'Shelter' }, ExclusiveStartKey: k })));
    return items.map((i: any) => strip(i));
  }
  async getShelter(id: string) {
    const { GetCommand } = await this._lib();
    const r = await this._send(new GetCommand({ TableName: TABLE(), Key: { PK: `SHELTER#${id}`, SK: 'META' }, ConsistentRead: true }));
    return r.Item ? strip(r.Item) : null;
  }
  async getClaim(id: string) {
    const { GetCommand } = await this._lib();
    const r = await this._send(new GetCommand({ TableName: TABLE(), Key: { PK: `CLAIM#${id}`, SK: 'META' }, ConsistentRead: true }));
    return fromClaim(r.Item);
  }
  async listClaims({ volunteerId, status, shelterId }: any = {}) {
    const { QueryCommand, ScanCommand } = await this._lib();
    let items: any[];
    if (volunteerId) {
      items = (await this._collect((k) => this._send(new QueryCommand({
        TableName: TABLE(), IndexName: 'GSI1', KeyConditionExpression: 'GSI1PK = :pk',
        ExpressionAttributeValues: { ':pk': `VOLUNTEER#${volunteerId}` }, ExclusiveStartKey: k,
      })))).map(fromClaim);
    } else if (shelterId) {
      items = (await this._collect((k) => this._send(new QueryCommand({
        TableName: TABLE(), IndexName: 'GSI2', KeyConditionExpression: 'GSI2PK = :pk',
        ExpressionAttributeValues: { ':pk': `SHELTER#${shelterId}` }, ExclusiveStartKey: k,
      })))).map(fromClaim);
    } else {
      items = (await this._collect((k) => this._send(new ScanCommand({ TableName: TABLE(), FilterExpression: 'entityType = :t', ExpressionAttributeValues: { ':t': 'Claim' }, ExclusiveStartKey: k })))).map(fromClaim);
    }
    return items.filter((c: any) => !status || c.status === status).sort((a: any, b: any) => b.createdAt.localeCompare(a.createdAt));
  }
  async getConfig() {
    const { GetCommand } = await this._lib();
    const r = await this._send(new GetCommand({ TableName: TABLE(), Key: { PK: 'SYSTEM#CONFIG', SK: 'META' }, ConsistentRead: true }));
    if (!r.Item) return { surgeMode: false, minUrgencyDuringSurge: 'HIGH', surgeReason: null, version: 0 };
    return strip(r.Item);
  }
  async updateConfig({ surgeMode, surgeReason, expectedVersion, actorId, actorRole }: any) {
    const ev = await this._chainedAudit('SYSTEM#CONFIG', surgeMode ? 'SURGE_MODE_ENABLED' : 'SURGE_MODE_DISABLED', actorId, { surgeReason: surgeReason ?? null }, { actorRole, entityId: 'CONFIG' });
    try {
      // One ACID transaction: config update + hash-chained audit event.
      await this._send(TW({
        TransactItems: [
          { Update: {
            TableName: TABLE(), Key: { PK: 'SYSTEM#CONFIG', SK: 'META' },
            UpdateExpression: 'SET surgeMode = :s, minUrgencyDuringSurge = :h, surgeReason = :r, updatedAt = :t, updatedBy = :a ADD #v :one',
            ExpressionAttributeNames: { '#v': 'version' },
            ExpressionAttributeValues: { ':s': !!surgeMode, ':h': 'HIGH', ':r': surgeReason ?? null, ':t': nowIso(), ':a': actorId, ':one': 1, ':exp': expectedVersion ?? (await this.getConfig()).version },
            ConditionExpression: expectedVersion === undefined ? 'attribute_not_exists(#v) OR #v = :exp' : 'attribute_exists(#v) AND #v = :exp',
          } },
          { Put: { TableName: TABLE(), Item: auditItem('SYSTEM#CONFIG', ev) } },
          headGuard(ev),
        ],
      }));
      const cfg = await this.getConfig();
      return { outcome: 'ok', config: cfg };
    } catch (e: any) {
      if (isCancelled(e) || e?.name === 'ConditionalCheckFailedException') {
        return { outcome: 'versionConflict', currentVersion: (await this.getConfig()).version };
      }
      throw e;
    }
  }
  async listVolunteerQuotas() {
    const { ScanCommand } = await this._lib();
    const rows = await this._collect((k) => this._send(new ScanCommand({ TableName: TABLE(), FilterExpression: 'SK = :p AND begins_with(PK, :v)', ExpressionAttributeValues: { ':p': 'PROFILE', ':v': 'VOLUNTEER#' }, ConsistentRead: true, ExclusiveStartKey: k })));
    return rows.map((i: any) => ({
      userId: String(i.PK).replace('VOLUNTEER#', ''), activeClaimCount: i.activeClaimCount || 0, activeQtyHeld: i.activeQtyHeld || 0,
      deliveredCount: i.deliveredCount || 0, expiredCount: i.expiredCount || 0, cancelledCount: i.cancelledCount || 0, handoffCount: i.handoffCount || 0,
      reliabilityScore: Math.max(0, Math.min(100, 100 + 5 * (i.deliveredCount || 0) - 20 * (i.expiredCount || 0))),
    }));
  }
  async getQuota(userId: string) {
    const { GetCommand } = await this._lib();
    const r = await this._send(new GetCommand({ TableName: TABLE(), Key: { PK: `VOLUNTEER#${userId}`, SK: 'PROFILE' }, ConsistentRead: true }));
    const q = r.Item
      ? { userId, activeClaimCount: r.Item.activeClaimCount || 0, activeQtyHeld: r.Item.activeQtyHeld || 0, deliveredCount: r.Item.deliveredCount || 0, expiredCount: r.Item.expiredCount || 0, cancelledCount: r.Item.cancelledCount || 0, handoffCount: r.Item.handoffCount || 0 }
      : { userId, activeClaimCount: 0, activeQtyHeld: 0, deliveredCount: 0, expiredCount: 0, cancelledCount: 0, handoffCount: 0 };
    return { ...q, reliabilityScore: Math.max(0, Math.min(100, 100 + 5 * q.deliveredCount - 20 * q.expiredCount)) };
  }
  async getAlerts() {
    const { ScanCommand } = await this._lib();
    const items = await this._collect((k) => this._send(new ScanCommand({ TableName: TABLE(), FilterExpression: 'entityType = :t', ExpressionAttributeValues: { ':t': 'Alert' }, ConsistentRead: true, ExclusiveStartKey: k })));
    return items.map((i: any) => strip(i)).sort((a: any, b: any) => String(b.at).localeCompare(String(a.at)));
  }
  async putConflictAudit({ bundleId, errorCode, actorId, actorRole, itemType, latencyMs }: any) {
    const { PutCommand } = await this._lib();
    const ev = await this._chainedAudit(`SYSTEM#${bundleId}`, 'CONFLICT_409', actorId, { errorCode, bundleId }, { actorRole, itemType, entityId: bundleId, latencyMs, chainExempt: true });
    // Exempt events go to their own partition so they never consume/limit the
    // aggregate's chain-head lookups or create seq gaps.
    await this._send(new PutCommand({ TableName: TABLE(), Item: auditItem('TELEMETRY#CONFLICT', ev) }));
  }
  async putReplayAudit({ idemKey, actorId, actorRole, route, latencyMs }: any) {
    const { PutCommand } = await this._lib();
    const ev = await this._chainedAudit(`SYSTEM#${idemKey}`, 'IDEMPOTENT_REPLAY', actorId, { route, idemKey }, { actorRole, entityId: idemKey, latencyMs, chainExempt: true });
    await this._send(new PutCommand({ TableName: TABLE(), Item: auditItem('TELEMETRY#REPLAY', ev) }));
  }

  // Transaction items: bundle stock, shelter demand, quota, surge check, claim, idem, audit, head guard.
  // Item order is FIXED so CancellationReasons indices are stable:
  // [0] bundle [1] shelter [2] quota [3] surge ConditionCheck [4] claim [5] idem [6] audit
  async createClaimTx({ idemKey, hash, claim, requestedQty, expectedVersion, responseBody, isPriority }: any) {
    const prior = await this.getIdem(idemKey);
    if (prior) return prior.requestHash !== hash ? { outcome: 'mismatch', record: prior } : { outcome: 'replay', record: prior };
    const cur = await this.getBundle(claim.hubId, claim.bundleId);
    if (!cur) return { outcome: 'notFound', what: 'bundle' };
    const shelter = await this.getShelter(claim.shelterId);
    if (!shelter) return { outcome: 'notFound', what: 'shelter' };
    const itemType = claim.itemType || 'BLANKET';
    if (shelter.status === 'CLOSED') return { outcome: 'shelterClosed' };
    const priority = isPriority === undefined ? ['HIGH', 'CRITICAL'].includes(String(shelter.urgency)) : !!isPriority;
    const newAvail = cur.availableQty - requestedQty;
    const ev = await this._chainedAudit(`CLAIM#${claim.claimId}`, 'CLAIM_LOCKED', claim.volunteerId, { qty: requestedQty }, { actorRole: claim.actorRole, itemType, deltaQty: requestedQty });
    try {
      await this._send(TW({
        TransactItems: [
          { Update: {
            TableName: TABLE(), Key: { PK: `HUB#${claim.hubId}`, SK: `BUNDLE#${claim.bundleId}` },
            UpdateExpression: 'SET updatedAt = :t, #s = :st, GSI1PK = :g ADD availableQty :negReq, #v :one',
            ExpressionAttributeNames: { '#v': 'version', '#s': 'status' },
            ExpressionAttributeValues: {
              ':negReq': -requestedQty, ':one': 1, ':t': nowIso(),
              ':st': newAvail > 0 ? 'AVAILABLE' : 'DEPLETED', ':g': `STATUS#${newAvail > 0 ? 'AVAILABLE' : 'DEPLETED'}`,
              ':req': requestedQty, ':exp': expectedVersion, ':it': itemType,
            },
            ConditionExpression: 'availableQty >= :req AND #v = :exp AND itemType = :it',
          } },
          { Update: {
            TableName: TABLE(), Key: { PK: `SHELTER#${claim.shelterId}`, SK: 'META' },
            UpdateExpression: 'SET updatedAt = :t ADD demands.#it.inTransit :req, demands.#it.remainingDemand :negReq, #v :one',
            ConditionExpression: 'attribute_exists(PK) AND demands.#it.remainingDemand >= :req AND (attribute_not_exists(#st) OR #st <> :closed) AND urgency = :urg',
            ExpressionAttributeNames: { '#it': itemType, '#v': 'version', '#st': 'status' },
            ExpressionAttributeValues: { ':req': requestedQty, ':negReq': -requestedQty, ':one': 1, ':t': nowIso(), ':closed': 'CLOSED', ':urg': shelter.urgency },
          } },
          { Update: {
            TableName: TABLE(), Key: { PK: `VOLUNTEER#${claim.volunteerId}`, SK: 'PROFILE' },
            UpdateExpression: 'SET updatedAt = :t ADD activeClaimCount :one, activeQtyHeld :req',
            ExpressionAttributeValues: { ':t': nowIso(), ':one': 1, ':req': requestedQty, ':maxClaims': 2, ':maxQtyBeforeAdd': 25 - requestedQty, ':maxQty': 25 },
            ConditionExpression: '(attribute_not_exists(activeClaimCount) OR activeClaimCount < :maxClaims) AND (attribute_not_exists(activeQtyHeld) OR activeQtyHeld <= :maxQtyBeforeAdd) AND :req <= :maxQty',
          } },
          { ConditionCheck: {
            TableName: TABLE(), Key: { PK: 'SYSTEM#CONFIG', SK: 'META' },
            ConditionExpression: 'attribute_not_exists(surgeMode) OR surgeMode = :false OR :priority = :true',
            ExpressionAttributeValues: { ':false': false, ':priority': priority, ':true': true },
          } },
          { Put: { TableName: TABLE(), Item: claimItem(claim), ConditionExpression: 'attribute_not_exists(PK) AND attribute_not_exists(SK)' } },
          { Put: { TableName: TABLE(), Item: idemItem(idemKey, hash, 200, responseBody), ConditionExpression: 'attribute_not_exists(PK) AND attribute_not_exists(SK)' } },
          { Put: { TableName: TABLE(), Item: auditItem(`CLAIM#${claim.claimId}`, ev) } },
          headGuard(ev),
        ],
      }));
    } catch (e: any) {
      if (e?.name === 'TransactionConflictException' || (isCancelled(e) && (e.CancellationReasons || []).some((r: any) => r.Code === 'TransactionConflict'))) {
        const fb = await this.getBundle(claim.hubId, claim.bundleId);
        return { outcome: 'contention', currentAvailableQty: fb?.availableQty, currentVersion: fb?.version };
      }
      if (isCancelled(e)) {
        if (reasonCode(e, 5) === 'ConditionalCheckFailed') {
          const again = await this.getIdem(idemKey);
          if (again) return again.requestHash !== hash ? { outcome: 'mismatch', record: again } : { outcome: 'replay', record: again };
        }
        if (reasonCode(e, 2) === 'ConditionalCheckFailed') {
          const q = await this.getQuota(claim.volunteerId);
          return { outcome: 'quotaExceeded', currentActiveClaims: q.activeClaimCount, currentActiveQty: q.activeQtyHeld };
        }
        if (reasonCode(e, 3) === 'ConditionalCheckFailed') {
          return { outcome: 'surgeBlocked' };
        }
        if (reasonCode(e, 1) === 'ConditionalCheckFailed') {
          const fs = await this.getShelter(claim.shelterId);
          if (fs?.status === 'CLOSED') return { outcome: 'shelterClosed' };
          if (fs && fs.urgency !== shelter.urgency) return { outcome: 'contention', currentAvailableQty: (await this.getBundle(claim.hubId, claim.bundleId))?.availableQty, currentVersion: (await this.getBundle(claim.hubId, claim.bundleId))?.version };
          return { outcome: 'demandExceeded', currentRemainingDemand: demandOf(fs, itemType).remainingDemand, suggestedShelters: await this._suggested(claim.shelterId, itemType, requestedQty) };
        }
        const fb = await this.getBundle(claim.hubId, claim.bundleId);
        return { outcome: 'conflict', currentAvailableQty: fb?.availableQty, currentVersion: fb?.version };
      }
      throw e;
    }
    return { outcome: 'created', claim: { ...claim, itemType } };
  }
  async _suggested(excludeId: string, itemType: string, qty: number) {
    return (await this.listShelters())
      .filter((s: any) => s.shelterId !== excludeId && demandOf(s, itemType).remainingDemand >= qty)
      .sort((a: any, b: any) => (URGENCY_RANK[b.urgency] - URGENCY_RANK[a.urgency]) || (demandOf(b, itemType).remainingDemand - demandOf(a, itemType).remainingDemand))
      .slice(0, 3)
      .map((s: any) => ({ shelterId: s.shelterId, name: s.name, urgency: s.urgency, remainingDemand: demandOf(s, itemType).remainingDemand }));
  }

  async pickupTx({ claimId, idemKey, hash, pin, actorId, actorRole, responseBody }: any) {
    const prior = await this.getIdem(idemKey);
    if (prior) return prior.requestHash !== hash ? { outcome: 'mismatch', record: prior } : { outcome: 'replay', record: prior };
    const claim = await this.getClaim(claimId);
    if (!claim) return { outcome: 'notFound' };
    if (claim.status === 'EXPIRED') return { outcome: 'expired' };
    if (claim.status === 'DELIVERED' || claim.status === 'PARTIALLY_DELIVERED') return { outcome: 'terminal' };
    if (claim.status !== 'CLAIMED') return { outcome: 'alreadyPickedUp' };
    // The hub PIN is a shared secret: bound attempts per (hub, volunteer), not
    // per claim, or cancel + re-claim resets the lockout.
    const pinKey = { PK: `HUBPIN#${claim.hubId}#${claim.volunteerId}`, SK: 'META' };
    const hub = await this.getHub(claim.hubId);
    if (!hub || String(pin) !== String(hub.pickupPin)) {
      const { UpdateCommand } = await this._lib();
      try {
        await this._send(new UpdateCommand({ TableName: TABLE(), Key: pinKey,
          UpdateExpression: 'ADD attempts :one', ConditionExpression: 'attribute_not_exists(attempts) OR attempts < :cap',
          ExpressionAttributeValues: { ':one': 1, ':cap': 10 } }));
        return { outcome: 'pinMismatch' };
      } catch (e: any) {
        if (e?.name === 'ConditionalCheckFailedException') return { outcome: 'pinLocked' };
        throw e;
      }
    }
    try {
      const { DeleteCommand } = await this._lib();
      await this._send(new DeleteCommand({ TableName: TABLE(), Key: pinKey }));
    } catch { /* counter cleanup is best effort */ }
    const ev = await this._chainedAudit(`CLAIM#${claimId}`, 'PICKED_UP', actorId, {}, { actorRole, itemType: claim.itemType || 'BLANKET' });
    try {
      await this._send(TW({
        TransactItems: [
          { Update: { TableName: TABLE(), Key: { PK: `CLAIM#${claimId}`, SK: 'META' },
            UpdateExpression: 'SET #s = :p, GSI2SK = :g, pickedUpAt = :t',
            ExpressionAttributeNames: { '#s': 'status' },
            ExpressionAttributeValues: { ':p': 'PICKED_UP', ':t': responseBody.pickedUpAt, ':c': 'CLAIMED', ':g': `STATUS#PICKED_UP#${claimId}` },
            ConditionExpression: '#s = :c' } },
          { Put: { TableName: TABLE(), Item: idemItem(idemKey, hash, 200, responseBody), ConditionExpression: 'attribute_not_exists(PK) AND attribute_not_exists(SK)' } },
          { Put: { TableName: TABLE(), Item: auditItem(`CLAIM#${claimId}`, ev) } },
          headGuard(ev),
        ],
      }));
    } catch (e: any) {
      if (isCancelled(e) || e?.name === 'TransactionConflictException') {
        if (isCancelled(e)) { const rep = await this._idemAfterCancel(idemKey, hash); if (rep) return rep; }
        // Distinguish a real duplicate from a lost chain-guard/expiry race.
        const fresh = await this.getClaim(claimId);
        if (fresh?.status === 'CLAIMED') return { outcome: 'contention' };
        if (fresh?.status === 'EXPIRED') return { outcome: 'expired' };
        return { outcome: 'alreadyPickedUp' };
      }
      throw e;
    }
    return { outcome: 'ok', claim: { ...claim, status: 'PICKED_UP' }, responseBody };
  }

  // — full or partial delivery; remainder held on the claim.
  async dropoffTx({ claimId, idemKey, hash, deliveredQty, notes, actorId, actorRole, responseBody }: any) {
    const prior = await this.getIdem(idemKey);
    if (prior) return prior.requestHash !== hash ? { outcome: 'mismatch', record: prior } : { outcome: 'replay', record: prior };
    const claim = await this.getClaim(claimId);
    if (!claim) return { outcome: 'notFound' };
    if (claim.status === 'EXPIRED') return { outcome: 'expired' };
    if (claim.status === 'DELIVERED') return { outcome: 'terminal' };
    if (claim.status !== 'PICKED_UP') return { outcome: 'notPickedUp' };
    if (!Number.isInteger(deliveredQty) || deliveredQty < 1 || deliveredQty > claim.qty) return { outcome: 'invalidQty' };
    const itemType = claim.itemType || 'BLANKET';
    const rem = claim.qty - deliveredQty;
    const status = rem === 0 ? 'DELIVERED' : 'PARTIALLY_DELIVERED';
    const ev = await this._chainedAudit(`CLAIM#${claimId}`, rem === 0 ? 'DELIVERED' : 'PARTIAL_DROPOFF', actorId,
      { deliveredQty, remainderQty: rem, notes: notes || '' }, { actorRole, itemType, deltaQty: deliveredQty });
    try {
      await this._send(TW({
        TransactItems: [
          { Update: { TableName: TABLE(), Key: { PK: `CLAIM#${claimId}`, SK: 'META' },
            UpdateExpression: 'SET #s = :st, GSI2SK = :g, deliveredQty = :del, remainderQty = :rem, deliveredAt = :t, notes = :n, updatedAt = :t REMOVE manualActionRequired, manualActionReason',
            ExpressionAttributeNames: { '#s': 'status' },
            ExpressionAttributeValues: { ':st': status, ':g': `STATUS#${status}#${claimId}`, ':del': deliveredQty, ':rem': rem, ':t': responseBody.deliveredAt, ':n': notes || '', ':p': 'PICKED_UP', ':sh': claim.shelterId, ':vol': claim.volunteerId },
            ConditionExpression: '#s = :p AND shelterId = :sh AND volunteerId = :vol' } },
          { Update: { TableName: TABLE(), Key: { PK: `SHELTER#${claim.shelterId}`, SK: 'META' },
            UpdateExpression: 'SET updatedAt = :t, lastDeliveredAt = :t ADD demands.#it.inTransit :negQty, demands.#it.delivered :del, demands.#it.remainingDemand :rem, #v :one',
            ExpressionAttributeNames: { '#it': itemType, '#v': 'version' },
            ExpressionAttributeValues: { ':negQty': -claim.qty, ':del': deliveredQty, ':rem': rem, ':one': 1, ':t': nowIso() } } },
          { Update: { TableName: TABLE(), Key: { PK: `VOLUNTEER#${claim.volunteerId}`, SK: 'PROFILE' },
            UpdateExpression: rem === 0
              ? 'SET updatedAt = :t ADD activeClaimCount :negOne, activeQtyHeld :negQty, deliveredCount :one'
              : 'SET updatedAt = :t ADD activeQtyHeld :negDel',
            ExpressionAttributeValues: rem === 0
              ? { ':t': nowIso(), ':negOne': -1, ':negQty': -claim.qty, ':one': 1 }
              : { ':t': nowIso(), ':negDel': -deliveredQty } } },
          { Put: { TableName: TABLE(), Item: idemItem(idemKey, hash, 200, responseBody), ConditionExpression: 'attribute_not_exists(PK) AND attribute_not_exists(SK)' } },
          { Put: { TableName: TABLE(), Item: auditItem(`CLAIM#${claimId}`, ev) } },
          headGuard(ev),
        ],
      }));
    } catch (e: any) {
      if (isCancelled(e) || e?.name === 'TransactionConflictException') {
        if (isCancelled(e)) { const rep = await this._idemAfterCancel(idemKey, hash); if (rep) return rep; }
        const fresh = await this.getClaim(claimId);
        if (fresh?.status === 'PICKED_UP') return { outcome: 'contention' };
        return { outcome: fresh?.status === 'DELIVERED' ? 'terminal' : 'notPickedUp' };
      }
      throw e;
    }
    return { outcome: 'ok', claim: { ...claim, status, deliveredQty, remainderQty: rem }, responseBody };
  }

  async rerouteTx({ claimId, targetShelterId, idemKey, hash, actorId, actorRole, responseBody, fromClosed = false, pinOwner = false, closedShelterId = null }: any) {
    const prior = await this.getIdem(idemKey);
    if (prior) return prior.requestHash !== hash ? { outcome: 'mismatch', record: prior } : { outcome: 'replay', record: prior };
    const claim = await this.getClaim(claimId);
    if (!claim) return { outcome: 'notFound' };
    if (!['CLAIMED', 'PICKED_UP'].includes(claim.status)) return { outcome: 'notReroutable' };
    if (claim.shelterId === targetShelterId) return { outcome: 'sameShelter' };
    const useClosed = fromClosed && claim.shelterId === closedShelterId;
    const target = await this.getShelter(targetShelterId);
    if (!target) return { outcome: 'notFound', what: 'targetShelter' };
    if (target.status === 'CLOSED') return { outcome: 'targetClosed' };
    const itemType = claim.itemType || 'BLANKET';
    if (demandOf(target, itemType).remainingDemand < claim.qty) {
      return { outcome: 'demandExceeded', currentRemainingDemand: demandOf(target, itemType).remainingDemand };
    }
    const ev = await this._chainedAudit(`CLAIM#${claimId}`, 'MID_ROUTE_REROUTE', actorId,
      { fromShelterId: claim.shelterId, toShelterId: targetShelterId, qty: claim.qty }, { actorRole, itemType });
    try {
      await this._send(TW({
        TransactItems: [
          { Update: { TableName: TABLE(), Key: { PK: `CLAIM#${claimId}`, SK: 'META' },
            UpdateExpression: 'SET shelterId = :new, GSI2PK = :g, updatedAt = :t ADD rerouteCount :one REMOVE manualActionRequired, manualActionReason',
            ExpressionAttributeValues: { ':new': targetShelterId, ':g': `SHELTER#${targetShelterId}`, ':t': nowIso(), ':one': 1, ':old': claim.shelterId, ':c1': 'CLAIMED', ':c2': 'PICKED_UP', ...(pinOwner ? { ':caller': actorId } : {}) },
            ConditionExpression: pinOwner ? '#s IN (:c1, :c2) AND shelterId = :old AND volunteerId = :caller' : '#s IN (:c1, :c2) AND shelterId = :old',
            ExpressionAttributeNames: { '#s': 'status' } } },
          { Update: { TableName: TABLE(), Key: { PK: `SHELTER#${claim.shelterId}`, SK: 'META' },
            UpdateExpression: useClosed
              ? 'SET updatedAt = :t ADD demands.#it.inTransit :negQty, #v :one'
              : 'SET updatedAt = :t ADD demands.#it.inTransit :negQty, demands.#it.remainingDemand :qty, #v :one',
            ExpressionAttributeNames: useClosed ? { '#it': itemType, '#v': 'version', '#st': 'status' } : { '#it': itemType, '#v': 'version' },
            ExpressionAttributeValues: useClosed
              ? { ':negQty': -claim.qty, ':one': 1, ':t': nowIso(), ':closed': 'CLOSED' }
              : { ':negQty': -claim.qty, ':qty': claim.qty, ':one': 1, ':t': nowIso() },
            ...(useClosed ? { ConditionExpression: '#st = :closed' } : {}) } },
          { Update: { TableName: TABLE(), Key: { PK: `SHELTER#${targetShelterId}`, SK: 'META' },
            UpdateExpression: 'SET updatedAt = :t ADD demands.#it.inTransit :qty, demands.#it.remainingDemand :negQty, #v :one',
            ExpressionAttributeValues: { ':negQty': -claim.qty, ':qty': claim.qty, ':one': 1, ':t': nowIso(), ':req': claim.qty, ':closed': 'CLOSED' },
            ConditionExpression: 'attribute_exists(PK) AND demands.#it.remainingDemand >= :req AND (attribute_not_exists(#st) OR #st <> :closed)',
            ExpressionAttributeNames: { '#it': itemType, '#v': 'version', '#st': 'status' } } },
          { Put: { TableName: TABLE(), Item: idemItem(idemKey, hash, 200, responseBody), ConditionExpression: 'attribute_not_exists(PK) AND attribute_not_exists(SK)' } },
          { Put: { TableName: TABLE(), Item: auditItem(`CLAIM#${claimId}`, ev) } },
          headGuard(ev),
        ],
      }));
    } catch (e: any) {
      if (isCancelled(e)) {
        const rep = await this._idemAfterCancel(idemKey, hash);
        if (rep) return rep;
        if (reasonCode(e, 2) === 'ConditionalCheckFailed') {
          const ts = await this.getShelter(targetShelterId);
          if (ts?.status === 'CLOSED') return { outcome: 'targetClosed' };
          return { outcome: 'demandExceeded', currentRemainingDemand: demandOf(ts, itemType).remainingDemand };
        }
        if (reasonCode(e, 1) === 'ConditionalCheckFailed' && closedShelterId) return { outcome: 'sourceReopened' };
        return { outcome: 'notReroutable' };
      }
      if (e?.name === 'TransactionConflictException') return { outcome: 'contention' };
      throw e;
    }
    return { outcome: 'ok', claim: { ...claim, shelterId: targetShelterId, rerouteCount: (claim.rerouteCount || 0) + 1 }, responseBody };
  }

  async reassignTx({ claimId, targetShelterId, childClaim, idemKey, hash, actorId, actorRole, responseBody }: any) {
    const prior = await this.getIdem(idemKey);
    if (prior) return prior.requestHash !== hash ? { outcome: 'mismatch', record: prior } : { outcome: 'replay', record: prior };
    const claim = await this.getClaim(claimId);
    if (!claim) return { outcome: 'notFound' };
    if (claim.status !== 'PARTIALLY_DELIVERED' || !(claim.remainderQty > 0)) return { outcome: 'notReroutable' };
    const target = await this.getShelter(targetShelterId);
    if (!target) return { outcome: 'notFound', what: 'targetShelter' };
    if (target.status === 'CLOSED') return { outcome: 'targetClosed' };
    const itemType = claim.itemType || 'BLANKET';
    const rem = claim.remainderQty;
    if (demandOf(target, itemType).remainingDemand < rem) return { outcome: 'demandExceeded', currentRemainingDemand: demandOf(target, itemType).remainingDemand };
    const ev = await this._chainedAudit(`CLAIM#${claimId}`, 'REMAINDER_REASSIGNED', actorId, { targetShelterId, remainderQty: rem, childClaimId: childClaim.claimId }, { actorRole, itemType, deltaQty: rem });
    try {
      await this._send(TW({
        TransactItems: [
          { Update: { TableName: TABLE(), Key: { PK: `CLAIM#${claimId}`, SK: 'META' },
            UpdateExpression: 'SET #s = :d, GSI2SK = :g, remainderQty = :z, resolvedVia = :rv, updatedAt = :t REMOVE manualActionRequired, manualActionReason',
            ExpressionAttributeNames: { '#s': 'status' },
            ExpressionAttributeValues: { ':d': 'DELIVERED', ':g': `STATUS#DELIVERED#${claimId}`, ':z': 0, ':rv': 'reassigned', ':t': nowIso(), ':p': 'PARTIALLY_DELIVERED' },
            ConditionExpression: '#s = :p AND remainderQty > :z' } },
          { Put: { TableName: TABLE(), Item: claimItem(childClaim), ConditionExpression: 'attribute_not_exists(PK) AND attribute_not_exists(SK)' } },
          { Update: { TableName: TABLE(), Key: { PK: `SHELTER#${targetShelterId}`, SK: 'META' },
            UpdateExpression: 'SET updatedAt = :t ADD demands.#it.inTransit :rem, demands.#it.remainingDemand :negRem, #v :one',
            ExpressionAttributeValues: { ':rem': rem, ':negRem': -rem, ':one': 1, ':t': nowIso(), ':closed': 'CLOSED' },
            ConditionExpression: 'attribute_exists(PK) AND demands.#it.remainingDemand >= :rem AND (attribute_not_exists(#st) OR #st <> :closed)',
            ExpressionAttributeNames: { '#it': itemType, '#v': 'version', '#st': 'status' } } },
          { Put: { TableName: TABLE(), Item: idemItem(idemKey, hash, 200, responseBody), ConditionExpression: 'attribute_not_exists(PK) AND attribute_not_exists(SK)' } },
          { Put: { TableName: TABLE(), Item: auditItem(`CLAIM#${claimId}`, ev) } },
          headGuard(ev),
        ],
      }));
    } catch (e: any) {
      if (isCancelled(e)) {
        const rep = await this._idemAfterCancel(idemKey, hash);
        if (rep) return rep;
        if (reasonCode(e, 2) === 'ConditionalCheckFailed') {
          const ts = await this.getShelter(targetShelterId);
          if (ts?.status === 'CLOSED') return { outcome: 'targetClosed' };
          return { outcome: 'demandExceeded', currentRemainingDemand: demandOf(ts, itemType).remainingDemand };
        }
        return { outcome: 'notReroutable' };
      }
      if (e?.name === 'TransactionConflictException') return { outcome: 'contention' };
      throw e;
    }
    return { outcome: 'ok', claim: { ...claim, status: 'DELIVERED', remainderQty: 0, resolvedVia: 'reassigned' }, childClaim, responseBody };
  }

  async returnTx({ claimId, idemKey, hash, pin, isCoordinator, actorId, actorRole, responseBody }: any) {
    const prior = await this.getIdem(idemKey);
    if (prior) return prior.requestHash !== hash ? { outcome: 'mismatch', record: prior } : { outcome: 'replay', record: prior };
    const claim = await this.getClaim(claimId);
    if (!claim) return { outcome: 'notFound' };
    if (claim.status !== 'PARTIALLY_DELIVERED' || !(claim.remainderQty > 0)) return { outcome: 'notReroutable' };
    if (!isCoordinator) {
      const hub = await this.getHub(claim.hubId);
      const pinKey = { PK: `HUBPIN#${claim.hubId}#${claim.volunteerId}`, SK: 'META' };
      if (!hub || String(pin) !== String(hub.pickupPin)) {
        const { UpdateCommand } = await this._lib();
        try {
          await this._send(new UpdateCommand({ TableName: TABLE(), Key: pinKey,
            UpdateExpression: 'ADD attempts :one', ConditionExpression: 'attribute_not_exists(attempts) OR attempts < :cap',
            ExpressionAttributeValues: { ':one': 1, ':cap': 10 } }));
          return { outcome: 'pinMismatch' };
        } catch (e: any) {
          if (e?.name === 'ConditionalCheckFailedException') return { outcome: 'pinLocked' };
          throw e;
        }
      }
      try { const { DeleteCommand } = await this._lib(); await this._send(new DeleteCommand({ TableName: TABLE(), Key: pinKey })); } catch { /* best effort */ }
    }
    const rem = claim.remainderQty;
    const itemType = claim.itemType || 'BLANKET';
    const ev = await this._chainedAudit(`CLAIM#${claimId}`, 'REMAINDER_RETURNED_TO_HUB', actorId, { remainderQty: rem }, { actorRole, itemType, deltaQty: rem });
    try {
      await this._send(TW({
        TransactItems: [
          { Update: { TableName: TABLE(), Key: { PK: `CLAIM#${claimId}`, SK: 'META' },
            UpdateExpression: 'SET #s = :d, GSI2SK = :g, remainderQty = :z, resolvedVia = :rv, updatedAt = :t',
            ExpressionAttributeNames: { '#s': 'status' },
            ExpressionAttributeValues: { ':d': 'DELIVERED', ':g': `STATUS#DELIVERED#${claimId}`, ':z': 0, ':rv': 'returned', ':t': nowIso(), ':p': 'PARTIALLY_DELIVERED' },
            ConditionExpression: '#s = :p AND remainderQty > :z' } },
          { Update: { TableName: TABLE(), Key: { PK: `VOLUNTEER#${claim.volunteerId}`, SK: 'PROFILE' },
            UpdateExpression: 'SET updatedAt = :t ADD activeClaimCount :negOne, activeQtyHeld :negRem',
            ExpressionAttributeValues: { ':t': nowIso(), ':negOne': -1, ':negRem': -rem } } },
          { Update: { TableName: TABLE(), Key: { PK: `HUB#${claim.hubId}`, SK: `BUNDLE#${claim.bundleId}` },
            UpdateExpression: 'SET #s = :avail, GSI1PK = :g, updatedAt = :t ADD availableQty :rem, #v :one',
            ExpressionAttributeNames: { '#s': 'status', '#v': 'version' },
            ExpressionAttributeValues: { ':avail': 'AVAILABLE', ':g': 'STATUS#AVAILABLE', ':t': nowIso(), ':rem': rem, ':one': 1 } } },
          { Put: { TableName: TABLE(), Item: idemItem(idemKey, hash, 200, responseBody), ConditionExpression: 'attribute_not_exists(PK) AND attribute_not_exists(SK)' } },
          { Put: { TableName: TABLE(), Item: auditItem(`CLAIM#${claimId}`, ev) } },
          headGuard(ev),
        ],
      }));
    } catch (e: any) {
      if (isCancelled(e)) { const rep = await this._idemAfterCancel(idemKey, hash); if (rep) return rep; return { outcome: 'notReroutable' }; }
      if (e?.name === 'TransactionConflictException') return { outcome: 'contention' };
      throw e;
    }
    return { outcome: 'ok', claim: { ...claim, status: 'DELIVERED', remainderQty: 0, resolvedVia: 'returned' }, responseBody };
  }

  // — dynamic shelter read; condition pins status+shelterId.
  async rollbackClaim(claimId: string) {
    const claim = await this.getClaim(claimId); // ConsistentRead
    if (!claim) return { outcome: 'notFound' };
    if (claim.status !== 'CLAIMED') return { outcome: 'noop', claim };
    const itemType = claim.itemType || 'BLANKET';
    const ev = await this._chainedAudit(`CLAIM#${claimId}`, 'SFN_LEASE_ROLLBACK', 'lease-watchdog', { qty: claim.qty, shelterId: claim.shelterId }, { actorRole: 'SYSTEM', itemType, deltaQty: claim.qty });
    try {
      await this._send(TW({
        TransactItems: [
          { Update: { TableName: TABLE(), Key: { PK: `CLAIM#${claimId}`, SK: 'META' },
            UpdateExpression: 'SET #s = :e, GSI2SK = :g, updatedAt = :t REMOVE manualActionRequired, manualActionReason',
            ExpressionAttributeNames: { '#s': 'status' },
            ExpressionAttributeValues: { ':e': 'EXPIRED', ':g': `STATUS#EXPIRED#${claimId}`, ':t': nowIso(), ':c': 'CLAIMED', ':sh': claim.shelterId, ':now': nowIso() },
            ConditionExpression: '#s = :c AND shelterId = :sh AND (attribute_not_exists(leaseExpiresAt) OR leaseExpiresAt <= :now)' } },
          { Update: { TableName: TABLE(), Key: { PK: `HUB#${claim.hubId}`, SK: `BUNDLE#${claim.bundleId}` },
            UpdateExpression: 'SET #s = :avail, GSI1PK = :g, updatedAt = :t ADD availableQty :qty, #v :one',
            ExpressionAttributeNames: { '#s': 'status', '#v': 'version' },
            ExpressionAttributeValues: { ':avail': 'AVAILABLE', ':g': 'STATUS#AVAILABLE', ':t': nowIso(), ':qty': claim.qty, ':one': 1 } } },
          { Update: { TableName: TABLE(), Key: { PK: `SHELTER#${claim.shelterId}`, SK: 'META' },
            UpdateExpression: 'SET updatedAt = :t ADD demands.#it.inTransit :negQty, demands.#it.remainingDemand :qty, #v :one',
            ExpressionAttributeNames: { '#it': itemType, '#v': 'version' },
            ExpressionAttributeValues: { ':negQty': -claim.qty, ':qty': claim.qty, ':one': 1, ':t': nowIso() } } },
          { Update: { TableName: TABLE(), Key: { PK: `VOLUNTEER#${claim.volunteerId}`, SK: 'PROFILE' },
            UpdateExpression: 'SET updatedAt = :t ADD activeClaimCount :negOne, activeQtyHeld :negQty, expiredCount :one',
            ExpressionAttributeValues: { ':t': nowIso(), ':negOne': -1, ':negQty': -claim.qty, ':one': 1 } } },
          { Put: { TableName: TABLE(), Item: auditItem(`CLAIM#${claimId}`, ev) } },
          headGuard(ev),
        ],
      }));
    } catch (e: any) {
      if (isCancelled(e) || e?.name === 'TransactionConflictException') {
        const fresh = await this.getClaim(claimId);
        if (fresh?.status === 'CLAIMED') return { outcome: 'contention', claim: fresh };
        return { outcome: 'noop', claim: fresh || claim };
      }
      throw e;
    }
    // Best-effort alert record for the coordinator UI (SNS is separate).
    try {
      const { PutCommand } = await this._lib();
      await this._send(new PutCommand({ TableName: TABLE(), Item: {
        PK: `SYSTEM#ALERT#${claimId}`, SK: 'META', entityType: 'Alert', type: 'LEASE_EXPIRED',
        claimId, hubId: claim.hubId, bundleId: claim.bundleId, qty: claim.qty, shelterId: claim.shelterId, at: nowIso(),
        message: `Lease expired for claim ${claimId}; ${claim.qty} items returned to ${claim.hubId} stock.`,
      } }));
    } catch (e: any) { console.error(JSON.stringify({ outcome: 'alert_record_failed', claimId, error: String(e) })); }
    return { outcome: 'rolledBack', claim: { ...claim, status: 'EXPIRED' } };
  }

  //
  async updateShelterTx(id: string, { itemType = 'BLANKET', needed, urgency, expectedVersion, actorId, actorRole }: any) {
    const s = await this.getShelter(id);
    if (!s) return { outcome: 'notFound' };
    if (s.status === 'CLOSED') return { outcome: 'shelterClosed' };
    if (expectedVersion !== undefined && expectedVersion !== null && s.version !== expectedVersion) {
      return { outcome: 'versionConflict', currentVersion: s.version };
    }
    const d = demandOf(s, itemType);
    if (needed !== undefined && needed < d.delivered) return { outcome: 'neededBelowDelivered', delivered: d.delivered };
    const delta = needed !== undefined ? needed - d.needed : 0;
    const names: any = { '#it': itemType, '#v': 'version' };
    const values: any = { ':delta': delta, ':one': 1, ':t': nowIso() };
    const sets = ['updatedAt = :t'];
    if (needed !== undefined) { sets.push('demands.#it.needed = :needed'); values[':needed'] = needed; }
    if (urgency !== undefined) { sets.push('urgency = :urg', 'GSI1PK = :urgPk'); values[':urg'] = urgency; values[':urgPk'] = `URGENCY#${urgency}`; }
    const ev = await this._chainedAudit(`SYSTEM#${id}`, 'SHELTER_DEMAND_UPDATED', actorId || 'unknown', { itemType, needed, urgency, delta }, { actorRole, itemType, entityId: id, deltaQty: delta });
    try {
      await this._send(TW({
        TransactItems: [
          { Update: { TableName: TABLE(), Key: { PK: `SHELTER#${id}`, SK: 'META' },
            UpdateExpression: `SET ${sets.join(', ')} ADD demands.#it.remainingDemand :delta, #v :one`,
            ExpressionAttributeNames: names, ExpressionAttributeValues: { ...values, ':exp': expectedVersion ?? s.version },
            ConditionExpression: 'attribute_exists(PK) AND #v = :exp' } },
          { Put: { TableName: TABLE(), Item: auditItem(`SYSTEM#${id}`, ev) } },
          headGuard(ev),
        ],
      }));
    } catch (e: any) {
      if (isCancelled(e)) return { outcome: 'versionConflict', currentVersion: (await this.getShelter(id))?.version };
      if (e?.name === 'TransactionConflictException') return { outcome: 'contention' };
      throw e;
    }
    const updated = await this.getShelter(id);
    const affectedActiveClaimsCount = (await this.listClaims({ shelterId: id }))
      .filter((c: any) => ['CLAIMED', 'PICKED_UP'].includes(c.status)).length;
    return { outcome: 'ok', shelter: updated, rerouteRecommended: demandOf(updated, itemType).remainingDemand < 0, affectedActiveClaimsCount };
  }
  async updateShelter(id: string, patch: any) {
    const r = await this.updateShelterTx(id, {
      itemType: patch.itemType || 'BLANKET', needed: patch.needed ?? patch.neededBlankets,
      urgency: patch.urgency, expectedVersion: patch.expectedVersion, actorId: patch.actorId, actorRole: patch.actorRole,
    });
    return r.outcome === 'ok' ? r.shelter : null;
  }

  async createBundleTx({ idemKey, hash, bundle, actorId, actorRole, responseBody }: any) {
    const prior = await this.getIdem(idemKey);
    if (prior) return prior.requestHash !== hash ? { outcome: 'mismatch', record: prior } : { outcome: 'replay', record: prior };
    if (!(await this.getHub(bundle.hubId))) return { outcome: 'notFound', what: 'hub' };
    const ev = await this._chainedAudit(`SYSTEM#${bundle.bundleId}`, 'BUNDLE_CREATED', actorId, { bundleId: bundle.bundleId, qty: bundle.totalQty }, { actorRole, itemType: bundle.itemType, entityId: bundle.bundleId, deltaQty: bundle.totalQty });
    try {
      await this._send(TW({
        TransactItems: [
          { Put: { TableName: TABLE(), Item: bundleItem(bundle), ConditionExpression: 'attribute_not_exists(PK)' } },
          { Put: { TableName: TABLE(), Item: idemItem(idemKey, hash, 200, responseBody), ConditionExpression: 'attribute_not_exists(PK) AND attribute_not_exists(SK)' } },
          { Put: { TableName: TABLE(), Item: auditItem(`SYSTEM#${bundle.bundleId}`, ev) } },
          headGuard(ev),
        ],
      }));
    } catch (e: any) {
      if (isCancelled(e)) {
        const rep = await this._idemAfterCancel(idemKey, hash);
        return rep || { outcome: 'exists' };
      }
      if (e?.name === 'TransactionConflictException') return { outcome: 'contention' };
      throw e;
    }
    return { outcome: 'created', bundle };
  }

  async restockTx({ hubId, bundleId, addedQty, idemKey, hash, actorId, actorRole, responseBody }: any) {
    const prior = await this.getIdem(idemKey);
    if (prior) return prior.requestHash !== hash ? { outcome: 'mismatch', record: prior } : { outcome: 'replay', record: prior };
    const b = await this.getBundle(hubId, bundleId);
    if (!b) return { outcome: 'notFound', what: 'bundle' };
    const ev = await this._chainedAudit(`SYSTEM#${bundleId}`, 'BUNDLE_RESTOCKED', actorId, { bundleId, addedQty }, { actorRole, itemType: b.itemType, entityId: bundleId, deltaQty: addedQty });
    try {
      await this._send(TW({
        TransactItems: [
          { Update: { TableName: TABLE(), Key: { PK: `HUB#${hubId}`, SK: `BUNDLE#${bundleId}` },
            UpdateExpression: 'SET #s = :avail, GSI1PK = :g, updatedAt = :t ADD totalQty :added, availableQty :added, #v :one',
            ExpressionAttributeNames: { '#s': 'status', '#v': 'version' },
            ExpressionAttributeValues: { ':avail': 'AVAILABLE', ':g': 'STATUS#AVAILABLE', ':t': nowIso(), ':added': addedQty, ':one': 1 },
            ConditionExpression: 'attribute_exists(PK)' } },
          { Put: { TableName: TABLE(), Item: idemItem(idemKey, hash, 200, responseBody), ConditionExpression: 'attribute_not_exists(PK) AND attribute_not_exists(SK)' } },
          { Put: { TableName: TABLE(), Item: auditItem(`SYSTEM#${bundleId}`, ev) } },
          headGuard(ev),
        ],
      }));
    } catch (e: any) {
      if (isCancelled(e)) {
        const rep = await this._idemAfterCancel(idemKey, hash);
        return rep || { outcome: 'contention' };
      }
      if (e?.name === 'TransactionConflictException') return { outcome: 'contention' };
      throw e;
    }
    return { outcome: 'ok', bundle: await this.getBundle(hubId, bundleId), responseBody };
  }

  async listAudit({ limit = 25, token }: any = {}) {
    const { QueryCommand } = await this._lib();
    const r = await this._send(new QueryCommand({
      TableName: TABLE(), IndexName: 'GSI2', KeyConditionExpression: 'GSI2PK = :pk',
      ExpressionAttributeValues: { ':pk': 'AUDIT#GLOBAL' },
      ScanIndexForward: false, Limit: Math.min(limit, 50),
      ...(token ? { ExclusiveStartKey: cursorKey(token, { index: 'GSI2' }) } : {}),
    }));
    const items = (r.Items || []).map((i: any) => strip(i));
    return { items, nextToken: r.LastEvaluatedKey ? encodeToken(r.LastEvaluatedKey) : null };
  }


  // ---- cancellation, hand-off, DLQ, custody invariant -----------------------
  async cancelTx({ claimId, idemKey, hash, reason, actorId, actorRole, responseBody }: any) {
    const prior = await this.getIdem(idemKey);
    if (prior) return prior.requestHash !== hash ? { outcome: 'mismatch', record: prior } : { outcome: 'replay', record: prior };
    const claim = await this.getClaim(claimId);
    if (!claim) return { outcome: 'notFound' };
    if (claim.status !== 'CLAIMED') return { outcome: 'notClaimed', status: claim.status };
    const itemType = claim.itemType || 'BLANKET';
    const ev = await this._chainedAudit(`CLAIM#${claimId}`, 'CLAIM_CANCELLED_GRACEFULLY', actorId, { reason: reason || '' }, { actorRole, itemType, deltaQty: claim.qty });
    try {
      await this._send(TW({
        TransactItems: [
          { Update: { TableName: TABLE(), Key: { PK: `CLAIM#${claimId}`, SK: 'META' },
            UpdateExpression: 'SET #s = :c, GSI2SK = :g, cancelledAt = :t, cancelReason = :r, updatedAt = :t REMOVE manualActionRequired, manualActionReason',
            ExpressionAttributeNames: { '#s': 'status' },
            ExpressionAttributeValues: { ':c': 'CANCELLED', ':g': `STATUS#CANCELLED#${claimId}`, ':t': nowIso(), ':r': reason || '', ':claimed': 'CLAIMED', ':sh': claim.shelterId },
            ConditionExpression: '#s = :claimed AND shelterId = :sh' } },
          { Update: { TableName: TABLE(), Key: { PK: `HUB#${claim.hubId}`, SK: `BUNDLE#${claim.bundleId}` },
            UpdateExpression: 'SET #s = :avail, GSI1PK = :g, updatedAt = :t ADD availableQty :qty, #v :one',
            ExpressionAttributeNames: { '#s': 'status', '#v': 'version' },
            ExpressionAttributeValues: { ':avail': 'AVAILABLE', ':g': 'STATUS#AVAILABLE', ':t': nowIso(), ':qty': claim.qty, ':one': 1 } } },
          { Update: { TableName: TABLE(), Key: { PK: `SHELTER#${claim.shelterId}`, SK: 'META' },
            UpdateExpression: 'SET updatedAt = :t ADD demands.#it.inTransit :negQty, demands.#it.remainingDemand :qty, #v :one',
            ExpressionAttributeNames: { '#it': itemType, '#v': 'version' },
            ExpressionAttributeValues: { ':negQty': -claim.qty, ':qty': claim.qty, ':one': 1, ':t': nowIso() } } },
          { Update: { TableName: TABLE(), Key: { PK: `VOLUNTEER#${claim.volunteerId}`, SK: 'PROFILE' },
            UpdateExpression: 'SET updatedAt = :t ADD activeClaimCount :negOne, activeQtyHeld :negQty, cancelledCount :one',
            ExpressionAttributeValues: { ':t': nowIso(), ':negOne': -1, ':negQty': -claim.qty, ':one': 1 } } },
          { Put: { TableName: TABLE(), Item: idemItem(idemKey, hash, 200, responseBody), ConditionExpression: 'attribute_not_exists(PK) AND attribute_not_exists(SK)' } },
          { Put: { TableName: TABLE(), Item: auditItem(`CLAIM#${claimId}`, ev) } },
          headGuard(ev),
        ],
      }));
    } catch (e: any) {
      if (isCancelled(e) || e?.name === 'TransactionConflictException') {
        if (isCancelled(e)) { const rep = await this._idemAfterCancel(idemKey, hash); if (rep) return rep; }
        const fresh = await this.getClaim(claimId);
        if (fresh?.status === 'CLAIMED') return { outcome: 'contention' };
        return { outcome: 'notClaimed', status: fresh?.status };
      }
      throw e;
    }
    return { outcome: 'ok', claim: { ...claim, status: 'CANCELLED' }, responseBody };
  }

  async handoffInitiate({ claimId, actorId, actorRole, pinOwner = true }: any) {
    const claim = await this.getClaim(claimId);
    if (!claim) return { outcome: 'notFound' };
    const code = String((await import('node:crypto')).randomInt(100000, 1000000));
    const handoffExpiresAt = new Date(Date.now() + 600000).toISOString();
    const ev = await this._chainedAudit(`CLAIM#${claimId}`, 'CLAIM_HANDOFF_INITIATED', actorId, {}, { actorRole });
    try {
      await this._send(TW({
        TransactItems: [
          { Update: {
            TableName: TABLE(), Key: { PK: `CLAIM#${claimId}`, SK: 'META' },
            UpdateExpression: 'SET handoffCode = :c, handoffExpiresAt = :e, handoffAttempts = :z, updatedAt = :t',
            ExpressionAttributeValues: { ':c': code, ':e': handoffExpiresAt, ':z': 0, ':t': nowIso(), ':p': 'PICKED_UP', ...(pinOwner ? { ':actor': actorId } : {}) },
            ConditionExpression: pinOwner ? '#s = :p AND volunteerId = :actor' : '#s = :p', ExpressionAttributeNames: { '#s': 'status' },
          } },
          { Put: { TableName: TABLE(), Item: auditItem(`CLAIM#${claimId}`, ev) } },
          headGuard(ev),
        ],
      }));
      return { outcome: 'ok', claimId, handoffCode: code, handoffExpiresAt, volunteerId: claim.volunteerId };
    } catch (e: any) {
      if (isCancelled(e) || e?.name === 'TransactionConflictException') return { outcome: 'notPickedUp' };
      throw e;
    }
  }

  async handoffAccept({ claimId, idemKey, hash, code, toVolunteerId, actorRole, responseBody }: any) {
    const prior = await this.getIdem(idemKey);
    if (prior) return prior.requestHash !== hash ? { outcome: 'mismatch', record: prior } : { outcome: 'replay', record: prior };
    const claim = await this.getClaim(claimId);
    if (!claim) return { outcome: 'notFound' };
    if (claim.volunteerId === toVolunteerId) {
      const rep = await this._idemAfterCancel(idemKey, hash);
      return rep || { outcome: 'selfHandoff' };
    }
    if (claim.status !== 'PICKED_UP' || !claim.handoffCode || claim.handoffCode !== String(code) || Date.parse(claim.handoffExpiresAt) <= Date.now()) {
      try {
        const { UpdateCommand } = await this._lib();
        // Atomic increment; invalidate the code once the cap is reached.
        const r2 = await this._send(new UpdateCommand({ TableName: TABLE(), Key: { PK: `CLAIM#${claimId}`, SK: 'META' },
          UpdateExpression: 'ADD handoffAttempts :one', ExpressionAttributeValues: { ':one': 1 }, ReturnValues: 'UPDATED_NEW' }));
        if ((r2.Attributes?.handoffAttempts || 0) >= 10) {
          await this._send(new UpdateCommand({ TableName: TABLE(), Key: { PK: `CLAIM#${claimId}`, SK: 'META' },
            UpdateExpression: 'REMOVE handoffCode, handoffExpiresAt', ConditionExpression: 'attribute_exists(handoffCode)' })).catch(() => null);
        }
      } catch { /* best effort */ }
      return { outcome: 'invalidCode' };
    }
    const to = await this.getQuota(toVolunteerId);
    if (to.activeClaimCount >= 2 || to.activeQtyHeld + claim.qty > 25) {
      return { outcome: 'quotaExceeded', currentActiveClaims: to.activeClaimCount, currentActiveQty: to.activeQtyHeld };
    }
    const fromVolunteerId = claim.volunteerId;
    const ev = await this._chainedAudit(`CLAIM#${claimId}`, 'CLAIM_HANDOFF_COMPLETED', toVolunteerId, { fromVolunteerId, toVolunteerId, qty: claim.qty }, { actorRole, itemType: claim.itemType || 'BLANKET' });
    try {
      await this._send(TW({
        TransactItems: [
          { Update: { TableName: TABLE(), Key: { PK: `CLAIM#${claimId}`, SK: 'META' },
            UpdateExpression: 'SET volunteerId = :to, GSI1PK = :toPk, updatedAt = :t REMOVE handoffCode, handoffExpiresAt ADD handoffCount :one',
            ExpressionAttributeValues: { ':to': toVolunteerId, ':toPk': `VOLUNTEER#${toVolunteerId}`, ':t': nowIso(), ':one': 1, ':code': String(code), ':now': new Date().toISOString(), ':from': fromVolunteerId, ':p': 'PICKED_UP' },
            ConditionExpression: '#s = :p AND handoffCode = :code AND handoffExpiresAt > :now AND volunteerId = :from',
            ExpressionAttributeNames: { '#s': 'status' } } },
          { Update: { TableName: TABLE(), Key: { PK: `VOLUNTEER#${fromVolunteerId}`, SK: 'PROFILE' },
            UpdateExpression: 'SET updatedAt = :t ADD activeClaimCount :negOne, activeQtyHeld :negQty, handoffCount :one',
            ExpressionAttributeValues: { ':t': nowIso(), ':negOne': -1, ':negQty': -claim.qty, ':one': 1 } } },
          { Update: { TableName: TABLE(), Key: { PK: `VOLUNTEER#${toVolunteerId}`, SK: 'PROFILE' },
            UpdateExpression: 'SET updatedAt = :t ADD activeClaimCount :one, activeQtyHeld :qty',
            ExpressionAttributeValues: { ':t': nowIso(), ':one': 1, ':qty': claim.qty, ':maxClaims': 2, ':maxQtyBeforeAdd': 25 - claim.qty, ':maxQty': 25 },
            ConditionExpression: '(attribute_not_exists(activeClaimCount) OR activeClaimCount < :maxClaims) AND (attribute_not_exists(activeQtyHeld) OR activeQtyHeld <= :maxQtyBeforeAdd) AND :qty <= :maxQty' } },
          { Put: { TableName: TABLE(), Item: idemItem(idemKey, hash, 200, responseBody), ConditionExpression: 'attribute_not_exists(PK) AND attribute_not_exists(SK)' } },
          { Put: { TableName: TABLE(), Item: auditItem(`CLAIM#${claimId}`, ev) } },
          headGuard(ev),
        ],
      }));
    } catch (e: any) {
      if (isCancelled(e) || e?.name === 'TransactionConflictException') {
        if (isCancelled(e)) { const rep = await this._idemAfterCancel(idemKey, hash); if (rep) return rep; }
        if (reasonCode(e, 2) === 'ConditionalCheckFailed') {
          const q = await this.getQuota(toVolunteerId);
          return { outcome: 'quotaExceeded', currentActiveClaims: q.activeClaimCount, currentActiveQty: q.activeQtyHeld };
        }
        const fresh = await this.getClaim(claimId);
        if (fresh?.status === 'PICKED_UP' && fresh.handoffCode === String(code) && Date.parse(fresh.handoffExpiresAt) > Date.now()) {
          return { outcome: 'contention' };
        }
        return { outcome: 'invalidCode' };
      }
      throw e;
    }
    return { outcome: 'ok', claim: { ...claim, volunteerId: toVolunteerId, handoffCount: (claim.handoffCount || 0) + 1 }, responseBody };
  }

  // ---- DLQ (SQS in AWS via DLQ_URL; in-memory fallback otherwise) ----------
  dlqFallback: any[] = [];
  async _sqs() {
    if (!process.env.DLQ_URL) return null;
    const { SQSClient } = await import('@aws-sdk/client-sqs');
    return new SQSClient({});
  }
  async dlqPeek() {
    const sqs = await this._sqs();
    if (!sqs) return { depth: this.dlqFallback.length, messages: this.dlqFallback.map((m) => ({ messageId: m.messageId, body: m.body, at: m.at })) };
    const { GetQueueAttributesCommand, ReceiveMessageCommand } = await import('@aws-sdk/client-sqs');
    const url = process.env.DLQ_URL;
    const attrs = await sqs.send(new GetQueueAttributesCommand({ QueueUrl: url, AttributeNames: ['ApproximateNumberOfMessages'] }));
    const depth = Number(attrs.Attributes?.ApproximateNumberOfMessages || 0);
    const recv = await sqs.send(new ReceiveMessageCommand({ QueueUrl: url, MaxNumberOfMessages: 10, VisibilityTimeout: 1 }));
    return { depth, messages: (recv.Messages || []).map((m: any) => ({ messageId: m.MessageId, body: m.Body, at: null })) };
  }
  async dlqInjectFault({ payload }: any = {}) {
    const body = JSON.stringify(payload || { Records: [{ eventName: 'INSERT', dynamodb: { NewImage: { PK: { S: 'CLAIM#SYNTHETIC' }, SK: { S: 'META' }, entityType: { S: 'Claim' }, claimId: { S: 'CLM-SYNTHETIC-FAULT' } } } }] });
    const sqs = await this._sqs();
    if (!sqs) {
      const messageId = `dlq-${Date.now().toString(36)}-${Math.floor(Math.random() * 1e4)}`;
      this.dlqFallback.push({ messageId, body: JSON.parse(body), at: nowIso() });
      return { messageId, depth: this.dlqFallback.length };
    }
    const { SendMessageCommand } = await import('@aws-sdk/client-sqs');
    const r = await sqs.send(new SendMessageCommand({ QueueUrl: process.env.DLQ_URL, MessageBody: body }));
    return { messageId: r.MessageId, depth: null };
  }
  async _replayAudit(messageId: string, claimId: string | null, result: string, actorId: string, actorRole: string) {
    const ev = await this._chainedAudit(`SYSTEM#${messageId}`, 'DLQ_MESSAGE_REPLAYED', actorId, { messageId, claimId, result }, { actorRole, entityId: messageId });
    await this._send(TW({ TransactItems: [
      { Put: { TableName: TABLE(), Item: auditItem(`SYSTEM#${messageId}`, ev) } },
      headGuard(ev),
    ] }));
  }
  // Re-arm a lost lease timer. Execution names are unique for 90 days even
  // after the execution closes, so a failed watchdog gets a fresh suffixed name.
  async reenqueueLease(claim: any) {
    const smArn = process.env.LEASE_WATCHDOG_ARN;
    if (!smArn) return 'no_watchdog_configured';
    const { SFNClient, StartExecutionCommand, DescribeExecutionCommand } = await import('@aws-sdk/client-sfn');
    const sfn = new SFNClient({});
    for (const execArn of [claim.sfnExecutionArn, `${smArn.replace(':stateMachine:', ':execution:')}:${claim.claimId}`].filter(Boolean)) {
      try {
        const d = await sfn.send(new DescribeExecutionCommand({ executionArn: execArn }));
        if (d.status === 'RUNNING') return 'timerAlreadyArmed';
      } catch { /* try the next candidate */ }
    }
    // Deterministic name: a second re-arm attempt is idempotent (AlreadyExists).
    let started: any;
    try {
      started = await sfn.send(new StartExecutionCommand({
        stateMachineArn: smArn,
        name: `${claim.claimId}-rearm-${Math.floor(Date.now() / 1000)}`,
        input: JSON.stringify({ claimId: claim.claimId, checkAt: ceilToSecondIso(claim.leaseExpiresAt), loopCount: 0 }),
      }));
    } catch (e: any) {
      if (e?.name === 'ExecutionAlreadyExists') {
        // A closed re-arm execution with this name: keep the message rather
        // than pretending the timer is armed.
        return 'timerRearmAmbiguous';
      }
      throw e;
    }
    // Persist the new execution ARN so a later pickup/cancel stops THIS one.
    try {
      const { UpdateCommand } = await this._lib();
      await this._send(new UpdateCommand({ TableName: TABLE(), Key: { PK: `CLAIM#${claim.claimId}`, SK: 'META' },
        UpdateExpression: 'SET sfnExecutionArn = :a', ExpressionAttributeValues: { ':a': started.executionArn } }));
    } catch (e: any) {
      console.error(JSON.stringify({ outcome: 'rearm_arn_persist_failed', claimId: claim.claimId, error: String(e) }));
      return 'timerRearmUnpersisted'; // keep the message: the new execution is untracked
    }
    return 'timerRearmed';
  }
  // One DLQ message: re-arm a live lease timer, roll back a dead claim, or
  // keep the message when neither is safe (never silently drop a timer).
  async _resolveDlqMessage(claimId: string | null, body?: any) {
    if (!claimId) return { result: 'unparseable', deletable: false };
    // A failed SNS alert is the reason the message exists: retry the publish
    // before deleting, otherwise the page is lost forever.
    let parsed: any = body;
    if (typeof body === 'string') { try { parsed = JSON.parse(body); } catch { parsed = null; } }
    if (parsed?.reason === 'SNS_PUBLISH_FAILED' && parsed?.claimId) {
      try {
        const topic = process.env.SNS_TOPIC_ARN;
        if (!topic) return { result: 'alertRepublishUnavailable', deletable: false };
        const { SNSClient, PublishCommand } = await import('@aws-sdk/client-sns');
        await new SNSClient({}).send(new PublishCommand({
          TopicArn: topic,
          Subject: `Garmahat lease expired: ${parsed.claimId}`,
          Message: `Lease expired for claim ${parsed.claimId}; stock was returned. (Alert retried from the DLQ.)`,
        }));
        return { result: 'alertRepublished', deletable: true };
      } catch (e: any) {
        console.error(JSON.stringify({ outcome: 'alert_republish_failed', claimId: parsed.claimId, error: String(e) }));
        return { result: 'alertRepublishFailed', deletable: false };
      }
    }
    const claim = await this.getClaim(claimId);
    if (claim && claim.status === 'CLAIMED' && claim.leaseExpiresAt > nowIso()) {
      const rearmed = await this.reenqueueLease(claim);
      return { result: rearmed, deletable: ['timerRearmed', 'timerAlreadyArmed'].includes(rearmed) };
    }
    const r = await this.rollbackClaim(claimId);
    return { result: r.outcome, deletable: ['rolledBack', 'noop', 'notFound'].includes(r.outcome) };
  }
  async dlqReplay({ messageId, replayAll, actorId, actorRole }: any) {
    if (!replayAll && !messageId) return { outcome: 'notFound', replayed: 0, results: [], reason: 'messageId or replayAll is required' };
    const parseClaimId = (body: any): string | null => {
      try {
        const b = typeof body === 'string' ? JSON.parse(body) : body;
        const rec = b?.Records?.[0];
        return rec?.dynamodb?.NewImage?.claimId?.S || rec?.dynamodb?.NewImage?.claimId || b?.claimId || null;
      } catch { return null; }
    };
    const results: any[] = [];
    const sqs = await this._sqs();
    if (!sqs) {
      const targets = replayAll ? [...this.dlqFallback] : this.dlqFallback.filter((m) => m.messageId === messageId);
      if (!targets.length) return { outcome: 'notFound', replayed: 0 };
      for (const m of targets) {
        const claimId = parseClaimId(m.body);
        const { result, deletable } = await this._resolveDlqMessage(claimId, m.Body);
        if (!deletable) { results.push({ messageId: m.messageId, claimId, result, deleted: false }); continue; }
        this.dlqFallback = this.dlqFallback.filter((x) => x.messageId !== m.messageId);
        await this._replayAudit(m.messageId, claimId, result, actorId, actorRole);
        results.push({ messageId: m.messageId, claimId, result, deleted: true });
      }
      return { outcome: 'ok', replayed: results.filter((r) => r.deleted).length, results };
    }
    const { ReceiveMessageCommand, DeleteMessageCommand, ChangeMessageVisibilityCommand } = await import('@aws-sdk/client-sqs');
    const url = process.env.DLQ_URL;
    const recv = await sqs.send(new ReceiveMessageCommand({ QueueUrl: url, MaxNumberOfMessages: replayAll ? 10 : 10, VisibilityTimeout: 30 }));
    for (const m of recv.Messages || []) {
      if (!replayAll && messageId && m.MessageId !== messageId) {
        // Don't hide unrelated messages while looking for the requested one.
        await sqs.send(new ChangeMessageVisibilityCommand({ QueueUrl: url, ReceiptHandle: m.ReceiptHandle, VisibilityTimeout: 0 })).catch(() => null);
        continue;
      }
      const claimId = parseClaimId(m.Body);
      const { result, deletable } = await this._resolveDlqMessage(claimId, m.Body);
      if (!deletable) {
        await sqs.send(new ChangeMessageVisibilityCommand({ QueueUrl: url, ReceiptHandle: m.ReceiptHandle, VisibilityTimeout: 0 })).catch(() => null);
        results.push({ messageId: m.MessageId, claimId, result, deleted: false });
        continue;
      }
      await sqs.send(new DeleteMessageCommand({ QueueUrl: url, ReceiptHandle: m.ReceiptHandle }));
      await this._replayAudit(m.MessageId as string, claimId, result, actorId, actorRole);
      results.push({ messageId: m.MessageId, claimId, result, deleted: true });
    }
    return { outcome: 'ok', replayed: results.filter((r) => r.deleted).length, results };
  }


  //
  async extendTx({ claimId, idemKey, hash, actorId, actorRole, responseBody }: any) {
    const prior = await this.getIdem(idemKey);
    if (prior) return prior.requestHash !== hash ? { outcome: 'mismatch', record: prior } : { outcome: 'replay', record: prior };
    const claim = await this.getClaim(claimId);
    if (!claim) return { outcome: 'notFound' };
    if (claim.status !== 'CLAIMED') return { outcome: 'notClaimed', status: claim.status };
    if (!claim.leaseExpiresAt || claim.leaseExpiresAt <= nowIso()) return { outcome: 'expired' };
    if ((claim.extensionCount || 0) >= 1) return { outcome: 'limitReached' };
    const secs = claim.demoMode ? Number(process.env.DEMO_EXTENSION_SECONDS || 15) : 900;
    const newExp = new Date(Date.parse(claim.leaseExpiresAt) + secs * 1000).toISOString();
    const ev = await this._chainedAudit(`CLAIM#${claimId}`, 'LEASE_EXTENDED', actorId, { extensionSeconds: secs }, { actorRole, itemType: claim.itemType || 'BLANKET' });
    responseBody.leaseExpiresAt = newExp;
    responseBody.extensionCount = (claim.extensionCount || 0) + 1;
    try {
      await this._send(TW({
        TransactItems: [
          { Update: { TableName: TABLE(), Key: { PK: `CLAIM#${claimId}`, SK: 'META' },
            UpdateExpression: 'SET leaseExpiresAt = :newExp, updatedAt = :t ADD extensionCount :one',
            ExpressionAttributeNames: { '#s': 'status' },
            ExpressionAttributeValues: { ':newExp': newExp, ':t': nowIso(), ':one': 1, ':claimed': 'CLAIMED', ':now': nowIso(), ':maxExt': 1 },
            ConditionExpression: '#s = :claimed AND leaseExpiresAt > :now AND (attribute_not_exists(extensionCount) OR extensionCount < :maxExt)' } },
          { Put: { TableName: TABLE(), Item: idemItem(idemKey, hash, 200, responseBody), ConditionExpression: 'attribute_not_exists(PK) AND attribute_not_exists(SK)' } },
          { Put: { TableName: TABLE(), Item: auditItem(`CLAIM#${claimId}`, ev) } },
          headGuard(ev),
        ],
      }));
    } catch (e: any) {
      if (isCancelled(e)) {
        const rep = await this._idemAfterCancel(idemKey, hash);
        if (rep) return rep;
      }
      if (isCancelled(e) || e?.name === 'TransactionConflictException') {
        const fresh = await this.getClaim(claimId);
        if ((fresh?.extensionCount || 0) >= 1) return { outcome: 'limitReached' };
        if (fresh?.status !== 'CLAIMED') return { outcome: 'notClaimed', status: fresh?.status };
        if (fresh.leaseExpiresAt > nowIso()) return { outcome: 'contention' };
        return { outcome: 'expired' };
      }
      throw e;
    }
    responseBody.leaseExpiresAt = newExp;
    responseBody.extensionCount = (claim.extensionCount || 0) + 1;
    return { outcome: 'ok', claim: { ...claim, leaseExpiresAt: newExp, extensionCount: (claim.extensionCount || 0) + 1 }, responseBody };
  }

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

  //
  async dispatchTransferTx({ idemKey, hash, transfer, actorId, actorRole, responseBody }: any) {
    const prior = await this.getIdem(idemKey);
    if (prior) return prior.requestHash !== hash ? { outcome: 'mismatch', record: prior } : { outcome: 'replay', record: prior };
    const b = await this.getBundle(transfer.sourceHubId, transfer.sourceBundleId);
    if (!b) return { outcome: 'notFound', what: 'sourceBundle' };
    const ev = await this._chainedAudit(`TRANSFER#${transfer.transferId}`, 'TRANSFER_DISPATCHED', actorId, { qty: transfer.qty }, { actorRole, itemType: transfer.itemType, entityId: transfer.transferId, deltaQty: transfer.qty });
    const stored = { ...transfer, status: 'IN_TRANSIT', completedAt: null, cancelledAt: null, createdAt: nowIso() };
    try {
      await this._send(TW({
        TransactItems: [
          { Update: { TableName: TABLE(), Key: { PK: `HUB#${transfer.sourceHubId}`, SK: `BUNDLE#${transfer.sourceBundleId}` },
            UpdateExpression: 'SET updatedAt = :t, #st = :st, GSI1PK = :g ADD availableQty :negQty, #v :one',
            ExpressionAttributeNames: { '#v': 'version', '#st': 'status' },
            ExpressionAttributeValues: { ':t': nowIso(), ':negQty': -transfer.qty, ':one': 1, ':qty': transfer.qty, ':it': transfer.itemType,
              ':st': b.availableQty - transfer.qty > 0 ? 'AVAILABLE' : 'DEPLETED', ':g': `STATUS#${b.availableQty - transfer.qty > 0 ? 'AVAILABLE' : 'DEPLETED'}` },
            ConditionExpression: 'availableQty >= :qty AND itemType = :it' } },
          { Put: { TableName: TABLE(), Item: transferItem(stored), ConditionExpression: 'attribute_not_exists(PK)' } },
          { Put: { TableName: TABLE(), Item: idemItem(idemKey, hash, 200, responseBody), ConditionExpression: 'attribute_not_exists(PK) AND attribute_not_exists(SK)' } },
          { Put: { TableName: TABLE(), Item: auditItem(`TRANSFER#${transfer.transferId}`, ev) } },
          headGuard(ev),
        ],
      }));
    } catch (e: any) {
      if (isCancelled(e)) {
        const rep = await this._idemAfterCancel(idemKey, hash);
        if (rep) return rep;
        if (reasonCode(e, 0) === 'ConditionalCheckFailed') {
          const fresh = await this.getBundle(transfer.sourceHubId, transfer.sourceBundleId);
          return fresh && fresh.availableQty >= transfer.qty && (fresh.itemType || 'BLANKET') === transfer.itemType
            ? { outcome: 'contention' } : { outcome: 'insufficient' };
        }
        return { outcome: 'contention' };
      }
      if (e?.name === 'TransactionConflictException') return { outcome: 'contention' };
      throw e;
    }
    await this._reconcileBundleStatus(transfer.sourceHubId, transfer.sourceBundleId);
    return { outcome: 'created', transfer: stored };
  }
  async receiveTransferTx({ transferId, idemKey, hash, actorId, actorRole, responseBody }: any) {
    const prior = await this.getIdem(idemKey);
    if (prior) return prior.requestHash !== hash ? { outcome: 'mismatch', record: prior } : { outcome: 'replay', record: prior };
    const tr = await this.getTransfer(transferId);
    if (!tr) return { outcome: 'notFound' };
    if (tr.status !== 'IN_TRANSIT') return { outcome: 'notInTransit', status: tr.status };
    if (tr.targetBundleId === 'NEW' && !(await this.getHub(tr.targetHubId))) return { outcome: 'targetHubMissing' };
    const target = tr.targetBundleId === 'NEW' ? null : await this.getBundle(tr.targetHubId, tr.targetBundleId);
    if (!target && tr.targetBundleId !== 'NEW') return { outcome: 'targetMissing', targetHubId: tr.targetHubId, targetBundleId: tr.targetBundleId };
    if (target && (target.itemType || 'BLANKET') !== tr.itemType) return { outcome: 'targetMismatch' };
    const ev = await this._chainedAudit(`TRANSFER#${transferId}`, 'TRANSFER_RECEIVED', actorId, { qty: tr.qty }, { actorRole, itemType: tr.itemType, entityId: transferId, deltaQty: tr.qty });
    const targetBundleId = target ? tr.targetBundleId : `BND-${Date.now().toString(36).toUpperCase()}-${Math.floor(Math.random() * 1e6).toString(36).toUpperCase()}`;
    const completedAt = nowIso();
    const finalBody = { ...tr, status: 'COMPLETED', targetBundleId, completedAt };
    const items: any[] = [
      { Update: { TableName: TABLE(), Key: { PK: `TRANSFER#${transferId}`, SK: 'META' },
        UpdateExpression: 'SET #s = :completed, GSI2PK = :g, completedAt = :t, targetBundleId = :tb',
        ExpressionAttributeNames: { '#s': 'status' },
        ExpressionAttributeValues: { ':completed': 'COMPLETED', ':g': 'TRANSFER_STATUS#COMPLETED', ':t': nowIso(), ':tb': targetBundleId, ':inTransit': 'IN_TRANSIT' },
        ConditionExpression: '#s = :inTransit' } },
      { Update: { TableName: TABLE(), Key: { PK: `HUB#${tr.sourceHubId}`, SK: `BUNDLE#${tr.sourceBundleId}` },
        UpdateExpression: 'SET updatedAt = :t ADD totalQty :negQty, #v :one',
        ExpressionAttributeNames: { '#v': 'version' },
        ExpressionAttributeValues: { ':t': nowIso(), ':negQty': -tr.qty, ':one': 1, ':qty': tr.qty },
        ConditionExpression: 'attribute_exists(PK) AND totalQty >= :qty' } },
      ...(target ? [{ Update: { TableName: TABLE(), Key: { PK: `HUB#${tr.targetHubId}`, SK: `BUNDLE#${tr.targetBundleId}` },
        UpdateExpression: 'SET #s = :avail, GSI1PK = :g, updatedAt = :t ADD totalQty :qty, availableQty :qty, #v :one',
        ExpressionAttributeNames: { '#s': 'status', '#v': 'version' },
        ExpressionAttributeValues: { ':avail': 'AVAILABLE', ':g': 'STATUS#AVAILABLE', ':t': nowIso(), ':qty': tr.qty, ':one': 1, ':it': tr.itemType },
        ConditionExpression: 'attribute_exists(PK) AND itemType = :it' } }]
        : [{ Put: { TableName: TABLE(), Item: bundleItem({ hubId: tr.targetHubId, bundleId: targetBundleId, itemType: tr.itemType, sizeMix: null, totalQty: tr.qty, availableQty: tr.qty, version: 0, status: 'AVAILABLE', updatedAt: nowIso() }), ConditionExpression: 'attribute_not_exists(PK)' } }]),
      { Put: { TableName: TABLE(), Item: idemItem(idemKey, hash, 200, finalBody), ConditionExpression: 'attribute_not_exists(PK) AND attribute_not_exists(SK)' } },
      { Put: { TableName: TABLE(), Item: auditItem(`TRANSFER#${transferId}`, ev) } },
      headGuard(ev),
    ];
    for (let attempt = 0; ; attempt++) {
      try {
        await this._send(TW({ TransactItems: items }));
        break;
      } catch (e: any) {
        if ((e?.name === 'TransactionConflictException' || (isCancelled(e) && (e.CancellationReasons || []).some((r: any) => r.Code === 'TransactionConflict'))) && attempt < 2) {
          await new Promise((r) => setTimeout(r, 40 + Math.random() * 80));
          continue;
        }
        if (isCancelled(e)) {
          const rep = await this._idemAfterCancel(idemKey, hash);
          if (rep) return rep;
          if (reasonCode(e, 1) === 'ConditionalCheckFailed') return { outcome: 'insufficientTotal' };
          if (reasonCode(e, 2) === 'ConditionalCheckFailed') return { outcome: 'targetMismatch' };
          const fresh = await this.getTransfer(transferId);
          if (fresh?.status === 'IN_TRANSIT') return { outcome: 'contention' };
          return { outcome: 'notInTransit', status: fresh?.status };
        }
        throw e;
      }
    }
    return { outcome: 'ok', transfer: finalBody };
  }
  async cancelTransferTx({ transferId, idemKey, hash, actorId, actorRole, responseBody }: any) {
    const prior = await this.getIdem(idemKey);
    if (prior) return prior.requestHash !== hash ? { outcome: 'mismatch', record: prior } : { outcome: 'replay', record: prior };
    const tr = await this.getTransfer(transferId);
    if (!tr) return { outcome: 'notFound' };
    if (tr.status !== 'IN_TRANSIT') return { outcome: 'notInTransit', status: tr.status };
    const ev = await this._chainedAudit(`TRANSFER#${transferId}`, 'TRANSFER_CANCELLED', actorId, { qty: tr.qty }, { actorRole, itemType: tr.itemType, entityId: transferId, deltaQty: tr.qty });
    try {
      await this._send(TW({
        TransactItems: [
          { Update: { TableName: TABLE(), Key: { PK: `TRANSFER#${transferId}`, SK: 'META' },
            UpdateExpression: 'SET #s = :c, GSI2PK = :g, cancelledAt = :t',
            ExpressionAttributeNames: { '#s': 'status' },
            ExpressionAttributeValues: { ':c': 'CANCELLED', ':g': 'TRANSFER_STATUS#CANCELLED', ':t': nowIso(), ':inTransit': 'IN_TRANSIT' },
            ConditionExpression: '#s = :inTransit' } },
          { Update: { TableName: TABLE(), Key: { PK: `HUB#${tr.sourceHubId}`, SK: `BUNDLE#${tr.sourceBundleId}` },
            UpdateExpression: 'SET updatedAt = :t, #st = :st, GSI1PK = :g ADD availableQty :qty, #v :one',
            ExpressionAttributeNames: { '#v': 'version', '#st': 'status' },
            ExpressionAttributeValues: { ':t': nowIso(), ':qty': tr.qty, ':one': 1, ':st': 'AVAILABLE', ':g': 'STATUS#AVAILABLE' } } },
          { Put: { TableName: TABLE(), Item: idemItem(idemKey, hash, 200, { ...tr, status: 'CANCELLED', cancelledAt: nowIso() }), ConditionExpression: 'attribute_not_exists(PK) AND attribute_not_exists(SK)' } },
          { Put: { TableName: TABLE(), Item: auditItem(`TRANSFER#${transferId}`, ev) } },
          headGuard(ev),
        ],
      }));
    } catch (e: any) {
      if (isCancelled(e)) {
        const rep = await this._idemAfterCancel(idemKey, hash);
        if (rep) return rep;
        return { outcome: 'notInTransit', status: (await this.getTransfer(transferId))?.status };
      }
      if (e?.name === 'TransactionConflictException') return { outcome: 'contention' };
      throw e;
    }
    return { outcome: 'ok', transfer: { ...tr, status: 'CANCELLED' } };
  }
  async getTransfer(id: string) {
    const { GetCommand } = await this._lib();
    const r = await this._send(new GetCommand({ TableName: TABLE(), Key: { PK: `TRANSFER#${id}`, SK: 'META' }, ConsistentRead: true }));
    return r.Item ? strip(r.Item) : null;
  }
  async listTransfers({ status }: any = {}) {
    const { QueryCommand } = await this._lib();
    const base: any = status
      ? { TableName: TABLE(), IndexName: 'GSI2', KeyConditionExpression: 'GSI2PK = :pk', ExpressionAttributeValues: { ':pk': `TRANSFER_STATUS#${status}` } }
      : { TableName: TABLE(), IndexName: 'GSI1', KeyConditionExpression: 'GSI1PK = :pk', ExpressionAttributeValues: { ':pk': 'ENTITY#TRANSFER' } };
    const items = await this._collect((k) => this._send(new QueryCommand({ ...base, ExclusiveStartKey: k })));
    return items.map((i: any) => strip(i)).sort((a: any, b: any) => String(b.createdAt).localeCompare(String(a.createdAt)));
  }

  //
  async closeShelterTx({ shelterId, idemKey, hash, reason, expectedVersion, autoReroute, actorId, actorRole }: any) {
    const prior = await this.getIdem(idemKey);
    if (prior) {
      if (prior.requestHash !== hash) return { outcome: 'mismatch', record: prior };
      // Phase 1 may have committed while the reroute saga never finished: a
      // bare "CLOSED" replay would claim success it cannot prove.
      if (!prior.responseBody?.summary) return { outcome: 'sagaIncomplete', record: prior };
      return { outcome: 'replay', record: prior };
    }
    const s = await this.getShelter(shelterId);
    if (!s) return { outcome: 'notFound' };
    if (expectedVersion !== undefined && expectedVersion !== null && s.version !== expectedVersion) return { outcome: 'versionConflict', currentVersion: s.version };
    if (s.status === 'CLOSED') return { outcome: 'alreadyClosed' };
    const preCloseNeeded: any = {};
    for (const it of ITEM_TYPES) preCloseNeeded[it] = demandOf(s, it).needed;
    const responseBody = { shelterId, status: 'CLOSED' };
    const ev = await this._chainedAudit(`SYSTEM#${shelterId}`, 'SHELTER_CLOSED_EMERGENCY', actorId, { reason: reason || '' }, { actorRole, entityId: shelterId });
    try {
      await this._send(TW({
        TransactItems: [
          { Update: { TableName: TABLE(), Key: { PK: `SHELTER#${shelterId}`, SK: 'META' },
            UpdateExpression: `SET #status = :closed, closedReason = :reason, closedAt = :t, preCloseNeeded = :prev, ${Object.keys(s.demands || {}).filter((k) => ITEM_TYPES.includes(k)).map((k) => `demands.${k}.remainingDemand = :zero`).map((x) => `${x}, `).join('')}updatedAt = :t ADD #v :one`,
            ExpressionAttributeNames: { '#status': 'status', '#v': 'version' },
            ExpressionAttributeValues: { ':closed': 'CLOSED', ':reason': reason || '', ':t': nowIso(), ':prev': preCloseNeeded, ':zero': 0, ':one': 1, ':expVer': expectedVersion ?? s.version },
            ConditionExpression: '#v = :expVer AND (attribute_not_exists(#status) OR #status <> :closed)' } },
          { Put: { TableName: TABLE(), Item: idemItem(idemKey, hash, 200, responseBody), ConditionExpression: 'attribute_not_exists(PK) AND attribute_not_exists(SK)' } },
          { Put: { TableName: TABLE(), Item: auditItem(`SYSTEM#${shelterId}`, ev) } },
          headGuard(ev),
        ],
      }));
    } catch (e: any) {
      if (isCancelled(e) || e?.name === 'TransactionConflictException') {
        if (isCancelled(e)) {
          const rep = await this._idemAfterCancel(idemKey, hash);
          if (rep) {
            // Same-key race: a phase-1-only body is not a success replay.
            if (rep.outcome === 'replay' && !rep.record?.responseBody?.summary) return { outcome: 'sagaIncomplete', record: rep.record };
            return rep;
          }
        }
        const fresh = await this.getShelter(shelterId);
        if (fresh?.status === 'CLOSED') return { outcome: 'alreadyClosed' };
        return { outcome: 'versionConflict', currentVersion: fresh?.version };
      }
      throw e;
    }
    const results: any[] = [];
    // Strongly consistent active set: GSI2 is fast but eventually consistent,
    // so union it with a consistent base-table scan filtered by shelterId.
    const activeMap = new Map<string, any>();
    for (const c of await this.listClaims({ shelterId })) {
      if (['CLAIMED', 'PICKED_UP'].includes(c.status)) activeMap.set(c.claimId, c);
    }
    {
      const { ScanCommand } = await this._lib();
      let sk: any = undefined;
      do {
        const r = await this._send(new ScanCommand({ TableName: TABLE(), FilterExpression: 'entityType = :t AND shelterId = :sid AND (#s = :c1 OR #s = :c2)',
          ExpressionAttributeValues: { ':t': 'Claim', ':sid': shelterId, ':c1': 'CLAIMED', ':c2': 'PICKED_UP' },
          ExpressionAttributeNames: { '#s': 'status' }, ConsistentRead: true, ExclusiveStartKey: sk }));
        for (const i of r.Items || []) activeMap.set(i.claimId, strip(i));
        sk = r.LastEvaluatedKey;
      } while (sk);
    }
    // Re-read every candidate consistently: a stale GSI2 image can list a
    // claim that already moved to another shelter.
    const active: any[] = [];
    for (const c of activeMap.values()) {
      const fresh = await this.getClaim(c.claimId);
      if (fresh && fresh.shelterId === shelterId && ['CLAIMED', 'PICKED_UP'].includes(fresh.status)) active.push(fresh);
    }
    const markManual = async (claimId: string, reason: string): Promise<boolean> => {
      const { UpdateCommand } = await this._lib();
      for (let attempt = 0; attempt < 3; attempt++) {
        try {
          await this._send(new UpdateCommand({ TableName: TABLE(), Key: { PK: `CLAIM#${claimId}`, SK: 'META' },
            UpdateExpression: 'SET manualActionRequired = :m, manualActionReason = :r, updatedAt = :t',
            ExpressionAttributeValues: { ':m': true, ':r': reason, ':t': nowIso(), ':c1': 'CLAIMED', ':c2': 'PICKED_UP' },
            ConditionExpression: '#status IN (:c1, :c2)', ExpressionAttributeNames: { '#status': 'status' } }));
          return true;
        } catch (e: any) {
          if (e?.name === 'ConditionalCheckFailedException') return false; // already resolved
          await new Promise((res) => setTimeout(res, 40 * 2 ** attempt + Math.random() * 40));
        }
      }
      return false;
    };
    try {
      if (autoReroute) {
        const surge = !!(await this.getConfig()).surgeMode;
        for (const c of active) {
          const itemType = c.itemType || 'BLANKET';
          const cand = (await this.listShelters())
            .filter((x: any) => x.status !== 'CLOSED' && x.shelterId !== shelterId && demandOf(x, itemType).remainingDemand >= c.qty)
            .filter((x: any) => !surge || ['HIGH', 'CRITICAL'].includes(x.urgency))
            .sort((a: any, b: any) => (URGENCY_RANK[b.urgency] - URGENCY_RANK[a.urgency]) || (demandOf(b, itemType).remainingDemand - demandOf(a, itemType).remainingDemand));
          let done = false;
          for (const target of cand) { // try every candidate, not just the first
            const srcClosed = (await this.getShelter(shelterId))?.status === 'CLOSED';
            let rr: any = await this.rerouteTx({ claimId: c.claimId, targetShelterId: target.shelterId, idemKey: newEventId(), hash: `saga-${c.claimId}-${target.shelterId}`, actorId, actorRole, responseBody: { claimId: c.claimId, shelterId: target.shelterId }, fromClosed: srcClosed, closedShelterId: shelterId });
            if (rr.outcome === 'sourceReopened') {
              // Shelter was reopened mid-saga: normal reroute semantics restore demand.
              rr = await this.rerouteTx({ claimId: c.claimId, targetShelterId: target.shelterId, idemKey: newEventId(), hash: `saga-${c.claimId}-${target.shelterId}-open`, actorId, actorRole, responseBody: { claimId: c.claimId, shelterId: target.shelterId }, fromClosed: false });
            }
            if (rr.outcome === 'contention') { // transient: one retry before giving up on this target
              rr = await this.rerouteTx({ claimId: c.claimId, targetShelterId: target.shelterId, idemKey: newEventId(), hash: `saga-${c.claimId}-${target.shelterId}-r`, actorId, actorRole, responseBody: { claimId: c.claimId, shelterId: target.shelterId }, fromClosed: false });
            }
            if (rr.outcome === 'ok') { results.push({ claimId: c.claimId, outcome: 'REROUTED', targetShelterId: target.shelterId }); done = true; break; }
          }
          if (!done) {
            const reason = cand.length ? 'SHELTER_CLOSED_REROUTE_FAILED' : 'SHELTER_CLOSED_NO_CAPACITY';
            const flagged = await markManual(c.claimId, reason);
            results.push(flagged
              ? { claimId: c.claimId, outcome: 'NEEDS_MANUAL_ACTION', reason }
              : { claimId: c.claimId, outcome: 'MANUAL_FLAG_WRITE_FAILED', reason });
          }
        }
      } else {
        for (const c of active) {
          const flagged = await markManual(c.claimId, 'SHELTER_CLOSED_AUTOREROUTE_DISABLED');
          results.push({ claimId: c.claimId, outcome: flagged ? 'NEEDS_MANUAL_ACTION' : 'MANUAL_FLAG_WRITE_FAILED', reason: 'SHELTER_CLOSED_AUTOREROUTE_DISABLED' });
        }
      }
    } catch (e: any) {
      // Phase-2 failure must not strand claims silently.
      for (const c of active) {
        if (results.some((r) => r.claimId === c.claimId)) continue;
        const flagged = await markManual(c.claimId, 'SHELTER_CLOSED_REROUTE_FAILED');
        results.push({ claimId: c.claimId, outcome: flagged ? 'NEEDS_MANUAL_ACTION' : 'MANUAL_FLAG_WRITE_FAILED', reason: 'SHELTER_CLOSED_REROUTE_FAILED' });
      }
      console.error(JSON.stringify({ outcome: 'saga_phase2_error', shelterId, error: String(e) }));
    }
    const closed = await this.getShelter(shelterId);
    const summary = { totalAffected: active.length, rerouted: results.filter((r) => r.outcome === 'REROUTED').length, needsManualAction: results.filter((r) => r.outcome === 'NEEDS_MANUAL_ACTION').length, flagWriteFailed: results.filter((r) => r.outcome === 'MANUAL_FLAG_WRITE_FAILED').length };
    // Persist the truthful final report on the idempotency record so a replay
    // returns it (and never claims success for an unfinished saga).
    try {
      const { PutCommand } = await this._lib();
      await this._send(new PutCommand({ TableName: TABLE(), Item: idemItem(idemKey, hash, 200, { shelterId, status: closed?.status || 'CLOSED', summary, results }) }));
    } catch { /* report persistence is best effort */ }
    return { outcome: 'ok', shelter: closed, summary, results };
  }
  async reopenShelterTx({ shelterId, idemKey, hash, expectedVersion, actorId, actorRole }: any) {
    const prior = await this.getIdem(idemKey);
    if (prior) return prior.requestHash !== hash ? { outcome: 'mismatch', record: prior } : { outcome: 'replay', record: prior };
    const s = await this.getShelter(shelterId);
    if (!s) return { outcome: 'notFound' };
    if (s.status !== 'CLOSED') return { outcome: 'notClosed' };
    if (expectedVersion !== undefined && expectedVersion !== null && s.version !== expectedVersion) return { outcome: 'versionConflict', currentVersion: s.version };
    const demands: any = {};
    for (const it of ITEM_TYPES) {
      const d = demandOf(s, it);
      const needed = s.preCloseNeeded?.[it] ?? d.needed;
      demands[it] = { needed, inTransit: d.inTransit, delivered: d.delivered, remainingDemand: needed - d.inTransit - d.delivered };
    }
    const ev = await this._chainedAudit(`SYSTEM#${shelterId}`, 'SHELTER_REOPENED', actorId, {}, { actorRole, entityId: shelterId });
    try {
      await this._send(TW({
        TransactItems: [
          { Update: { TableName: TABLE(), Key: { PK: `SHELTER#${shelterId}`, SK: 'META' },
            UpdateExpression: 'SET #status = :open, demands = :d, closedAt = :n, closedReason = :n, preCloseNeeded = :n, updatedAt = :t ADD #v :one',
            ExpressionAttributeNames: { '#status': 'status', '#v': 'version' },
            ExpressionAttributeValues: { ':open': 'OPEN', ':d': demands, ':n': null, ':t': nowIso(), ':one': 1, ':closed': 'CLOSED', ':exp': expectedVersion ?? s.version },
            ConditionExpression: '#status = :closed AND #v = :exp' } },
          { Put: { TableName: TABLE(), Item: idemItem(idemKey, hash, 200, { shelterId, status: 'OPEN' }), ConditionExpression: 'attribute_not_exists(PK) AND attribute_not_exists(SK)' } },
          { Put: { TableName: TABLE(), Item: auditItem(`SYSTEM#${shelterId}`, ev) } },
          headGuard(ev),
        ],
      }));
    } catch (e: any) {
      if (isCancelled(e)) {
        const rep = await this._idemAfterCancel(idemKey, hash);
        if (rep) return rep;
        const fresh = await this.getShelter(shelterId);
        if (fresh?.status !== 'CLOSED') return { outcome: 'notClosed' };
        return { outcome: 'versionConflict', currentVersion: fresh?.version };
      }
      throw e;
    }
    return { outcome: 'ok', shelter: await this.getShelter(shelterId) };
  }

  //
  async verifyAudit({ entityKey }: any = {}) {
    let allPks: string[] = [];
    if (!entityKey) {
      // Union of every aggregate's HEAD and the recent events: a deleted HEAD
      // (or a whole deleted chain) must still be visited and reported.
      const { ScanCommand } = await this._lib();
      const heads: any[] = [];
      let hk: any = undefined;
      do {
        const r = await this._send(new ScanCommand({ TableName: TABLE(), FilterExpression: 'SK = :h', ExpressionAttributeValues: { ':h': 'AUDIT#HEAD' }, ProjectionExpression: 'PK', ExclusiveStartKey: hk, ConsistentRead: true }));
        heads.push(...(r.Items || [])); hk = r.LastEvaluatedKey;
      } while (hk);
      // Discover chains from BOTH the HEAD anchors and the events themselves:
      // a deleted HEAD must not hide an entire chain.
      const eventPks: string[] = [];
      let ek: any = undefined;
      do {
        const r = await this._send(new ScanCommand({ TableName: TABLE(), FilterExpression: 'begins_with(SK, :ev)', ExpressionAttributeValues: { ':ev': 'EVENT#' }, ProjectionExpression: 'PK', ExclusiveStartKey: ek, ConsistentRead: true }));
        eventPks.push(...(r.Items || []).map((i: any) => i.PK)); ek = r.LastEvaluatedKey;
      } while (ek);
      allPks = [...new Set([...heads.map((h: any) => h.PK), ...eventPks])];
    }
    const pks: string[] = entityKey ? [entityKey] : allPks;
    const tamperedEvents: any[] = [];
    let eventsChecked = 0;
    let unverifiableEvents = 0;
    const { QueryCommand } = await this._lib();
    for (const pk of pks) {
      const chainItems: any[] = [];
      let startKey: any = undefined;
      do {
        const r = await this._send(new QueryCommand({ TableName: TABLE(), KeyConditionExpression: 'PK = :pk AND begins_with(SK, :ev)', ExpressionAttributeValues: { ':pk': pk, ':ev': 'EVENT#' }, ConsistentRead: true, ExclusiveStartKey: startKey }));
        chainItems.push(...(r.Items || []));
        startKey = r.LastEvaluatedKey;
      } while (startKey);
      const unverifiable = chainItems.filter((i: any) => i.eventType && !i.chainExempt && (typeof i.seq !== 'number' || typeof i.eventHash !== 'string')).length;
      unverifiableEvents += unverifiable;
      const chain = chainItems.filter((i: any) => i.eventType && !i.chainExempt && typeof i.seq === 'number' && typeof i.eventHash === 'string').sort((a: any, b: any) => a.seq - b.seq);
      if (chain.length && chain[0].seq !== 1) tamperedEvents.push({ pk, sk: chain[0].SK, seq: chain[0].seq, reason: 'MISSING_PREFIX_EVENT' });
      const { GetCommand } = await this._lib();
      const head = (await this._send(new GetCommand({ TableName: TABLE(), Key: { PK: pk, SK: 'AUDIT#HEAD' }, ConsistentRead: true }))).Item;
      const tail = chain[chain.length - 1];
      if (head && !tail) {
        tamperedEvents.push({ pk, sk: 'AUDIT#HEAD', seq: head.seq, reason: 'MISSING_CHAIN_EVENTS' });
      } else if (!head && tail) {
        // A legacy table with no HEAD items at all is unverifiable, not tampered.
        tamperedEvents.push({ pk, sk: tail.SK, seq: tail.seq, reason: 'MISSING_HEAD' });
      } else if (head && tail && (head.seq !== tail.seq || head.hash !== tail.eventHash)) {
        tamperedEvents.push({ pk, sk: tail.SK, seq: tail.seq, reason: 'HEAD_MISMATCH', storedHash: tail.eventHash, headSeq: head.seq });
      }
      for (let i = 0; i < chain.length; i++) {
        const e = chain[i]; eventsChecked++;
        const prev = i > 0 ? chain[i - 1] : null;
        if (prev && e.seq !== prev.seq + 1) tamperedEvents.push({ pk, sk: e.SK, seq: e.seq, reason: 'SEQ_GAP' });
        if (prev && e.prevHash !== prev.eventHash) tamperedEvents.push({ pk, sk: e.SK, seq: e.seq, reason: 'PREV_HASH_MISMATCH' });
        if (!prev && e.seq === 1 && e.prevHash !== 'GENESIS') tamperedEvents.push({ pk, sk: e.SK, seq: e.seq, reason: 'MISSING_GENESIS' });
        const recomputedHash = computeAuditEventHash({ prevHash: e.prevHash, pk: e.entityKey || pk, seq: e.seq, eventType: e.eventType, entityId: e.entityId, actorId: e.actorId, itemType: e.itemType, deltaQty: e.deltaQty, createdAt: e.createdAt });
        try {
          if (!matchesAuditHash({ prevHash: e.prevHash, pk: e.entityKey || pk, seq: e.seq, eventType: e.eventType, entityId: e.entityId, actorId: e.actorId, itemType: e.itemType, deltaQty: e.deltaQty, createdAt: e.createdAt }, e.eventHash)) {
            tamperedEvents.push({ pk, sk: e.SK, seq: e.seq, reason: 'HASH_MISMATCH', storedHash: e.eventHash, recomputedHash });
          }
        } catch (err: any) {
          tamperedEvents.push({ pk, sk: e.SK, seq: e.seq, reason: 'MALFORMED_EVENT', error: String(err) });
        }
      }
    }
    return { verified: tamperedEvents.length === 0, chainsChecked: pks.length, eventsChecked, unverifiableEvents, tamperedEvents, verifiedAt: nowIso() };
  }
  async getTimeline({ limit = 250 }: any = {}) {
    const epoch = await this._epoch();
    const { QueryCommand } = await this._lib();
    const evs: any[] = [];
    let startKey: any = undefined;
    do {
      // Newest first: the active epoch is the most recent, so it is collected
      // before any older epoch can consume the scan budget.
      const r = await this._send(new QueryCommand({
        TableName: TABLE(), IndexName: 'GSI2', KeyConditionExpression: 'GSI2PK = :pk',
        ExpressionAttributeValues: { ':pk': 'AUDIT#GLOBAL' }, ScanIndexForward: false,
        ExclusiveStartKey: startKey,
      }));
      let currentInPage = 0;
      for (const e of r.Items || []) {
        if (e.seedEpochId === epoch) { evs.push(e); currentInPage++; }
      }
      startKey = r.LastEvaluatedKey;
      // Stop only after a page with no current-epoch events: an interleaved
      // older-epoch event must not truncate the fold.
      if (currentInPage === 0) break;
    } while (startKey);
    evs.reverse(); // chronological for the fold
    const totals: any = { totalQty: 0, availableQty: 0, inTransitQty: 0, remainderHeldQty: 0, transferInTransitQty: 0, deliveredQty: 0 };
    const frames: any[] = [];
    evs.forEach((e: any, idx: number) => {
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
      frames.push({ seqIndex: idx, at: e.createdAt, eventType: e.eventType, label: String(e.eventType).replaceAll('_', ' ').toLowerCase(), totals: { ...totals } });
    });
    const live = await this.getInvariant();
    const keys = ['totalQty', 'availableQty', 'inTransitQty', 'remainderHeldQty', 'transferInTransitQty', 'deliveredQty'];
    const projectionDrift = keys.reduce((acc, k) => acc + Math.abs((totals[k] || 0) - ((live.totals as any)[k] || 0)), 0);
    return { seedEpochId: epoch, projectionDrift, projectionBalanced: projectionDrift === 0, frames: frames.slice(-limit) };
  }
  async simulateTamper() {
    const { QueryCommand, UpdateCommand } = await this._lib();
    let r = await this._send(new QueryCommand({ TableName: TABLE(), KeyConditionExpression: 'PK = :pk AND begins_with(SK, :ev)', ExpressionAttributeValues: { ':pk': 'SYSTEM#TAMPER-DEMO', ':ev': 'EVENT#' } }));
    if ((r.Items || []).length < 2) {
      for (const [et, mk] of [['TAMPER_DEMO_BASELINE', 'baseline'], ['TAMPER_DEMO_EVENT', 'second']] as const) {
        const ev = await this._chainedAudit('SYSTEM#TAMPER-DEMO', et, 'demo', { kind: mk }, { entityId: 'TAMPER-DEMO', deltaQty: 0 });
        try {
          await this._send(TW({ TransactItems: [
            { Put: { TableName: TABLE(), Item: auditItem('SYSTEM#TAMPER-DEMO', ev) } },
            headGuard(ev),
          ] }));
        } catch (e: any) {
          if (isCancelled(e) || e?.name === 'TransactionConflictException') return { tampered: false, pk: 'SYSTEM#TAMPER-DEMO', reason: 'concurrent tamper demo, retry' };
          throw e;
        }
      }
      r = await this._send(new QueryCommand({ TableName: TABLE(), KeyConditionExpression: 'PK = :pk AND begins_with(SK, :ev)', ExpressionAttributeValues: { ':pk': 'SYSTEM#TAMPER-DEMO', ':ev': 'EVENT#' } }));
    }
    const second = (r.Items || []).sort((a: any, b: any) => a.seq - b.seq)[1];
    if (!second) return { tampered: false, pk: 'SYSTEM#TAMPER-DEMO', seq: null, reason: 'chain not ready' };
    // Deliberately mutate the payload WITHOUT recomputing eventHash.
    await this._send(new UpdateCommand({ TableName: TABLE(), Key: { PK: 'SYSTEM#TAMPER-DEMO', SK: second.SK },
      UpdateExpression: 'SET deltaQty = :d', ExpressionAttributeValues: { ':d': (second.deltaQty || 0) + 5 } }));
    return { tampered: true, pk: 'SYSTEM#TAMPER-DEMO', seq: second.seq };
  }


  // Consistent, paginated snapshot: this endpoint is the P1 corruption
  // detector, so it must not combine stale pages.
  async _scanAll(filter: string, values: any) {
    const { ScanCommand } = await this._lib();
    const items: any[] = [];
    let startKey: any = undefined;
    do {
      const r = await this._send(new ScanCommand({ TableName: TABLE(), FilterExpression: filter, ExpressionAttributeValues: values, ConsistentRead: true, ExclusiveStartKey: startKey }));
      items.push(...(r.Items || []));
      startKey = r.LastEvaluatedKey;
    } while (startKey);
    return items;
  }
  async getInvariant() {
    // ONE consistent paginated scan, bucketed in memory: fewer round-trips and
    // a much smaller window for transient false drift than 5 separate scans.
    const { ScanCommand } = await this._lib();
    const byEntity: Record<string, any[]> = { Bundle: [], Claim: [], Shelter: [], Transfer: [], VolunteerQuota: [] };
    let startKey: any = undefined;
    do {
      const r = await this._send(new ScanCommand({ TableName: TABLE(), ConsistentRead: true, ExclusiveStartKey: startKey }));
      for (const i of r.Items || []) {
        if (i.entityType && byEntity[i.entityType]) byEntity[i.entityType].push(i);
        else if (i.SK === 'PROFILE' && String(i.PK).startsWith('VOLUNTEER#')) byEntity.VolunteerQuota.push(i);
      }
      startKey = r.LastEvaluatedKey;
    } while (startKey);

    const byItemType: Record<string, any> = {};
    for (const it of ITEM_TYPES) byItemType[it] = { totalQty: 0, availableQty: 0, inTransitQty: 0, remainderHeldQty: 0, transferInTransitQty: 0, deliveredQty: 0, drift: 0 };
    for (const b of byEntity.Bundle) {
      const r = byItemType[b.itemType || 'BLANKET'];
      r.totalQty += b.totalQty; r.availableQty += b.availableQty;
    }
    for (const c of byEntity.Claim) {
      const r = byItemType[c.itemType || 'BLANKET'];
      if (c.status === 'CLAIMED' || c.status === 'PICKED_UP') r.inTransitQty += c.qty;
      else if (c.status === 'PARTIALLY_DELIVERED') r.remainderHeldQty += c.remainderQty || 0;
    }
    for (const s of byEntity.Shelter) for (const it of ITEM_TYPES) byItemType[it].deliveredQty += demandOf(s, it).delivered;
    for (const tr of byEntity.Transfer) if (tr.status === 'IN_TRANSIT') byItemType[tr.itemType || 'BLANKET'].transferInTransitQty += tr.qty;

    const totals = { totalQty: 0, availableQty: 0, inTransitQty: 0, remainderHeldQty: 0, transferInTransitQty: 0, deliveredQty: 0 };
    let totalDrift = 0;
    for (const it of ITEM_TYPES) {
      const r = byItemType[it];
      r.drift = r.totalQty - (r.availableQty + r.inTransitQty + r.remainderHeldQty + r.transferInTransitQty + r.deliveredQty);
      totalDrift += Math.abs(r.drift);
      totals.totalQty += r.totalQty; totals.availableQty += r.availableQty;
      totals.inTransitQty += r.inTransitQty; totals.remainderHeldQty += r.remainderHeldQty;
      totals.transferInTransitQty += r.transferInTransitQty; totals.deliveredQty += r.deliveredQty;
    }
    let shelterDemandDrift = 0;
    for (const s of byEntity.Shelter) {
      if (s.status === 'CLOSED') continue;
      for (const it of ITEM_TYPES) {
        const d = demandOf(s, it);
        shelterDemandDrift += Math.abs((d.remainingDemand || 0) - ((d.needed || 0) - (d.inTransit || 0) - (d.delivered || 0)));
      }
    }
    let activeQtyHeld = 0;
    for (const i of byEntity.VolunteerQuota) activeQtyHeld += i.activeQtyHeld || 0;
    const custodyDrift = activeQtyHeld - (totals.inTransitQty + totals.remainderHeldQty);
    return { balanced: totalDrift === 0 && custodyDrift === 0 && shelterDemandDrift === 0, totalDrift, stockDrift: totalDrift, custodyDrift, shelterDemandDrift, checkedAt: nowIso(), totals, byItemType };
  }

  async getSnapshotData() {
    const { items: audit } = await this.listAudit({ limit: 25 });
    const claims = await this.listClaims({});
    return {
      hubs: await this.listHubs(),
      bundles: await this.listBundlesAll(),
      shelters: await this.listShelters(),
      activeClaims: claims.filter((c: any) => ['CLAIMED', 'PICKED_UP', 'PARTIALLY_DELIVERED'].includes(c.status)),
      audit,
      invariant: await this.getInvariant(),
      alerts: await this.getAlerts(),
      config: await this.getConfig(),
      volunteers: await this.listVolunteerQuotas(),
    };
  }

  async seed() {
    this.dlqFallback = [];
    // Demo reset = full wipe first (claims/idempotency/audit from earlier runs
    // would otherwise break the conservation invariant). Only reachable via
    // the ALLOW_DEMO_RESET-gated local /seed endpoint or scripts/seed.mjs.
    {
      const { ScanCommand, BatchWriteCommand } = await this._lib();
      let startKey: any = undefined;
      do {
        const r = await this._send(new ScanCommand({ TableName: TABLE(), ProjectionExpression: 'PK, SK', ExclusiveStartKey: startKey }));
        const deletes = (r.Items || []).map((i: any) => ({ DeleteRequest: { Key: { PK: i.PK, SK: i.SK } } }));
        for (let i = 0; i < deletes.length; i += 25) {
          let pending = deletes.slice(i, i + 25);
          for (let attempt = 0; pending.length && attempt < 5; attempt++) {
            const r2 = await this._send(new BatchWriteCommand({ RequestItems: { [TABLE()]: pending } }));
            pending = r2.UnprocessedItems?.[TABLE()] || [];
            if (pending.length) await new Promise((res) => setTimeout(res, 50 * 2 ** attempt));
          }
        }
        startKey = r.LastEvaluatedKey;
      } while (startKey);
    }
    const s = buildSeed();
    const { PutCommand } = await this._lib();
    const epoch = newUlid();
    this.seedEpochId = epoch;
    await this._send(new PutCommand({ TableName: TABLE(), Item: {
      PK: 'SYSTEM#CONFIG', SK: 'META', entityType: 'SystemConfig', surgeMode: false,
      minUrgencyDuringSurge: 'HIGH', surgeReason: null, currentSeedEpochId: epoch,
      version: 0, updatedAt: nowIso(), updatedBy: 'seed',
    } }));
    for (const b of s.bundles) {
      const ev = await this._chainedAudit(`SYSTEM#SEED-${b.bundleId}`, 'SEED_BASELINE', 'system',
        { seedEpochId: epoch, baselineQty: b.totalQty }, { entityId: b.bundleId, itemType: b.itemType, deltaQty: b.totalQty });
      await this._send(TW({ TransactItems: [
        { Put: { TableName: TABLE(), Item: auditItem(`SYSTEM#SEED-${b.bundleId}`, ev) } },
        headGuard(ev),
      ] }));
    }
    for (const h of s.hubs) await this._send(new PutCommand({ TableName: TABLE(), Item: hubItem(h) }));
    for (const b of s.bundles) await this._send(new PutCommand({ TableName: TABLE(), Item: bundleItem(b) }));
    for (const x of s.shelters) await this._send(new PutCommand({ TableName: TABLE(), Item: shelterItem(x) }));
    return s;
  }
}
