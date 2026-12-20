import { createHash } from 'node:crypto';
import { json, HttpError, errorBody, parseBody, segmentsOf, headersOf, isIntIn } from '../lib/http.js';
import { getAuth } from '../lib/auth.js';
import { rateLimitExceeded } from '../lib/ratelimit.js';

const URGENCY = ['LOW', 'MEDIUM', 'HIGH', 'CRITICAL'];
const URGENCY_RANK: Record<string, number> = { CRITICAL: 4, HIGH: 3, MEDIUM: 2, LOW: 1 };
const qs = (event: any) => event?.queryStringParameters || {};
const demandOf = (s: any, t: string) => s?.demands?.[t] || { needed: 0, inTransit: 0, delivered: 0, remainingDemand: 0 };

const notModified = () => ({
  statusCode: 304,
  headers: { 'cache-control': 'no-store', 'access-control-allow-origin': '*' },
  body: '',
});

// Read paths + coordinator writes routed here.
export async function queryHandler(event: any, ctx: any = {}) {
  const store = ctx.store;
  const seg = segmentsOf(event);
  const method = (event?.requestContext?.http?.method || event?.httpMethod || 'GET').toUpperCase();
  try {
    const auth = getAuth(event);
    if (seg[1] === 'health') return json(200, { status: 'ok', service: 'garmahat' });
    if (method === 'POST' && seg[1] === 'seed') {
      // Demo reseed: requires COORDINATOR and the ALLOW_DEMO_RESET flag.
      if (process.env.ALLOW_DEMO_RESET !== 'true') throw new HttpError(403, 'DEMO_RESET_DISABLED', 'Set ALLOW_DEMO_RESET=true to enable demo reseeding.');
      if (auth.role !== 'COORDINATOR') throw new HttpError(403, 'FORBIDDEN', 'COORDINATOR role required to reseed demo data.');
      if (typeof (store as any).reset === 'function') (store as any).reset();
      else await (store as any).seed();
      return json(200, { reset: true });
    }
    if (!auth.userId) throw new HttpError(401, 'UNAUTHENTICATED', 'Missing or invalid credentials.');
    const limited = rateLimitExceeded(auth, event);
    if (limited) return json(limited.status, limited.body);
    const q = qs(event);

    if (method === 'GET' && seg[1] === 'hubs' && seg.length === 2) {
      const items = (await store.listHubs()).map(({ pickupPin, ...h }: any) =>
        auth.role === 'COORDINATOR' ? { ...h, pickupPin } : h);
      return json(200, { items });
    }
    if (method === 'GET' && seg[1] === 'hubs' && seg[3] === 'bundles' && seg.length === 4) {
      const hubId = decodeURIComponent(seg[2]);
      const limit = Math.min(Math.max(parseInt(q.limit || '20', 10) || 20, 1), 50);
      const locked = (await store.getHub(hubId))?.pickupPin;
      const { items, nextToken } = await store.listBundles(hubId, { status: q.status || undefined, itemType: q.itemType || undefined, limit, token: q.nextToken || undefined });
      return json(200, { items, nextToken: nextToken || null, ...(auth.role === 'COORDINATOR' ? { pickupPin: locked } : {}) });
    }
    if (method === 'GET' && seg[1] === 'shelters') {
      if (seg[2]) {
        const s = await store.getShelter(decodeURIComponent(seg[2]));
        if (!s) throw new HttpError(404, 'SHELTER_NOT_FOUND', 'Shelter not found.');
        return json(200, s);
      }
      return json(200, { items: await store.listShelters() });
    }
    if (method === 'PATCH' && seg[1] === 'shelters' && seg[2]) {
      if (auth.role !== 'COORDINATOR') throw new HttpError(403, 'FORBIDDEN', 'COORDINATOR role required.');
      const body = parseBody(event);
      if (body.itemType !== undefined && !['BLANKET', 'JACKET', 'THERMAL_KIT'].includes(body.itemType)) throw new HttpError(400, 'VALIDATION', 'itemType must be BLANKET, JACKET or THERMAL_KIT.');
      const patch: any = { itemType: body.itemType || 'BLANKET', urgency: body.urgency, expectedVersion: body.expectedVersion, actorId: auth.userId, actorRole: auth.role };
      if (body.needed !== undefined) patch.needed = body.needed;
      else if (body.neededBlankets !== undefined) patch.needed = body.neededBlankets;
      if (patch.needed !== undefined && (!Number.isSafeInteger(patch.needed) || patch.needed < 0 || patch.needed > 1000000)) throw new HttpError(400, 'VALIDATION', 'needed must be an integer between 0 and 1,000,000.');
      if (patch.urgency !== undefined && !URGENCY.includes(patch.urgency)) throw new HttpError(400, 'VALIDATION', `urgency must be one of ${URGENCY.join('|')}.`);
      if (patch.needed === undefined && patch.urgency === undefined) throw new HttpError(400, 'VALIDATION', 'No updatable fields supplied.');
      if (body.expectedVersion !== undefined && !isIntIn(body.expectedVersion, 0)) throw new HttpError(400, 'VALIDATION', 'expectedVersion must be an integer >= 0.');
      const r = await store.updateShelterTx(decodeURIComponent(seg[2]), patch);
      if (r.outcome === 'notFound') throw new HttpError(404, 'SHELTER_NOT_FOUND', 'Shelter not found.');
      if (r.outcome === 'neededBelowDelivered') return json(400, { errorCode: 'NEEDED_BELOW_DELIVERED', message: `needed must be >= already delivered (${r.delivered}).` });
      if (r.outcome === 'shelterClosed') return json(409, { errorCode: 'SHELTER_CLOSED', message: 'Shelter is closed; reopen it before editing demand.' });
      if (r.outcome === 'versionConflict') return json(409, { errorCode: 'VERSION_CONFLICT', message: 'Shelter changed; refresh and retry.', currentVersion: r.currentVersion });
      if (r.outcome === 'contention') return json(409, { errorCode: 'CONCURRENT_CONTENTION', message: 'Concurrent contention; retry shortly.' });
      return json(200, { ...r.shelter, rerouteRecommended: r.rerouteRecommended, affectedActiveClaimsCount: r.affectedActiveClaimsCount });
    }
    if (method === 'GET' && seg[1] === 'claims' && seg[2] && seg[3] === 'reroute-options') {
      const claim = await store.getClaim(decodeURIComponent(seg[2]));
      if (!claim) throw new HttpError(404, 'CLAIM_NOT_FOUND', 'Claim not found.');
      if (auth.role !== 'COORDINATOR' && claim.volunteerId !== auth.userId) throw new HttpError(403, 'FORBIDDEN', 'Not your claim.');
      const itemType = claim.itemType || 'BLANKET';
      const items = (await store.listShelters())
        .filter((s: any) => s.shelterId !== claim.shelterId && s.status !== 'CLOSED' && demandOf(s, itemType).remainingDemand >= claim.qty)
        .sort((a: any, b: any) => (URGENCY_RANK[b.urgency] - URGENCY_RANK[a.urgency]) || (demandOf(b, itemType).remainingDemand - demandOf(a, itemType).remainingDemand))
        .map((s: any) => ({ shelterId: s.shelterId, name: s.name, urgency: s.urgency, remainingDemand: demandOf(s, itemType).remainingDemand }));
      return json(200, { items });
    }
    if (method === 'GET' && seg[1] === 'claims' && seg[2]) {
      const c = await store.getClaim(decodeURIComponent(seg[2]));
      if (!c) throw new HttpError(404, 'CLAIM_NOT_FOUND', 'Claim not found.');
      if (auth.role !== 'COORDINATOR' && c.volunteerId !== auth.userId) throw new HttpError(403, 'FORBIDDEN', 'Not your claim.');
      return json(200, c);
    }
    if (method === 'GET' && seg[1] === 'claims') {
      const mine = q.mine !== 'false';
      const volunteerId = auth.role === 'COORDINATOR' && !mine ? undefined : auth.userId;
      const items = await store.listClaims({ volunteerId, status: q.status || undefined });
      return json(200, { items });
    }
    if (method === 'GET' && seg[1] === 'alerts') {
      if (auth.role !== 'COORDINATOR') throw new HttpError(403, 'FORBIDDEN', 'COORDINATOR role required.');
      return json(200, { items: await store.getAlerts() });
    }
    if (method === 'GET' && seg[1] === 'audit' && seg[2] === 'verify') {
      if (auth.role !== 'COORDINATOR') throw new HttpError(403, 'FORBIDDEN', 'COORDINATOR role required.');
      return json(200, await store.verifyAudit({ entityKey: q.entityKey || undefined }));
    }
    if (method === 'GET' && seg[1] === 'transfers') {
      if (auth.role !== 'COORDINATOR') throw new HttpError(403, 'FORBIDDEN', 'COORDINATOR role required.');
      return json(200, { items: await store.listTransfers({ status: q.status || undefined }) });
    }
    if (method === 'GET' && seg[1] === 'system' && seg[2] === 'timeline') {
      if (auth.role !== 'COORDINATOR') throw new HttpError(403, 'FORBIDDEN', 'COORDINATOR role required.');
      const limit = Math.min(Math.max(parseInt(q.limit || '250', 10) || 250, 1), 500);
      return json(200, await store.getTimeline({ limit }));
    }
    if (method === 'GET' && seg[1] === 'audit') {
      if (auth.role !== 'COORDINATOR') throw new HttpError(403, 'FORBIDDEN', 'COORDINATOR role required.');
      const limit = Math.min(Math.max(parseInt(q.limit || '25', 10) || 25, 1), 50);
      return json(200, await store.listAudit({ limit, token: q.nextToken || undefined }));
    }
    if (method === 'GET' && seg[1] === 'system' && seg[2] === 'invariant') {
      if (auth.role !== 'COORDINATOR') throw new HttpError(403, 'FORBIDDEN', 'COORDINATOR role required.');
      return json(200, await store.getInvariant());
    }
    if (method === 'GET' && seg[1] === 'dispatch' && seg[2] === 'recommendations') {
      const limit = Math.min(Math.max(parseInt(q.limit || '3', 10) || 3, 1), 10);
      const [bundles, shelterList, config] = await Promise.all([store.listBundlesAll(), store.listShelters(), store.getConfig()]);
      const surge = !!config?.surgeMode;
      const W_URG: Record<string, number> = { CRITICAL: 100, HIGH: 60, MEDIUM: 30, LOW: 10 };
      const W_EXP: Record<string, number> = { OPEN_AIR: 20, SEMI_COVERED: 10, INDOOR: 0 };
      const missions: any[] = [];
      for (const b of bundles) {
        if (!(b.availableQty > 0)) continue;
        const itemType = b.itemType || 'BLANKET';
        for (const s of shelterList) {
          if (s.status === 'CLOSED') continue;
          if (surge && ['LOW', 'MEDIUM'].includes(s.urgency)) continue;
          const d = demandOf(s, itemType);
          if (!(d.remainingDemand > 0)) continue;
          const recommendedQty = Math.min(b.availableQty, d.remainingDemand, 10);
          if (recommendedQty <= 0) continue;
          const ratio = 40 * (d.remainingDemand / Math.max(1, d.needed));
          const mins = s.lastDeliveredAt ? Math.max(0, (Date.now() - Date.parse(s.lastDeliveredAt)) / 60000) : 0;
          const recency = Math.min(30, mins / 5);
          const exposure = W_EXP[s.exposureZone || 'INDOOR'] ?? 0;
          const exact = recommendedQty === d.remainingDemand ? 10 : 0;
          const score = (W_URG[s.urgency] ?? 0) + ratio + recency + exposure + exact;
          const reasons = [`${s.urgency} shelter`, `${recommendedQty}/${d.remainingDemand} needed covered`];
          if (s.exposureZone && s.exposureZone !== 'INDOOR') reasons.push(`${s.exposureZone.replace('_', ' ').toLowerCase()} exposure`);
          if (exact) reasons.push('exact match');
          if (surge) reasons.push('surge mode: HIGH+ only');
          missions.push({
            hubId: b.hubId, bundleId: b.bundleId, shelterId: s.shelterId, itemType,
            recommendedQty, expectedVersion: b.version, score: Math.round(score * 100) / 100, reasons,
          });
        }
      }
      missions.sort((a, b) => b.score - a.score || a.bundleId.localeCompare(b.bundleId) || a.shelterId.localeCompare(b.shelterId));
      return json(200, { items: missions.slice(0, limit), surgeMode: surge });
    }
    if (method === 'GET' && seg[1] === 'ops' && seg[2] === 'dlq') {
      if (auth.role !== 'COORDINATOR') throw new HttpError(403, 'FORBIDDEN', 'COORDINATOR role required.');
      return json(200, await store.dlqPeek());
    }
    if (method === 'GET' && seg[1] === 'ops' && seg[2] === 'metrics') {
      if (auth.role !== 'COORDINATOR') throw new HttpError(403, 'FORBIDDEN', 'COORDINATOR role required.');
      const items: any[] = [];
      let auditToken: string | undefined;
      do {
        const page = await store.listAudit({ limit: 50, token: auditToken });
        items.push(...page.items);
        auditToken = page.nextToken || undefined;
      } while (auditToken && items.length < 100);
      const latencies = items.map((e: any) => e.latencyMs).filter((x: any) => typeof x === 'number').sort((a: number, b: number) => a - b);
      const pct = (p: number) => latencies.length ? latencies[Math.min(latencies.length - 1, Math.max(0, Math.ceil(p * latencies.length) - 1))] : null;
      const count = (t2: string) => items.filter((e: any) => e.eventType === t2).length;
      const dlq = await store.dlqPeek();
      const inv = await store.getInvariant();
      return json(200, {
        windowEvents: items.length,
        latencyMs: { p50: pct(0.5), p95: pct(0.95), max: latencies.length ? latencies[latencies.length - 1] : null },
        outcomes: {
          claimed200: count('CLAIM_LOCKED'), conflict409: count('CONFLICT_409'),
          idempotentReplay: count('IDEMPOTENT_REPLAY'), leaseRollback: count('SFN_LEASE_ROLLBACK'),
          surgeBlocked: items.filter((e: any) => e.eventType === 'CONFLICT_409' && e.metadata?.errorCode === 'SURGE_MODE_CRITICAL_ONLY').length,
          quotaBlocked: items.filter((e: any) => e.eventType === 'CONFLICT_409' && e.metadata?.errorCode === 'VOLUNTEER_QUOTA_EXCEEDED').length,
          handoffCompleted: count('CLAIM_HANDOFF_COMPLETED'), cancelled: count('CLAIM_CANCELLED_GRACEFULLY'),
        },
        dlqDepth: dlq.depth,
        stockDrift: inv.stockDrift ?? inv.totalDrift, custodyDrift: inv.custodyDrift,
      });
    }
    if (method === 'GET' && seg[1] === 'snapshot') {
      const data = await store.getSnapshotData();
      data.quota = await store.getQuota(auth.userId);
      const isCoord = auth.role === 'COORDINATOR';
      if (!isCoord) {
        data.invariant = null;
        data.volunteers = [];
        data.alerts = [];
        data.audit = [];
        data.hubs = (data.hubs || []).map(({ pickupPin, ...h }: any) => h);
      }
      data.activeClaims = (data.activeClaims || [])
        .filter((c: any) => isCoord || c.volunteerId === auth.userId)
        .map((c: any) => (c.volunteerId === auth.userId ? c : { ...c, handoffCode: null, handoffExpiresAt: null }));
      const checkedAt = new Date().toISOString();
      const forHash = JSON.stringify({ ...data, invariant: data.invariant ? { ...data.invariant, checkedAt: undefined } : null });
      const etag = `W/"${createHash('sha256').update(forHash).digest('hex').slice(0, 16)}"`;
      const inm = headersOf(event)['if-none-match'];
      if (inm && inm.split(',').map((s: string) => s.trim()).includes(etag)) return notModified();
      return { ...json(200, { ...data, checkedAt }), headers: { ...json(200, {}).headers, etag } };
    }
    throw new HttpError(404, 'NOT_FOUND', `No route for ${method} ${seg.join('/')}`);
  } catch (e: any) {
    if (e instanceof HttpError) return json(e.status, errorBody(e));
    if (e?.name === 'ValidationException') return json(400, { errorCode: 'VALIDATION', message: String(e.message).slice(0, 300) });
    if (String(e?.message) === 'BAD_NEXT_TOKEN') return json(400, { errorCode: 'INVALID_NEXT_TOKEN', message: 'nextToken is malformed.' });
    if (e instanceof URIError) return json(400, { errorCode: 'INVALID_PATH', message: 'Malformed path parameter.' });
    console.error(JSON.stringify({ outcome: 'query_error', error: String(e), stack: e.stack }));
    return json(500, { errorCode: 'INTERNAL', message: 'Internal error.' });
  }
}
