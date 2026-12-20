import { useCallback, useEffect, useRef, useState } from 'react';
import { QueuedMutation, QUEUE_KEY, loadQueue, enqueue, patchEntry, removeEntry } from './queue.js';
import { generateIdempotencyKey, decodeJwtClaims, groupList } from './utils.js';

type Role = 'VOLUNTEER' | 'COORDINATOR';
type ItemType = 'BLANKET' | 'JACKET' | 'THERMAL_KIT';
const ITEM_TYPES: ItemType[] = ['BLANKET', 'JACKET', 'THERMAL_KIT'];
const ITEM_ICON: Record<string, string> = { BLANKET: '🧣', JACKET: '🧥', THERMAL_KIT: '🧰' };
const USER: Record<Role, string> = { VOLUNTEER: 'demo-volunteer-1', COORDINATOR: 'demo-coordinator-1' };
// Deployed (S3/CloudFront) builds set VITE_API_URL; locally it's empty and
// calls go to the same-origin dev server/proxy. On AWS, paste real Cognito
// JWTs (scripts/get_demo_token.mjs) into localStorage garmahat:volunteer-token
// / garmahat:coordinator-token.
const API_BASE = ((import.meta as any).env?.VITE_API_URL as string | undefined)?.replace(/\/$/, '') || '';
// Public hackathon demo accounts + the Cognito app client id (not a secret):
// sign-in happens directly from the browser against the public Cognito
// InitiateAuth endpoint (USER_PASSWORD_AUTH is enabled on the app client).
const COGNITO_REGION = 'ap-southeast-2';
const COGNITO_CLIENT_ID = ((import.meta as any).env?.VITE_COGNITO_CLIENT_ID as string | undefined) || '5gr6qf4ulgrtdii7428p8vo3ri';
const DEMO_PASSWORD = 'Garmahat1!';
const DEMO_ACCOUNTS: { username: string; label: string; role: Role }[] = [
  { username: 'volunteer1', label: 'Sign in as Volunteer 1', role: 'VOLUNTEER' },
  { username: 'volunteer2', label: 'Sign in as Volunteer 2', role: 'VOLUNTEER' },
  { username: 'coordinator1', label: 'Sign in as Coordinator', role: 'COORDINATOR' },
];
const ACTIVE_TOKEN_KEY = 'garmahat:active-token';
const ACTIVE_USER_KEY = 'garmahat:active-user';



// Public Cognito InitiateAuth (USER_PASSWORD_AUTH) straight from the browser.
export async function cognitoSignIn(username: string, password: string, clientId = COGNITO_CLIENT_ID) {
  const res = await fetch(`https://cognito-idp.${COGNITO_REGION}.amazonaws.com/`, {
    method: 'POST',
    headers: { 'content-type': 'application/x-amz-json-1.1', 'x-amz-target': 'AWSCognitoIdentityProviderService.InitiateAuth' },
    body: JSON.stringify({ AuthFlow: 'USER_PASSWORD_AUTH', ClientId: clientId, AuthParameters: { USERNAME: username, PASSWORD: password } }),
  });
  const data = await res.json().catch(() => ({}));
  if (!res.ok) throw new Error(String(data.message || data.__type || `HTTP ${res.status}`));
  return data.AuthenticationResult;
}

function authHeaders(role: Role): Record<string, string> {
  const stored = localStorage.getItem(ACTIVE_TOKEN_KEY) || localStorage.getItem(`garmahat:${role.toLowerCase()}-token`);
  // With a real Cognito JWT, identity/role come from the token claims only:
  // sending X-Demo-* alongside would override them on demo-enabled stacks.
  if (stored) return { 'content-type': 'application/json', authorization: `Bearer ${stored}` };
  const actingUser = role === 'VOLUNTEER' ? localStorage.getItem('garmahat:demo-user') || USER.VOLUNTEER : USER[role];
  return {
    'content-type': 'application/json',
    authorization: `Bearer demo-${role === 'COORDINATOR' ? 'coordinator' : 'volunteer'}`,
    'x-demo-user-id': actingUser,
    'x-demo-role': role,
  };
}

async function apiDetailed(role: Role, method: string, path: string, body?: unknown, idemKey?: string, user?: string, baseHeadersOverride?: Record<string, string>) {
  const t0 = performance.now();
  const headers: Record<string, string> = {
    ...(baseHeadersOverride || authHeaders(role)),
    ...(idemKey ? { 'idempotency-key': idemKey } : {}),
  };
  // X-Demo-* overrides identity when ALLOW_DEMO_AUTH is on: never send it
  // together with a real Cognito JWT.
  if (user && !localStorage.getItem(ACTIVE_TOKEN_KEY) && !localStorage.getItem(`garmahat:${role.toLowerCase()}-token`)) headers['x-demo-user-id'] = user;
  // Bound the request so a black-holed connection can't hold the queue lock.
  const ctrl = new AbortController();
  const timer = setTimeout(() => ctrl.abort(), 15000);
  try {
    const res = await fetch(`${API_BASE}/v1/${path}`, { method, headers, signal: ctrl.signal, body: body === undefined ? undefined : JSON.stringify(body) });
    const data = await res.json().catch(() => ({}));
    return { status: res.status, data, ms: Math.round(performance.now() - t0) };
  } finally { clearTimeout(timer); }
}
async function api(role: Role, method: string, path: string, body?: unknown, idemKey?: string) {
  const r = await apiDetailed(role, method, path, body, idemKey);
  if (r.status >= 400) throw Object.assign(new Error(r.data.message || `HTTP ${r.status}`), { status: r.status, data: r.data });
  return r.data;
}
const uuid = () => generateIdempotencyKey();
const pill = (s?: string) => <span className={`pill ${s || ''}`}>{s}</span>;
const chipClass: Record<string, string> = {
  CLAIM_LOCKED: 'chip-blue', CONFLICT_409: 'chip-amber', IDEMPOTENT_REPLAY: 'chip-purple',
  SFN_LEASE_ROLLBACK: 'chip-red', MID_ROUTE_REROUTE: 'chip-cyan', BUNDLE_RESTOCKED: 'chip-green',
  BUNDLE_CREATED: 'chip-green', PARTIAL_DROPOFF: 'chip-amber', REMAINDER_REASSIGNED: 'chip-cyan',
  REMAINDER_RETURNED_TO_HUB: 'chip-green', SHELTER_DEMAND_UPDATED: 'chip-purple', PICKED_UP: 'chip-blue', DELIVERED: 'chip-green',
};
const chip = (t: string) => <span className={`chip ${chipClass[t] || 'chip-gray'}`}>{t}</span>;
const demandOf = (s: any, t: string) => s?.demands?.[t] || { needed: 0, inTransit: 0, delivered: 0, remainingDemand: 0 };

function leaseCountdown(expiresAt: string | undefined, now: number) {
  const ms = expiresAt ? new Date(expiresAt).getTime() - now : NaN;
  if (!Number.isFinite(ms) || ms <= 0) return { label: 'expired', urgent: true };
  const totalSec = Math.ceil(ms / 1000);
  return { label: `${String(Math.floor(totalSec / 60)).padStart(2, '0')}:${String(totalSec % 60).padStart(2, '0')}`, urgent: ms < 10000 };
}
function Countdown({ expiresAt, now }: { expiresAt?: string; now: number }) {
  const r = leaseCountdown(expiresAt, now);
  return <span className={`countdown${r.urgent ? ' urgent' : ''}`}>{r.label === 'expired' ? 'expired' : `${r.label} left`}</span>;
}

// 3s ETag polling: pauses on hidden tab / offline, 304 = no re-render.
function useSnapshotPolling(role: Role, paused: boolean, onSnapshot: (s: any) => void) {
  const etagRef = useRef<string | null>(null);
  const pausedRef = useRef(paused);
  const cbRef = useRef(onSnapshot);
  useEffect(() => { pausedRef.current = paused; }, [paused]);
  useEffect(() => { cbRef.current = onSnapshot; }, [onSnapshot]);

  const generationRef = useRef(0);
  const poll = useCallback(async (force = false) => {
    if (pausedRef.current || document.hidden) return;
    const generation = generationRef.current;
    try {
      const headers: Record<string, string> = authHeaders(role);
      if (etagRef.current && !force) headers['if-none-match'] = etagRef.current;
      const res = await fetch(`${API_BASE}/v1/snapshot`, { headers });
      if (res.status === 304) return;
      if (!res.ok) return;
      const payload = await res.json();
      if (generation !== generationRef.current) return; // role changed mid-flight
      const etag = res.headers.get('etag');
      if (etag) etagRef.current = etag;
      cbRef.current(payload);
    } catch { /* transient network failure: next tick retries */ }
  }, [role]);

  useEffect(() => {
    generationRef.current += 1;
    etagRef.current = null;
    let stopped = false;
    let t: ReturnType<typeof setTimeout>;
    const schedule = () => {
      t = setTimeout(async () => { if (stopped) return; await poll(); schedule(); }, 3000 + Math.random() * 300);
    };
    const onVisible = () => { if (!document.hidden) poll(); };
    document.addEventListener('visibilitychange', onVisible);
    poll(); schedule();
    return () => { stopped = true; clearTimeout(t); document.removeEventListener('visibilitychange', onVisible); };
  }, [poll]);

  return { refreshNow: useCallback(() => poll(true), [poll]) };
}

export default function App() {
  const [role, setRole] = useState<Role>('VOLUNTEER');
  const [toast, setToast] = useState<{ kind: string; text: string } | null>(null);
  const [hubs, setHubs] = useState<any[]>([]);
  const [hubId, setHubId] = useState('HUB-KOL-01');
  const [allBundles, setAllBundles] = useState<any[]>([]);
  const [shelters, setShelters] = useState<any[]>([]);
  const [claims, setClaims] = useState<any[]>([]);
  const [alerts, setAlerts] = useState<any[]>([]);
  const [audit, setAudit] = useState<any[]>([]);
  const [invariant, setInvariant] = useState<any>(null);
  const [demoMode, setDemoMode] = useState(true);
  const [now, setNow] = useState(() => Date.now());
  const [itemTab, setItemTab] = useState<'ALL' | ItemType>('ALL');
  const [qtyByBundle, setQtyByBundle] = useState<Record<string, number>>({});
  const [shelterByBundle, setShelterByBundle] = useState<Record<string, string>>({});
  const [pinByClaim, setPinByClaim] = useState<Record<string, string>>({});
  const [deliverByClaim, setDeliverByClaim] = useState<Record<string, number>>({});
  const [rerouteOpts, setRerouteOpts] = useState<Record<string, any[]>>({});
  const [rerouteTarget, setRerouteTarget] = useState<Record<string, string>>({});
  const [shelterDraft, setShelterDraft] = useState<Record<string, { itemType: ItemType; needed: number; urgency: string }>>({});
  const [newBundle, setNewBundle] = useState<{ hubId: string; itemType: ItemType; qty: number; sizeMix: string }>({ hubId: 'HUB-KOL-01', itemType: 'BLANKET', qty: 20, sizeMix: '' });
  const [restockDraft, setRestockDraft] = useState<Record<string, { qty: number; note: string }>>({});
  const [offline, setOffline] = useState(false);
  const [online, setOnline] = useState(() => navigator.onLine);
  const [queue, setQueue] = useState<QueuedMutation[]>(() => loadQueue());
  const [doubleTapResult, setDoubleTapResult] = useState<{ bundleId: string; text: string } | null>(null);
  const [labOpen, setLabOpen] = useState(false);
  const [tiles, setTiles] = useState<any[]>([]);
  const [stampedeSummary, setStampedeSummary] = useState<string>('');
  const [auditOpen, setAuditOpen] = useState(false);
  const [quota, setQuota] = useState<any>(null);
  const [volunteers, setVolunteers] = useState<any[]>([]);
  const [surgeMode, setSurgeMode] = useState(false);
  const [configVersion, setConfigVersion] = useState(0);
  const [recommendations, setRecommendations] = useState<any[]>([]);
  const [handoffByClaim, setHandoffByClaim] = useState<Record<string, any>>({});
  const [handoffCodeByClaim, setHandoffCodeByClaim] = useState<Record<string, string>>({});
  const [handoffClaimId, setHandoffClaimId] = useState('');
  const [acceptCode, setAcceptCode] = useState('');
  const [opsMetrics, setOpsMetrics] = useState<any>(null);
  const [demoUser, setDemoUser] = useState(() => localStorage.getItem('garmahat:demo-user') || USER.VOLUNTEER);
  const [jwtDraft, setJwtDraft] = useState(() => localStorage.getItem(ACTIVE_TOKEN_KEY) || '');
  const [authClaims, setAuthClaims] = useState<any>(() => decodeJwtClaims(localStorage.getItem(ACTIVE_TOKEN_KEY)));
  const [activeUser, setActiveUser] = useState<string | null>(() => localStorage.getItem(ACTIVE_USER_KEY));
  // Lease extension, inter-hub transfers, shelter closure, audit verification & time-travel replay.
  const [extendedByClaim, setExtendedByClaim] = useState<Record<string, number>>({});
  const [transferDraft, setTransferDraft] = useState<{ sourceHubId: string; targetHubId: string; itemType: ItemType; qty: number; sourceBundleId: string; targetBundleId: string }>({
    sourceHubId: 'HUB-KOL-01', targetHubId: 'HUB-KOL-01', itemType: 'BLANKET', qty: 5, sourceBundleId: '', targetBundleId: '',
  });
  const [transfers, setTransfers] = useState<any[]>([]);
  const [auditVerify, setAuditVerify] = useState<any>(null);
  const [timeline, setTimeline] = useState<any>(null);
  const [frameIndex, setFrameIndex] = useState(0);
  const [conflictByBundle, setConflictByBundle] = useState<Record<string, { sentVersion: number; serverVersion?: number; serverAvailable?: number; errorCode: string }>>({});
  const [selectedClaimTrace, setSelectedClaimTrace] = useState<string | null>(null);
  const [faultResult, setFaultResult] = useState<string | null>(null);
  const [transferOpen, setTransferOpen] = useState(false);

  const say = (kind: string, text: string) => setToast({ kind, text });
  const isOffline = offline || !online;
  const bundles = allBundles.filter((b) => b.hubId === hubId);
  const transferSourceBundles = allBundles.filter((b) => b.hubId === transferDraft.sourceHubId && b.itemType === transferDraft.itemType);
  const transferTargetBundles = allBundles.filter((b) => b.hubId === transferDraft.targetHubId && b.itemType === transferDraft.itemType);
  const transferSourceBundleId = transferSourceBundles.some((b) => b.bundleId === transferDraft.sourceBundleId) ? transferDraft.sourceBundleId : transferSourceBundles[0]?.bundleId || '';
  const transferTargetBundleId = transferTargetBundles.some((b) => b.bundleId === transferDraft.targetBundleId) ? transferDraft.targetBundleId : transferTargetBundles[0]?.bundleId || '';

  const loadClaimsRef = useRef<null | (() => Promise<void>)>(null);
  const applySnapshot = useCallback((s: any) => {
    setHubs(s.hubs || []);
    setAllBundles(s.bundles || []);
    setShelters(s.shelters || []);
    setAudit(s.audit || []);
    setInvariant(s.invariant || null);
    setAlerts(s.alerts || []);
    if (s.quota) setQuota(s.quota);
    setVolunteers(s.volunteers || []);
    if (s.config) { setSurgeMode(!!s.config.surgeMode); setConfigVersion(s.config.version || 0); }
    if (s.activeClaims) {
      const activeIds = new Set(s.activeClaims.map((c: any) => c.claimId));
      let staleActive = false;
      setClaims((prev) => {
        const map = new Map(prev.map((c) => [c.claimId, c]));
        for (const c of s.activeClaims) map.set(c.claimId, { ...(map.get(c.claimId) as any), ...c });
        for (const c of prev) {
          if (['CLAIMED', 'PICKED_UP', 'PARTIALLY_DELIVERED'].includes(c.status) && !activeIds.has(c.claimId)) {
            map.delete(c.claimId); staleActive = true; // left the active set: refetch below
          }
        }
        return [...map.values()].sort((a: any, b: any) => String(b.createdAt || '').localeCompare(String(a.createdAt || '')));
      });
      if (staleActive) loadClaimsRef.current?.();
    }
  }, [role]);
  const { refreshNow } = useSnapshotPolling(role, isOffline, applySnapshot);

  const loadClaims = useCallback(async () => {
    try {
      const path = role === 'COORDINATOR' ? 'claims?mine=false' : 'claims';
      setClaims((await api(role, 'GET', path)).items || []);
    } catch (e: any) { say('err', e.message); }
  }, [role]);

  const loadRecommendations = useCallback(async () => {
    try { setRecommendations((await api(role, 'GET', 'dispatch/recommendations?limit=3')).items || []); } catch { /* informational */ }
  }, [role]);
  const loadOps = useCallback(async () => {
    if (role !== 'COORDINATOR') return;
    try {
      const [m, d] = await Promise.all([api(role, 'GET', 'ops/metrics'), api(role, 'GET', 'ops/dlq')]);
      setOpsMetrics({ ...m, dlqDepth: d.depth, dlqMessages: d.messages });
    } catch { /* ops panel is best-effort */ }
  }, [role]);
  const loadTransfers = useCallback(async () => {
    if (role !== 'COORDINATOR') return;
    try { setTransfers((await api(role, 'GET', 'transfers?status=IN_TRANSIT')).items || []); } catch { /* transfers panel is best-effort */ }
  }, [role]);
  useEffect(() => { loadClaims(); }, [loadClaims]);
  useEffect(() => { loadClaimsRef.current = loadClaims; }, [loadClaims]);
  useEffect(() => { loadRecommendations(); }, [loadRecommendations]);
  useEffect(() => { loadOps(); }, [loadOps]);
  useEffect(() => { loadTransfers(); }, [loadTransfers]);
  useEffect(() => { const t = setInterval(() => setNow(Date.now()), 1000); return () => clearInterval(t); }, []);
  useEffect(() => {
    setJwtDraft(localStorage.getItem(ACTIVE_TOKEN_KEY) || '');
    setAuthClaims(decodeJwtClaims(localStorage.getItem(ACTIVE_TOKEN_KEY)));
    setActiveUser(localStorage.getItem(ACTIVE_USER_KEY));
    if (role !== 'COORDINATOR') {
      setOpsMetrics(null);
      setTransfers([]);
      setAuditVerify(null);
      setTimeline(null);
      setSelectedClaimTrace(null);
      setFaultResult(null);
    }
  }, [role]);
  useEffect(() => {
    const on = () => setOnline(true); const off = () => setOnline(false);
    const onStorage = (e: StorageEvent) => { if (e.key === QUEUE_KEY) { const q = loadQueue({ normalizeSyncing: false }); queueRef.current = q; setQueue(q); } };
    window.addEventListener('online', on); window.addEventListener('offline', off); window.addEventListener('storage', onStorage);
    return () => { window.removeEventListener('online', on); window.removeEventListener('offline', off); window.removeEventListener('storage', onStorage); };
  }, []);

  const refreshAll = useCallback(async () => { refreshNow(); await loadClaims(); loadRecommendations(); loadOps(); loadTransfers(); }, [refreshNow, loadClaims, loadRecommendations, loadOps, loadTransfers]);

  // ---- Offline mutation queue ----------------------------------------------
  const queueOrSend = async (method: 'POST' | 'PATCH', path: string, body: any) => {
    const key = uuid();
    // Persist the key BEFORE the first attempt: a dropped response
    // can then always be retried idempotently, online or offline.
    const headers = authHeaders(role);
    // Persist synchronously BEFORE the first attempt (not inside a React
    // updater, which may run later): a dropped response is always retryable.
    const next = enqueue(queueRef.current, { idempotencyKey: key, role, authHeaders: headers, method, path, body });
    queueRef.current = next;
    if (isOffline) {
      setQueue(next);
      say('info', `Queued offline (safe-retry key ${key.slice(0, 8)})`);
      return null;
    }
    // Mark SYNCING synchronously (queueRef, not just state) so a same-tick
    // second click can't make the flush send this entry twice.
    const patched = patchEntry(next, key, { status: 'SYNCING' });
    queueRef.current = patched; setQueue(patched);
    const commit = (q: QueuedMutation[]) => { queueRef.current = q; setQueue(q); };
    try {
      const r = await apiDetailed(role, method, path, body, key);
      if (r.status < 400) commit(removeEntry(queueRef.current, key));
      else if (r.status === 409) commit(patchEntry(queueRef.current, key, { status: 'CONFLICT', lastError: `${r.data.errorCode}: ${r.data.message}` }));
      else commit(patchEntry(queueRef.current, key, { status: 'FAILED', lastError: `${r.status} ${r.data?.errorCode || ''}` }));
      return r;
    } catch (e: any) {
      commit(patchEntry(queueRef.current, key, { status: 'QUEUED', lastError: e.message }));
      say('err', `Network error (kept queued for retry): ${e.message}`);
      return null;
    }
  };

  const queueRef = useRef(queue);
  const flushingRef = useRef(false);
  useEffect(() => { queueRef.current = queue; }, [queue]);
  const flushQueue = useCallback(async () => {
    if (flushingRef.current || isOffline) return;
    flushingRef.current = true;
    try {
      // FIFO: always take the oldest QUEUED entry after each completion.
      const commit = (q: QueuedMutation[]) => { queueRef.current = q; setQueue(q); };
      for (;;) {
        const entry = queueRef.current.find((q) => q.status === 'QUEUED');
        if (!entry) break;
        commit(patchEntry(queueRef.current, entry.idempotencyKey, { status: 'SYNCING', attempts: entry.attempts + 1 }));
        try {
          const r = await apiDetailed(entry.role || role, entry.method, entry.path, entry.body, entry.idempotencyKey, undefined, entry.authHeaders);
          if (r.status === 409) commit(patchEntry(queueRef.current, entry.idempotencyKey, { status: 'CONFLICT', lastError: `${r.data.errorCode}: ${r.data.message}` }));
          else if (r.status >= 400) commit(patchEntry(queueRef.current, entry.idempotencyKey, { status: 'FAILED', lastError: `${r.status} ${r.data.errorCode || ''}` }));
          else commit(removeEntry(queueRef.current, entry.idempotencyKey));
        } catch (e: any) {
          if (e?.name === 'TypeError') {
            // Invalid header/body for this entry: retrying can never succeed.
            commit(patchEntry(queueRef.current, entry.idempotencyKey, { status: 'FAILED', lastError: e.message }));
            continue;
          }
          commit(patchEntry(queueRef.current, entry.idempotencyKey, { status: 'QUEUED', lastError: e.message }));
          break;
        }
      }
      await refreshAll();
    } finally { flushingRef.current = false; }
  }, [isOffline, role, refreshAll]);
  useEffect(() => { if (!isOffline && queue.some((q) => q.status === 'QUEUED')) flushQueue(); }, [isOffline, queue, flushQueue]);

  // ---- Volunteer actions ---------------------------------------------------
  async function doClaim(b: any) {
    const qty = qtyByBundle[b.bundleId] ?? 10;
    const target = shelterByBundle[b.bundleId] || shelters.find((s) => demandOf(s, b.itemType).remainingDemand >= qty)?.shelterId || shelters[0]?.shelterId;
    const r = await queueOrSend('POST', 'claims', {
      hubId: b.hubId, bundleId: b.bundleId, shelterId: target, itemType: b.itemType, requestedQty: qty, expectedVersion: b.version, demoMode,
    });
    if (r) {
      if (r.status === 200) {
        setConflictByBundle((m) => { const n = { ...m }; delete n[b.bundleId]; return n; });
        say('ok', `Claim ${r.data.claimId} created — lease until ${r.data.leaseExpiresAt}`);
      } else if (r.status === 409) {
        if (r.data.errorCode === 'STOCK_CONFLICT') {
          setConflictByBundle((m) => ({
            ...m,
            [b.bundleId]: { sentVersion: b.version, serverVersion: r.data.currentVersion, serverAvailable: r.data.currentAvailableQty, errorCode: r.data.errorCode },
          }));
        }
        say('err', `409 ${r.data.errorCode}: ${r.data.message}${r.data.currentAvailableQty !== undefined ? ` (available=${r.data.currentAvailableQty}, version=${r.data.currentVersion})` : ` (remaining demand=${r.data.currentRemainingDemand})`}`);
      } else say('err', `${r.status} ${r.data.errorCode || ''}: ${r.data.message || 'error'}`);
    }
    await refreshAll();
  }

  async function doDoubleTap(b: any) {
    const qty = qtyByBundle[b.bundleId] ?? 10;
    const target = shelterByBundle[b.bundleId] || shelters[0]?.shelterId;
    const key = uuid();
    const body = { hubId: b.hubId, bundleId: b.bundleId, shelterId: target, itemType: b.itemType, requestedQty: qty, expectedVersion: b.version, demoMode };
    const rs = await Promise.all([0, 1, 2].map(() => apiDetailed(role, 'POST', 'claims', body, key)));
    const ok = rs.filter((r) => r.status === 200);
    const committed = ok.filter((r) => !r.data.idempotentReplay).length;
    const replayed = ok.filter((r) => r.data.idempotentReplay).length;
    const dupes = Math.max(0, committed - 1);
    setDoubleTapResult({ bundleId: b.bundleId, text: `3 requests fired → ${committed} committed (idempotentReplay: false), ${replayed} replayed (idempotentReplay: true) — ${dupes} double-deductions` });
    await refreshAll();
  }

  async function doPickup(c: any) {
    const pin = pinByClaim[c.claimId] || '';
    const r = await queueOrSend('POST', `claims/${c.claimId}/pickup`, { pickupCode: pin });
    if (r) say(r.status === 200 ? 'ok' : 'err', r.status === 200 ? `Picked up ${c.claimId}` : `${r.status} ${r.data.errorCode || ''}: ${r.data.message}`);
    await refreshAll();
  }

  async function doDropoff(c: any) {
    const deliveredQty = deliverByClaim[c.claimId] ?? c.qty;
    const r = await queueOrSend('POST', `claims/${c.claimId}/dropoff`, { deliveredQty, notes: 'Handed to shelter warden' });
    if (r) say(r.status === 200 ? 'ok' : 'err', r.status === 200 ? `${r.data.status} ${c.claimId} (${r.data.deliveredQty} delivered${r.data.remainderQty ? `, ${r.data.remainderQty} held` : ''})` : `${r.status} ${r.data.errorCode || ''}: ${r.data.message}`);
    await refreshAll();
  }

  async function loadRerouteOptions(c: any) {
    try {
      const r = await api(role, 'GET', `claims/${c.claimId}/reroute-options`);
      setRerouteOpts((m) => ({ ...m, [c.claimId]: r.items || [] }));
      if (r.items?.[0]) setRerouteTarget((m) => ({ ...m, [c.claimId]: r.items[0].shelterId }));
    } catch (e: any) { say('err', e.message); }
  }

  async function doReroute(c: any) {
    const targetShelterId = rerouteTarget[c.claimId];
    if (!targetShelterId) return say('err', 'Pick a target shelter first');
    const r = await queueOrSend('POST', `claims/${c.claimId}/reroute`, { targetShelterId });
    if (r) say(r.status === 200 ? 'ok' : 'err', r.status === 200 ? `Rerouted ${c.claimId} → ${targetShelterId}` : `${r.status} ${r.data.errorCode || ''}: ${r.data.message}`);
    await refreshAll();
  }

  async function doReassign(c: any, targetShelterId: string) {
    const r = await apiDetailed(role, 'POST', `claims/${c.claimId}/reassign-remainder`, { targetShelterId }, uuid());
    say(r.status === 200 ? 'ok' : 'err', r.status === 200 ? `Remainder reassigned → child ${r.data.childClaimId}` : `${r.status} ${r.data.errorCode || ''}: ${r.data.message}`);
    await refreshAll();
  }

  async function doReturn(c: any, pin: string) {
    const r = await apiDetailed(role, 'POST', `claims/${c.claimId}/return-remainder`, { pickupPin: pin }, uuid());
    say(r.status === 200 ? 'ok' : 'err', r.status === 200 ? `Remainder returned to hub` : `${r.status} ${r.data.errorCode || ''}: ${r.data.message}`);
    await refreshAll();
  }

  async function doExtend(c: any) {
    const r = await apiDetailed(role, 'POST', `claims/${c.claimId}/extend`, {}, uuid());
    if (r.status === 200) {
      const count = r.data.extensionCount ?? 1;
      setExtendedByClaim((m) => ({ ...m, [c.claimId]: count }));
      setClaims((prev) => prev.map((x) => x.claimId === c.claimId ? { ...x, extensionCount: count, leaseExpiresAt: r.data.leaseExpiresAt || x.leaseExpiresAt } : x));
      say('ok', `Lease extended +15s for ${c.claimId} (${count}/1) — new expiry ${r.data.leaseExpiresAt}`);
    } else if (r.status === 409) {
      if (r.data.errorCode === 'LEASE_EXTENSION_LIMIT_REACHED') setExtendedByClaim((m) => ({ ...m, [c.claimId]: 1 }));
      say('err', `409 ${r.data.errorCode || ''}: ${r.data.message || 'lease cannot be extended'}`);
    } else {
      say('err', `${r.status} ${r.data.errorCode || ''}: ${r.data.message || 'error'}`);
    }
    await refreshAll();
  }

  // ---- operational actions: cancel, hand-off, extension, dispatch recommender --
  async function doCancel(c: any) {
    const r = await apiDetailed(role, 'POST', `claims/${c.claimId}/cancel`, { reason: 'Cancelled before pickup' }, uuid());
    say(r.status === 200 ? 'ok' : 'err', r.status === 200 ? `Cancelled ${c.claimId} (no reliability penalty)` : `${r.status} ${r.data.errorCode || ''}: ${r.data.message}`);
    await refreshAll();
  }
  async function doHandoffInitiate(c: any) {
    const r = await apiDetailed(role, 'POST', `claims/${c.claimId}/handoff/initiate`, {});
    if (r.status === 200) setHandoffByClaim((m) => ({ ...m, [c.claimId]: r.data }));
    say(r.status === 200 ? 'ok' : 'err', r.status === 200 ? `Hand-off code ${r.data.handoffCode} (valid 10 min)` : `${r.status} ${r.data.errorCode || ''}: ${r.data.message}`);
    await refreshAll();
  }
  async function doHandoffAccept(c: any, codeOverride?: string) {
    const r = await apiDetailed(role, 'POST', `claims/${c.claimId}/handoff/accept`, { handoffCode: codeOverride ?? '' }, uuid());
    say(r.status === 200 ? 'ok' : 'err', r.status === 200 ? `Custody transferred to ${r.data.volunteerId}` : `${r.status} ${r.data.errorCode || ''}: ${r.data.message}`);
    if (r.status === 200) { setAcceptCode(''); setHandoffClaimId(''); }
    await refreshAll();
  }
  async function toggleSurge() {
    try {
      const r = await api('COORDINATOR', 'PATCH', 'system/config', { surgeMode: !surgeMode, surgeReason: surgeMode ? null : 'IMD cold wave alert', expectedVersion: configVersion });
      setSurgeMode(!!r.surgeMode); setConfigVersion(r.version);
      say('info', r.surgeMode ? 'Cold-Wave Surge enabled: HIGH & CRITICAL shelters only.' : 'Surge disabled.');
    } catch (e: any) { say('err', `${e.status || ''} ${e.data?.errorCode || ''}: ${e.message}`); }
    await refreshAll();
  }
  async function injectFault() {
    try { await api('COORDINATOR', 'POST', 'ops/dlq/inject-fault', {}); say('info', 'Synthetic fault injected into the DLQ.'); }
    catch (e: any) { say('err', `${e.status || ''} ${e.data?.errorCode || ''}: ${e.message}`); }
    await loadOps();
  }
  async function replayDlq() {
    try {
      const r = await api('COORDINATOR', 'POST', 'ops/dlq/replay', { replayAll: true });
      say('ok', `DLQ replay: ${r.replayed ?? 0} message(s) processed idempotently.`);
    } catch (e: any) { say('err', `${e.status || ''} ${e.data?.errorCode || ''}: ${e.message}`); }
    await loadOps(); await refreshAll();
  }
  async function oneTapClaim(rec: any) {
    const r = await apiDetailed(role, 'POST', 'claims', {
      hubId: rec.hubId, bundleId: rec.bundleId, shelterId: rec.shelterId, itemType: rec.itemType,
      requestedQty: rec.recommendedQty, expectedVersion: rec.expectedVersion, demoMode,
    }, uuid());
    say(r.status === 200 ? 'ok' : 'err', r.status === 200 ? `Mission claimed: ${r.data.claimId}` : `${r.status} ${r.data.errorCode || ''}: ${r.data.message}`);
    await refreshAll();
  }
  function applyToken(token: string, username: string | null) {
    if (token) { localStorage.setItem(ACTIVE_TOKEN_KEY, token); localStorage.setItem(ACTIVE_USER_KEY, username || 'manual'); }
    else { localStorage.removeItem(ACTIVE_TOKEN_KEY); localStorage.removeItem(ACTIVE_USER_KEY); }
    setJwtDraft(token); setAuthClaims(decodeJwtClaims(token)); setActiveUser(username || (token ? 'manual' : null));
  }
  async function signIn(account: { username: string; role: Role }) {
    try {
      const r = await cognitoSignIn(account.username, DEMO_PASSWORD);
      applyToken(r.IdToken, account.username);
      setRole(account.role);
      say('ok', `Signed in as ${account.username} (real Cognito JWT).`);
      refreshAll();
    } catch (e: any) { say('err', `Cognito sign-in failed: ${e.message}`); }
  }
  function signOut() {
    for (const r of ['volunteer', 'coordinator']) localStorage.removeItem(`garmahat:${r}-token`);
    localStorage.removeItem(QUEUE_KEY); setQueue([]); // don't replay another user's queued writes
    applyToken('', null); say('info', 'Signed out.'); refreshAll();
  }
  function saveJwt() {
    applyToken(jwtDraft.trim(), null);
    say('info', jwtDraft.trim() ? 'JWT applied.' : 'JWT cleared.');
    refreshAll();
  }
  function refreshQueuedAuth(entry: QueuedMutation): QueuedMutation[] {
    const cur = queueRef.current;
    const captured = decodeJwtClaims(entry.authHeaders?.authorization?.replace(/^Bearer /, '') || null);
    const current = decodeJwtClaims(localStorage.getItem(ACTIVE_TOKEN_KEY));
    if (captured?.sub && current?.sub && captured.sub === current.sub && entry.authHeaders) {
      const h = authHeaders(entry.role || role);
      return patchEntry(cur, entry.idempotencyKey, { status: 'QUEUED', authHeaders: { ...entry.authHeaders, authorization: h.authorization } });
    }
    return patchEntry(cur, entry.idempotencyKey, { status: 'QUEUED' });
  }
  function switchUser(u: string) {
    localStorage.setItem('garmahat:demo-user', u);
    setDemoUser(u);
    refreshAll();
  }

  // ---- transfers, shelter closure, audit verification, replay -----------------
  async function dispatchTransfer() {
    if (!transferSourceBundleId || !transferTargetBundleId) return say('err', 'Pick a source and a target bundle first');
    const r = await apiDetailed(role, 'POST', 'transfers', {
      sourceHubId: transferDraft.sourceHubId, sourceBundleId: transferSourceBundleId,
      targetHubId: transferDraft.targetHubId, targetBundleId: transferTargetBundleId,
      itemType: transferDraft.itemType, qty: Number(transferDraft.qty),
    }, uuid());
    say(r.status < 400 ? 'ok' : 'err', r.status < 400
      ? `Transfer ${r.data.transferId} dispatched (${r.data.status})`
      : `${r.status} ${r.data.errorCode || ''}: ${r.data.message}`);
    await loadTransfers();
    await refreshAll();
  }
  async function receiveTransfer(t: any) {
    const r = await apiDetailed(role, 'POST', `transfers/${t.transferId}/receive`, {}, uuid());
    say(r.status < 400 ? 'ok' : 'err', r.status < 400 ? `Received ${t.transferId} at ${t.targetHubId}` : `${r.status} ${r.data.errorCode || ''}: ${r.data.message}`);
    await loadTransfers();
    await refreshAll();
  }
  async function cancelTransfer(t: any) {
    const r = await apiDetailed(role, 'POST', `transfers/${t.transferId}/cancel`, {}, uuid());
    say(r.status < 400 ? 'ok' : 'err', r.status < 400 ? `Cancelled transfer ${t.transferId}` : `${r.status} ${r.data.errorCode || ''}: ${r.data.message}`);
    await loadTransfers();
    await refreshAll();
  }
  async function closeShelter(s: any) {
    const URG: Record<string, number> = { CRITICAL: 4, HIGH: 3, MEDIUM: 2, LOW: 1 };
    const affected = claims.filter((c) => c.shelterId === s.shelterId && ['CLAIMED', 'PICKED_UP'].includes(c.status));
    const simRemaining: Record<string, Record<string, number>> = {};
    for (const sh of shelters) {
      if (sh.status === 'CLOSED' || sh.shelterId === s.shelterId) continue;
      if (surgeMode && !['HIGH', 'CRITICAL'].includes(sh.urgency)) continue;
      simRemaining[sh.shelterId] = {
        BLANKET: demandOf(sh, 'BLANKET').remainingDemand,
        JACKET: demandOf(sh, 'JACKET').remainingDemand,
        THERMAL_KIT: demandOf(sh, 'THERMAL_KIT').remainingDemand,
      };
    }
    const previewLines = affected.map((c) => {
      const it = c.itemType || 'BLANKET';
      const cand = shelters
        .filter((sh) => simRemaining[sh.shelterId] && (simRemaining[sh.shelterId][it] ?? 0) >= c.qty)
        .sort((a, b) => (URG[b.urgency] || 0) - (URG[a.urgency] || 0) || (simRemaining[b.shelterId][it] - simRemaining[a.shelterId][it]));
      const tgt = cand[0];
      if (tgt) { simRemaining[tgt.shelterId][it] -= c.qty; return `• ${c.claimId} → ${tgt.shelterId}`; }
      return `• ${c.claimId} → NEEDS MANUAL ACTION (no capacity)`;
    });
    const previewMsg = affected.length === 0
      ? 'Dry-run preview (estimate from current snapshot): 0 active inbound claims affected.'
      : `Dry-run preview (estimate from current snapshot, ${affected.length} active claim(s)):\n${previewLines.join('\n')}`;
    const reason = window.prompt(`${previewMsg}\n\nReason for emergency shelter closure:`, 'Facility emergency — reroute all demand');
    if (reason === null) return;
    try {
      const r = await api('COORDINATOR', 'POST', `shelters/${s.shelterId}/close`, { reason: reason.trim() || 'Emergency closure', expectedVersion: s.version, autoReroute: true });
      const sm = r.summary || {};
      const perClaim = (r.results || []).map((x: any) => `${x.claimId}: ${x.outcome}${x.targetShelterId ? ` → ${x.targetShelterId}` : ''}${x.reason ? ` (${x.reason})` : ''}`).join(' · ');
      say('ok', `Closed ${s.shelterId}: ${sm.totalAffected ?? 0} affected · ${sm.rerouted ?? 0} rerouted · ${sm.needsManualAction ?? 0} need manual action.${perClaim ? ` ${perClaim}` : ''}`);
    } catch (e: any) { say('err', `${e.status || ''} ${e.data?.errorCode || ''}: ${e.message}`); }
    await refreshAll();
  }
  async function reopenShelter(s: any) {
    try {
      const r = await api('COORDINATOR', 'POST', `shelters/${s.shelterId}/reopen`, { expectedVersion: s.version });
      say('ok', `Reopened ${r.shelterId || s.shelterId} (${r.status || 'OPEN'})`);
    } catch (e: any) { say('err', `${e.status || ''} ${e.data?.errorCode || ''}: ${e.message}`); }
    await refreshAll();
  }
  async function verifyChain() {
    try {
      const r = await api(role, 'GET', 'audit/verify');
      setAuditVerify(r);
      say('info', r.verified
        ? `Audit chain verified: ${r.chainsChecked} chain(s), ${r.eventsChecked} event(s)`
        : `TAMPER DETECTED in ${(r.tamperedEvents || []).length} event(s)`);
    } catch (e: any) { say('err', `${e.status || ''} ${e.data?.errorCode || ''}: ${e.message}`); }
  }
  async function simulateTamper() {
    const r = await apiDetailed(role, 'POST', 'ops/audit/simulate-tamper', {});
    if (r.status === 403) say('err', 'ALLOW_DEMO_RESET required');
    else if (r.status >= 400) say('err', `${r.status} ${r.data.errorCode || ''}: ${r.data.message}`);
    else { setAuditVerify(null); say('info', `Tampered event ${r.data.pk} seq ${r.data.seq} written. Run Verify Chain to detect it.`); }
  }
  async function loadTimeline() {
    try {
      const r = await api(role, 'GET', 'system/timeline?limit=250');
      setTimeline(r);
      setFrameIndex(Math.max(0, (r.frames?.length || 0) - 1));
    } catch (e: any) { say('err', `${e.status || ''} ${e.data?.errorCode || ''}: ${e.message}`); }
  }

  // ---- Demo Lab fault matrix -----------------------------------------------
  async function testSurgeBlock() {
    if (!surgeMode) {
      setFaultResult('Cold-Wave Surge is OFF — enable Surge first to test the 409 lock without creating a claim.');
      return;
    }
    setFaultResult('Testing surge lock…');
    try {
      const lowShelter = shelters.find((s) => s.status !== 'CLOSED' && ['LOW', 'MEDIUM'].includes(s.urgency));
      const b = allBundles.find((x) => x.availableQty > 0);
      if (!lowShelter || !b) { setFaultResult('Need an open LOW/MEDIUM shelter and a bundle with stock.'); return; }
      const r = await apiDetailed(role, 'POST', 'claims', {
        hubId: b.hubId, bundleId: b.bundleId, shelterId: lowShelter.shelterId, itemType: b.itemType,
        requestedQty: 1, expectedVersion: b.version, demoMode,
      }, uuid());
      if (r.status === 409 && r.data.errorCode === 'SURGE_MODE_CRITICAL_ONLY') {
        setFaultResult(`PASS: ${lowShelter.shelterId} (${lowShelter.urgency}) blocked → 409 SURGE_MODE_CRITICAL_ONLY`);
      } else {
        setFaultResult(`Result: HTTP ${r.status} ${r.data.errorCode || ''} — ${r.data.message || ''}`);
      }
    } catch (e: any) { setFaultResult(`Surge test error: ${e.message}`); }
    await refreshAll();
  }
  async function testTamperCatch() {
    if (role !== 'COORDINATOR') {
      setFaultResult('Switch to Coordinator view to run Test Tamper → Catch.');
      return;
    }
    setFaultResult('Simulating tamper & running SHA-256 verifier…');
    try {
      const t = await apiDetailed(role, 'POST', 'ops/audit/simulate-tamper', {});
      if (t.status >= 400) { setFaultResult(`Tamper failed: HTTP ${t.status} ${t.data.errorCode || ''}`); return; }
      const v = await api(role, 'GET', 'audit/verify');
      setAuditVerify(v);
      setAuditOpen(true);
      const seqs = (v.tamperedEvents || []).map((x: any) => x.seq).join(', ');
      setFaultResult(!v.verified ? `PASS: TAMPER DETECTED (seq ${seqs || '?'}) · Stock/Custody untouched` : 'Unexpected: verifier returned clean after tamper.');
    } catch (e: any) { setFaultResult(`Tamper test error: ${e.message}`); }
  }
  function prefillTransfer(plan: { sourceHubId: string; sourceBundleId: string; targetHubId: string; targetBundleId: string; itemType: ItemType; qty: number }) {
    setTransferDraft(plan);
    setTransferOpen(true);
    say('info', `Prefilled transfer: ${plan.qty} ${plan.itemType} (${plan.sourceHubId} → ${plan.targetHubId}). Review & click Dispatch Transfer.`);
  }

  // ---- Coordinator actions -------------------------------------------------
  async function saveShelter(s: any) {
    const d = shelterDraft[s.shelterId] || { itemType: 'BLANKET', needed: demandOf(s, 'BLANKET').needed, urgency: s.urgency };
    try {
      const r = await api('COORDINATOR', 'PATCH', `shelters/${s.shelterId}`, { itemType: d.itemType, needed: Number(d.needed), urgency: d.urgency, expectedVersion: s.version });
      say('ok', `Updated ${s.shelterId}${r.rerouteRecommended ? ' — reroute recommended (demand dropped below in-transit)' : ''}`);
    } catch (e: any) { say('err', `${e.status || ''} ${e.data?.errorCode || ''}: ${e.message}`); }
    await refreshAll();
  }

  async function createBundle() {
    try {
      const r = await api('COORDINATOR', 'POST', `hubs/${newBundle.hubId}/bundles`, { itemType: newBundle.itemType, qty: Number(newBundle.qty), sizeMix: newBundle.sizeMix || null }, uuid());
      say('ok', `Created bundle ${r.bundleId} (${r.itemType}, ${r.totalQty})`);
    } catch (e: any) { say('err', `${e.status || ''} ${e.data?.errorCode || ''}: ${e.message}`); }
    await refreshAll();
  }

  async function restock(b: any) {
    const d = restockDraft[b.bundleId] || { qty: 10, note: '' };
    try {
      const r = await api('COORDINATOR', 'POST', `hubs/${b.hubId}/bundles/${b.bundleId}/restock`, { addedQty: Number(d.qty), sourceNote: d.note }, uuid());
      say('ok', `Restocked ${b.bundleId} → available ${r.availableQty}/${r.totalQty}`);
    } catch (e: any) { say('err', `${e.status || ''} ${e.data?.errorCode || ''}: ${e.message}`); }
    await refreshAll();
  }

  async function resetDemo() {
    try {
      // reseed is COORDINATOR-only on AWS: always use coordinator credentials
      const res = await fetch(`${API_BASE}/v1/seed`, { method: 'POST', headers: authHeaders('COORDINATOR') });
      if (!res.ok) throw new Error(`HTTP ${res.status}`);
      say('info', 'Demo data reseeded.');
    } catch { say('err', 'Reset unavailable — needs the local server with ALLOW_DEMO_RESET=true'); }
    await refreshAll();
  }

  // ---- Demo Lab: 20-volunteer stampede -------------------------------------
  async function runStampede() {
    setStampedeSummary('running…');
    setTiles(Array.from({ length: 20 }, () => ({ state: 'pending', text: 'Pending' })));
    await fetch(`${API_BASE}/v1/seed`, { method: 'POST', headers: authHeaders('COORDINATOR') }).catch(() => null);
    const freshShelters = (await api(role, 'GET', 'shelters')).items || [];
    setShelters(freshShelters);
    try {
      const hub = 'HUB-KOL-01';
      const list = (await api(role, 'GET', `hubs/${hub}/bundles?limit=50`)).items || [];
      const target = list.find((b: any) => b.bundleId === 'BND-STAMPEDE-01' && b.availableQty === 10)
        || list.find((b: any) => b.availableQty === 10)
        || list.find((b: any) => b.availableQty > 0);
      if (!target) throw new Error('no bundle with stock for the stampede');
      const shelterList = freshShelters.length ? freshShelters : shelters;
      const shelter = shelterList.find((s: any) => demandOf(s, target.itemType).remainingDemand >= 10) || shelterList[0];
      if (!shelter) throw new Error('no shelter available');
      const body = { hubId: hub, bundleId: target.bundleId, shelterId: shelter.shelterId, itemType: target.itemType, requestedQty: 10, expectedVersion: target.version, demoMode };
      const keys = Array.from({ length: 20 }, () => uuid());
      // 503/429 = concurrency throttling on small accounts: retry the SAME
      // idempotent request with exponential backoff + full jitter (max 4),
      // and report how many throttles were absorbed.
      let throttled = 0;
      const call = async (k: string, user: string) => {
        for (let attempt = 0; ; attempt++) {
          const r = await apiDetailed(role, 'POST', 'claims', body, k, user);
          if (![503, 429].includes(r.status) || attempt >= 4) return r;
          throttled += 1;
          await new Promise((res) => setTimeout(res, 50 * 2 ** attempt + Math.random() * 50));
        }
      };
      const results = await Promise.all(keys.map((k, i) => call(k, `stampede-${i}`).then((r) => ({ ...r, key: k, i }))));
      results.forEach((r) => setTiles((prev) => {
        const next = [...prev];
        next[r.i] = r.status === 200
          ? { state: 'ok', text: `200 OK · ${r.ms}ms · ${String(r.data.claimId).slice(0, 10)}…` }
          : { state: 'conflict', text: `${r.status} Conflict · ${r.ms}ms · Stock: ${r.data.currentAvailableQty ?? 0}` };
        return next;
      }));
      const winner = results.find((r) => r.status === 200);
      const winnerUser = winner ? `stampede-${winner.i}` : undefined;
      if (!winner) throw new Error('no winning claim in stampede');
      const replays = [];
      for (let i = 0; i < 3; i++) replays.push(await call(winner.key, winnerUser as string));
      const sameId = replays.filter((r) => r.status === 200 && r.data.claimId === winner.data.claimId).length;
      const after = (await api(role, 'GET', `hubs/${hub}/bundles?limit=50`)).items.find((b: any) => b.bundleId === target.bundleId);
      setStampedeSummary(`${sameId === 3 ? 'Idempotency Replay Verified' : 'Replay check FAILED'} (${sameId}/3 returned same claimId, availableQty ${after?.availableQty === 0 ? 'still 0' : `= ${after?.availableQty}`}) · throttles absorbed: ${throttled}`);
    } catch (e: any) {
      setStampedeSummary(`Stampede error: ${e.message}`);
    }
    await refreshAll();
  }

  // ---- render helpers -------------------------------------------------------
  const volunteerBundles = bundles.filter((b) => itemTab === 'ALL' || b.itemType === itemTab);
  const partialClaims = claims.filter((c) => c.status === 'PARTIALLY_DELIVERED');
  const timelineFrames: any[] = timeline?.frames || [];
  const timelineIndex = timelineFrames.length ? Math.min(frameIndex, timelineFrames.length - 1) : 0;
  const timelineFrame = timelineFrames[timelineIndex];

  // #7: Shelter starvation / SLA breach risk (uses existing lastDeliveredAt + exposureZone)
  const slaThresholdMin = demoMode ? 2 : 120;
  const slaRisk = (s: any) => {
    if (s.status === 'CLOSED') return null;
    const totalRem = ITEM_TYPES.reduce((acc, t) => acc + Math.max(0, demandOf(s, t).remainingDemand), 0);
    if (totalRem <= 0 || !(s.urgency === 'CRITICAL' || s.exposureZone === 'OPEN_AIR')) return null;
    if (!s.lastDeliveredAt) return null; // avoid false positives before first delivery on fresh seed
    const mins = Math.max(0, Math.round((now - Date.parse(s.lastDeliveredAt)) / 60000));
    if (mins >= slaThresholdMin) return { mins, totalRem };
    return null;
  };

  // #2: Deterministic rebalancing plan (surplus hub -> depleted hub of same itemType)
  const rebalancePlan = (() => {
    for (const it of ITEM_TYPES) {
      const ofType = allBundles.filter((b) => (b.itemType || 'BLANKET') === it);
      if (ofType.length < 2) continue;
      const byHub = new Map<string, number>();
      for (const b of ofType) byHub.set(b.hubId, (byHub.get(b.hubId) || 0) + (b.availableQty || 0));
      if (byHub.size < 2) continue;
      const ranked = [...byHub.entries()].sort((a, b) => b[1] - a[1]);
      const [maxHub, maxQty] = ranked[0];
      const [minHub, minQty] = ranked[ranked.length - 1];
      if (maxHub !== minHub && maxQty - minQty >= 20) {
        const src = ofType.filter((b) => b.hubId === maxHub).sort((a, b) => b.availableQty - a.availableQty)[0];
        const tgt = ofType.find((b) => b.hubId === minHub);
        const qty = Math.min(Math.floor((maxQty - minQty) / 2), src.availableQty, 25);
        if (src && tgt && qty >= 5) {
          return { sourceHubId: maxHub, sourceBundleId: src.bundleId, targetHubId: minHub, targetBundleId: tgt.bundleId, itemType: it, qty, srcAvail: maxQty, tgtAvail: minQty };
        }
      }
    }
    return null;
  })();

  // #1: Hotspot & contention cluster (demand concentration + recent 409 spikes)
  const openShelters = shelters.filter((s) => s.status !== 'CLOSED');
  const highCritOpen = openShelters.filter((s) => ['HIGH', 'CRITICAL'].includes(s.urgency) && ITEM_TYPES.some((t) => demandOf(s, t).remainingDemand > 0));
  const totalNetworkDeficit = openShelters.reduce((acc, s) => acc + ITEM_TYPES.reduce((a, t) => a + Math.max(0, demandOf(s, t).remainingDemand), 0), 0);
  const recentConflicts = audit.filter((e) => e.eventType === 'CONFLICT_409' && ['STOCK_CONFLICT', 'CONCURRENT_CONTENTION'].includes(String(e.metadata?.errorCode || '')));
  const conflictCounts = new Map<string, number>();
  for (const e of recentConflicts) {
    const id = String(e.entityId || e.metadata?.bundleId || 'unknown');
    conflictCounts.set(id, (conflictCounts.get(id) || 0) + 1);
  }
  const topConflict = [...conflictCounts.entries()].sort((a, b) => b[1] - a[1])[0] || null;
  const hotspotActive = highCritOpen.length >= 2 || (topConflict !== null && topConflict[1] >= 3);

  // #3: Claim lifecycle trace from audit events
  const traceEvents = selectedClaimTrace
    ? [...audit]
        .filter((e) => e.claimId === selectedClaimTrace || e.entityId === selectedClaimTrace)
        .sort((a, b) => String(a.createdAt).localeCompare(String(b.createdAt)) || ((a.seq ?? Number.MAX_SAFE_INTEGER) - (b.seq ?? Number.MAX_SAFE_INTEGER)))
    : [];

  const renderResolveControls = (c: any, coordinator: boolean) => (
    <div className="row">
      <select value={rerouteTarget[c.claimId] || ''} onChange={(e) => setRerouteTarget((m) => ({ ...m, [c.claimId]: e.target.value }))}>
        <option value="">target shelter…</option>
        {(rerouteOpts[c.claimId] || shelters).map((s: any) => (
          <option key={s.shelterId} value={s.shelterId}>{s.name} ({demandOf(s, c.itemType).remainingDemand} left)</option>
        ))}
      </select>
      <button className="secondary" onClick={() => rerouteTarget[c.claimId] ? doReassign(c, rerouteTarget[c.claimId]) : say('err', 'Pick a target shelter for the remainder first')}>Reassign remainder</button>
      {coordinator
        ? <button className="secondary" onClick={() => doReturn(c, '')}>Log return (coordinator override)</button>
        : <>
            <input inputMode="numeric" maxLength={4} style={{ width: 80 }} placeholder="hub PIN"
              value={pinByClaim[`ret-${c.claimId}`] || ''}
              onChange={(e) => setPinByClaim((m) => ({ ...m, [`ret-${c.claimId}`]: e.target.value }))} />
            <button className="secondary" onClick={() => doReturn(c, pinByClaim[`ret-${c.claimId}`] || '')}>Return remainder</button>
          </>}
    </div>
  );

  return (
    <div>
      <header>
        <div>
          <h1>🧣 Garmahat — Winter Relief Dispatch</h1>
          <p>Atomic claims · shelter demand guards · partial drop-off · offline queue · audit ledger</p>
        </div>
        <div className="row" style={{ marginTop: 0 }}>
          <label className="demo-toggle">
            <input type="checkbox" checked={demoMode} onChange={(e) => setDemoMode(e.target.checked)} /> Demo Mode (25s lease)
          </label>
          <label className="demo-toggle">
            <input type="checkbox" checked={offline} onChange={(e) => setOffline(e.target.checked)} /> Simulate Offline
          </label>
          {!authClaims && <label className="demo-toggle">Acting as:&nbsp;
            <select value={demoUser} onChange={(e) => switchUser(e.target.value)}>
              <option value="demo-volunteer-1">volunteer-1</option>
              <option value="vol-demo-2">vol-demo-2</option>
            </select>
          </label>}
          <button className={role === 'VOLUNTEER' ? '' : 'secondary'} onClick={() => setRole('VOLUNTEER')}>Volunteer</button>
          <button className={role === 'COORDINATOR' ? '' : 'secondary'} onClick={() => setRole('COORDINATOR')}>Coordinator</button>
          <button className="secondary" onClick={() => setLabOpen((v) => !v)}>Demo Lab</button>
          <button className="secondary" onClick={refreshAll}>Refresh</button>
          <button className="secondary" onClick={resetDemo}>Reset demo data</button>
        </div>
      </header>
      <div className="demo-auth-bar">
        <span className="muted">Demo sign-in (public hackathon accounts):</span>
        {DEMO_ACCOUNTS.map((a) => (
          <button key={a.username} className={activeUser === a.username ? '' : 'secondary'} onClick={() => signIn(a)}>{a.label}</button>
        ))}
        {authClaims && (
          <span className="claims-badge" title={`Full JWT claims: sub=${authClaims.sub} groups=${JSON.stringify(authClaims['cognito:groups'] || [])}`}>
            JWT: sub {String(authClaims.sub).slice(0, 8)}… · groups [{groupList(authClaims['cognito:groups']).join(', ') || 'none'}] · exp {new Date(authClaims.exp * 1000).toLocaleTimeString()}
          </span>
        )}
        {authClaims && <button className="secondary" onClick={signOut}>Sign out</button>}
        <details className="advanced">
          <summary>Advanced (manual JWT)</summary>
          <div className="row">
            <input style={{ width: 260 }} placeholder="paste Cognito JWT" value={jwtDraft} onChange={(e) => setJwtDraft(e.target.value)} />
            <button className="secondary" onClick={saveJwt}>Use token</button>
          </div>
        </details>
      </div>

      {labOpen && (
        <div className="drawer" role="region" aria-label="Demo Lab">
          <div className="row" style={{ marginTop: 0 }}>
            <strong>Demo Lab</strong>
            <button onClick={runStampede}>Run 20-Volunteer Stampede</button>
            <button className="secondary" onClick={testSurgeBlock}>Test Surge Block</button>
            {role === 'COORDINATOR' && <button className="secondary" onClick={testTamperCatch}>Test Tamper → Catch</button>}
            <button className="secondary" onClick={() => setLabOpen(false)}>Close</button>
            {stampedeSummary && <span className="muted">{stampedeSummary}</span>}
          </div>
          {faultResult && <div className="fault-result">{faultResult}</div>}
          {role === 'COORDINATOR' && opsMetrics && (
            <div className="ops-panel">
              <strong>Ops &amp; Telemetry</strong>{' '}
              <span className="muted">
                p50 {opsMetrics.latencyMs?.p50 ?? '—'}ms · p95 {opsMetrics.latencyMs?.p95 ?? '—'}ms · max {opsMetrics.latencyMs?.max ?? '—'}ms
                {' · '}200: {opsMetrics.outcomes?.claimed200} · 409: {opsMetrics.outcomes?.conflict409} · replay: {opsMetrics.outcomes?.idempotentReplay} · rollback: {opsMetrics.outcomes?.leaseRollback}
                {' · '}surge-blocked: {opsMetrics.outcomes?.surgeBlocked} · quota-blocked: {opsMetrics.outcomes?.quotaBlocked}
                {' · '}DLQ depth: {opsMetrics.dlqDepth} · stock drift: {opsMetrics.stockDrift} · custody drift: {opsMetrics.custodyDrift}
              </span>
              <div className="row">
                <button className="secondary" onClick={injectFault}>Inject Fault</button>
                <button className="secondary" onClick={replayDlq}>Replay DLQ</button>
                <button className="secondary" onClick={loadOps}>Refresh Ops</button>
              </div>
            </div>
          )}
          <div className="stampede-grid">
            {tiles.map((t, i) => (
              <div key={i} className={`tile ${t.state}`}>
                <div className="tile-head">Volunteer {i + 1}</div>
                <div className="tile-body">{t.text}</div>
              </div>
            ))}
          </div>
        </div>
      )}

      {surgeMode && (
        <div className="surge-banner" role="alert">
          ❄ COLD-WAVE SURGE ACTIVE — HIGH &amp; CRITICAL SHELTERS ONLY
          {role === 'COORDINATOR' && <button className="secondary" style={{ marginLeft: 12 }} onClick={toggleSurge}>Disable Surge</button>}
        </div>
      )}
      <main>
        {toast && <div className={`toast ${toast.kind}`} role="status" aria-live="polite">{toast.text}</div>}

        {role === 'VOLUNTEER' ? (
          <>
            {quota && (
              <div className="quota-pill">
                Quota: {quota.activeClaimCount}/2 Claims · {quota.activeQtyHeld}/25 Items · Reliability: {quota.reliabilityScore}/100
              </div>
            )}
            {recommendations.length > 0 && (
              <section>
                <h2>Priority Missions (Recommended)</h2>
                <div className="mission-strip">
                  {recommendations.map((m) => (
                    <div className="card mission" key={`${m.bundleId}-${m.shelterId}`}>
                      <strong>{ITEM_ICON[m.itemType]} {m.itemType}</strong> <span className="muted">{m.bundleId} → {m.shelterId}</span>
                      <div className="muted">qty {m.recommendedQty} · score {m.score}</div>
                      <div className="row" style={{ marginTop: 4 }}>
                        {m.reasons.map((r: string) => <span key={r} className="chip chip-cyan">{r}</span>)}
                      </div>
                      <div className="row"><button onClick={() => oneTapClaim(m)}>1-Tap Claim</button></div>
                    </div>
                  ))}
                </div>
              </section>
            )}
            <section>
              <h2>Available bundles</h2>
              <div className="row" style={{ marginTop: 0 }}>
                <label>Hub:&nbsp;
                  <select value={hubId} onChange={(e) => setHubId(e.target.value)}>
                    {hubs.map((h) => <option key={h.hubId} value={h.hubId}>{h.name} ({h.hubId})</option>)}
                  </select>
                </label>
                <div className="tabs">
                  {(['ALL', ...ITEM_TYPES] as const).map((t) => (
                    <button key={t} className={`tab${itemTab === t ? ' active' : ''}`} onClick={() => setItemTab(t as any)}>
                      {t === 'ALL' ? 'All' : `${ITEM_ICON[t]} ${t}`}
                    </button>
                  ))}
                </div>
              </div>
              <div className="grid" style={{ marginTop: 12 }}>
                {volunteerBundles.map((b) => (
                  <div className="card" key={b.bundleId}>
                    <h3>{ITEM_ICON[b.itemType]} {b.bundleId} {pill(b.itemType)}</h3>
                    <div className="muted">available {b.availableQty} / {b.totalQty} · version {b.version}{b.sizeMix ? ` · sizes ${b.sizeMix}` : ''}</div>
                    <div style={{ margin: '6px 0' }}>{pill(b.status)}</div>
                    <label>Qty:&nbsp;
                      <input type="number" min={1} max={100} style={{ width: 70 }} value={qtyByBundle[b.bundleId] ?? 10}
                        onChange={(e) => setQtyByBundle((m) => ({ ...m, [b.bundleId]: Number(e.target.value) }))} />
                    </label>
                    <div className="row">
                      <select value={shelterByBundle[b.bundleId] || ''} onChange={(e) => setShelterByBundle((m) => ({ ...m, [b.bundleId]: e.target.value }))}>
                        <option value="">nearest shelter with demand…</option>
                        {shelters.filter((s) => s.status !== 'CLOSED').map((s) => <option key={s.shelterId} value={s.shelterId}>{s.name} ({demandOf(s, b.itemType).remainingDemand} left)</option>)}
                      </select>
                    </div>
                    <div className="row">
                      <button disabled={b.availableQty <= 0} onClick={() => doClaim(b)}>Claim bundle</button>
                      {demoMode && <button className="secondary" disabled={b.availableQty <= 0} onClick={() => doDoubleTap(b)}>Simulate 3× Double-Tap</button>}
                      <span className="muted lease-mode">{demoMode ? 'demo 25s lease' : 'prod 45m lease'}</span>
                    </div>
                    {conflictByBundle[b.bundleId] && (
                      <div className="occ-pill" role="alert">
                        OCC Conflict: sent <strong>v{conflictByBundle[b.bundleId].sentVersion}</strong> → live <strong>v{b.version}</strong> ({b.availableQty} left)
                        <button className="secondary" style={{ marginLeft: 8, padding: '3px 8px', fontSize: 12 }} onClick={() => { setConflictByBundle((m) => { const n = { ...m }; delete n[b.bundleId]; return n; }); refreshAll(); }}>Sync &amp; Re-check</button>
                      </div>
                    )}
                    {doubleTapResult && doubleTapResult.bundleId === b.bundleId && <p className="muted">{doubleTapResult.text}</p>}
                  </div>
                ))}
                {volunteerBundles.length === 0 && <p className="muted">No bundles of this type at this hub.</p>}
              </div>
            </section>

            <section>
              <h2>Accept a peer hand-off</h2>
              <p className="muted">If another volunteer is stranded, they give you a claim ID and a 6-digit code.</p>
              <div className="row">
                <input style={{ width: 260 }} placeholder="claimId (CLM-…)" value={handoffClaimId} onChange={(e) => setHandoffClaimId(e.target.value)} />
                <input inputMode="numeric" maxLength={6} style={{ width: 110 }} placeholder="6-digit code" value={acceptCode} onChange={(e) => setAcceptCode(e.target.value)} />
                <button onClick={() => doHandoffAccept({ claimId: handoffClaimId }, acceptCode)}>Accept hand-off</button>
              </div>
            </section>
            <section>
              <h2>Offline queue {queue.length > 0 && <span className="pill">{queue.length}</span>}</h2>
              {queue.length === 0 && <p className="muted">Empty. Toggle “Simulate Offline” and claim to enqueue a safe-retry mutation.</p>}
              {queue.map((q) => (
                <div key={q.idempotencyKey} className={`queue-entry ${q.status.toLowerCase()}`}>
                  <span className={`badge ${q.status.toLowerCase()}`}>{q.status}</span>{' '}
                  <code>{q.method} /{q.path}</code>{' '}
                  <span className="muted">Safe Retry Ready (Key: {q.idempotencyKey.slice(0, 8)}…) · attempts {q.attempts}</span>
                  {q.lastError && <span className="muted"> · {q.lastError}</span>}
                  {q.status === 'CONFLICT' && (
                    <button className="secondary" style={{ marginLeft: 8 }} onClick={() => { setQueue((cur) => removeEntry(cur, q.idempotencyKey)); refreshAll(); }}>
                      Stock changed while offline — Refresh &amp; Dismiss
                    </button>
                  )}
                  {q.status === 'FAILED' && (
                    <>
                      <button className="secondary" style={{ marginLeft: 8 }} onClick={() => { const fresh = refreshQueuedAuth(q); queueRef.current = fresh; setQueue(fresh); }}>Retry</button>
                      <button className="secondary" style={{ marginLeft: 6 }} onClick={() => setQueue((cur) => removeEntry(cur, q.idempotencyKey))}>Dismiss</button>
                    </>
                  )}
                </div>
              ))}
            </section>

            <section>
              <h2>My claims</h2>
              {claims.length === 0 && <p className="muted">No claims yet.</p>}
              {claims.map((c) => (
                <div className="card" key={c.claimId} style={{ marginBottom: 10 }}>
                  <strong>{c.claimId}</strong> {pill(c.status)} {pill(c.itemType)}{' '}
                  <span className="muted">{c.qty} items · {c.hubId} → {c.shelterId} {c.remainderQty ? `· remainder ${c.remainderQty}` : ''}</span>
                  {c.manualActionRequired && (
                    <div className="manual-action-banner" role="alert">
                      <strong>Shelter Closed — Return to Hub / Reassign</strong>
                      {c.manualActionReason ? <span className="muted"> · {c.manualActionReason}</span> : null}
                    </div>
                  )}
                  {c.status === 'CLAIMED' && (
                    <div className="row">
                      <Countdown expiresAt={c.leaseExpiresAt} now={now} />
                      <label>PIN:&nbsp;
                        <input inputMode="numeric" maxLength={4} style={{ width: 90 }} placeholder="from hub staff"
                          value={pinByClaim[c.claimId] || ''} onChange={(e) => setPinByClaim((m) => ({ ...m, [c.claimId]: e.target.value }))} />
                      </label>
                      <button onClick={() => doPickup(c)} disabled={!/^\d{4}$/.test(pinByClaim[c.claimId] || '')}>Confirm pickup</button>
                      <button className="secondary" onClick={() => doCancel(c)}>Cancel Claim (No Penalty)</button>
                      {(extendedByClaim[c.claimId] ?? c.extensionCount ?? 0) >= 1
                        ? <span className="extended-badge" title="Lease extension already used">Extended (1/1)</span>
                        : <button className="secondary" onClick={() => doExtend(c)}>+15s Delay? Extend Lease (1×)</button>}
                    </div>
                  )}
                  {['CLAIMED', 'PICKED_UP'].includes(c.status) && (
                    <div className="row">
                      <button className="secondary" onClick={() => loadRerouteOptions(c)}>Load reroute options</button>
                      <select value={rerouteTarget[c.claimId] || ''} onChange={(e) => setRerouteTarget((m) => ({ ...m, [c.claimId]: e.target.value }))}>
                        <option value="">target shelter…</option>
                        {(rerouteOpts[c.claimId] || []).map((s: any) => <option key={s.shelterId} value={s.shelterId}>{s.name} ({s.remainingDemand} left)</option>)}
                      </select>
                      <button className="secondary" onClick={() => doReroute(c)}>Reroute {c.status === 'CLAIMED' ? '(before expiry)' : '(mid-route)'}</button>
                    </div>
                  )}
                  {c.status === 'PICKED_UP' && (
                    <div className="row">
                      <label>Delivered:&nbsp;
                        <input type="number" min={1} max={c.qty} style={{ width: 70 }} value={deliverByClaim[c.claimId] ?? c.qty}
                          onChange={(e) => setDeliverByClaim((m) => ({ ...m, [c.claimId]: Number(e.target.value) }))} />
                      </label>
                      <button onClick={() => doDropoff(c)}>Confirm drop-off</button>
                      <button className="secondary" onClick={() => doHandoffInitiate(c)}>Stranded? Hand Off to Peer</button>
                      {handoffByClaim[c.claimId] && (
                        <span className="handoff-code">
                          code <strong>{handoffByClaim[c.claimId].handoffCode}</strong>{' '}
                          <Countdown expiresAt={handoffByClaim[c.claimId].handoffExpiresAt} now={now} />
                        </span>
                      )}
                      <span className="muted">less than {c.qty} → PARTIALLY_DELIVERED with remainder held</span>
                    </div>
                  )}
                  {c.status === 'PARTIALLY_DELIVERED' && renderResolveControls(c, false)}
                  {c.status === 'PICKED_UP' && (
                    <div className="row">
                      <input inputMode="numeric" maxLength={6} style={{ width: 110 }} placeholder="rescue code"
                        value={handoffCodeByClaim[c.claimId] || ''} onChange={(e) => setHandoffCodeByClaim((m) => ({ ...m, [c.claimId]: e.target.value }))} />
                      <button className="secondary" onClick={() => doHandoffAccept(c, handoffCodeByClaim[c.claimId])}>Rescue / Accept Hand-Off</button>
                    </div>
                  )}
                </div>
              ))}
            </section>

            <section>
              <h2>Shelters & demand</h2>
              <div className="grid">
                {shelters.map((s) => (
                  <div className="card" key={s.shelterId}>
                    <h3>{s.name}</h3>
                    <div className="muted">{s.shelterId} · {s.address}</div>
                    <div style={{ margin: '6px 0' }}>{pill(s.urgency)}</div>
                    {ITEM_TYPES.map((t) => {
                      const d = demandOf(s, t);
                      return <div key={t} className={d.remainingDemand < 0 ? 'over-demand' : ''}>{ITEM_ICON[t]} needed {d.needed} · in-transit {d.inTransit} · delivered {d.delivered} · remaining {d.remainingDemand}</div>;
                    })}
                  </div>
                ))}
              </div>
            </section>
          </>
        ) : (
          <>
            <div className="row" style={{ marginTop: 0 }}>
              <button className={surgeMode ? 'danger' : 'secondary'} onClick={toggleSurge}>
                {surgeMode ? 'Disable Cold-Wave Surge' : 'Enable Cold-Wave Surge'}
              </button>
              <span className="muted">config v{configVersion} · while active, LOW/MEDIUM shelter claims get 409 SURGE_MODE_CRITICAL_ONLY</span>
            </div>
            {invariant && (
              <div className={`invariant-pill ${invariant.balanced ? 'ok' : 'bad'}`}>
                {invariant.balanced
                  ? `Ledger Balanced: Stock Drift: 0 · Custody Drift: 0 (${invariant.totals.totalQty} Total = ${invariant.totals.availableQty} Avail + ${invariant.totals.inTransitQty} In-Transit + ${invariant.totals.remainderHeldQty} Held + ${invariant.totals.deliveredQty} Delivered)`
                  : `INVARIANT VIOLATION: Stock Drift = ${invariant.stockDrift ?? invariant.totalDrift} · Custody Drift = ${invariant.custodyDrift}`}
              </div>
            )}
            {alerts.length > 0 && (
              <div className="alert-banner" role="alert">⚠ {alerts.length} lease(s) expired — stock rolled back automatically</div>
            )}

            {(hotspotActive || rebalancePlan) && (
              <div className="hotspot-card" role="region" aria-label="Hotspot and Rebalancing">
                <div className="hotspot-head">
                  <strong>{hotspotActive ? 'Hotspot Cluster Detected' : 'Network Rebalance Opportunity'}</strong>
                  <span className="muted">
                    {highCritOpen.length} HIGH/CRITICAL shelter(s) · {totalNetworkDeficit} total deficit
                    {topConflict ? ` · hot key ${topConflict[0]} (${topConflict[1]}× 409s)` : ''}
                  </span>
                </div>
                {rebalancePlan && (
                  <div className="muted" style={{ marginTop: 4 }}>
                    Rebalance suggestion: <strong>{rebalancePlan.sourceHubId}</strong> ({rebalancePlan.srcAvail} avail) → <strong>{rebalancePlan.targetHubId}</strong> ({rebalancePlan.tgtAvail} avail) · move {rebalancePlan.qty} {rebalancePlan.itemType}
                  </div>
                )}
                <div className="row">
                  {!surgeMode && highCritOpen.length >= 2 && (
                    <button className="danger" onClick={toggleSurge}>Enable Cold-Wave Surge</button>
                  )}
                  {rebalancePlan && (
                    <button className="secondary" onClick={() => prefillTransfer(rebalancePlan)}>
                      Prefill Transfer ({rebalancePlan.qty} {rebalancePlan.itemType})
                    </button>
                  )}
                </div>
              </div>
            )}

            <section>
              <h2>Hubs & pickup PINs</h2>
              <div className="grid">
                {hubs.map((h) => {
                  const hb = allBundles.filter((b) => b.hubId === h.hubId);
                  const avail = hb.reduce((a, b) => a + b.availableQty, 0);
                  return (
                    <div className="card" key={h.hubId}>
                      <h3>{h.name}</h3>
                      <div className="muted">{h.hubId} · {h.address} · <a href={`tel:${h.coordinatorPhone}`}>{h.coordinatorPhone}</a></div>
                      <div>Pickup PIN: <strong>{h.pickupPin}</strong></div>
                      <div className="muted">{hb.length} bundles · {avail} items available</div>
                    </div>
                  );
                })}
              </div>
            </section>

            <section>
              <h2>Volunteer reliability</h2>
              {volunteers.length === 0 && <p className="muted">No volunteer activity yet.</p>}
              {volunteers.length > 0 && (
                <table>
                  <thead><tr><th>Volunteer</th><th>Active</th><th>Delivered</th><th>Expired</th><th>Cancelled</th><th>Reliability</th></tr></thead>
                  <tbody>
                    {volunteers.map((v) => (
                      <tr key={v.userId}>
                        <td>{v.userId}</td>
                        <td>{v.activeClaimCount} / {v.activeQtyHeld} items</td>
                        <td>{v.deliveredCount}</td><td>{v.expiredCount}</td><td>{v.cancelledCount}</td>
                        <td>
                          {v.reliabilityScore}/100
                          {v.reliabilityScore < 40 && <span className="badge failed" style={{ marginLeft: 6 }}>High No-Show Risk</span>}
                        </td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              )}
            </section>
            <section>
              <h2>Inventory: create & restock</h2>
              <div className="card" style={{ marginBottom: 10 }}>
                <strong>New bundle</strong>
                <div className="row">
                  <select value={newBundle.hubId} onChange={(e) => setNewBundle({ ...newBundle, hubId: e.target.value })}>
                    {hubs.map((h) => <option key={h.hubId} value={h.hubId}>{h.hubId}</option>)}
                  </select>
                  <select value={newBundle.itemType} onChange={(e) => setNewBundle({ ...newBundle, itemType: e.target.value as ItemType })}>
                    {ITEM_TYPES.map((t) => <option key={t}>{t}</option>)}
                  </select>
                  <input type="number" min={1} max={500} style={{ width: 80 }} value={newBundle.qty}
                    onChange={(e) => setNewBundle({ ...newBundle, qty: Number(e.target.value) })} />
                  <input placeholder="size mix (optional)" value={newBundle.sizeMix} onChange={(e) => setNewBundle({ ...newBundle, sizeMix: e.target.value })} />
                  <button onClick={createBundle}>Create bundle</button>
                </div>
              </div>
              <table>
                <thead><tr><th>Bundle</th><th>Type</th><th>Available</th><th>Version</th><th>Restock</th></tr></thead>
                <tbody>
                  {allBundles.map((b) => {
                    const d = restockDraft[b.bundleId] || { qty: 10, note: '' };
                    return (
                      <tr key={`${b.hubId}/${b.bundleId}`}>
                        <td>{b.bundleId}<div className="muted">{b.hubId}</div></td>
                        <td>{pill(b.itemType)}</td>
                        <td>{b.availableQty}/{b.totalQty}</td>
                        <td>{b.version}</td>
                        <td>
                          <div className="row" style={{ marginTop: 0 }}>
                            <input type="number" min={1} max={500} style={{ width: 70 }} value={d.qty}
                              onChange={(e) => setRestockDraft((m) => ({ ...m, [b.bundleId]: { ...d, qty: Number(e.target.value) } }))} />
                            <input placeholder="source note" value={d.note}
                              onChange={(e) => setRestockDraft((m) => ({ ...m, [b.bundleId]: { ...d, note: e.target.value } }))} />
                            <button className="secondary" onClick={() => restock(b)}>Restock</button>
                          </div>
                        </td>
                      </tr>
                    );
                  })}
                </tbody>
              </table>
              <details className="transfer-card" open={transferOpen} onToggle={(e) => setTransferOpen((e.currentTarget as HTMLDetailsElement).open)}>
                <summary><strong>Inter-Hub Transfers</strong> <span className="muted">· {transfers.length} in transit</span></summary>
                <div className="row">
                  <label>From Hub:&nbsp;
                    <select value={transferDraft.sourceHubId} onChange={(e) => setTransferDraft({ ...transferDraft, sourceHubId: e.target.value })}>
                      {hubs.map((h) => <option key={h.hubId} value={h.hubId}>{h.hubId}</option>)}
                    </select>
                  </label>
                  <label>From bundle:&nbsp;
                    <select value={transferSourceBundleId} onChange={(e) => setTransferDraft({ ...transferDraft, sourceBundleId: e.target.value })}>
                      {transferSourceBundles.map((b) => <option key={b.bundleId} value={b.bundleId}>{b.bundleId} ({b.availableQty}/{b.totalQty})</option>)}
                      {transferSourceBundles.length === 0 && <option value="">no bundle of this type</option>}
                    </select>
                  </label>
                  <label>To Hub:&nbsp;
                    <select value={transferDraft.targetHubId} onChange={(e) => setTransferDraft({ ...transferDraft, targetHubId: e.target.value })}>
                      {hubs.map((h) => <option key={h.hubId} value={h.hubId}>{h.hubId}</option>)}
                    </select>
                  </label>
                  <label>To bundle:&nbsp;
                    <select value={transferTargetBundleId} onChange={(e) => setTransferDraft({ ...transferDraft, targetBundleId: e.target.value })}>
                      {transferTargetBundles.map((b) => <option key={b.bundleId} value={b.bundleId}>{b.bundleId} ({b.availableQty}/{b.totalQty})</option>)}
                      {transferTargetBundles.length === 0 && <option value="">no bundle of this type</option>}
                    </select>
                  </label>
                  <label>Item:&nbsp;
                    <select value={transferDraft.itemType} onChange={(e) => setTransferDraft({ ...transferDraft, itemType: e.target.value as ItemType, sourceBundleId: '', targetBundleId: '' })}>
                      {ITEM_TYPES.map((t) => <option key={t}>{t}</option>)}
                    </select>
                  </label>
                  <label>Qty:&nbsp;
                    <input type="number" min={1} max={500} style={{ width: 70 }} value={transferDraft.qty} onChange={(e) => setTransferDraft({ ...transferDraft, qty: Number(e.target.value) })} />
                  </label>
                  <button disabled={!transferSourceBundleId || !transferTargetBundleId} onClick={dispatchTransfer}>Dispatch Transfer</button>
                </div>
                <div className="row" style={{ justifyContent: 'space-between' }}>
                  <strong>IN_TRANSIT queue ({transfers.length})</strong>
                  <button className="secondary" onClick={loadTransfers}>Refresh transfers</button>
                </div>
                {transfers.length === 0 && <p className="muted">No transfers in transit.</p>}
                {transfers.length > 0 && (
                  <table>
                    <thead><tr><th>Transfer</th><th>Item</th><th>Route</th><th>Status</th><th>Actions</th></tr></thead>
                    <tbody>
                      {transfers.map((t) => (
                        <tr key={t.transferId}>
                          <td>{t.transferId}<div className="muted">{t.createdAt || ''}</div></td>
                          <td>{pill(t.itemType)} qty {t.qty}</td>
                          <td>{t.sourceHubId}/{t.sourceBundleId} → {t.targetHubId}/{t.targetBundleId}</td>
                          <td>{pill(t.status)}</td>
                          <td>
                            <div className="row" style={{ marginTop: 0 }}>
                              <button onClick={() => receiveTransfer(t)}>Confirm Receipt</button>
                              <button className="secondary" onClick={() => cancelTransfer(t)}>Cancel</button>
                            </div>
                          </td>
                        </tr>
                      ))}
                    </tbody>
                  </table>
                )}
              </details>
            </section>

            <section>
              <h2>Shelter demand</h2>
              {shelters.map((s) => {
                const d = shelterDraft[s.shelterId] || { itemType: 'BLANKET' as ItemType, needed: demandOf(s, 'BLANKET').needed, urgency: s.urgency };
                const dd = demandOf(s, d.itemType);
                return (
                  <div className="card" key={s.shelterId} style={{ marginBottom: 10 }}>
                    <strong>{s.name}</strong> {pill(s.urgency)} {pill(s.status || 'OPEN')} <span className="muted">version {s.version}</span>
                    {(() => {
                      const sla = slaRisk(s);
                      return sla ? <span className="badge sla-risk" style={{ marginLeft: 6 }}>SLA Breach Risk ({sla.mins}m idle)</span> : null;
                    })()}
                    {s.status === 'CLOSED' && (
                      <div className="muted">
                        Closed: {s.closedReason || 'no reason recorded'}
                        {s.preCloseNeeded ? ` · pre-close needed: ${typeof s.preCloseNeeded === 'object' ? JSON.stringify(s.preCloseNeeded) : s.preCloseNeeded}` : ''}
                      </div>
                    )}
                    <div className="muted">
                      {ITEM_TYPES.map((t) => { const x = demandOf(s, t); return `${ITEM_ICON[t]} need ${x.needed} / transit ${x.inTransit} / deliv ${x.delivered} / remain ${x.remainingDemand}`; }).join('  ·  ')}
                    </div>
                    <div className="row">
                      <select value={d.itemType}
                        onChange={(e) => { const t = e.target.value as ItemType; setShelterDraft((m) => ({ ...m, [s.shelterId]: { ...d, itemType: t, needed: demandOf(s, t).needed } })); }}>
                        {ITEM_TYPES.map((t) => <option key={t}>{t}</option>)}
                      </select>
                      <label>Needed:&nbsp;
                        <input type="number" min={0} style={{ width: 80 }} value={d.needed}
                          onChange={(e) => setShelterDraft((m) => ({ ...m, [s.shelterId]: { ...d, needed: Number(e.target.value) } }))} />
                      </label>
                      <select value={d.urgency} onChange={(e) => setShelterDraft((m) => ({ ...m, [s.shelterId]: { ...d, urgency: e.target.value } }))}>
                        {['LOW', 'MEDIUM', 'HIGH', 'CRITICAL'].map((u) => <option key={u}>{u}</option>)}
                      </select>
                      <button onClick={() => saveShelter(s)}>Save demand</button>
                      {s.status === 'CLOSED'
                        ? <button onClick={() => reopenShelter(s)}>Reopen</button>
                        : <button className="danger" onClick={() => closeShelter(s)}>Emergency Close &amp; Bulk Reroute</button>}
                      <span className="muted">delivered {dd.delivered} · remaining {dd.remainingDemand}{dd.remainingDemand < 0 ? ' (over-allocated → reroute)' : ''}</span>
                    </div>
                  </div>
                );
              })}
            </section>

            {partialClaims.length > 0 && (
              <section>
                <h2>Unresolved remainders</h2>
                {partialClaims.map((c) => {
                  const ageSec = Math.max(0, (Date.now() - Date.parse(c.updatedAt || c.createdAt || new Date().toISOString())) / 1000);
                  const overdue = ageSec > (c.demoMode ? 60 : 900);
                  return (
                    <div key={c.claimId} className={`card remainder${overdue ? ' overdue' : ''}`} style={{ marginBottom: 10 }}>
                      <strong>{c.claimId}</strong> {pill(c.status)} <span className="muted">{c.remainderQty} items held · older than {Math.round(ageSec)}s{overdue ? ' (needs resolution)' : ''}</span>
                      {renderResolveControls(c, true)}
                    </div>
                  );
                })}
              </section>
            )}

            <section>
              <h2>Active leases & all claims</h2>
              {claims.length === 0 && <p className="muted">No claims yet.</p>}
              <table>
                <thead><tr><th>Claim</th><th>Status</th><th>Volunteer</th><th>Type</th><th>Qty</th><th>Route</th><th>Lease expires</th></tr></thead>
                <tbody>
                  {claims.map((c) => (
                    <tr key={c.claimId}>
                      <td><button className="link-btn" onClick={() => setSelectedClaimTrace(selectedClaimTrace === c.claimId ? null : c.claimId)}>{c.claimId}</button></td><td>{pill(c.status)}</td><td>{c.volunteerId}</td><td>{c.itemType}</td><td>{c.qty}{c.remainderQty ? ` (rem ${c.remainderQty})` : ''}</td>
                      <td>{c.hubId} → {c.shelterId}</td><td>{c.status === 'CLAIMED' ? c.leaseExpiresAt : '—'}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
              {selectedClaimTrace && (
                <div className="trace-strip" role="region" aria-label="Claim lifecycle trace">
                  <div className="row" style={{ marginTop: 0, justifyContent: 'space-between' }}>
                    <strong>Lifecycle Trace: <code>{selectedClaimTrace}</code></strong>
                    <button className="secondary" style={{ padding: '3px 8px', fontSize: 12 }} onClick={() => setSelectedClaimTrace(null)}>Close</button>
                  </div>
                  {traceEvents.length === 0 ? (
                    <p className="muted" style={{ margin: '6px 0 0' }}>No events for this claim in the latest 25 audit records.</p>
                  ) : (
                    <div className="trace-steps">
                      {traceEvents.map((ev, i) => (
                        <div className="trace-step" key={ev.eventId}>
                          {i > 0 && <span className="trace-arrow">→</span>}
                          <div className="trace-node">
                            <div>{chip(ev.eventType)}</div>
                            <div className="muted" style={{ fontSize: 11 }}>{ev.seq ? `seq ${ev.seq}` : 'exempt'} · {ev.createdAt ? new Date(ev.createdAt).toLocaleTimeString() : ''}</div>
                            {ev.eventHash && <div className="muted" style={{ fontSize: 10, fontFamily: 'ui-monospace,monospace' }}>✓ {String(ev.eventHash).slice(0, 8)}…</div>}
                          </div>
                        </div>
                      ))}
                    </div>
                  )}
                </div>
              )}
            </section>

            <section>
              <h2>Lease-expiry alerts</h2>
              {alerts.length === 0 && <p className="muted">No alerts. (In AWS these arrive via SNS.)</p>}
              {alerts.map((a, i) => <div className="alert" key={i}>⚠ {a.message} <span className="muted">({a.at})</span></div>)}
            </section>
          </>
        )}
      </main>

      {role === 'COORDINATOR' && <footer className={`audit-drawer${auditOpen ? ' open' : ''}`}>
        <button className="secondary audit-toggle" onClick={() => setAuditOpen((v) => !v)}>
          {auditOpen ? '▾' : '▸'} Audit Ledger (latest {audit.length})
        </button>
        {auditOpen && (
          <>
            <div className="audit-ops">
              <div className="trust-strip" role="region" aria-label="Triple invariant trust status">
                <span className={`trust-chip ${(invariant?.stockDrift ?? invariant?.totalDrift ?? 0) === 0 ? 'ok' : 'bad'}`}>Stock Drift: {invariant?.stockDrift ?? invariant?.totalDrift ?? '—'}</span>
                <span className={`trust-chip ${(invariant?.custodyDrift ?? 0) === 0 ? 'ok' : 'bad'}`}>Custody Drift: {invariant?.custodyDrift ?? '—'}</span>
                <span className={`trust-chip ${timeline ? (timeline.projectionBalanced ? 'ok' : 'bad') : 'idle'}`}>Projection Drift: {timeline ? timeline.projectionDrift : '—'}</span>
                <span className={`trust-chip ${auditVerify ? (auditVerify.verified ? 'ok' : 'bad') : 'idle'}`}>Hash Chain: {auditVerify ? (auditVerify.verified ? 'VERIFIED' : 'TAMPERED') : 'UNCHECKED'}</span>
                <span className={`trust-chip ${opsMetrics ? ((opsMetrics.dlqDepth || 0) === 0 ? 'ok' : 'warn') : 'idle'}`}>DLQ: {opsMetrics ? opsMetrics.dlqDepth : '—'}</span>
                <span className={`trust-chip ${alerts.length === 0 ? 'ok' : 'warn'}`}>Watchdog: {alerts.length === 0 ? 'OK' : `${alerts.length} expired`}</span>
              </div>
              <div className="row" style={{ marginTop: 8 }}>
                <button className="secondary" onClick={verifyChain}>Verify Chain (SHA-256)</button>
                {role === 'COORDINATOR' && <button className="secondary" onClick={simulateTamper}>Simulate Tamper</button>}
                {auditVerify && (auditVerify.verified
                  ? <span className="verify-badge verified">VERIFIED · {auditVerify.chainsChecked} chains · {auditVerify.eventsChecked} events</span>
                  : <span className="verify-badge tampered">TAMPER DETECTED · seq {(auditVerify.tamperedEvents || []).map((t: any) => t.seq).join(', ') || '?'}</span>)}
              </div>
              {auditVerify && !auditVerify.verified && (auditVerify.tamperedEvents || []).length > 0 && (
                <div className="tamper-detail muted">
                  {(auditVerify.tamperedEvents || []).map((t: any) => (
                    <div key={`${t.pk}/${t.sk}/${t.seq}`}>
                      {t.pk} · {t.sk} · seq {t.seq}: {t.reason} (stored {String(t.storedHash).slice(0, 10)}… ≠ recomputed {String(t.recomputedHash).slice(0, 10)}…)
                    </div>
                  ))}
                </div>
              )}
              <div className="row">
                <button className="secondary" onClick={loadTimeline}>Load Time-Travel Timeline</button>
                {timeline && <span className="muted">seed {String(timeline.seedEpochId || '').slice(0, 8)}… · {timelineFrames.length} frames</span>}
              </div>
              {timeline && timelineFrames.length > 0 && (
                <div className="time-travel">
                  <input className="tt-slider" type="range" min={0} max={timelineFrames.length - 1} value={timelineIndex}
                    onChange={(e) => setFrameIndex(Number(e.target.value))} />
                  <div className="tt-frame-head">
                    <span className="chip chip-cyan">{timelineFrame?.eventType}</span>
                    <strong>{timelineFrame?.label}</strong>
                    <span className="muted">#{timelineFrame?.seqIndex} · {timelineFrame?.at ? new Date(timelineFrame.at).toLocaleTimeString() : ''}</span>
                  </div>
                  <div className="tt-bar">
                    {[
                      { label: 'Total', value: timelineFrame?.totals?.totalQty, cls: 'total' },
                      { label: 'Avail', value: timelineFrame?.totals?.availableQty, cls: 'avail' },
                      { label: 'In-Transit', value: timelineFrame?.totals?.inTransitQty, cls: 'transit' },
                      { label: 'Transfer', value: timelineFrame?.totals?.transferInTransitQty, cls: 'transfer' },
                      { label: 'Delivered', value: timelineFrame?.totals?.deliveredQty, cls: 'delivered' },
                    ].map((st) => (
                      <div key={st.label} className={`tt-stat ${st.cls}`}>
                        <div className="tt-num">{st.value ?? 0}</div>
                        <div className="tt-label">{st.label}</div>
                      </div>
                    ))}
                  </div>
                  <div className="tt-drift">
                    Projection Drift: <strong className={timeline.projectionBalanced ? 'ok' : 'bad'}>{timeline.projectionDrift}</strong>
                    {timeline.projectionBalanced ? ' (balanced)' : ' (UNBALANCED)'}
                  </div>
                </div>
              )}
            </div>
            <div className="audit-list">
              {audit.length === 0 && <p className="muted">No audit events yet.</p>}
              {audit.map((e) => (
                <div key={e.eventId} className="audit-row">
                  {chip(e.eventType)} <code>{e.entityId || e.claimId || '—'}</code>{' '}
                  <span className="muted">{e.actorRole || 'actor'} {String(e.actorId || '').slice(0, 16)} · {e.itemType || '—'} · Δ{e.deltaQty ?? 0}{e.latencyMs != null ? ` · ${e.latencyMs}ms` : ''} · {e.createdAt}</span>
                </div>
              ))}
            </div>
          </>
        )}
      </footer>}
    </div>
  );
}
