// Offline-first mutation queue.
// The Idempotency-Key is generated once, persisted BEFORE the first attempt,
// and reused on every retry so a dropped response can never double-deduct.
export interface QueuedMutation {
  idempotencyKey: string;
  // Identity captured when the mutation was queued: a flush after a role or
  // user switch must replay as the SAME actor (server idempotency is scoped
  // per caller).
  role?: 'VOLUNTEER' | 'COORDINATOR';
  authHeaders?: Record<string, string>;
  method: 'POST' | 'PATCH';
  path: string;
  body: Record<string, unknown>;
  createdAt: string;
  attempts: number;
  status: 'QUEUED' | 'SYNCING' | 'CONFLICT' | 'FAILED';
  lastError?: string;
}

export const QUEUE_KEY = 'garmahat_offline_queue_v1';
const STATUSES = ['QUEUED', 'SYNCING', 'CONFLICT', 'FAILED'];
const CTL = /[\u0000-\u001f\u007f]/;

// Storage can be disabled or full: persistence must never throw into a render.
export function saveQueue(queue: QueuedMutation[]) {
  try { localStorage.setItem(QUEUE_KEY, JSON.stringify(queue)); }
  catch { /* keep the in-memory queue; the mutation still proceeds this session */ }
}

const HEADER_NAME = /^[!#$%&'*+\-.^_`|~0-9A-Za-z]+$/; // RFC 7230 token
// fetch() rejects invalid header names and non-ByteString values; such an
// entry would wedge the FIFO queue forever, so reject it at load time.
const isHeaderRecord = (v: unknown): v is Record<string, string> =>
  !!v && typeof v === 'object' && !Array.isArray(v)
  && Object.entries(v as Record<string, unknown>).every(([k, val]) =>
    HEADER_NAME.test(k) && typeof val === 'string' && !CTL.test(val) && !/[^\u0000-\u00ff]/.test(val));

function sanitize(q: any): QueuedMutation | null {
  if (!q || typeof q !== 'object') return null;
  if (typeof q.idempotencyKey !== 'string' || !/^[A-Za-z0-9:._-]{1,255}$/.test(q.idempotencyKey)) return null;
  if (!['POST', 'PATCH'].includes(q.method) || typeof q.path !== 'string' || !q.path) return null;
  if (!q.body || typeof q.body !== 'object' || Array.isArray(q.body)) return null;
  if (!STATUSES.includes(q.status)) return null;
  // Legacy entries (pre-identity capture) can't be replayed as the right actor.
  if (!isHeaderRecord(q.authHeaders)) return null;
  return {
    ...q,
    attempts: Number.isFinite(q.attempts) ? Number(q.attempts) : 0,
    lastError: typeof q.lastError === 'string' ? q.lastError : undefined,
    createdAt: typeof q.createdAt === 'string' ? q.createdAt : new Date(0).toISOString(),
  } as QueuedMutation;
}

// normalizeSyncing=false is used by cross-tab listeners: a SYNCING entry may
// still be in flight in another tab and must not be re-sent here.
export function loadQueue({ normalizeSyncing = true }: { normalizeSyncing?: boolean } = {}): QueuedMutation[] {
  try {
    const raw = localStorage.getItem(QUEUE_KEY);
    const parsed = raw ? JSON.parse(raw) : [];
    if (!Array.isArray(parsed)) return [];
    const valid = parsed.map(sanitize).filter(Boolean) as QueuedMutation[];
    if (valid.length !== parsed.length) saveQueue(valid); // drop corrupt/legacy entries
    if (!normalizeSyncing) return valid;
    const normalized = valid.map((q) => (q.status === 'SYNCING' ? { ...q, status: 'QUEUED' as const } : q));
    if (normalized.some((q, i) => q.status !== valid[i]?.status)) saveQueue(normalized);
    return normalized;
  } catch { return []; }
}

export function enqueue(queue: QueuedMutation[], m: Omit<QueuedMutation, 'createdAt' | 'attempts' | 'status'>): QueuedMutation[] {
  const next = [...queue, { ...m, createdAt: new Date().toISOString(), attempts: 0, status: 'QUEUED' as const }];
  saveQueue(next);
  return next;
}

export function patchEntry(queue: QueuedMutation[], key: string, patch: Partial<QueuedMutation>): QueuedMutation[] {
  const next = queue.map((q) => (q.idempotencyKey === key ? { ...q, ...patch } : q));
  saveQueue(next);
  return next;
}

export function removeEntry(queue: QueuedMutation[], key: string): QueuedMutation[] {
  const next = queue.filter((q) => q.idempotencyKey !== key);
  saveQueue(next);
  return next;
}
