// Offline-first mutation queue (Feature_Additions §5.1).
// The Idempotency-Key is generated once, persisted BEFORE the first attempt,
// and reused on every retry so a dropped response can never double-deduct.
export interface QueuedMutation {
  idempotencyKey: string;
  // Identity captured when the mutation was queued: a flush after a role or
  // user switch must replay as the SAME actor (the server scopes idempotency
  // keys per caller).
  role?: 'VOLUNTEER' | 'COORDINATOR';
  authHeader?: string;
  method: 'POST' | 'PATCH';
  path: string;
  body: Record<string, unknown>;
  createdAt: string;
  attempts: number;
  status: 'QUEUED' | 'SYNCING' | 'CONFLICT' | 'FAILED';
  lastError?: string;
}

export const QUEUE_KEY = 'garmahat_offline_queue_v1';

export function loadQueue(): QueuedMutation[] {
  try {
    const raw = localStorage.getItem(QUEUE_KEY);
    const parsed = raw ? JSON.parse(raw) : [];
    if (!Array.isArray(parsed)) return [];
    // A reload while a request was in flight leaves entries as SYNCING; the
    // idempotency key is stable, so retrying them is safe.
    const normalized = parsed.map((q: QueuedMutation) => (q.status === 'SYNCING' ? { ...q, status: 'QUEUED' as const } : q));
    if (normalized.some((q: QueuedMutation, i: number) => q.status !== parsed[i]?.status)) saveQueue(normalized);
    return normalized;
  } catch { return []; }
}

export function saveQueue(queue: QueuedMutation[]) {
  localStorage.setItem(QUEUE_KEY, JSON.stringify(queue));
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
