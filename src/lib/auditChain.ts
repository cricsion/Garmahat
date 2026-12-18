import { createHash } from 'node:crypto';

// v4 §3.4: canonical per-aggregate SHA-256 hash chain. Server-side only
// (node:crypto) because crypto.subtle is unavailable on non-secure contexts.
export interface AuditHashInput {
  prevHash: string;
  pk: string;
  seq: number;
  eventType: string;
  entityId: string;
  actorId: string;
  itemType?: string | null;
  deltaQty?: number | null;
  createdAt: string;
}

export function computeAuditEventHash(input: AuditHashInput): string {
  const canonical = [
    input.prevHash,
    input.pk,
    String(input.seq),
    input.eventType,
    input.entityId,
    input.actorId,
    input.itemType ?? '',
    String(input.deltaQty ?? 0),
    input.createdAt,
  ].join('|');
  return createHash('sha256').update(canonical).digest('hex');
}

// Step Functions TimestampPath truncates milliseconds: round the next wakeup
// up to a whole second so the Wait never fires early.
export function ceilToSecondIso(iso: string): string {
  const ms = Date.parse(iso);
  if (!Number.isFinite(ms)) return iso;
  return new Date(Math.ceil(ms / 1000) * 1000).toISOString();
}

export const nowIso = () => new Date().toISOString();
