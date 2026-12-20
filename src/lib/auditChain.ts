import { createHash } from 'node:crypto';

// canonical per-aggregate SHA-256 hash chain. Server-side only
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

// v2 (length-prefixed) removes field-boundary ambiguity: 'a|b' can no longer
// collide with entityId 'a', actorId 'b'.
function canonicalV2(input: AuditHashInput): string {
  const fields = [
    input.prevHash, input.pk, String(input.seq), input.eventType, input.entityId,
    input.actorId, input.itemType ?? '', String(input.deltaQty ?? 0), input.createdAt,
  ];
  return fields.map((f) => `${f.length}:${f}`).join('');
}

// v1 (legacy pipe join) kept so already-written events remain verifiable.
function canonicalV1(input: AuditHashInput): string {
  return [
    input.prevHash, input.pk, String(input.seq), input.eventType, input.entityId,
    input.actorId, input.itemType ?? '', String(input.deltaQty ?? 0), input.createdAt,
  ].join('|');
}

export const AUDIT_HASH_VERSION = 2;

export function computeAuditEventHash(input: AuditHashInput): string {
  return createHash('sha256').update(canonicalV2(input)).digest('hex');
}

export function computeAuditEventHashV1(input: AuditHashInput): string {
  return createHash('sha256').update(canonicalV1(input)).digest('hex');
}

// Accept the current formula or the legacy one (old chains stay valid).
export function matchesAuditHash(input: AuditHashInput, stored: string): boolean {
  return stored === computeAuditEventHash(input) || stored === computeAuditEventHashV1(input);
}

// Step Functions TimestampPath truncates milliseconds: round the next wakeup
// up to a whole second so the Wait never fires early.
export function ceilToSecondIso(iso: string): string {
  const ms = Date.parse(iso);
  if (!Number.isFinite(ms)) return iso;
  return new Date(Math.ceil(ms / 1000) * 1000).toISOString();
}

export const nowIso = () => new Date().toISOString();
