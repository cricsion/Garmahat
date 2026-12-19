import { createHash, randomUUID } from 'node:crypto';

export const nowIso = () => new Date().toISOString();
export const newClaimId = () => `CLM-${randomUUID().replace(/-/g, '').slice(0, 26).toUpperCase()}`;
// Lexicographically sortable ULID-like id (time prefix + randomness) so
// AuditEvent rows sort chronologically by SK/GSI2SK.
export const newUlid = () =>
  `${Date.now().toString(36).padStart(9, '0')}${randomUUID().replace(/-/g, '').slice(0, 16).toUpperCase()}`;
export const newEventId = () => newUlid();

// Demo lease is 25s per PLAN.md; overridable for local demos/tests.
export function leaseSeconds(demoMode: any): number {
  if (demoMode) return Number(process.env.DEMO_LEASE_SECONDS || 25);
  return Number(process.env.PROD_LEASE_SECONDS || 2700);
}
export const leaseExpiry = (demoMode: any, from = new Date()) =>
  new Date(from.getTime() + leaseSeconds(demoMode) * 1000).toISOString();

function stable(v: any): any {
  if (Array.isArray(v)) return v.map(stable);
  if (v && typeof v === 'object') {
    return Object.fromEntries(Object.keys(v).sort().map((k) => [k, stable(v[k])]));
  }
  return v;
}
export const requestHash = (body: any) =>
  createHash('sha256').update(JSON.stringify(stable(body ?? {}))).digest('hex');

export const encodeToken = (obj: any) => Buffer.from(JSON.stringify(obj)).toString('base64url');
export const decodeToken = (s: string) => {
  try { return JSON.parse(Buffer.from(String(s), 'base64url').toString('utf8')); }
  catch { return null; }
};
