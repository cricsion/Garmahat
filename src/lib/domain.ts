import { createHash, createHmac, randomUUID, timingSafeEqual } from 'node:crypto';

export const nowIso = () => new Date().toISOString();
export const newClaimId = () => `CLM-${randomUUID().replace(/-/g, '').slice(0, 26).toUpperCase()}`;
// Lexicographically sortable ULID-like id (time prefix + randomness) so
// AuditEvent rows sort chronologically by SK/GSI2SK.
export const newUlid = () =>
  `${Date.now().toString(36).padStart(9, '0')}${randomUUID().replace(/-/g, '').slice(0, 16).toUpperCase()}`;
export const newEventId = () => newUlid();

// Demo lease is 25s per; overridable for local demos/tests.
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

// HMAC-signed pagination cursors: a client can't forge or re-target a page.
// CURSOR_SECRET is an env secret; the fallback is for local development only.
const cursorSecret = () => process.env.CURSOR_SECRET || 'garmahat-dev-cursor-secret';
const cursorMac = (payload: string) => createHmac('sha256', cursorSecret()).update(payload).digest('base64url');
export const encodeToken = (obj: any) => {
  const payload = Buffer.from(JSON.stringify(obj)).toString('base64url');
  return `${payload}.${cursorMac(payload)}`;
};
export const decodeToken = (s: string) => {
  try {
    const [payload, mac] = String(s).split('.');
    if (!payload || !mac) return null;
    const expected = Buffer.from(cursorMac(payload));
    const actual = Buffer.from(mac);
    if (expected.length !== actual.length || !timingSafeEqual(expected, actual)) return null;
    return JSON.parse(Buffer.from(payload, 'base64url').toString('utf8'));
  } catch { return null; }
};
