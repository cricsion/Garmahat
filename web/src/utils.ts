// Browser helpers that must work on a plain http:// origin (non-secure
// context): no crypto.randomUUID / crypto.subtle assumptions. All SHA-256
// hashing stays server-side in Lambda (node:crypto).

export function generateIdempotencyKey(): string {
  if (typeof crypto !== 'undefined' && typeof crypto.randomUUID === 'function') return crypto.randomUUID();
  const bytes = new Uint8Array(16);
  crypto.getRandomValues(bytes);
  bytes[6] = (bytes[6] & 0x0f) | 0x40; // UUID v4
  bytes[8] = (bytes[8] & 0x3f) | 0x80;
  const hex = [...bytes].map((b) => b.toString(16).padStart(2, '0')).join('');
  return `${hex.slice(0, 8)}-${hex.slice(8, 12)}-${hex.slice(12, 16)}-${hex.slice(16, 20)}-${hex.slice(20)}`;
}

export function decodeJwtClaims(token: string | null): any | null {
  if (!token) return null;
  try {
    const part = token.split('.')[1].replace(/-/g, '+').replace(/_/g, '/');
    return JSON.parse(decodeURIComponent(escape(atob(part + '='.repeat((4 - (part.length % 4)) % 4)))));
  } catch { return null; }
}

// The HTTP API authorizer delivers cognito:groups as "[COORDINATOR]" (string),
// while access tokens and local demo headers may use arrays. Normalize both.
export function groupList(groups: unknown): string[] {
  if (Array.isArray(groups)) return groups.map(String);
  if (groups === null || groups === undefined || groups === '') return [];
  return String(groups).replace(/[\[\]"\s]/g, '').split(',').filter(Boolean);
}
