import { headersOf } from './http.js';

// Token-bucket rate limiting (PLAN §C): 20 RPS per user (burst 40) and a
// 500 RPS global ceiling (burst 1000) inside the handlers. In AWS this is
// best-effort per warm Lambda container plus API Gateway stage throttling;
// locally it is exact.
const buckets = new Map<string, { tokens: number; last: number }>();

export function isRateLimited(key: string, ratePerSec: number, burst: number): boolean {
  const now = Date.now();
  if (buckets.size > 10000) {
    for (const [k, b] of buckets) if (now - b.last > 600000) buckets.delete(k);
  }
  let b = buckets.get(key);
  if (!b) { b = { tokens: burst, last: now }; buckets.set(key, b); }
  const refill = ((now - b.last) / 1000) * ratePerSec;
  b.tokens = Math.min(burst, b.tokens + refill);
  b.last = now;
  if (b.tokens < 1) return true;
  b.tokens -= 1;
  return false;
}

// Returns a 429 body object when limited, else null.
export function rateLimitExceeded(auth: any, event: any): { status: number; body: any } | null {
  const ip = headersOf(event)['x-forwarded-for']?.split(',')[0]?.trim();
  const userKey = `user:${auth?.userId || ip || 'anonymous'}`;
  if (isRateLimited(userKey, 20, 40) || isRateLimited('global', 500, 1000)) {
    return {
      status: 429,
      body: { errorCode: 'RATE_LIMITED', message: 'Too many requests — retry after a short pause.', retryAfterSeconds: 1 },
    };
  }
  return null;
}
export function resetRateLimitsForTests() { buckets.clear(); }
