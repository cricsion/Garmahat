export class HttpError extends Error {
  status: number; errorCode: string; extra: any;
  constructor(status: number, errorCode: string, message: string, extra: any = {}) {
    super(message); this.status = status; this.errorCode = errorCode; this.extra = extra;
  }
}
export const json = (status: number, body: any) => ({
  statusCode: status,
  headers: {
    'content-type': 'application/json',
    'cache-control': 'no-store',
    'access-control-allow-origin': '*',
    'access-control-allow-headers': 'content-type,authorization,idempotency-key,x-demo-user-id,x-demo-role,x-correlation-id,if-none-match',
    'access-control-allow-methods': 'GET,POST,PATCH,OPTIONS',
    'access-control-expose-headers': 'etag',
  },
  body: JSON.stringify(body),
});
export const errorBody = (e: any) => ({ errorCode: e.errorCode, message: e.message, ...e.extra });

export function headersOf(event: any): any {
  const out: Record<string, any> = {};
  for (const [k, v] of Object.entries(event?.headers || {})) out[k.toLowerCase()] = v;
  return out;
}
export function parseBody(event: any): any {
  if (!event?.body) return {};
  const raw = event.isBase64Encoded ? Buffer.from(event.body, 'base64').toString('utf8') : event.body;
  try {
    const parsed = JSON.parse(raw);
    if (parsed === null || typeof parsed !== 'object' || Array.isArray(parsed)) {
      throw new HttpError(400, 'INVALID_JSON', 'Request body must be a JSON object.');
    }
    // Bound nesting so the recursive canonicalizer can't blow the stack.
    let depth = 0;
    const stack: any[] = [[parsed, 0]];
    while (stack.length) {
      const [v, d] = stack.pop();
      depth = Math.max(depth, d);
      if (depth > 30) throw new HttpError(400, 'INVALID_JSON', 'Request body is nested too deeply.');
      if (v && typeof v === 'object') for (const k of Object.keys(v)) stack.push([v[k], d + 1]);
    }
    return parsed;
  } catch (e: any) {
    if (e instanceof HttpError) throw e;
    throw new HttpError(400, 'INVALID_JSON', 'Request body is not valid JSON.');
  }
}
export function requireIdempotencyKey(event: any) {
  const key = headersOf(event)['idempotency-key'];
  if (!key || String(key).trim().length < 8) {
    throw new HttpError(400, 'MISSING_IDEMPOTENCY_KEY', 'Idempotency-Key header is required.');
  }
  return String(key).trim();
}
export function pathOf(event: any) {
  return event?.requestContext?.http?.path || event?.rawPath || event?.path || '/';
}
export function segmentsOf(event: any) {
  return pathOf(event).split('/').filter(Boolean); // ['v1', ...]
}
export const isIntIn = (v: any, lo: number, hi?: number) => Number.isSafeInteger(v) && v >= lo && (hi === undefined || v <= hi);
