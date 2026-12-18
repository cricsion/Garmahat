import { randomUUID } from 'node:crypto';
import { Logger } from '@aws-lambda-powertools/logger';
import { headersOf, pathOf } from './http.js';
import { getAuth } from './auth.js';

// AWS Lambda Powertools logger (PLAN §H.1): structured JSON with a stable
// service/stage envelope; per-request fields are passed as log keys below.
const logger = new Logger({ serviceName: 'garmahat' });

// Structured JSON request logging (PLAN §H.1): every API response emits one
// JSON line with correlationId, claimId, hubId, idempotencyKey, userId,
// latencyMs, outcome, statusCode. 409s additionally emit an EMF line so
// CloudWatch derives the Garmahat/ClaimConflictRate metric (alarm in SAM).
export function logOutcome(event: any, res: any, startMs: number) {
  let body: any = {};
  try { body = JSON.parse(res?.body || '{}'); } catch { /* ignore */ }
  const h = headersOf(event);
  const seg = pathOf(event).split('/').filter(Boolean);
  const auth = getAuth(event);
  const latencyMs = Date.now() - startMs;
  const line: Record<string, unknown> = {
    stage: process.env.STAGE || 'prod',
    loggedAt: new Date().toISOString(),
    correlationId: h['x-correlation-id'] || randomUUID(),
    claimId: body.claimId || (seg[1] === 'claims' && seg[2] ? seg[2] : null),
    hubId: body.hubId || (seg[1] === 'hubs' ? seg[2] : null) || null,
    idempotencyKey: h['idempotency-key'] || null,
    userId: auth.userId,
    latencyMs,
    outcome: res.statusCode >= 500 ? 'error' : res.statusCode >= 400 ? 'client_error' : 'ok',
    statusCode: res.statusCode,
  };
  logger.info('request_outcome', line as Record<string, unknown>);
  {
    // v3 §3.7: one EMF line per request, namespace Garmahat/Dispatch.
    const metrics: { Name: string; Unit: string }[] = [];
    const values: Record<string, number> = {};
    if (line.claimId) { metrics.push({ Name: 'ClaimLatencyMs', Unit: 'Milliseconds' }); values.ClaimLatencyMs = latencyMs; }
    if (res.statusCode === 409) { metrics.push({ Name: 'Conflict409', Unit: 'Count' }); values.Conflict409 = 1; }
    if (body.idempotentReplay) { metrics.push({ Name: 'IdempotentReplay', Unit: 'Count' }); values.IdempotentReplay = 1; }
    if (body.errorCode === 'SURGE_MODE_CRITICAL_ONLY') { metrics.push({ Name: 'SurgeBlocked', Unit: 'Count' }); values.SurgeBlocked = 1; }
    if (body.errorCode === 'VOLUNTEER_QUOTA_EXCEEDED') { metrics.push({ Name: 'QuotaBlocked', Unit: 'Count' }); values.QuotaBlocked = 1; }
    if (metrics.length) {
      console.log(JSON.stringify({
        _aws: { Timestamp: Date.now(), CloudWatchMetrics: [{ Namespace: 'Garmahat/Dispatch', Dimensions: [['Stage']], Metrics: metrics }] },
        Stage: process.env.STAGE || 'prod', ...values,
      }));
    }
  }
  if (res.statusCode === 409) {
    console.log(JSON.stringify({
      _aws: {
        Timestamp: Date.now(),
        CloudWatchMetrics: [{ Namespace: 'Garmahat', Dimensions: [['Stage']], Metrics: [{ Name: 'ClaimConflictRate', Unit: 'Count' }] }],
      },
      Stage: process.env.STAGE || 'prod',
      ClaimConflictRate: 1,
    }));
  }
  return line;
}

export async function observed<T>(event: any, fn: () => Promise<T>): Promise<T> {
  const start = Date.now();
  const res: any = await fn();
  if (res && typeof res.statusCode === 'number') logOutcome(event, res, start);
  return res;
}
