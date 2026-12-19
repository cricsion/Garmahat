import { createServer } from 'node:http';
import { readFile } from 'node:fs/promises';
import { existsSync } from 'node:fs';
import { join, dirname, extname } from 'node:path';
import { fileURLToPath } from 'node:url';
import { getStore } from './store/index.js';
import { getAuth } from './lib/auth.js';
import { claimHandler } from './handlers/claim.js';
import { lifecycleHandler, leaseRollbackHandler } from './handlers/lifecycle.js';
import { queryHandler } from './handlers/query.js';
import { json } from './lib/http.js';
import { observed } from './lib/observe.js';

// Local dev server only. Demo affordances are opt-in via env flags; this
// server defaults them ON for localhost convenience (set explicitly to
// 'false' to reproduce production behaviour + 401/403s). The SAM template
// never sets these, so deployed Lambdas stay production-clean.
if (process.env.ALLOW_DEMO_AUTH === undefined) process.env.ALLOW_DEMO_AUTH = 'true';
if (process.env.ALLOW_DEMO_RESET === undefined) process.env.ALLOW_DEMO_RESET = 'true';

const PORT = Number(process.env.PORT || 3001);
const here = dirname(fileURLToPath(import.meta.url)); // build/ when compiled
const distDir = join(here, '..', 'frontend-dist');
const webFallback = join(here, '..', 'web');

const MIME: Record<string, string> = {
  '.html': 'text/html', '.js': 'text/javascript', '.css': 'text/css',
  '.svg': 'image/svg+xml', '.json': 'application/json', '.ico': 'image/x-icon',
};

// Local lease timers: in AWS this is the Step Functions watchdog started by
// StreamRelay; locally we schedule the same rollback handler in-process.
function scheduleLease(store: any, claim: any) {
  const delay = Math.max(0, Date.parse(claim.leaseExpiresAt) - Date.now());
  let loopCount = 0;
  const tick = async () => {
    // Local equivalent of the Step Functions TimestampPath re-check loop.
    const r = await store.checkAndRollback({ claimId: claim.claimId, loopCount });
    loopCount += 1;
    console.log(JSON.stringify({ outcome: 'lease_timer_fired', claimId: claim.claimId, result: r.action, loop: loopCount }));
    if (r.action === 'WAIT_AGAIN') {
      const next = Math.max(0, Date.parse(r.checkAt) - Date.now());
      setTimeout(tick, next).unref?.();
    }
  };
  const t = setTimeout(tick, delay);
  t.unref?.();
}

async function toEvent(req: any, body: string) {
  const url = new URL(req.url || '/', `http://localhost:${PORT}`);
  const headers: Record<string, string> = {};
  for (const [k, v] of Object.entries(req.headers)) if (typeof v === 'string') headers[k] = v;
  const qs: Record<string, string> = {};
  url.searchParams.forEach((v, k) => { qs[k] = v; });
  return {
    requestContext: { http: { method: req.method, path: url.pathname } },
    rawPath: url.pathname,
    headers,
    queryStringParameters: Object.keys(qs).length ? qs : null,
    body: body || null,
  };
}

async function serveStatic(res: any, pathname: string) {
  const base = existsSync(distDir) ? distDir : webFallback;
  const file = pathname === '/' ? 'index.html' : pathname.replace(/^\//, '');
  try {
    const data = await readFile(join(base, file));
    res.writeHead(200, { 'content-type': MIME[extname(file)] || 'application/octet-stream' });
    res.end(data);
    return true;
  } catch { return false; }
}

async function main() {
  const store: any = await getStore();
  const ctx = { store, onClaimCreated: (claim: any) => scheduleLease(store, claim) };
  const server = createServer(async (req, res) => {
    const chunks: Buffer[] = [];
    for await (const c of req) chunks.push(c as Buffer);
    const body = Buffer.concat(chunks).toString('utf8');
    const url = new URL(req.url || '/', `http://localhost:${PORT}`);
    const send = (r: any) => {
      res.writeHead(r.statusCode, r.headers);
      res.end(r.body ?? '');
    };
    try {
      if (req.method === 'OPTIONS') { send(json(204, {})); return; }
      if (!url.pathname.startsWith('/v1/')) {
        if (await serveStatic(res, url.pathname)) return;
        res.writeHead(404); res.end('not found'); return;
      }
      const event: any = await toEvent(req, body);
      const seg = url.pathname.split('/').filter(Boolean);
      // Demo reseed, gated behind ALLOW_DEMO_RESET=true and COORDINATOR role
      // (matching the parameter-gated POST /v1/seed route in template.yaml).
      if (req.method === 'POST' && (url.pathname === '/v1/seed' || url.pathname === '/v1/demo/reset')) {
        if (process.env.ALLOW_DEMO_RESET !== 'true') { send(json(403, { errorCode: 'DEMO_RESET_DISABLED', message: 'Set ALLOW_DEMO_RESET=true to enable demo reseeding.' })); return; }
        const seedAuth = getAuth(event);
        if (seedAuth.role !== 'COORDINATOR') { send(json(403, { errorCode: 'FORBIDDEN', message: 'COORDINATOR role required to reseed demo data.' })); return; }
        if (typeof store.reset === 'function') store.reset();
        else if (typeof store.seed === 'function') await store.seed();
        send(json(200, { reset: true })); return;
      }
      const method = req.method;
      let out: any;
      if (method === 'POST' && url.pathname === '/v1/claims') out = await observed(event, () => claimHandler(event, ctx));
      else if (method === 'POST' && seg[1] === 'claims' && ['pickup', 'dropoff', 'reroute', 'reassign-remainder', 'return-remainder', 'cancel', 'handoff', 'extend'].includes(seg[3])) out = await observed(event, () => lifecycleHandler(event, ctx));
      else if (method === 'POST' && seg[1] === 'hubs' && seg[3] === 'bundles') out = await observed(event, () => lifecycleHandler(event, ctx));
      else if (method === 'POST' && (seg[1] === 'transfers' || (seg[1] === 'shelters' && ['close', 'reopen'].includes(seg[3])))) out = await observed(event, () => lifecycleHandler(event, ctx));
      else if (method === 'POST' && seg[1] === 'ops') out = await observed(event, () => lifecycleHandler(event, ctx));
      else if (method === 'PATCH' && seg[1] === 'system' && seg[2] === 'config') out = await observed(event, () => lifecycleHandler(event, ctx));
      else out = await observed(event, () => queryHandler(event, ctx));
      send(out);
    } catch (e: any) {
      console.error(JSON.stringify({ outcome: 'server_error', error: String(e) }));
      if (!res.headersSent) send(json(500, { errorCode: 'INTERNAL', message: 'Internal error.' }));
    }
  });
  server.listen(PORT, () => console.log(`Garmahat local server on http://localhost:${PORT} (store=${process.env.TABLE_NAME ? 'dynamodb': 'in-memory'})`));
}
main();
