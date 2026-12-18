import { headersOf } from './http.js';

// Cognito (production/SAM): claims arrive via the HTTP-API JWT authorizer.
// Demo bypass is strictly opt-in: only when ALLOW_DEMO_AUTH=true (the local
// dev server sets this by default; the SAM template never does, so deployed
// Lambdas reject demo tokens and only real Cognito JWTs pass).
// Demo tokens: Bearer demo-volunteer / demo-coordinator, or X-Demo-* headers.
export function demoAuthEnabled() {
  return process.env.ALLOW_DEMO_AUTH === 'true';
}

export function getAuth(event) {
  const claims =
    event?.requestContext?.authorizer?.jwt?.claims ||
    event?.requestContext?.authorizer?.claims || null;
  const h = headersOf(event);
  // Demo identity (gated by ALLOW_DEMO_AUTH) may override JWT identity so a
  // single Cognito token can drive multi-actor demos/tests on AWS.
  if (demoAuthEnabled() && (h['x-demo-user-id'] || h['x-demo-role'] || /^Bearer demo-/.test(h.authorization || ''))) {
    return demoIdentity(h);
  }
  if (claims?.sub) {
    const groups = claims['cognito:groups'] ?? claims.groups ?? [];
    // HTTP API JWT authorizer delivers groups as a string like "[COORDINATOR]";
    // Cognito access tokens may use "COORDINATOR,VOLUNTEER". Normalize both.
    const list: string[] = Array.isArray(groups)
      ? groups.map(String)
      : String(groups).replace(/[\[\]"\s]/g, '').split(',').filter(Boolean);
    return {
      userId: claims.sub,
      role: list.includes('COORDINATOR') ? 'COORDINATOR' : 'VOLUNTEER',
      source: 'cognito',
    };
  }
  if (demoAuthEnabled()) {
    return demoIdentity(h);
  }
  return { userId: null, role: null, source: 'none' };
}

function demoIdentity(h: Record<string, string>) {
  {
    const bearer = (h.authorization || '').replace(/^Bearer\s+/i, '');
    let role = 'VOLUNTEER'; let userId = 'demo-volunteer-1';
    if (bearer === 'demo-coordinator') { role = 'COORDINATOR'; userId = 'demo-coordinator-1'; }
    else if (bearer === 'demo-volunteer') { userId = 'demo-volunteer-1'; }
    if (h['x-demo-role'] === 'COORDINATOR') { role = 'COORDINATOR'; userId = h['x-demo-user-id'] || 'demo-coordinator-1'; }
    else if (h['x-demo-role'] === 'VOLUNTEER') { role = 'VOLUNTEER'; }
    if (h['x-demo-user-id']) userId = h['x-demo-user-id'];
    return { userId, role, source: 'demo' };
  }
}

export function requireRole(auth, ...roles) {
  if (!auth.userId) return false;
  return roles.includes(auth.role);
}
