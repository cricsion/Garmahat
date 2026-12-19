# Garmahat — Fault-Tolerant Winter Relief Dispatch

Atomic bundle claiming, idempotent retries over flaky networks, shelter-demand guards, partial drop-off reconciliation, an offline-first action queue, and a live conservation-invariant ledger for last-mile winter relief. Core design in [PLAN.md](./PLAN.md); v2 features in [Feature_Additions_Design_Document.md](./Feature_Additions_Design_Document.md).

Volunteers claim blanket bundles from hubs; if a pickup isn't confirmed before the lease expires (25s in demo, 2700s in production), stock automatically rolls back and the coordinator is alerted.

## Live deployment (ap-southeast-2)

| Component | URL |
| --- | --- |
| 2-screen SPA (HTTPS, Amplify Hosting) | https://main.do87ss8zrlui5.amplifyapp.com |
| SPA (S3 website fallback, http) | http://garmahat-spa-682530816529.s3-website-ap-southeast-2.amazonaws.com |
| HTTP API (v2) | https://vqnthb0ua2.execute-api.ap-southeast-2.amazonaws.com/v1 |
| Cognito user pool | `ap-southeast-2_3siibDQC6` (app client `5gr6qf4ulgrtdii7428p8vo3ri`) |

The SPA has 1-click Cognito sign-in buttons for three **public hackathon demo accounts**
(`volunteer1` / `volunteer2` in `VOLUNTEER`, `coordinator1` in `COORDINATOR`; shared demo password
`Garmahat1!`) and shows the decoded JWT claims (`sub`, `cognito:groups`, `exp`) so RBAC is visible.
A manual JWT paste remains under *Advanced*. CloudFront is not available in this account yet
(requires AWS Support account verification), so the SPA is hosted on **AWS Amplify Hosting**
(HTTPS, frontend only — the backend stays entirely in SAM) with S3 website hosting as an
`http://` fallback. Redeploy the frontend with:

```bash
VITE_API_URL=https://vqnthb0ua2.execute-api.ap-southeast-2.amazonaws.com npm run build:web
# zip frontend-dist/ and push via Amplify (app do87ss8zrlui5, branch main), or sync to S3:
aws s3 sync frontend-dist s3://garmahat-spa-682530816529 --delete --region ap-southeast-2
```

## Architecture

AWS `ap-southeast-2` (Sydney), fully serverless. Simplified from PLAN §B:

```mermaid
flowchart LR
    subgraph Clients["2-Screen React SPA (Amplify Hosting; S3 fallback)"]
        V["Volunteer Mobile Web"]
        C["Coordinator Web"]
    end

    subgraph Edge["API & Auth (ap-southeast-2)"]
        Cognito["Amazon Cognito (JWT)"]
        APIGW["API Gateway (HTTP API v2)"]
    end

    subgraph Compute["Lambda (Node 24, TypeScript)"]
        L_Read["QueryHandler"]
        L_Claim["ClaimCommand"]
        L_Life["LifecycleCommand"]
        L_Outbox["StreamRelay"]
        L_Rollback["LeaseRollback"]
    end

    subgraph Storage["Storage & Orchestration"]
        DDB[("DynamoDB GarmahatCore<br/>On-Demand + Streams + TTL + GSI1/GSI2")]
        SFN["Step Functions<br/>LeaseWatchdog"]
        SNS["SNS (alerts)"]
        DLQ["SQS DLQ"]
    end

    V & C -->|HTTPS + JWT| APIGW
    APIGW -->|validate JWT| Cognito
    APIGW -->|GET| L_Read
    APIGW -->|POST /claims| L_Claim
    APIGW -->|POST /pickup, /dropoff| L_Life
    L_Read & L_Claim & L_Life --> DDB
    DDB -.->|DynamoDB Streams (outbox)| L_Outbox
    L_Outbox -->|Start/StopExecution| SFN
    L_Outbox -.->|on failure| DLQ
    SFN -->|Wait 25s / 2700s, then invoke| L_Rollback
    L_Rollback -->|conditional rollback| DDB
    L_Rollback -->|publish alert| SNS
    SNS -.->|SMS / Email| C
```

Key properties:

- **Atomic claiming:** `TransactWriteItems` + `ConditionExpression` (`availableQty >= :req AND version = :expected`) — never read-then-write. Losers get `409 Conflict` with fresh `{ currentAvailableQty, currentVersion }`, never `500`.
- **Idempotency:** client `Idempotency-Key` persisted atomically with the claim; retries replay the stored response instead of double-deducting stock.
- **Transactional outbox:** DynamoDB Streams → `StreamRelay` starts/stops the Step Functions `LeaseWatchdog`; no Lambda calls Step Functions directly after a write (no dual-write zombie leases). Failures land in an SQS DLQ.
- **Self-healing leases:** on expiry, `LeaseRollback` conditionally flips `CLAIMED → EXPIRED`, returns stock, restores the *current* shelter's demand (re-read after any reroute), and publishes an SNS alert — exactly one of pickup/rollback wins the `status = 'CLAIMED'` race.
- **Shelter demand guard (v2):** each claim transaction also decrements a materialized `demands.<itemType>.remainingDemand` with `ConditionExpression`; over-allocation returns `409 SHELTER_DEMAND_EXCEEDED` with suggested shelters.
- **Multi-item inventory (v2):** `BLANKET` / `JACKET` / `THERMAL_KIT` bundles, atomic `ADD` restocking and coordinator bundle creation.
- **Partial drop-off (v2):** `deliveredQty < qty` → `PARTIALLY_DELIVERED` with the remainder held, then reassigned to a second shelter or returned to the hub.
- **Conservation invariant (v2):** `GET /v1/system/invariant` proves `available + in-transit + remainder-held + delivered ≡ total` per item type; the coordinator shows a zero-drift pill.
- **Offline-first queue + ETag polling (v2):** volunteer mutations persist in `localStorage` with pre-generated idempotency keys; the coordinator polls `GET /v1/snapshot` every ~3s with `If-None-Match` (`304` = zero re-render) and pauses on hidden tabs.

## Repo layout

```
src/
  handlers/     claim.ts · lifecycle.ts · query.ts     (framework-free business logic, shared local + Lambda)
  lambdas/      claim.ts · lifecycle.ts · query.ts · streamRelay.ts · rollback.ts
  lib/          auth.ts · auditChain.ts · domain.ts · http.ts · observe.ts · ratelimit.ts · seedData.ts
  store/        index.ts (store selector) · local.ts (in-memory) · dynamo.ts (DynamoDB)
  server.ts     local HTTP server (same handlers, in-process lease timers)
  lambdas/      + streamRelay (outbox start/stop) · rollback (LeaseRollback)
web/            React/Vite SPA — index.html · src/App.tsx · src/main.tsx · src/styles.css
scripts/        create-table.mjs · seed.mjs · get_demo_token.mjs
tests/          race_test.mjs · chaos_suite.mjs · unit_test.mjs
template.yaml   AWS SAM template        samconfig.toml   (preconfigured for ap-southeast-2)
PLAN.md         system design document
.venv/          local SAM CLI install (uv; gitignored)
```

## Quickstart (local, in-memory store)

No AWS or Docker needed — the same handlers run against an in-memory store with in-process lease timers.

```bash
npm install
ALLOW_DEMO_AUTH=true ALLOW_DEMO_RESET=true npm run dev   # backend + frontend together
```

Or build and run the production bundle:

```bash
npm run build
npm start        # http://localhost:3001
```

Demo auth is gated behind `ALLOW_DEMO_AUTH=true`; the seed/reset endpoint is gated behind `ALLOW_DEMO_RESET=true` (see [Security notes](#security-notes)).

## DynamoDB Local mode

Same handlers, backed by a local DynamoDB (Docker) instead of the in-memory store:

```bash
docker run -d --name garmahat-ddb -p 8000:8000 amazon/dynamodb-local

DYNAMODB_ENDPOINT=http://localhost:8000 TABLE_NAME=GarmahatCore npm run db:create-table
DYNAMODB_ENDPOINT=http://localhost:8000 TABLE_NAME=GarmahatCore npm run seed

TABLE_NAME=GarmahatCore DYNAMODB_ENDPOINT=http://localhost:8000 \
ALLOW_DEMO_AUTH=true ALLOW_DEMO_RESET=true PORT=3001 npm start
```

Setting `TABLE_NAME` switches the store from in-memory to DynamoDB (see `src/store/index.ts`).

## Race test

Concurrency proof: 20 parallel claims race for the last bundle of 10 — exactly `1× 200`, `19× 409`, `0× 500`, `finalAvailableQty === 0`, plus an idempotency-replay check.

```bash
npm run test:race                                   # API_URL defaults to http://localhost:3001
API_URL=http://localhost:3001 npm run test:race     # explicit
API_URL=https://<api-id>.execute-api.ap-southeast-2.amazonaws.com BEARER_TOKEN=<jwt> npm run test:race   # against AWS
```

## v3 features (Feature_Additions_Design_Document_v3.md)

- **Anti-hoarding quotas:** max 2 active claims / 25 items per volunteer, enforced in the same claim transaction (`409 VOLUNTEER_QUOTA_EXCEEDED`), with deterministic reliability scoring (`100 + 5·delivered − 20·expired`, clamped).
- **Cold-Wave Surge:** coordinator toggle (`PATCH /v1/system/config`); LOW/MEDIUM shelter claims are blocked atomically via a DynamoDB `ConditionCheck` (`409 SURGE_MODE_CRITICAL_ONLY`) without a hot write lock.
- **Graceful cancel + peer hand-off:** `POST /claims/{id}/cancel` (zero reliability penalty, stops the SFN watchdog) and 6-digit single-use `handoff/initiate` → `handoff/accept` custody transfer with quota moved atomically between volunteers.
- **1-tap dispatch recommender:** deterministic scoring (`GET /v1/dispatch/recommendations`) with reason chips, surge-aware.
- **Ops drawer:** DLQ inspector + idempotent redrive (`/v1/ops/dlq`, `/v1/ops/dlq/replay`, demo-gated `inject-fault`) and EMF telemetry (`Garmahat/Dispatch` namespace) summarized by `GET /v1/ops/metrics` (p50/p95 latency, outcome counters, DLQ depth, both drifts).
- **Dual invariants:** the invariant endpoint reports both `stockDrift` and `custodyDrift` (volunteer-held totals vs live claim custody).

## v4 features (Feature_Additions_Design_Document_v4.md)

- **Fog-delay lease extension:** `POST /v1/claims/{id}/extend` (+15s demo / +900s prod, max 1). The Step Functions watchdog is a single execution using a `Wait (TimestampPath)` → `CHECK_AND_ROLLBACK` → `Choice` loop (`loopCount <= 2`), so an extension never races a StopExecution/StartExecution pair; rollback is guarded by `leaseExpiresAt <= :now` and re-arms on `WAIT_AGAIN`.
- **Two-phase inter-hub transfers:** `POST /v1/transfers` moves stock to `IN_TRANSIT` (source `totalQty` untouched, `availableQty` reduced), `receive` shifts `totalQty` atomically, `cancel` restores stock. The stock invariant includes `transferInTransitQty`.
- **Shelter evacuation saga:** `POST /v1/shelters/{id}/close` atomically closes the shelter (claims get `409 SHELTER_CLOSED`), then reroutes each active inbound claim in its own transaction via GSI2, reporting `{ rerouted, needsManualAction }`; `reopen` restores demand.
- **Per-aggregate SHA-256 hash-chained audit ledger:** every non-exempt `AuditEvent` carries `seq`, `prevHash`, `eventHash` (`node:crypto`, server-side only) chained per `CLAIM#` / `TRANSFER#` / `SYSTEM#` aggregate; `GET /v1/audit/verify` recomputes chains, and the demo-gated `POST /v1/ops/audit/simulate-tamper` flips the verifier to red without touching stock.
- **CQRS time-travel replay:** `POST /seed` rotates `currentSeedEpochId` and emits `SEED_BASELINE` events; `GET /v1/system/timeline` folds epoch events into frames and asserts `projectionDrift === 0` against live DynamoDB totals.

## Chaos verification suite (v2/v3/v4)

`tests/chaos_suite.mjs` runs 12 deterministic end-to-end proofs (v2 core, v3 quota/surge/hand-off, and v4 lease-extension, inter-hub transfer, evacuation saga, and hash-chain tamper + time-travel) and exits 0 only if all pass:

1. **Concurrency storm** — 20 parallel claims vs a 10-item bundle: `1×200`, `19×409`, `0×500`, `availableQty=0`, shelter `inTransit=10`.
2. **Idempotency replay & tamper** — winning key replayed 3× (`idempotentReplay: true`, same `claimId`), then reused with a different payload → `422`.
3. **Reroute + partial drop-off** — claim → coordinator drops demand → pickup → reroute → deliver 7 (`PARTIALLY_DELIVERED`, remainder 3) → reassign 3 → deliver 3; shelter counters verified.
4. **Pickup vs lease-expiry race** — pickup fired at `leaseExpiresAt - 40ms`; exactly one of `{PICKED_UP, EXPIRED}` wins, no 5xx, invariant `balanced: true` / `totalDrift: 0`.
5. **Anti-hoarding quota** — 2 claims succeed, the next 2 are `409 VOLUNTEER_QUOTA_EXCEEDED`; quota shows 2 claims / 20 items.
6. **Cold-Wave Surge lock** — with surge on, a LOW shelter claim is `409 SURGE_MODE_CRITICAL_ONLY` and stock is untouched; a CRITICAL claim succeeds.
7. **Cancel + peer hand-off + dual invariants** — cancel restores stock with zero penalty, hand-off moves custody/quota A→B atomically, `stockDrift` and `custodyDrift` both 0.
8. **Lease extension + expiry re-check** — one extend is allowed (a second is 409), the claim survives the original deadline, and the SFN re-check loop rolls it back after the extended one.
9. **Inter-hub double-entry transfer** — dispatch leaves `stockDrift` 0 mid-transit; receive shifts `totalQty` source→target; a duplicate receive replays idempotently.
10. **Shelter evacuation saga** — close blocks new claims (`409 SHELTER_CLOSED`) and reroutes active ones with a per-claim report; reopen restores demand; both invariants 0.
11. **Hash-chain tamper + time travel** — clean verify is `verified: true`, timeline `projectionDrift` 0, after the demo tamper verify reports seq 2, and both invariants stay 0.

### Verified against the live ap-southeast-2 stack

```
race CONCURRENCY=20: 1x 200 OK, 19x 409 Conflict, 0x 5xx final failures
race CONCURRENCY=10: 1x 200 OK,  9x 409 Conflict, 0x 5xx final failures (0 throttles)
chaos suite (12 scenarios): PASS  incl. lease extension + SFN re-check loop,
                                 inter-hub transfer, evacuation saga,
                                 hash-chain tamper + time-travel replay
timeline: projectionDrift 0 · invariant: stockDrift 0, custodyDrift 0 · audit/verify: verified
```

(The deployed account caps Lambda at 10 concurrent executions, so 20-way storms
see transient 503s; the clients absorb them with idempotent retries as described
below. `CONCURRENCY=10` proves zero-throttle raw locking.)

### Throttling on a 10-concurrency account (design note)

The hackathon AWS account has `ConcurrentExecutions: 10` (new-account quota). A 20-request
stampede therefore sees transient `503`/`429` throttles from API Gateway / Lambda. The test
clients (and the in-browser Demo Lab stampede) behave like a production distributed client:

- one **pre-warm** invocation before the storm (cold starts don't eat the concurrency budget),
- on `503`/`429`, retry **the same logical request with the exact same `Idempotency-Key`**,
- exponential backoff with full jitter: `50ms · 2^attempt + random(0..50ms)`, at most 4 retries,
- `throttledRetries` is printed next to the assertions, so the output proves the final outcome
  (`1× 200 / 19× 409 / 0× 5xx`) plus how many transient throttles were safely absorbed.

Retrying never weakens the proof: a throttled request was never executed, and the preserved
idempotency key guarantees at-most-once stock deduction. `CONCURRENCY=10` (matching the account
cap) shows zero-throttle raw locking: `1× 200 / 9× 409 / 0× 5xx` with 0 retries.

```bash
npm run test:chaos                                    # API_URL defaults to http://localhost:3001
API_URL=http://localhost:3003 npm run test:chaos       # e.g. DynamoDB Local-backed server
API_URL=https://<api-id>.execute-api.ap-southeast-2.amazonaws.com BEARER_TOKEN=<jwt> npm run test:chaos
```

## AWS deploy (ap-southeast-2)

```bash
npm run build
sam validate --template-file template.yaml --region ap-southeast-2   # sanity-check first
sam build --region ap-southeast-2
sam deploy        # samconfig.toml is preconfigured for ap-southeast-2 (Sydney)

# Live stack parameters used (account constraints):
#   EnableWebsite=false            (CloudFront needs AWS account verification)
#   EnableReservedConcurrency=false (10-concurrency new-account Lambda cap)
#   AllowDemoReset=true AllowDemoAuth=true  (demo stack only; both default false)

# Seed the deployed table and mint real Cognito JWTs for the seeded demo users
# (scripts/get_demo_token.mjs) so race_test.mjs and the UI pass real JWTs on AWS:
TABLE_NAME=GarmahatCore npm run seed
node scripts/get_demo_token.mjs

# Frontend: build against the deployed API URL and serve it.
# With EnableWebsite=true this syncs to the WebsiteBucket stack output (CloudFront).
# In this account CloudFront is blocked, so the SPA is served from S3 website hosting:
VITE_API_URL=<ApiUrl stack output> npm run build:web
BUCKET=garmahat-spa-682530816529
aws s3 sync frontend-dist s3://$BUCKET --region ap-southeast-2 --delete --exclude index.html \
  --cache-control "max-age=31536000, immutable"   # hashed assets (PLAN §D)
aws s3 cp frontend-dist/index.html s3://$BUCKET/index.html \
  --region ap-southeast-2 --cache-control "no-cache"
# One-time bucket setup (website hosting + public read policy):
#   aws s3 website s3://$BUCKET --index-document index.html --error-document index.html
```

Schema changes follow expand-and-contract (DynamoDB is schemaless): write old + new attributes in one release, backfill with a script (see `scripts/seed.mjs` patterns), then stop writing the old attribute in the next release.

Then run the race test against the live API URL (above). On AWS, auth is real Cognito JWT (`VOLUNTEER` / `COORDINATOR` groups); this demo stack sets `AllowDemoAuth=true` so tests can drive multiple actors with `X-Demo-*` headers, while the default template values keep both demo flags **off** for production-clean deployments.

## Demo walkthrough (< 3 minutes)

1. **Volunteer view:** browse bundles for a hub (e.g. `HUB-KOL-01`) and claim a bundle targeted at a shelter. A live **25s countdown** starts.
2. **Pickup:** switch to the **Coordinator view** — it shows the per-hub pickup PIN. Enter it in the volunteer flow to confirm pickup (stops the lease timer):

   | Hub | Pickup PIN |
   | --- | --- |
   | `HUB-KOL-01` | `4829` |
   | `HUB-KOL-02` | `1937` |
   | `HUB-DEL-01` | `7264` |

3. **Drop-off:** confirm delivery at the shelter (`POST /v1/claims/{id}/dropoff`).
4. **Expiry path:** claim a bundle and let the countdown lapse. Stock rolls back to `AVAILABLE` automatically and an **alert banner** appears in the coordinator view (backed by the SNS alert on AWS).
5. **Reset:** the top-bar *Reset Demo Data* button calls `POST /v1/seed` (local only) to reseed for a clean re-record.

## API

Base path `/v1`. All endpoints require `Authorization: Bearer <JWT>` (demo auth locally, see above).

| Method & path | Purpose | Notes |
| --- | --- | --- |
| `POST /v1/claims` | Claim a bundle | `Idempotency-Key` header required; `409` on stock/version conflict |
| `POST /v1/claims/{id}/pickup` | Confirm pickup | Body `{ "pickupCode": "<4-digit hub PIN>" }`; stops the lease |
| `POST /v1/claims/{id}/dropoff` | Confirm delivery | Body `{ "deliveredQty": n }` |
| `GET /v1/hubs/{id}/bundles` | List hub bundles | `?status=&limit=&nextToken=` (cursor pagination) |
| `GET /v1/hubs` · `GET /v1/shelters` · `GET /v1/claims` · `GET /v1/alerts` | Lists | Hubs, shelters, claims, lease-expiry alerts |
| `PATCH /v1/shelters/{id}` | Update shelter demand | `COORDINATOR` only; `{ itemType, needed, urgency, expectedVersion }`; returns `rerouteRecommended` |
| `POST /v1/claims/{id}/reroute` | Mid-route shelter swap | Moves `inTransit` between shelters atomically |
| `GET /v1/claims/{id}/reroute-options` | Candidate shelters | Demand-sufficient, urgency-sorted |
| `POST /v1/claims/{id}/reassign-remainder` | Resolve partial remainder | Spawns a child `PICKED_UP` claim for a second shelter |
| `POST /v1/claims/{id}/return-remainder` | Return remainder to hub | Hub PIN or `COORDINATOR` |
| `POST /v1/hubs/{hubId}/bundles` | Create bundle | `COORDINATOR`; `{ itemType, qty, sizeMix }` |
| `POST /v1/hubs/{hubId}/bundles/{bundleId}/restock` | Donation intake | `COORDINATOR`; atomic `ADD`, no version needed |
| `GET /v1/audit` | Audit ledger | `COORDINATOR`; `?limit=&nextToken=` over GSI2 (`AUDIT#GLOBAL`) |
| `GET /v1/system/invariant` | Conservation proof | Per-item-type drift across bundles, claims, shelters |
| `GET /v1/snapshot` | Coordinator poll | Hubs+bundles+shelters+active claims+audit+invariant+alerts with `ETag` / `304` |
| `PATCH /v1/system/config` | Cold-Wave Surge toggle | `COORDINATOR`; `{ surgeMode, surgeReason, expectedVersion }` |
| `POST /v1/claims/{id}/cancel` | Graceful cancel | `CLAIMED` only; releases stock/shelter/quota, zero penalty, stops SFN |
| `POST /v1/claims/{id}/handoff/initiate` | Issue 6-digit hand-off code | `PICKED_UP` only; valid 10 min |
| `POST /v1/claims/{id}/handoff/accept` | Take custody from peer | Any volunteer; moves quota atomically |
| `GET /v1/dispatch/recommendations` | 1-tap mission recommender | Deterministic score, surge-aware |
| `GET /v1/ops/dlq` · `POST /v1/ops/dlq/replay` · `POST /v1/ops/dlq/inject-fault` | DLQ inspect / idempotent redrive / demo fault | `COORDINATOR`; inject-fault gated by `ALLOW_DEMO_RESET=true` |
| `GET /v1/ops/metrics` | RED telemetry | p50/p95/max latency, outcome counters, DLQ depth, both drifts |
| `POST /v1/claims/{id}/extend` | Fog-delay lease extension | Max 1× (+15s demo / +900s prod) |
| `POST /v1/transfers` · `/{id}/receive` · `/{id}/cancel` · `GET /v1/transfers` | Two-phase inter-hub transfer | `COORDINATOR` only; double-entry via `IN_TRANSIT` |
| `POST /v1/shelters/{id}/close` · `/reopen` | Evacuation saga | Atomic closure + per-claim reroute report |
| `GET /v1/audit/verify` | Hash-chain verifier | `COORDINATOR`; recomputes per-aggregate SHA-256 chains |
| `GET /v1/system/timeline` | CQRS replay | Frames + `projectionDrift` vs live totals |
| `POST /v1/ops/audit/simulate-tamper` | Tamper demo | Gated by `ALLOW_DEMO_RESET=true` |
| `POST /v1/seed` | Reseed demo data | `COORDINATOR` + `ALLOW_DEMO_RESET=true` (template default off; the live demo stack has it on) |

Pickup/drop-off ownership rule: `claim.volunteerId === jwt.sub || role === 'COORDINATOR'`, with the acting `actorId` written to the `AuditEvent` on every mutation.

## Environment variables

| Variable | Default | Purpose |
| --- | --- | --- |
| `ALLOW_DEMO_AUTH` | off on AWS | `true` enables the local demo auth bypass (never set in the SAM template) |
| `ALLOW_DEMO_RESET` | off | `true` mounts `POST /v1/seed` locally |
| `DEMO_LEASE_SECONDS` | `25` | Lease duration in demo mode |
| `PROD_LEASE_SECONDS` | `2700` | Lease duration in production (45 min) |
| `TABLE_NAME` | — | DynamoDB table name (`GarmahatCore`); setting it selects the DynamoDB store over in-memory |
| `DYNAMODB_ENDPOINT` | AWS default | DynamoDB endpoint override (set for DynamoDB Local, e.g. `http://localhost:8000`) |
| `API_URL` | `http://localhost:3001` | Base URL for `tests/race_test.mjs`; point it at the live `ap-southeast-2` API to test AWS |
| `PORT` | `3001` | Local server port (`src/server.ts`) |

## Demo vs. Production Security Posture

| Control | Template default (production-clean) | Live hackathon demo stack |
| --- | --- | --- |
| Auth | Cognito JWT authorizer on every route | same (real JWTs) |
| `AllowDemoAuth` (`X-Demo-*` identity) | `false` — headers ignored | `true` (multi-actor demos/tests) |
| `AllowDemoReset` (`/seed`, tamper, DLQ inject) | `false` — 403 | `true`, COORDINATOR-only |
| Demo accounts | none created | `volunteer1/2`, `coordinator1` with a published password |
| Self-signup / MFA | self-signup disabled, MFA off | same |
| Reserved concurrency | on (200/100/50 bulkheads) | off (account cap is 10) |
| Website | private S3 + CloudFront (`EnableWebsite=true`) | Amplify Hosting; S3 http fallback (CloudFront pending account verification) |

Everything in the left column is what a real deployment gets. The right column is deliberately permissive for judging and must never hold real data.

## Security notes

- **AWS auth is real Cognito JWT** validated by API Gateway (HTTP API v2 JWT authorizer); RBAC via Cognito groups (`VOLUNTEER`, `COORDINATOR`). Self-signup is disabled on the user pool; users are created by `scripts/get_demo_token.mjs`.
- **Demo overrides are parameter-gated, default OFF:** `AllowDemoAuth` (`X-Demo-*` identity headers, still behind the JWT authorizer) and `AllowDemoReset` (`POST /v1/seed`, COORDINATOR-only). The template defaults both to `false`, but the deployed hackathon demo stack sets both `true` (`samconfig.toml`) so judges can exercise multi-actor flows. Never enable either in a real deployment.
- **Public demo accounts:** `volunteer1`, `volunteer2`, `coordinator1` share a published demo password so judges can sign in with one click. Do not reuse this password anywhere.
- **Ownership:** pickup/drop-off/reroute/cancel/hand-off require `claim.volunteerId === jwt.sub || role === 'COORDINATOR'` (hand-off *accept* is intentionally open to any rescuing volunteer with a valid code); every mutation records `actorId` in an `AuditEvent`.
- **Per-hub pickup PINs:** stored on the `Hub` entity (`pickupPin`) and checked against the claim's hub. PINs are returned only to coordinators.
- **Data protection:** API Gateway and Cognito are HTTPS; the SPA is served over HTTPS from Amplify Hosting (the S3 website fallback is plain HTTP). DynamoDB/SQS/SNS are encrypted at rest (SSE-KMS); volunteer PII lives only in Cognito; each Lambda has an explicit least-privilege role.
- **Integrity:** all stock mutations use `TransactWriteItems` + `ConditionExpression` (no read-then-write), `Idempotency-Key` records are caller-scoped with a 24h TTL, and the audit ledger is a per-aggregate SHA-256 hash chain verified by `GET /v1/audit/verify`.

## AI Tools Used (hackathon Rule 03)

- **OpenCode** — AI coding-agent harness used for this project.
- **SubQ Savant** — the language model driving the agent (implementation, refactors, test authoring).
- Supporting non-AI tooling: AWS SAM CLI, DynamoDB Local (Docker), Node 20/24, React/Vite.

What the AI did: wrote and iterated on the Lambda handlers and single-table stores, the SAM template (validated with `sam validate`/`sam build`), the React SPA, the race/chaos suites, and this README.
What stayed human-driven: architecture and trade-offs from [PLAN.md](./PLAN.md) and the Feature design documents, scope decisions, and review of each AI change. Correctness claims are backed by executed tests (`tests/race_test.mjs`, `tests/chaos_suite.mjs`), not taken on trust.
