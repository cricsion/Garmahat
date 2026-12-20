# Garmahat

**Fault-Tolerant Winter Relief Dispatch Engine** for the *Blanket Run* brief.

Garmahat solves the three hard parts of a real winter-night blanket run: keeping hub stock exactly correct when many volunteers claim the last bundle at once, surviving flaky mobile networks by making every write idempotent and every pickup lease self-healing, and letting coordinators change shelter demand mid-route without stranding or double-allocating stock.

| Resource | URL |
| --- | --- |
| **Live Demo UI (AWS S3)** | http://garmahat-spa-682530816529.s3-website-ap-southeast-2.amazonaws.com |
| **Live Demo UI (HTTPS, Amplify)** | https://main.do87ss8zrlui5.amplifyapp.com |
| **Live API (AWS HTTP API Gateway)** | https://vqnthb0ua2.execute-api.ap-southeast-2.amazonaws.com |
| **Demo Video (<3 min)** | _link added after upload_ |
| **Region / Runtime** | `ap-southeast-2` (Sydney) · AWS Lambda `nodejs24.x` · DynamoDB Single-Table |

### Try It in 10 Seconds (Judge Quickstart)

- Open the Live Demo UI and click **Sign in as Volunteer 1**, **Volunteer 2**, or **Coordinator** in the top bar (these mint real Cognito JWTs via the public `InitiateAuth` endpoint; the decoded `sub` / `cognito:groups` badge is shown).
- As a volunteer, claim a bundle, then confirm pickup with the hub PIN (`HUB-KOL-01` = `4829`) or open **Demo Lab** and run the **20× Stampede** visualizer.
- Claim and wait: after the 25-second demo lease the Step Functions `LeaseWatchdog` expires the claim, restores stock and shelter demand, and the Coordinator view shows the rollback alert.

## Why Garmahat (Problem -> Engineering Signal)

A naive blanket tracker is a CRUD table with a counter. Garmahat enforces the following, in DynamoDB, on every request:

1. **Atomic Multi-Entity Locking.** One `TransactWriteItems` locks the Bundle (stock + version), Shelter (materialized remaining demand), Volunteer quota (anti-hoarding), a non-mutating `ConditionCheck` on Cold-Wave Surge mode, the Claim, the Idempotency record, and the audit event. Zero read-then-write stock updates.
2. **True End-to-End Idempotency.** A mandatory `Idempotency-Key` is persisted atomically with the claim and hashed over the canonical payload: a retry replays the stored response, a different payload with the same key gets `422`. The browser has an offline-first queue that preserves the key across reconnects.
3. **Self-Healing Leases (Zero Dual-Writes).** DynamoDB Streams drive a transactional outbox: `StreamRelay` starts/stops a Step Functions `LeaseWatchdog` that waits on a `TimestampPath`, re-checks the lease (supporting 1× fog-delay extension), and on no-show restores stock + shelter demand, releases quota, and alerts via SNS.
4. **Provable Correctness.** Three live invariants (stock conservation, volunteer custody, CQRS projection replay) plus per-aggregate SHA-256 hash-chained audit events with an `AUDIT#HEAD` fork guard, a verifier, and an SQS DLQ redrive console.

## Architecture & AWS Services

```mermaid
flowchart LR
    subgraph Client[2-Screen React SPA]
        V[Volunteer]
        C[Coordinator]
    end
    COG[Cognito JWT]
    API[HTTP API v2]
    subgraph Compute[Lambda]
        Q[QueryHandler]
        CL[ClaimCommand]
        LC[LifecycleCommand]
        SR[StreamRelay]
        RB[LeaseRollback]
    end
    DDB[(DynamoDB GarmahatCore)]
    SFN[Step Functions LeaseWatchdog]
    SNS[SNS coordinator alerts]
    DLQ[SQS dead-letter queue]
    V --> COG
    C --> COG
    V --> API
    C --> API
    API --> Q
    API --> CL
    API --> LC
    Q --> DDB
    CL --> DDB
    LC --> DDB
    DDB -.->|Streams outbox| SR
    SR -.->|start / stop| SFN
    SR -.->|on failure| DLQ
    SFN -.->|wait then check| RB
    RB --> DDB
    RB --> SNS
    SNS -.-> C
```

| AWS service | Responsibility in Garmahat |
| --- | --- |
| **Lambda** (`nodejs24.x`) | `QueryHandler` (reads, snapshot/ETag, audit, ops), `ClaimCommand` (the claim transaction, 8 items incl. the audit head guard), `LifecycleCommand` (pickup, drop-off, reroute, remainder, cancel, hand-off, extend, transfers, shelter close/reopen, config, DLQ), `StreamRelay` (outbox), `LeaseRollback` (watchdog task) |
| **HTTP API Gateway v2** | 41 routes, Cognito JWT authorizer on all of them, per-route throttling, CORS (`ETag` exposed) |
| **DynamoDB + Streams** | Single table `GarmahatCore` (GSI1, GSI2), on-demand, `NEW_AND_OLD_IMAGES`, TTL on idempotency records, PITR, SSE |
| **Step Functions** | Standard `LeaseWatchdog`: `Wait(TimestampPath)` -> `CHECK_AND_ROLLBACK` -> `Choice(loopCount <= 2)` loop |
| **Cognito** | User pool + app client; `VOLUNTEER` / `COORDINATOR` groups; JWT issuer/audience for the authorizer |
| **SNS** | Coordinator alerts on lease expiry, watchdog execution failures |
| **SQS** | Stream-relay dead-letter queue, inspected and replayed from the Ops drawer |
| **S3 / optional CloudFront** | SPA assets (`EnableWebsite=true` defines private S3 + CloudFront OAC; Amplify Hosting serves HTTPS today) |
| **CloudWatch EMF / X-Ray** | `Garmahat/Dispatch` metrics (latency, 409s, replays, surge/quota blocks, rollbacks), alarms, active tracing |

## Verified Live Evidence (`ap-southeast-2`, Real AWS)

| Check | Result | Status |
| --- | --- | --- |
| `race_test.mjs` `CONCURRENCY=20`, max in flight 10 | `1x 200 OK, 19x 409 Conflict, 0x 5xx` | **PASS** |
| `race_test.mjs` `CONCURRENCY=10` | `1x 200 OK, 9x 409 Conflict, 0x 5xx`, `0` throttles | **PASS** |
| `chaos_suite.mjs` | `12/12 scenarios PASS` (`stockDrift 0`, `custodyDrift 0`, `projectionDrift 0`) | **PASS** |
| Unit tests (`tests/unit_test.mjs`) | `13/13 PASS`; web unit tests PASS | **PASS** |
| TypeScript `tsc --noEmit` (backend + web) | clean | **PASS** |
| `sam validate --lint` | clean | **PASS** |
| Live 25 s `LeaseWatchdog` expiry rollback | claim -> `EXPIRED`, stock restored, shelter `inTransit` 0, invariant balanced | **PASS** |
| `GET /v1/audit/verify` | `verified: true`, `tamperedEvents: []` | **PASS** |

> **Why the 20-way run reports throttles:** this account is a new AWS account with `ConcurrentExecutions: 10`. The client pre-warms one invocation, then retries `503`/`429` responses with exponential backoff plus full jitter while **reusing the exact same `Idempotency-Key`**, so a throttled request can never double-deduct stock: a throttle means the request never executed. `MAX_INFLIGHT=10` runs the same 20-request proof inside the cap with zero throttles.

<details>
<summary><strong>View all 12 verified chaos scenarios</strong></summary>

| # | Scenario | Strict assertions |
| --- | --- | --- |
| 1 | 20-volunteer concurrency storm on a 10-unit bundle | `1x 200`, `19x 409`, `0x 5xx`, bundle `availableQty 0`, shelter `inTransit 10` |
| 2 | Idempotency replay + payload tamper | 3 replays return `200 idempotentReplay:true` with the same `claimId`; a 4th with a different payload returns `422`; stock unchanged |
| 3 | Mid-route reroute + partial drop-off | Shelter A `inTransit 0` / `remainingDemand 0`, B delivered +7, C delivered +3, parent and child both `DELIVERED` |
| 4 | Pickup vs lease-expiry race + invariant | exactly one of `{PICKED_UP, EXPIRED}` wins, no 5xx, invariant balanced |
| 5 | Anti-hoarding quota | 2 claims succeed, the next 2 return `409 VOLUNTEER_QUOTA_EXCEEDED`, quota `2 claims / 25 items` |
| 6 | Cold-Wave Surge `ConditionCheck` lock | LOW shelter claim `409 SURGE_MODE_CRITICAL_ONLY` with bundle untouched; CRITICAL claim `200` |
| 7 | Graceful cancel + peer hand-off + dual invariants | cancel restores stock with reliability `100`; hand-off moves custody/quota A->B atomically; both drifts 0 |
| 8 | Lease extension + expiry re-check | 1st extend `200`, 2nd `409 LEASE_EXTENSION_LIMIT_REACHED`, claim survives the original deadline, rolls back after the extended one |
| 9 | Inter-hub double-entry transfer | mid-transit `stockDrift 0`; receive shifts `totalQty` source->target; duplicate receive replays |
| 10 | Shelter evacuation saga | new claim `409 SHELTER_CLOSED`; per-claim reroute report; both drifts 0; reopen restores `OPEN` |
| 11 | Hash-chain tamper + time travel | clean verify true, timeline `projectionDrift 0`, post-tamper verify reports seq 2, invariants stay 0 |
| 12 | Inventory + ops round-trip | create bundle, restock, recommendations, transfer cancel, DLQ inject -> peek -> replay, invariant balanced |

</details>

## Data Model, State Machine & API Overview

**Single-table design** (`GarmahatCore`): every entity shares `PK`/`SK`; `GSI1` serves volunteer claims and the transfer registry; `GSI2` serves the global audit feed, shelter-scoped active claims, and lifecycle status. Claim, bundle and transfer writes are keyed; listing/aggregate endpoints (invariant, snapshot, shelters, hubs, recommendations) use paginated scans, fine at pilot scale.

**The three mathematical invariants** (checked by `GET /v1/system/invariant` and `/v1/system/timeline`):

```
Stock:      sum(Bundle.availableQty)
          + sum(Claim.qty             for CLAIMED, PICKED_UP)
          + sum(Claim.remainderQty     for PARTIALLY_DELIVERED)
          + sum(Transfer.qty          for IN_TRANSIT)
          + sum(Shelter.demands[*].delivered)
          == sum(Bundle.totalQty)

Custody:    sum(Volunteer.activeQtyHeld)
          == sum(Claim.qty for CLAIMED, PICKED_UP) + sum(Claim.remainderQty for PARTIALLY_DELIVERED)

Projection: replay(AuditEvents since the latest SEED_BASELINE) == live DynamoDB totals   (projectionDrift == 0)
```

**Claim lifecycle:**

```mermaid
stateDiagram-v2
    [*] --> CLAIMED
    CLAIMED --> CLAIMED : reroute / extend
    CLAIMED --> PICKED_UP : pickup (hub PIN)
    CLAIMED --> CANCELLED : cancel (no penalty)
    CLAIMED --> EXPIRED : LeaseWatchdog rollback
    PICKED_UP --> PICKED_UP : reroute / hand-off
    PICKED_UP --> DELIVERED : drop-off (full)
    PICKED_UP --> PARTIALLY_DELIVERED : drop-off (partial)
    PARTIALLY_DELIVERED --> DELIVERED : reassign remainder / return to hub
    CANCELLED --> [*]
    EXPIRED --> [*]
    DELIVERED --> [*]
```

<details>
<summary><strong>Entity key schema</strong></summary>

| Entity | PK | SK | GSI1 | GSI2 |
| --- | --- | --- | --- | --- |
| Bundle | `HUB#<hubId>` | `BUNDLE#<bundleId>` | `STATUS#<status>` / `HUB#..` | `ITEMTYPE#<itemType>` / `HUB#..` |
| Shelter | `SHELTER#<id>` | `META` | `URGENCY#<urgency>` / `SHELTER#..` | `ENTITY#SHELTER` / `<id>` |
| Claim | `CLAIM#<id>` | `META` | `VOLUNTEER#<sub>` / `CREATED#..` | `SHELTER#<id>` / `STATUS#<status>#<id>` |
| Transfer | `TRANSFER#<id>` | `META` | `ENTITY#TRANSFER` / `CREATED#..` | `TRANSFER_STATUS#<status>` / `<id>` |
| AuditEvent | `CLAIM#..`, `TRANSFER#..`, `SYSTEM#..` | `EVENT#<ulid>` | - | `AUDIT#GLOBAL` / `<ulid>` |
| Idempotency | `IDEM#<caller>:<key>` | `META` | - | - |
| VolunteerQuota | `VOLUNTEER#<sub>` | `PROFILE` | - | - |
| SystemConfig | `SYSTEM#CONFIG` | `META` | - | - |

Shelters materialize per-item `demands: { needed, inTransit, delivered, remainingDemand }`; `remainingDemand` can go negative on purpose, which is what drives mid-route reroute banners.
</details>

<details>
<summary><strong>API route summary (41 Cognito-protected routes)</strong></summary>

| Area | Routes |
| --- | --- |
| Claims (13) | `POST /v1/claims`, `GET /v1/claims`, `GET /v1/claims/{claimId}`, `POST /v1/claims/{claimId}/{pickup,dropoff,extend,cancel,reroute,reassign-remainder,return-remainder}`, `POST /v1/claims/{claimId}/handoff/{initiate,accept}`, `GET /v1/claims/{claimId}/reroute-options` |
| Inventory (4) | `GET /v1/hubs`, `GET /v1/hubs/{hubId}/bundles`, `POST /v1/hubs/{hubId}/bundles`, `POST /v1/hubs/{hubId}/bundles/{bundleId}/restock` |
| Transfers (4) | `GET /v1/transfers`, `POST /v1/transfers`, `POST /v1/transfers/{transferId}/{receive,cancel}` |
| Shelters (5) | `GET /v1/shelters`, `GET /v1/shelters/{shelterId}`, `PATCH /v1/shelters/{shelterId}`, `POST /v1/shelters/{shelterId}/{close,reopen}` |
| System (8) | `PATCH /v1/system/config`, `GET /v1/system/invariant`, `GET /v1/system/timeline`, `GET /v1/snapshot`, `GET /v1/audit`, `GET /v1/audit/verify`, `GET /v1/alerts`, `GET /v1/dispatch/recommendations` |
| Ops / demo (5) | `GET /v1/ops/metrics`, `GET /v1/ops/dlq`, `POST /v1/ops/dlq/{replay,inject-fault}`, `POST /v1/ops/audit/simulate-tamper` |
| Health / reset (2) | `GET /v1/health`, `POST /v1/seed` |

Claim, bundle, transfer and shelter-mutation routes require `Idempotency-Key` and are hash-checked. Exceptions: `handoff/initiate`, `PATCH /system/config`, the DLQ/ops commands, the tamper demo and `POST /seed`. Admin, ops, audit, transfer, shelter close/reopen and seed routes require `COORDINATOR`.
</details>

## Demo vs. Production Security Posture & Infrastructure Notes

- **AuthN/AuthZ:** all 41 HTTP API routes enforce the real Cognito JWT authorizer and per-route throttling; admin/ops/audit/transfer/shelter-close/seed routes additionally enforce `COORDINATOR` group RBAC. Ownership on claim mutations is `claim.volunteerId === jwt.sub || role === COORDINATOR`; `handoff/accept` is intentionally open to any rescuer with a valid code.
- **Demo flags:** `AllowDemoAuth` and `AllowDemoReset` default to `"false"` in `template.yaml`. The live demo stack was deployed with both `true` (and `EnableWebsite=false`, `EnableReservedConcurrency=false`) strictly so judges can click through without provisioning accounts. `AllowDemoAuth` lets `X-Demo-*` headers stand in for a second/third actor behind a valid JWT; `AllowDemoReset` enables `/seed`, the tamper demo and DLQ injection (COORDINATOR only). Never enable either where real data lives.
- **Frontend hosting:** CloudFront + private S3 origin is fully defined in `template.yaml` behind `EnableWebsite=true`; S3 static website hosting + Amplify Hosting serve the live demo while new-account CloudFront verification is pending. Because the S3 fallback is plain `http://` (not a browser Secure Context), the SPA generates UUIDs with a `crypto.getRandomValues()` fallback and keeps all SHA-256 hashing server-side.
- **Account constraints:** the account is SCP-pinned to `ap-southeast-2`, caps Lambda at 10 concurrent executions, and cannot create CloudFront resources until verified. Reserved concurrency bulkheads and the CloudFront website are therefore parameterized off on the live stack.
- **Data protection:** DynamoDB SSE, SQS/SNS encrypted, PITR and TTL enabled, no credentials in the repo (the demo password is intentionally public), and Cognito self-signup is disabled.

## Run Locally & Deploy to AWS

<details>
<summary><strong>Commands</strong></summary>

```bash
# install
npm install

# local dev (backend :3001 + Vite :5173) or single server
npm run dev
# or: npm run build && npm start        -> http://localhost:3001

# DynamoDB Local instead of the in-memory store
docker run -d -p 8000:8000 amazon/dynamodb-local
export AWS_ACCESS_KEY_ID=test AWS_SECRET_ACCESS_KEY=test AWS_REGION=ap-southeast-2
export DYNAMODB_ENDPOINT=http://localhost:8000 TABLE_NAME=GarmahatCore
npm run db:create-table && npm run seed && npm start

# tests (no `npm test` script exists)
npm run test:unit        # pure-function unit tests
npm run test:web-unit    # offline queue / UUID fallback / JWT decode
npm run test:race        # 20-way claim race (API_URL, BEARER_TOKEN, CONCURRENCY, MAX_INFLIGHT)
npm run test:chaos       # 12 end-to-end scenarios

# deploy (SAM, ap-southeast-2 per samconfig.toml)
sam build && sam deploy --config-env default
# demo stack flags used for the live URL:
#   --parameter-overrides "Stage=prod EnableWebsite=false EnableReservedConcurrency=false AllowDemoReset=true AllowDemoAuth=true"

# verify the deployed API
API_URL=https://vqnthb0ua2.execute-api.ap-southeast-2.amazonaws.com \
BEARER_TOKEN=<volunteer jwt> COORDINATOR_TOKEN=<coordinator jwt> MAX_INFLIGHT=10 npm run test:race
```
</details>

<details>
<summary><strong>Repository layout</strong></summary>

```
.
├── src/
│   ├── handlers/   claim.ts · lifecycle.ts · query.ts        business logic (shared by Lambda and local server)
│   ├── lambdas/    claim.ts · lifecycle.ts · query.ts · streamRelay.ts · rollback.ts   Lambda entry points
│   ├── lib/        auth.ts · auditChain.ts · domain.ts · http.ts · observe.ts · ratelimit.ts · seedData.ts
│   ├── store/      index.ts (selector) · local.ts (in-memory) · dynamo.ts (DynamoDB)
│   └── server.ts   local HTTP server (same handlers, in-process lease timers)
├── web/src/        App.tsx · queue.ts · utils.ts · main.tsx · styles.css
├── tests/          race_test.mjs · chaos_suite.mjs · unit_test.mjs · web_unit_test.mts
├── scripts/        create-table.mjs · seed.mjs · get_demo_token.mjs
├── template.yaml   AWS SAM template (the Step Functions ASL is inline here)
├── samconfig.toml  deploy settings for ap-southeast-2
├── tsconfig.json · tsconfig.web.json · tsconfig.node.json · vite.config.ts
└── package.json
```

Note: there is no `statemachine/` directory (the ASL is inline in `template.yaml`) and no `docs/` directory.
</details>

## AI Tools Used & Attribution

Per Winter Hacks Rule 03:

- **OpenCode** - AI coding-agent harness used throughout.
- **SubQ Savant** - the language model driving the agent (implementation, adversarial review passes, verification scripting).
- Supporting non-AI tooling: AWS SAM CLI, DynamoDB Local (Docker), Node.js, React/Vite, TypeScript.
