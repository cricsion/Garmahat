// Seeds hubs/bundles/shelters into a DynamoDB-backed table (requires `npm run build` first).
// Local in-memory mode needs no seeding: POST /v1/seed or just start the server.
import { DynamoDBClient } from '@aws-sdk/client-dynamodb';
import { DynamoDBDocumentClient, PutCommand, ScanCommand, BatchWriteCommand } from '@aws-sdk/lib-dynamodb';
import { buildSeed } from '../build/lib/seedData.js';
import { newUlid, newEventId } from '../build/lib/domain.js';
import { computeAuditEventHash } from '../build/lib/auditChain.js';

const endpoint = process.env.DYNAMODB_ENDPOINT;
const doc = DynamoDBDocumentClient.from(new DynamoDBClient({ ...(endpoint ? { endpoint } : {}) }));
const TableName = process.env.TABLE_NAME || 'GarmahatCore';
const now = () => new Date().toISOString();
// Full wipe first: leftover claims/quotas/transfers from earlier runs would
// otherwise accumulate (e.g. the race test leaves the volunteer at quota).
let startKey;
do {
  const r = await doc.send(new ScanCommand({ TableName, ProjectionExpression: 'PK, SK', ExclusiveStartKey: startKey }));
  const deletes = (r.Items || []).map((i) => ({ DeleteRequest: { Key: { PK: i.PK, SK: i.SK } } }));
  for (let i = 0; i < deletes.length; i += 25) {
    let pending = deletes.slice(i, i + 25);
    for (let attempt = 0; pending.length && attempt < 6; attempt++) {
      const out = await doc.send(new BatchWriteCommand({ RequestItems: { [TableName]: pending } }));
      pending = out.UnprocessedItems?.[TableName] || [];
      if (pending.length) await new Promise((res) => setTimeout(res, 50 * 2 ** attempt));
    }
    if (pending.length) throw new Error(`wipe incomplete: ${pending.length} unprocessed delete(s) after retries`);
  }
  startKey = r.LastEvaluatedKey;
} while (startKey);

const s = buildSeed();
const epoch = newUlid();
for (const h of s.hubs)
  await doc.send(new PutCommand({ TableName, Item: { PK: `HUB#${h.hubId}`, SK: 'META', entityType: 'Hub', ...h } }));
for (const b of s.bundles)
  await doc.send(new PutCommand({ TableName, Item: {
    PK: `HUB#${b.hubId}`, SK: `BUNDLE#${b.bundleId}`, GSI1PK: `STATUS#${b.status}`,
    GSI2PK: `ITEMTYPE#${b.itemType || 'BLANKET'}`, GSI2SK: `HUB#${b.hubId}#${b.bundleId}`,
    GSI1SK: `HUB#${b.hubId}#${b.bundleId}`, entityType: 'Bundle', ...b } }));
for (const x of s.shelters)
  await doc.send(new PutCommand({ TableName, Item: {
    PK: `SHELTER#${x.shelterId}`, SK: 'META', GSI1PK: `URGENCY#${x.urgency}`,
    GSI2PK: 'ENTITY#SHELTER', GSI2SK: x.shelterId,
    GSI1SK: `SHELTER#${x.shelterId}`, entityType: 'Shelter', ...x } }));
await doc.send(new PutCommand({ TableName, Item: {
  PK: 'SYSTEM#CONFIG', SK: 'META', entityType: 'SystemConfig', surgeMode: false,
  minUrgencyDuringSurge: 'HIGH', surgeReason: null,
  currentSeedEpochId: epoch, version: 0, updatedAt: now(), updatedBy: 'seed',
} }));
// one hash-chained SEED_BASELINE per seeded bundle so the CQRS
// timeline starts clean (projectionDrift 0) right after `npm run seed`.
for (const b of s.bundles) {
  const createdAt = now();
  const eventId = newEventId();
  const pk = `SYSTEM#SEED-${b.bundleId}`;
  const seq = 1;
  const prevHash = 'GENESIS';
  const eventHash = computeAuditEventHash({ prevHash, pk, seq, eventType: 'SEED_BASELINE', entityId: b.bundleId, actorId: 'system', itemType: b.itemType, deltaQty: b.totalQty, createdAt });
  await doc.send(new PutCommand({ TableName, Item: {
    PK: pk, SK: `EVENT#${eventId}`, GSI2PK: 'AUDIT#GLOBAL', GSI2SK: eventId, entityType: 'AuditEvent',
    eventId, entityKey: pk, entityId: b.bundleId, eventType: 'SEED_BASELINE', actorId: 'system', actorRole: null,
    itemType: b.itemType, deltaQty: b.totalQty, latencyMs: null, metadata: { seedEpochId: epoch, baselineQty: b.totalQty },
    createdAt, timestamp: createdAt, seq, prevHash, eventHash, chainExempt: false, seedEpochId: epoch,
  } }));
  await doc.send(new PutCommand({ TableName, Item: { PK: pk, SK: 'AUDIT#HEAD', seq, hash: eventHash, updatedAt: createdAt } }));
}
console.log(`seeded ${s.hubs.length} hubs, ${s.bundles.length} bundles, ${s.shelters.length} shelters (+ baseline audit, epoch ${epoch}) into ${TableName}`);
