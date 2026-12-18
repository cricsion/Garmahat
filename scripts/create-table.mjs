// Creates the GarmahatCore single table (PLAN §D) — for DynamoDB Local / manual AWS setups.
// SAM users get this table from template.yaml instead.
import { DynamoDBClient, CreateTableCommand, DescribeTableCommand, UpdateTimeToLiveCommand } from '@aws-sdk/client-dynamodb';

const endpoint = process.env.DYNAMODB_ENDPOINT;
const client = new DynamoDBClient({ ...(endpoint ? { endpoint } : {}) });
const TableName = process.env.TABLE_NAME || 'GarmahatCore';

try { await client.send(new DescribeTableCommand({ TableName })); console.log('table exists:', TableName); process.exit(0); } catch {}

await client.send(new CreateTableCommand({
  TableName,
  BillingMode: 'PAY_PER_REQUEST',
  KeySchema: [{ AttributeName: 'PK', KeyType: 'HASH' }, { AttributeName: 'SK', KeyType: 'RANGE' }],
  AttributeDefinitions: [
    { AttributeName: 'PK', AttributeType: 'S' }, { AttributeName: 'SK', AttributeType: 'S' },
    { AttributeName: 'GSI1PK', AttributeType: 'S' }, { AttributeName: 'GSI1SK', AttributeType: 'S' },
    { AttributeName: 'GSI2PK', AttributeType: 'S' }, { AttributeName: 'GSI2SK', AttributeType: 'S' },
  ],
  GlobalSecondaryIndexes: [{
    IndexName: 'GSI1', KeySchema: [{ AttributeName: 'GSI1PK', KeyType: 'HASH' }, { AttributeName: 'GSI1SK', KeyType: 'RANGE' }],
    Projection: { ProjectionType: 'ALL' },
  }, {
    IndexName: 'GSI2', KeySchema: [{ AttributeName: 'GSI2PK', KeyType: 'HASH' }, { AttributeName: 'GSI2SK', KeyType: 'RANGE' }],
    Projection: { ProjectionType: 'ALL' },
  }],
  StreamSpecification: { StreamEnabled: true, StreamViewType: 'NEW_AND_OLD_IMAGES' },
  ...(endpoint ? {} : { PointInTimeRecoverySpecification: { PointInTimeRecoveryEnabled: true } }),
}));
try {
  await client.send(new UpdateTimeToLiveCommand({ TableName, TimeToLiveSpecification: { AttributeName: 'ttlEpoch', Enabled: true } }));
  console.log('TTL enabled on ttlEpoch');
} catch (e) { console.log('TTL setup skipped:', e.message); }
console.log('created table:', TableName, endpoint ? `(endpoint ${endpoint})` : '');
