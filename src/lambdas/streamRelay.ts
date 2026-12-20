import { unmarshall } from '@aws-sdk/util-dynamodb';
import { ceilToSecondIso } from '../lib/auditChain.js';

// DynamoDB Streams → Step Functions (transactional outbox, ):
// INSERT Claim -> StartExecution (name = claimId, idempotent)
// MODIFY CLAIMED->PICKED_UP|CANCELLED -> StopExecution (lease timer cancelled)
// The stored sfnExecutionArn (written back after start) is used for stop;
// otherwise the execution ARN is derived from the state machine ARN.
// Pure classification is exported for local verification.
export function executionArnFor(stateMachineArn: string | undefined, claimId: string): string | null {
  if (!stateMachineArn || !stateMachineArn.includes(':stateMachine:')) return null;
  return `${stateMachineArn.replace(':stateMachine:', ':execution:')}:${claimId}`;
}

export function classifyRecord(eventName: string, oldItem: any, newItem: any, stateMachineArn?: string) {
  if (!newItem || newItem.entityType !== 'Claim' || newItem.SK !== 'META') return null;
  const claimId = String(newItem.claimId);
  // Only CLAIMED claims get a pickup lease; child claims from
  // reassign-remainder are inserted as PICKED_UP and must not start a timer.
  if (eventName === 'INSERT' && newItem.status === 'CLAIMED') {
    return { action: 'start' as const, claimId, waitSeconds: newItem.waitSeconds ?? 2700 };
  }
  if (eventName === 'MODIFY' && oldItem?.status === 'CLAIMED' && ['PICKED_UP', 'CANCELLED'].includes(newItem.status)) {
    return {
      action: 'stop' as const, claimId,
      executionArn: newItem.sfnExecutionArn || executionArnFor(stateMachineArn, claimId),
    };
  }
  return null;
}

export const handler = async (event: any) => {
  const stateMachineArn = process.env.LEASE_WATCHDOG_ARN;
  if (!stateMachineArn) { console.log(JSON.stringify({ outcome: 'stream_relay_skip_no_sfn' })); return { started: 0, stopped: 0 }; }
  const { SFNClient, StartExecutionCommand, StopExecutionCommand } = await import('@aws-sdk/client-sfn');
  const sfn = new SFNClient({});
  let started = 0; let stopped = 0;
  for (const rec of event?.Records || []) {
    const newItem = rec.dynamodb?.NewImage ? unmarshall(rec.dynamodb.NewImage) : null;
    const oldItem = rec.dynamodb?.OldImage ? unmarshall(rec.dynamodb.OldImage) : null;
    const plan = classifyRecord(rec.eventName, oldItem, newItem, stateMachineArn);
    if (!plan) continue;
    if (plan.action === 'start') {
      const res = await sfn.send(new StartExecutionCommand({
        stateMachineArn, name: plan.claimId,
        input: JSON.stringify({ claimId: plan.claimId, checkAt: ceilToSecondIso(String(newItem?.leaseExpiresAt || new Date(Date.now() + plan.waitSeconds * 1000).toISOString())), loopCount: 0 }),
      })).catch((e: any) => {
        if (e?.name === 'ExecutionAlreadyExists') return null; // duplicate delivery = success
        throw e; // stream retries; DLQ after max attempts (SAM-configured)
      });
      started += 1;
      // Best-effort write-back so StopExecution (and auditors) can find the
      // execution. Failure is harmless: stop derives the ARN deterministically.
      if (res?.executionArn && process.env.TABLE_NAME) {
        try {
          const { DynamoDBClient } = await import('@aws-sdk/client-dynamodb');
          const { DynamoDBDocumentClient, UpdateCommand } = await import('@aws-sdk/lib-dynamodb');
          const ddb = DynamoDBDocumentClient.from(new DynamoDBClient(process.env.DYNAMODB_ENDPOINT ? { endpoint: process.env.DYNAMODB_ENDPOINT } : {}));
          await ddb.send(new UpdateCommand({
            TableName: process.env.TABLE_NAME,
            Key: { PK: `CLAIM#${plan.claimId}`, SK: 'META' },
            UpdateExpression: 'SET sfnExecutionArn = :a',
            ExpressionAttributeValues: { ':a': res.executionArn },
            ConditionExpression: 'attribute_exists(PK)',
          }));
        } catch (e: any) {
          console.log(JSON.stringify({ outcome: 'sfn_arn_writeback_failed', claimId: plan.claimId, error: String(e) }));
        }
      }
    } else if (plan.action === 'stop' && plan.executionArn) {
      await sfn.send(new StopExecutionCommand({
        executionArn: plan.executionArn, cause: 'Claim picked up before lease expiry',
      })).catch((e: any) => {
        if (e?.name === 'ExecutionDoesNotExist' || e?.name === 'ExecutionAlreadyExists') return null;
        throw e;
      });
      stopped += 1;
    }
  }
  return { started, stopped };
};
