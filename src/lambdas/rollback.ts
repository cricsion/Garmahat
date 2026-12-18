import { getStore } from '../store/index.js';
import { leaseRollbackHandler } from '../handlers/lifecycle.js';

// Invoked by the Step Functions LeaseWatchdog after the wait elapses.
// Stock rollback (DynamoDB) commits first; the SNS alert is best-effort.
export const handler = async (event: any) => {
  const store: any = await getStore();
  const publishAlert = async (claim: any) => {
    const topicArn = process.env.SNS_TOPIC_ARN;
    if (!topicArn) return;
    const { SNSClient, PublishCommand } = await import('@aws-sdk/client-sns');
    const sns = new SNSClient({});
    await sns.send(new PublishCommand({
      TopicArn: topicArn,
      Subject: `Garmahat lease expired: ${claim.claimId}`,
      Message: `Lease expired for claim ${claim.claimId} (${claim.qty} blankets, hub ${claim.hubId}, bundle ${claim.bundleId}). Stock has been returned to AVAILABLE.`,
    }));
  };
  const emitRollbackMetric = () => console.log(JSON.stringify({
    _aws: { Timestamp: Date.now(), CloudWatchMetrics: [{ Namespace: 'Garmahat/Dispatch', Dimensions: [['Stage']], Metrics: [{ Name: 'LeaseRollback', Unit: 'Count' }] }] },
    Stage: process.env.STAGE || 'prod', LeaseRollback: 1,
  }));
  if (event?.mode === 'CHECK_AND_ROLLBACK') {
    const r: any = await store.checkAndRollback({ claimId: event.claimId, loopCount: event.loopCount ?? 0 });
    if (r.rolledBack) {
      emitRollbackMetric();
      // Stock commit already happened; the SNS alert is best-effort after it.
      try { await publishAlert(r.claim); }
      catch (e: any) {
        console.error(JSON.stringify({ outcome: 'alert_publish_failed', claimId: event.claimId, error: String(e) }));
        try {
          const dlq = process.env.DLQ_URL;
          if (dlq) {
            const { SQSClient, SendMessageCommand } = await import('@aws-sdk/client-sqs');
            await new SQSClient({}).send(new SendMessageCommand({ QueueUrl: dlq, MessageBody: JSON.stringify({ source: 'LeaseRollback', claimId: event.claimId, reason: 'SNS_PUBLISH_FAILED', error: String(e), at: new Date().toISOString() }) }));
          }
        } catch (e2: any) { console.error(JSON.stringify({ outcome: 'dlq_route_failed', error: String(e2) })); }
      }
    }
    return r;
  }
  const out: any = await leaseRollbackHandler(event, { store, publishAlert });
  if (out?.outcome === 'rolledBack') emitRollbackMetric();
  return out;
};
