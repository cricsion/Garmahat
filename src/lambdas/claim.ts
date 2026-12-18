import { getStore } from '../store/index.js';
import { observed } from '../lib/observe.js';
import { claimHandler } from '../handlers/claim.js';

// No onClaimCreated here: in AWS the DynamoDB Stream (transactional outbox)
// triggers StreamRelay, which starts the Step Functions lease watchdog.
export const handler = async (event: any) => observed(event, async () => claimHandler(event, { store: await getStore() }));
