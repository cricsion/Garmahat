import { getStore } from '../store/index.js';
import { observed } from '../lib/observe.js';
import { lifecycleHandler } from '../handlers/lifecycle.js';

export const handler = async (event: any) => observed(event, async () => lifecycleHandler(event, { store: await getStore() }));
