import { getStore } from '../store/index.js';
import { observed } from '../lib/observe.js';
import { queryHandler } from '../handlers/query.js';

export const handler = async (event: any) => observed(event, async () => queryHandler(event, { store: await getStore() }));
