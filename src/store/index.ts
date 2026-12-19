let _store: any = null;
export async function getStore() {
  if (_store) return _store;
  if (process.env.TABLE_NAME) {
    const { DynamoStore } = await import('./dynamo.js');
    _store = new DynamoStore();
  } else {
    const { LocalStore } = await import('./local.js');
    _store = new LocalStore();
  }
  return _store;
}
