/**
 * In-memory stand-in for the TemporalWorkflowWatch mongoose model, for suites that
 * check which watches a caller can reach. It records every filter it is given, so
 * a test can assert that a lookup named the client.
 *
 * Use from a jest.mock factory:
 *   jest.mock('../../models/TemporalWorkflowWatch', () =>
 *     require('../../models/__tests__/support/fakeWatchModel').fakeWatchModelModule());
 */

export interface FakeWatch extends Record<string, any> {
  _id: string;
  save: () => Promise<FakeWatch>;
}

export const fakeWatchState: {
  store: FakeWatch[];
  filters: Array<{ method: string; query: Record<string, any> }>;
  seq: number;
} = { store: [], filters: [], seq: 0 };

export function resetFakeWatches(): void {
  fakeWatchState.store.length = 0;
  fakeWatchState.filters.length = 0;
  fakeWatchState.seq = 0;
}

export function addFakeWatch(fields: Record<string, any>): FakeWatch {
  const watch: FakeWatch = {
    _id: `watch-${++fakeWatchState.seq}`,
    status: 'pending',
    attempts: 0,
    createdAt: new Date(),
    updatedAt: new Date(),
    ...fields,
    save: async () => watch,
  };
  fakeWatchState.store.push(watch);
  return watch;
}

/**
 * MongoDB equality semantics for the filters the module uses: a null value
 * matches a missing field; an operator object is refused, so a test notices one
 * reaching a lookup.
 */
export function matchesFilter(watch: FakeWatch, query: Record<string, any>): boolean {
  return Object.entries(query).every(([key, value]) => {
    if (value === undefined) {
      throw new Error(`filter on ${key} is undefined`);
    }
    if (value === null) return watch[key] === null || watch[key] === undefined;
    if (typeof value === 'object' && !(value instanceof Date)) {
      throw new Error(`filter on ${key} is an operator object`);
    }
    return String(watch[key]) === String(value);
  });
}

function select(method: string, query: Record<string, any>): FakeWatch[] {
  fakeWatchState.filters.push({ method, query });
  return fakeWatchState.store.filter((watch) => matchesFilter(watch, query));
}

function chain(results: () => any) {
  const c: any = {
    sort: () => c,
    limit: () => c,
    exec: async () => results(),
  };
  return c;
}

export function fakeWatchModelModule() {
  const model = {
    find: jest.fn((query: any) => chain(() => select('find', query))),
    findOne: jest.fn((query: any) => chain(() => select('findOne', query)[0] || null)),
    findById: jest.fn((id: string) => chain(() => select('findById', { _id: id })[0] || null)),
    // Like mongoose: inserts only with `upsert`, and answers a query that can be
    // awaited directly or through exec().
    findOneAndUpdate: jest.fn((query: any, update: any, options: any = {}) => {
      const run = async () => {
        const existing = select('findOneAndUpdate', query)[0];
        if (existing) {
          Object.assign(existing, update.$set || {});
          return existing;
        }
        if (!options.upsert) return null;
        return addFakeWatch({ ...query, ...(update.$set || {}), ...(update.$setOnInsert || {}) });
      };
      return { exec: run, then: (resolve: any, reject: any) => run().then(resolve, reject) };
    }),
  };
  return { __esModule: true, default: model };
}
