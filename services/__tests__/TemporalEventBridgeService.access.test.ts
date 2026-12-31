/**
 * Which watches the bridge acts on for a caller.
 *
 * - An event is published only for a watch that waits for it: one of the caller's
 *   client, for that workflow id, event name and key, still pending. It is
 *   published once, under that watch's tenant. With no such watch nothing is
 *   recorded or published, and the answer is the same whether the watch is
 *   missing, settled or another client's.
 * - Every lookup made for a caller names the watch's client: the callback, a
 *   caller's sweep, the listener's re-read and unwatch.
 */
jest.mock('../../models/TemporalWorkflowWatch', () =>
  require('../../models/__tests__/support/fakeWatchModel').fakeWatchModelModule());

jest.mock('@reactory/server-modules/reactory-core/workflow/Scheduler/SchedulerLock.model', () => ({
  SchedulerLockModel: { create: jest.fn(async () => ({})) },
}));

import { TemporalEventBridgeService } from '../TemporalEventBridgeService';
import { DEFAULT_SETTLED_EVENT, TEMPORAL_EVENTS } from '../../workflow/events';
import { addFakeWatch, fakeWatchState, resetFakeWatches } from '../../models/__tests__/support/fakeWatchModel';

const consumed = [{ eventName: DEFAULT_SETTLED_EVENT, eventPublished: true }];

function fakeWorkflowService(tenantId = 'acme') {
  return {
    publishWorkflowEvent: jest.fn(async () => ({ success: true })),
    getWorkflowHistoryById: jest.fn(async (id: string) => ({ id, tenantId, executionPointers: consumed })),
  };
}

function fakeTemporalService(status = 'RUNNING') {
  return {
    describeWorkflow: jest.fn(async (workflowId: string) => ({ workflowId, status })),
    // Never settles: no in-process listener interferes with the sweep tests.
    awaitOutcome: jest.fn(() => new Promise(() => undefined)),
  };
}

function makeBridge(workflow: any, temporal: any = fakeTemporalService(), partnerKey = 'acme') {
  const context: any = {
    partner: { key: partnerKey },
    getService: (id: string) => {
      if (id === 'reactory.TemporalClientService@1.0.0') return temporal;
      if (id === 'core.ReactoryWorkflowService@1.0.0') return workflow;
      throw new Error(`unexpected service ${id}`);
    },
    log: jest.fn(),
  };
  return new TemporalEventBridgeService({}, context);
}

const watchFields = (overrides: Record<string, any> = {}) => ({
  workflowId: 'batch_1',
  eventName: DEFAULT_SETTLED_EVENT,
  eventKey: 'batch_1',
  instanceId: 'instance-1',
  stepId: 'awaitBatch',
  ...overrides,
});

const callback = (overrides: Record<string, any> = {}) => ({
  clientKey: 'acme',
  workflowId: 'batch_1',
  eventName: DEFAULT_SETTLED_EVENT,
  eventKey: 'batch_1',
  data: { status: 'COMPLETED', result: { ok: true } },
  ...overrides,
});

describe('TemporalEventBridgeService access', () => {
  beforeEach(() => resetFakeWatches());

  describe('an event is published only for a watch that waits for it', () => {
    it('no watch: nothing recorded or published', async () => {
      const workflow = fakeWorkflowService();
      const bridge = makeBridge(workflow);

      await expect(bridge.settleFromCallback(callback())).resolves.toEqual({ accepted: false, watchAcked: false });
      expect(workflow.publishWorkflowEvent).not.toHaveBeenCalled();
      expect(fakeWatchState.store).toHaveLength(0);
    });

    it('a watch of another client: nothing published, and the same answer as no watch', async () => {
      const workflow = fakeWorkflowService('globex');
      const bridge = makeBridge(workflow);
      const theirs = addFakeWatch(watchFields({ clientKey: 'globex' }));

      await expect(bridge.settleFromCallback(callback({ clientKey: 'acme' }))).resolves.toEqual({
        accepted: false,
        watchAcked: false,
      });
      expect(workflow.publishWorkflowEvent).not.toHaveBeenCalled();
      expect(theirs.status).toBe('pending');
      expect(theirs.outcome).toBeUndefined();
    });

    it('a watch that has already settled: nothing published, outcome kept', async () => {
      const workflow = fakeWorkflowService();
      const bridge = makeBridge(workflow);
      const settled = addFakeWatch(watchFields({ clientKey: 'acme', status: 'settled', outcome: { status: 'FAILED' } }));

      await expect(bridge.settleFromCallback(callback())).resolves.toEqual({ accepted: false, watchAcked: false });
      expect(workflow.publishWorkflowEvent).not.toHaveBeenCalled();
      expect(settled.outcome).toEqual({ status: 'FAILED' });
    });

    it.each(['acked', 'timed_out', 'abandoned'])('a watch that is %s: nothing published', async (status) => {
      const workflow = fakeWorkflowService();
      const bridge = makeBridge(workflow);
      addFakeWatch(watchFields({ clientKey: 'acme', status }));

      await expect(bridge.settleFromCallback(callback())).resolves.toEqual({ accepted: false, watchAcked: false });
      expect(workflow.publishWorkflowEvent).not.toHaveBeenCalled();
    });

    it('a waiting watch for another event name on the same key: nothing published', async () => {
      const workflow = fakeWorkflowService();
      const bridge = makeBridge(workflow);
      addFakeWatch(watchFields({ clientKey: 'acme' }));

      await expect(
        bridge.settleFromCallback(callback({ eventName: TEMPORAL_EVENTS.progress, data: { stage: 'x' } })),
      ).resolves.toEqual({ accepted: false, watchAcked: false });
      expect(workflow.publishWorkflowEvent).not.toHaveBeenCalled();
    });

    it('a waiting watch of the caller\'s client: published once, under the watch\'s tenant', async () => {
      // The bridge's own context is acme; the watch belongs to acme too. The
      // instance reports a different tenant, which must not win over the watch.
      const workflow = fakeWorkflowService('some-other-tenant');
      const bridge = makeBridge(workflow);
      const ours = addFakeWatch(watchFields({ clientKey: 'acme' }));

      await expect(bridge.settleFromCallback(callback())).resolves.toEqual({ accepted: true, watchAcked: true });

      const primary = workflow.publishWorkflowEvent.mock.calls.filter((call: any[]) => call[0] === DEFAULT_SETTLED_EVENT);
      expect(primary).toHaveLength(1);
      expect(primary[0]).toEqual([DEFAULT_SETTLED_EVENT, 'batch_1', expect.objectContaining({ status: 'COMPLETED' }), 'acme']);
      // Every publish, the informational one included, goes to the watch's tenant.
      workflow.publishWorkflowEvent.mock.calls.forEach((call: any[]) => expect(call[3]).toBe('acme'));
      expect(ours.outcome).toMatchObject({ status: 'COMPLETED', result: { ok: true } });
      expect(ours.status).toBe('acked');
    });

    it('a second callback for the same watch publishes nothing more', async () => {
      const workflow = fakeWorkflowService();
      const bridge = makeBridge(workflow);
      addFakeWatch(watchFields({ clientKey: 'acme' }));

      await bridge.settleFromCallback(callback());
      const published = workflow.publishWorkflowEvent.mock.calls.length;
      await expect(bridge.settleFromCallback(callback())).resolves.toEqual({ accepted: false, watchAcked: false });
      expect(workflow.publishWorkflowEvent.mock.calls.length).toBe(published);
    });

    it('two callbacks racing for one watch publish once', async () => {
      const workflow = fakeWorkflowService();
      const bridge = makeBridge(workflow);
      addFakeWatch(watchFields({ clientKey: 'acme' }));

      const results = await Promise.all([bridge.settleFromCallback(callback()), bridge.settleFromCallback(callback())]);

      expect(results.filter((result) => result.accepted)).toHaveLength(1);
      const primary = workflow.publishWorkflowEvent.mock.calls.filter((call: any[]) => call[0] === DEFAULT_SETTLED_EVENT);
      expect(primary).toHaveLength(1);
    });

    it('a callback without a client key is refused without a lookup', async () => {
      const workflow = fakeWorkflowService();
      const bridge = makeBridge(workflow);
      addFakeWatch(watchFields({ clientKey: 'acme' }));

      await expect(bridge.settleFromCallback(callback({ clientKey: '' }))).resolves.toEqual({ accepted: false, watchAcked: false });
      await expect(bridge.settleFromCallback(callback({ clientKey: undefined }))).resolves.toEqual({ accepted: false, watchAcked: false });
      expect(fakeWatchState.filters).toHaveLength(0);
      expect(workflow.publishWorkflowEvent).not.toHaveBeenCalled();
    });

    it('an operator object in place of an identifier is refused without a lookup', async () => {
      const workflow = fakeWorkflowService();
      const bridge = makeBridge(workflow);
      addFakeWatch(watchFields({ clientKey: 'acme' }));

      await expect(bridge.settleFromCallback(callback({ workflowId: { $ne: null } as any }))).resolves.toEqual({
        accepted: false,
        watchAcked: false,
      });
      expect(fakeWatchState.filters).toHaveLength(0);
    });

    it('the callback lookup names the client, the event name and the waiting status', async () => {
      const bridge = makeBridge(fakeWorkflowService());
      await bridge.settleFromCallback(callback());
      expect(fakeWatchState.filters[0]).toEqual({
        method: 'findOneAndUpdate',
        query: {
          workflowId: 'batch_1',
          eventKey: 'batch_1',
          eventName: DEFAULT_SETTLED_EVENT,
          clientKey: 'acme',
          status: 'pending',
        },
      });
    });
  });

  describe('a caller\'s sweep touches only its client\'s watches', () => {
    beforeEach(() => {
      addFakeWatch(watchFields({ workflowId: 'a_settled', eventKey: 'a_settled', clientKey: 'acme', status: 'settled', outcome: { status: 'COMPLETED' } }));
      addFakeWatch(watchFields({ workflowId: 'g_settled', eventKey: 'g_settled', clientKey: 'globex', status: 'settled', outcome: { status: 'COMPLETED' } }));
      addFakeWatch(watchFields({ workflowId: 'a_pending', eventKey: 'a_pending', clientKey: 'acme' }));
      addFakeWatch(watchFields({ workflowId: 'g_pending', eventKey: 'g_pending', clientKey: 'globex' }));
    });

    it('sweep({ clientKey }) re-publishes and reconciles acme\'s watches only', async () => {
      const workflow = fakeWorkflowService();
      const temporal = fakeTemporalService('RUNNING');
      const bridge = makeBridge(workflow, temporal);

      const report = await bridge.sweep({ clientKey: 'acme' });

      expect(report.acked).toBe(1);
      expect(report.reattached).toBe(1);
      const published = workflow.publishWorkflowEvent.mock.calls.map((call: any[]) => call[1]);
      expect(published).toContain('a_settled');
      expect(published).not.toContain('g_settled');
      const described = temporal.describeWorkflow.mock.calls.map((call: any[]) => call[0]);
      expect(described).toEqual(['a_pending']);
      fakeWatchState.filters
        .filter((entry) => entry.method === 'find')
        .forEach((entry) => expect(entry.query.clientKey).toBe('acme'));
    });

    it('the background sweep (no client) still reaches every client', async () => {
      const workflow = fakeWorkflowService();
      const temporal = fakeTemporalService('RUNNING');
      const bridge = makeBridge(workflow, temporal);

      await bridge.sweep();

      const published = workflow.publishWorkflowEvent.mock.calls.map((call: any[]) => call[1]);
      expect(published).toEqual(expect.arrayContaining(['a_settled', 'g_settled']));
      // Each under its own watch's client.
      workflow.publishWorkflowEvent.mock.calls.forEach((call: any[]) => {
        expect(call[3]).toBe(String(call[1]).startsWith('a_') ? 'acme' : 'globex');
      });
    });
  });

  describe('reconnecting a watch', () => {
    const env: Record<string, string> = {
      TEMPORAL_CLIENT_CONNECTIONS: 'acme=ACME_T',
      TEMPORAL_ACME_T_ADDRESS: 'acme.temporal.internal:7233',
      TEMPORAL_ACME_T_NAMESPACE: 'acme',
    };
    const saved = { ...process.env };
    beforeEach(() => Object.assign(process.env, env));
    afterEach(() => {
      Object.keys(env).forEach((key) => {
        if (key in saved) process.env[key] = saved[key];
        else delete process.env[key];
      });
    });

    it('a watch made through its client\'s connection is reconciled through that connection, as configured', async () => {
      const temporal = fakeTemporalService('RUNNING');
      const bridge = makeBridge(fakeWorkflowService(), temporal);
      addFakeWatch(watchFields({ clientKey: 'acme', connectionKey: 'ACME_T', address: 'stale.example:7233', namespace: 'stale' }));

      await bridge.sweep({ clientKey: 'acme' });

      expect(temporal.describeWorkflow).toHaveBeenCalledWith('batch_1', undefined, expect.objectContaining({
        connectionKey: 'ACME_T',
        address: 'acme.temporal.internal:7233',
        namespace: 'acme',
        exclusive: true,
      }));
    });

    it('an older watch made on the server-wide connection keeps it', async () => {
      const temporal = fakeTemporalService('RUNNING');
      const bridge = makeBridge(fakeWorkflowService(), temporal);
      addFakeWatch(watchFields({ clientKey: 'acme' }));

      await bridge.sweep({ clientKey: 'acme' });

      expect(temporal.describeWorkflow).toHaveBeenCalledWith('batch_1', undefined, undefined);
    });
  });

  describe('re-reads and unwatch name the watch\'s client', () => {
    it('the listener re-reads its watch within the watch\'s client', async () => {
      const workflow = fakeWorkflowService();
      const temporal = {
        describeWorkflow: jest.fn(),
        awaitOutcome: jest.fn(async (workflowId: string) => ({ workflowId, runId: 'r', status: 'COMPLETED' })),
      };
      const bridge = makeBridge(workflow, temporal);

      await bridge.watch({ workflowId: 'batch_live', instanceId: 'instance-1', clientKey: 'acme' });
      await new Promise((resolve) => setTimeout(resolve, 20));

      const reread = fakeWatchState.filters.find((entry) => entry.method === 'findOne');
      expect(reread?.query).toEqual({ _id: expect.any(String), clientKey: 'acme' });
    });

    it('unwatch drops only the named client\'s watch', async () => {
      const bridge = makeBridge(fakeWorkflowService());
      const ours = addFakeWatch(watchFields({ clientKey: 'acme' }));
      const theirs = addFakeWatch(watchFields({ clientKey: 'globex' }));

      await bridge.unwatch('batch_1', 'batch_1', 'acme');

      expect(ours.status).toBe('acked');
      expect(theirs.status).toBe('pending');
    });

    it('unwatch without a client touches only watches that name none', async () => {
      const bridge = makeBridge(fakeWorkflowService());
      const clientless = addFakeWatch(watchFields({}));
      const theirs = addFakeWatch(watchFields({ clientKey: 'globex' }));

      await bridge.unwatch('batch_1', 'batch_1');

      expect(clientless.status).toBe('acked');
      expect(theirs.status).toBe('pending');
    });
  });
});
