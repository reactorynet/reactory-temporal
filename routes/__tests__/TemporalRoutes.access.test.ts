/**
 * The module's REST routes.
 *
 * - `GET /watches` needs a signed-in user with a role that can read any run of the
 *   client (ADMIN, WORKFLOW_ADMIN, WORKFLOW_OPERATOR); the client key alone is not
 *   enough. It lists only the request's client's watches.
 * - `POST /events` publishes only for a waiting watch of the request's client,
 *   under that watch's tenant, and answers the same whether a matching watch is
 *   missing, settled or another client's.
 *
 * The real bridge runs against an in-memory watch collection; passport's `jwt`
 * strategy is replaced by a header naming the test user.
 */
import express from 'express';
import request from 'supertest';

jest.mock('../../models/TemporalWorkflowWatch', () =>
  require('../../models/__tests__/support/fakeWatchModel').fakeWatchModelModule());

jest.mock('@reactory/server-modules/reactory-core/workflow/Scheduler/SchedulerLock.model', () => ({
  SchedulerLockModel: { create: jest.fn(async () => ({})) },
}));

jest.mock('@reactory/server-core/logging', () => ({
  __esModule: true,
  default: { info: jest.fn(), warn: jest.fn(), error: jest.fn(), debug: jest.fn() },
}));

const mockUsers: Record<string, any> = {
  guest: { _id: 'anon', anon: true },
  plain: { _id: 'u-plain', memberships: { acme: ['USER'] } },
  operator: { _id: 'u-op', memberships: { acme: ['USER', 'WORKFLOW_OPERATOR'] } },
  admin: { _id: 'u-admin', memberships: { acme: ['USER', 'ADMIN'] } },
  globexAdmin: { _id: 'u-gadmin', memberships: { globex: ['USER', 'ADMIN'] } },
  platform: { _id: 'u-sys', roles: ['SYSADMIN'], memberships: {} },
};

jest.mock('passport', () => ({
  __esModule: true,
  default: {
    authenticate: (_strategy: string, _options: any, callback: (error: any, user: any) => void) =>
      (req: any) => callback(null, mockUsers[req.headers['x-test-user']] ?? false),
  },
}));

import routes from '../index';
import { TemporalEventBridgeService } from '../../services/TemporalEventBridgeService';
import { DEFAULT_SETTLED_EVENT } from '../../workflow/events';
import { addFakeWatch, fakeWatchState, resetFakeWatches } from '../../models/__tests__/support/fakeWatchModel';

const workflowService = {
  publishWorkflowEvent: jest.fn(async () => ({ success: true })),
  getWorkflowHistoryById: jest.fn(async (id: string) => ({
    id,
    tenantId: 'acme',
    executionPointers: [{ eventName: DEFAULT_SETTLED_EVENT, eventPublished: true }],
  })),
};

/**
 * An app that does what the server's global middleware does before module routes:
 * a Reactory context per request, then the client named by `x-client-key`.
 */
function makeApp() {
  const app = express();
  app.use(express.json());
  app.use((req: any, _res, next) => {
    const context: any = {
      user: null,
      partner: null,
      log: jest.fn(),
      hasRole(role: string) {
        const user = this.user;
        const key = this.partner?.key;
        return !!user && !!key && (user.memberships?.[key] || []).includes(role);
      },
      getService(id: string) {
        if (id === 'reactory.TemporalEventBridgeService@1.0.0') return new TemporalEventBridgeService({}, context);
        if (id === 'core.ReactoryWorkflowService@1.0.0') return workflowService;
        if (id === 'reactory.TemporalClientService@1.0.0') return {};
        throw new Error(`unexpected service ${id}`);
      },
    };
    req.context = context;
    const clientKey = req.headers['x-client-key'];
    if (clientKey) {
      req.partner = { key: clientKey };
      context.partner = req.partner;
    }
    next();
  });
  app.use('/api/temporal/v1', (routes as any)['/api/temporal/v1']);
  return app;
}

const settledEvent = (overrides: Record<string, any> = {}) => ({
  eventKey: 'batch_1',
  data: { status: 'COMPLETED', result: { ok: true } },
  ...overrides,
});

describe('Temporal REST routes', () => {
  let app: express.Express;

  beforeEach(() => {
    resetFakeWatches();
    workflowService.publishWorkflowEvent.mockClear();
    app = makeApp();
    addFakeWatch({ workflowId: 'batch_1', eventName: DEFAULT_SETTLED_EVENT, eventKey: 'batch_1', clientKey: 'globex', instanceId: 'i-g', stepId: 's-g' });
  });

  describe('GET /watches', () => {
    beforeEach(() => {
      addFakeWatch({ workflowId: 'batch_a', eventName: DEFAULT_SETTLED_EVENT, eventKey: 'batch_a', clientKey: 'acme', instanceId: 'i-a', stepId: 's-a' });
    });

    it('refuses the client key alone (no signed-in user)', async () => {
      const response = await request(app).get('/api/temporal/v1/watches').set('x-client-key', 'acme');
      expect(response.status).toBe(401);
      expect(fakeWatchState.filters).toHaveLength(0);
    });

    it('refuses the guest user', async () => {
      const response = await request(app).get('/api/temporal/v1/watches').set('x-client-key', 'acme').set('x-test-user', 'guest');
      expect(response.status).toBe(401);
    });

    it('refuses a signed-in user without a run-reading role', async () => {
      const response = await request(app).get('/api/temporal/v1/watches').set('x-client-key', 'acme').set('x-test-user', 'plain');
      expect(response.status).toBe(403);
      expect(fakeWatchState.filters).toHaveLength(0);
    });

    it('refuses an administrator of another client', async () => {
      const response = await request(app).get('/api/temporal/v1/watches').set('x-client-key', 'acme').set('x-test-user', 'globexAdmin');
      expect(response.status).toBe(403);
    });

    it.each(['operator', 'admin', 'platform'])('lists only acme\'s watches for %s, calling in acme', async (user) => {
      const response = await request(app).get('/api/temporal/v1/watches').set('x-client-key', 'acme').set('x-test-user', user);
      expect(response.status).toBe(200);
      expect(response.body.data.map((watch: any) => watch.workflowId)).toEqual(['batch_a']);
    });

    it('lists only globex\'s watches for a globex administrator in globex', async () => {
      const response = await request(app).get('/api/temporal/v1/watches').set('x-client-key', 'globex').set('x-test-user', 'globexAdmin');
      expect(response.status).toBe(200);
      expect(response.body.data.map((watch: any) => watch.workflowId)).toEqual(['batch_1']);
    });

    it('ignores a query operator in place of a filter value', async () => {
      const response = await request(app)
        .get('/api/temporal/v1/watches?workflowId[$ne]=x')
        .set('x-client-key', 'acme')
        .set('x-test-user', 'admin');
      expect(response.status).toBe(200);
      expect(fakeWatchState.filters[0].query).toEqual({ clientKey: 'acme' });
    });
  });

  describe('POST /events', () => {
    it('refuses a request without a client', async () => {
      const response = await request(app).post('/api/temporal/v1/events').send(settledEvent());
      expect(response.status).toBe(401);
    });

    it('no watch in the caller\'s client: nothing published', async () => {
      const response = await request(app).post('/api/temporal/v1/events').set('x-client-key', 'acme').send(settledEvent({ eventKey: 'nothing_here' }));
      expect(response.status).toBe(200);
      expect(response.body).toEqual({ success: true, accepted: false, watchAcked: false });
      expect(workflowService.publishWorkflowEvent).not.toHaveBeenCalled();
    });

    it('a waiting watch of another client: nothing published, the same answer as no watch', async () => {
      const response = await request(app).post('/api/temporal/v1/events').set('x-client-key', 'acme').send(settledEvent());
      expect(response.status).toBe(200);
      expect(response.body).toEqual({ success: true, accepted: false, watchAcked: false });
      expect(workflowService.publishWorkflowEvent).not.toHaveBeenCalled();
      expect(fakeWatchState.store[0].status).toBe('pending');
    });

    it('a watch of the caller\'s client that has settled: nothing published', async () => {
      addFakeWatch({ workflowId: 'batch_s', eventName: DEFAULT_SETTLED_EVENT, eventKey: 'batch_s', clientKey: 'acme', status: 'settled' });
      const response = await request(app).post('/api/temporal/v1/events').set('x-client-key', 'acme').send(settledEvent({ eventKey: 'batch_s' }));
      expect(response.body).toEqual({ success: true, accepted: false, watchAcked: false });
      expect(workflowService.publishWorkflowEvent).not.toHaveBeenCalled();
    });

    it('a waiting watch of the caller\'s client: published once under its tenant', async () => {
      const ours = addFakeWatch({ workflowId: 'batch_a', eventName: DEFAULT_SETTLED_EVENT, eventKey: 'batch_a', clientKey: 'acme', instanceId: 'i-a' });
      const response = await request(app).post('/api/temporal/v1/events').set('x-client-key', 'acme').send(settledEvent({ eventKey: 'batch_a' }));
      expect(response.body).toEqual({ success: true, accepted: true, watchAcked: true });
      const primary = workflowService.publishWorkflowEvent.mock.calls.filter((call: any[]) => call[0] === DEFAULT_SETTLED_EVENT);
      expect(primary).toEqual([[DEFAULT_SETTLED_EVENT, 'batch_a', expect.objectContaining({ status: 'COMPLETED' }), 'acme']]);
      expect(ours.status).toBe('acked');
    });

    it('refuses an operator object in place of the workflow id', async () => {
      const response = await request(app)
        .post('/api/temporal/v1/events')
        .set('x-client-key', 'acme')
        .send(settledEvent({ workflowId: { $ne: null } }));
      expect(response.status).toBe(400);
      expect(fakeWatchState.filters).toHaveLength(0);
    });

    it('refuses an event name outside the temporal prefix', async () => {
      const response = await request(app)
        .post('/api/temporal/v1/events')
        .set('x-client-key', 'acme')
        .send(settledEvent({ eventName: 'workflow.task.completed' }));
      expect(response.status).toBe(400);
    });
  });
});
