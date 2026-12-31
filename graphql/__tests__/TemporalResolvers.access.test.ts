/**
 * Role rules of the module's GraphQL operations.
 *
 * - Every operation in the schema has a role rule, the same in the schema (`@auth`)
 *   and in the resolver; an operation added without one fails this suite and stops
 *   the resolver map from building.
 * - Each operation, for an anonymous caller, the guest user, a signed-in user
 *   without roles, an operator, the two administrator roles of the client and an
 *   administrator of another client. A refused caller never reaches a service or
 *   the watch collection.
 * - A caller-supplied connectionConfig is refused from anyone without a platform
 *   role, before anything is contacted.
 */
import { readFileSync } from 'fs';
import { join } from 'path';
import { parse, Kind, ObjectTypeExtensionNode, ObjectTypeDefinitionNode, ListValueNode, StringValueNode } from 'graphql';

jest.mock('../../models/TemporalWorkflowWatch', () =>
  require('../../models/__tests__/support/fakeWatchModel').fakeWatchModelModule());

import TemporalResolvers from '../resolvers';
import { TEMPORAL_OPERATION_ROLES, withRoleRules } from '../../security/temporalAccess';
import { addFakeWatch, fakeWatchState, resetFakeWatches } from '../../models/__tests__/support/fakeWatchModel';

// ── what this suite expects, written out independently of the module ──────────

const ADMINS = ['ADMIN', 'WORKFLOW_ADMIN'];
const WATCH_READERS = ['ADMIN', 'WORKFLOW_ADMIN', 'WORKFLOW_OPERATOR'];

const EXPECTED_RULES: Record<string, string[]> = {
  temporalWorkflowStatus: ADMINS,
  temporalQueryWorkflow: ADMINS,
  temporalPing: ADMINS,
  temporalWorkflowWatches: WATCH_READERS,
  temporalStartWorkflow: ADMINS,
  temporalSignalWorkflow: ADMINS,
  temporalCancelWorkflow: ADMINS,
  temporalTerminateWorkflow: ADMINS,
  temporalPublishWorkflowEvent: ADMINS,
  temporalSweepWatches: ADMINS,
};

/** Minimal valid arguments for each operation. */
const ARGS: Record<string, any> = {
  temporalWorkflowStatus: { workflowId: 'wf-1' },
  temporalQueryWorkflow: { input: { workflowId: 'wf-1', queryType: 'state' } },
  temporalPing: {},
  temporalWorkflowWatches: {},
  temporalStartWorkflow: { input: { workflowType: 'T', workflowId: 'wf-1', taskQueue: 'q' } },
  temporalSignalWorkflow: { input: { workflowId: 'wf-1', signalName: 'go' } },
  temporalCancelWorkflow: { workflowId: 'wf-1' },
  temporalTerminateWorkflow: { workflowId: 'wf-1', reason: 'r' },
  temporalPublishWorkflowEvent: { eventKey: 'wf-1' },
  temporalSweepWatches: {},
};

/** Operations that take a connectionConfig, and where it goes in their arguments. */
const WITH_CONNECTION: Record<string, (connectionConfig: any) => any> = {
  temporalWorkflowStatus: (connectionConfig) => ({ workflowId: 'wf-1', connectionConfig }),
  temporalQueryWorkflow: (connectionConfig) => ({ input: { workflowId: 'wf-1', queryType: 'q', connectionConfig } }),
  temporalPing: (connectionConfig) => ({ connectionConfig }),
  temporalStartWorkflow: (connectionConfig) => ({ input: { workflowType: 'T', workflowId: 'wf-1', taskQueue: 'q', connectionConfig } }),
  temporalSignalWorkflow: (connectionConfig) => ({ input: { workflowId: 'wf-1', signalName: 'go', connectionConfig } }),
  temporalCancelWorkflow: (connectionConfig) => ({ workflowId: 'wf-1', connectionConfig }),
  temporalTerminateWorkflow: (connectionConfig) => ({ workflowId: 'wf-1', connectionConfig }),
};

// ── callers ───────────────────────────────────────────────────────────────────

interface Caller {
  user: any;
  clientKey: string;
}

const CALLERS: Record<string, Caller> = {
  anonymous: { user: null, clientKey: 'acme' },
  guest: { user: { _id: 'anon', anon: true }, clientKey: 'acme' },
  signedInWithoutRoles: { user: { _id: 'u-plain', memberships: { acme: ['USER'] } }, clientKey: 'acme' },
  operator: { user: { _id: 'u-op', memberships: { acme: ['USER', 'WORKFLOW_OPERATOR'] } }, clientKey: 'acme' },
  admin: { user: { _id: 'u-admin', memberships: { acme: ['USER', 'ADMIN'] } }, clientKey: 'acme' },
  workflowAdmin: { user: { _id: 'u-wfadmin', memberships: { acme: ['USER', 'WORKFLOW_ADMIN'] } }, clientKey: 'acme' },
  // Administrator of globex, calling in acme.
  adminOfAnotherClient: { user: { _id: 'u-other', memberships: { globex: ['USER', 'ADMIN'] } }, clientKey: 'acme' },
};

/** Which callers each rule admits. */
const ADMITTED: Record<string, string[]> = {
  admins: ['admin', 'workflowAdmin'],
  watchReaders: ['admin', 'workflowAdmin', 'operator'],
};

function fakeTemporalClientService() {
  const client = {
    workflow: {
      getHandle: jest.fn(() => ({
        describe: jest.fn(async () => ({
          workflowId: 'wf-1',
          runId: 'run-1',
          type: 'T',
          taskQueue: 'q',
          status: { name: 'RUNNING' },
          historyLength: 3,
        })),
      })),
    },
    workflowService: { getSystemInfo: jest.fn(async () => ({})) },
  };
  return {
    getClient: jest.fn(async () => client),
    queryWorkflow: jest.fn(async () => ({ ok: true })),
    startWorkflow: jest.fn(async () => ({ workflowId: 'wf-1', runId: 'run-1' })),
    signalWorkflow: jest.fn(async () => undefined),
    cancelWorkflow: jest.fn(async () => undefined),
    terminateWorkflow: jest.fn(async () => undefined),
  };
}

function fakeBridge() {
  return {
    settleFromCallback: jest.fn(async () => ({ accepted: true, watchAcked: false })),
    sweep: jest.fn(async () => ({ reattached: 0, republished: 0, timedOut: 0, acked: 0, abandoned: 0 })),
  };
}

function makeContext(caller: Caller) {
  const temporal = fakeTemporalClientService();
  const bridge = fakeBridge();
  const context: any = {
    user: caller.user,
    partner: { key: caller.clientKey },
    hasRole: (role: string) => !!caller.user && (caller.user.memberships?.[caller.clientKey] || []).includes(role),
    getService: jest.fn((id: string) => {
      if (id === 'reactory.TemporalClientService@1.0.0') return temporal;
      if (id === 'reactory.TemporalEventBridgeService@1.0.0') return bridge;
      throw new Error(`unexpected service ${id}`);
    }),
    log: jest.fn(),
  };
  return { context, temporal, bridge };
}

const resolvers: any = TemporalResolvers;
function resolverFor(operation: string) {
  return resolvers.Query?.[operation] ?? resolvers.Mutation?.[operation];
}

// ── schema ────────────────────────────────────────────────────────────────────

function schemaFields(): Array<{ typeName: string; name: string; roles: string[] | null }> {
  const sdl = readFileSync(join(__dirname, '..', 'schema', 'Temporal.graphql'), 'utf8');
  const document = parse(sdl);
  const fields: Array<{ typeName: string; name: string; roles: string[] | null }> = [];
  document.definitions.forEach((definition) => {
    if (definition.kind !== Kind.OBJECT_TYPE_EXTENSION && definition.kind !== Kind.OBJECT_TYPE_DEFINITION) return;
    const node = definition as ObjectTypeExtensionNode | ObjectTypeDefinitionNode;
    const typeName = node.name.value;
    if (typeName !== 'Query' && typeName !== 'Mutation') return;
    (node.fields || []).forEach((field) => {
      const auth = (field.directives || []).find((directive) => directive.name.value === 'auth');
      const rolesArg = auth?.arguments?.find((argument) => argument.name.value === 'roles');
      const roles = rolesArg
        ? (rolesArg.value as ListValueNode).values.map((value) => (value as StringValueNode).value)
        : null;
      fields.push({ typeName, name: field.name.value, roles });
    });
  });
  return fields;
}

describe('Temporal GraphQL role rules', () => {
  beforeEach(() => resetFakeWatches());

  describe('every operation has a rule', () => {
    const fields = schemaFields();

    it('the schema, the resolver map and the rule table name the same operations', () => {
      const schemaNames = fields.map((field) => field.name).sort();
      const resolverNames = [
        ...Object.keys(resolvers.Query || {}),
        ...Object.keys(resolvers.Mutation || {}),
      ].sort();
      expect(schemaNames).toEqual(resolverNames);
      expect(Object.keys(TEMPORAL_OPERATION_ROLES).sort()).toEqual(schemaNames);
      expect(Object.keys(EXPECTED_RULES).sort()).toEqual(schemaNames);
    });

    it.each(fields.map((field) => [field.name, field]))('%s carries @auth with its roles in the schema', (_name, field: any) => {
      expect(field.roles).not.toBeNull();
      expect([...field.roles].sort()).toEqual([...EXPECTED_RULES[field.name]].sort());
    });

    it.each(Object.keys(EXPECTED_RULES).map((name) => [name]))('%s has the expected rule in the resolver table', (name) => {
      expect([...TEMPORAL_OPERATION_ROLES[name]].sort()).toEqual([...EXPECTED_RULES[name]].sort());
    });

    it('refuses to build a resolver map with an operation that has no rule', () => {
      expect(() => withRoleRules({ Mutation: { temporalSomethingNew: async () => true } } as any)).toThrow(
        /temporalSomethingNew has no role rule/,
      );
    });
  });

  describe.each(Object.keys(EXPECTED_RULES).map((operation) => [operation]))('%s', (operation) => {
    const admitted = EXPECTED_RULES[operation] === WATCH_READERS ? ADMITTED.watchReaders : ADMITTED.admins;

    it.each(Object.keys(CALLERS).map((name) => [name]))('caller %s', async (callerName) => {
      const { context, temporal, bridge } = makeContext(CALLERS[callerName]);
      const call = resolverFor(operation)({}, ARGS[operation], context, {});

      if (admitted.includes(callerName)) {
        await expect(call).resolves.not.toBeUndefined();
        return;
      }

      const expectedCode = ['anonymous', 'guest'].includes(callerName) ? 'UNAUTHENTICATED' : 'FORBIDDEN';
      await expect(call).rejects.toMatchObject({ extensions: { code: expectedCode } });
      // Refused before anything is contacted.
      expect(context.getService).not.toHaveBeenCalled();
      Object.values(temporal).forEach((fn: any) => expect(fn).not.toHaveBeenCalled());
      Object.values(bridge).forEach((fn: any) => expect(fn).not.toHaveBeenCalled());
      expect(fakeWatchState.filters).toHaveLength(0);
    });
  });

  it('an admitted caller reaches the service for an acting operation', async () => {
    const { context, temporal } = makeContext(CALLERS.admin);
    await expect(resolverFor('temporalTerminateWorkflow')({}, ARGS.temporalTerminateWorkflow, context, {})).resolves.toBe(true);
    expect(temporal.terminateWorkflow).toHaveBeenCalledWith('wf-1', 'r', undefined, undefined);
  });

  it('a caller with no client is refused', async () => {
    const caller = { ...CALLERS.admin };
    const { context } = makeContext(caller);
    context.partner = null;
    await expect(resolverFor('temporalWorkflowWatches')({}, {}, context, {})).rejects.toMatchObject({
      extensions: { code: 'FORBIDDEN' },
    });
  });

  describe('a caller-supplied connectionConfig', () => {
    const elsewhere = { address: 'temporal.elsewhere.example:7233' };

    it.each(Object.keys(WITH_CONNECTION).map((name) => [name]))(
      '%s refuses it from a client administrator before contacting anything',
      async (operation) => {
        const { context, temporal } = makeContext(CALLERS.admin);
        await expect(resolverFor(operation)({}, WITH_CONNECTION[operation](elsewhere), context, {})).rejects.toMatchObject({
          extensions: { code: 'FORBIDDEN' },
        });
        expect(context.getService).not.toHaveBeenCalled();
        Object.values(temporal).forEach((fn: any) => expect(fn).not.toHaveBeenCalled());
      },
    );

    it.each(Object.keys(WITH_CONNECTION).map((name) => [name]))('%s accepts it from a platform administrator', async (operation) => {
      const platform: Caller = {
        user: { _id: 'u-sys', roles: ['SYSADMIN'], memberships: { acme: ['ADMIN'] } },
        clientKey: 'acme',
      };
      const { context } = makeContext(platform);
      await expect(resolverFor(operation)({}, WITH_CONNECTION[operation](elsewhere), context, {})).resolves.toBeDefined();
      expect(context.getService).toHaveBeenCalledWith('reactory.TemporalClientService@1.0.0');
    });

    it('an empty connectionConfig counts as none', async () => {
      const { context, temporal } = makeContext(CALLERS.admin);
      await resolverFor('temporalCancelWorkflow')({}, { workflowId: 'wf-1', connectionConfig: { address: '', namespace: null } }, context, {});
      expect(temporal.cancelWorkflow).toHaveBeenCalled();
    });
  });

  describe('watch listing is limited to the caller\'s client', () => {
    beforeEach(() => {
      addFakeWatch({ workflowId: 'wf-a', eventName: 'temporal.workflow.settled', eventKey: 'wf-a', clientKey: 'acme', instanceId: 'i-a', stepId: 's-a' });
      addFakeWatch({ workflowId: 'wf-g', eventName: 'temporal.workflow.settled', eventKey: 'wf-g', clientKey: 'globex', instanceId: 'i-g', stepId: 's-g' });
    });

    it('an operator of acme sees only acme\'s watches', async () => {
      const { context } = makeContext(CALLERS.operator);
      const watches = await resolverFor('temporalWorkflowWatches')({}, {}, context, {});
      expect(watches.map((watch: any) => watch.workflowId)).toEqual(['wf-a']);
    });

    it('an administrator of globex, calling in globex, sees only globex\'s watches', async () => {
      const { context } = makeContext({ user: CALLERS.adminOfAnotherClient.user, clientKey: 'globex' });
      const watches = await resolverFor('temporalWorkflowWatches')({}, {}, context, {});
      expect(watches.map((watch: any) => watch.workflowId)).toEqual(['wf-g']);
    });

    it('a filter naming another client\'s instance finds nothing', async () => {
      const { context } = makeContext(CALLERS.admin);
      const watches = await resolverFor('temporalWorkflowWatches')({}, { filter: { instanceId: 'i-g' } }, context, {});
      expect(watches).toEqual([]);
    });
  });

  describe('publish and sweep name the caller\'s client', () => {
    it('temporalPublishWorkflowEvent passes the caller\'s client to the bridge', async () => {
      const { context, bridge } = makeContext(CALLERS.admin);
      await resolverFor('temporalPublishWorkflowEvent')({}, { eventKey: 'wf-1' }, context, {});
      expect(bridge.settleFromCallback).toHaveBeenCalledWith(expect.objectContaining({ clientKey: 'acme', eventKey: 'wf-1' }));
    });

    it('temporalPublishWorkflowEvent answers what the bridge says', async () => {
      const { context, bridge } = makeContext(CALLERS.admin);
      bridge.settleFromCallback.mockResolvedValueOnce({ accepted: false, watchAcked: false });
      await expect(resolverFor('temporalPublishWorkflowEvent')({}, { eventKey: 'wf-1' }, context, {})).resolves.toBe(false);
    });

    it('temporalPublishWorkflowEvent refuses an unknown status', async () => {
      const { context, bridge } = makeContext(CALLERS.admin);
      await expect(
        resolverFor('temporalPublishWorkflowEvent')({}, { eventKey: 'wf-1', data: { status: 'WHATEVER' } }, context, {}),
      ).rejects.toThrow(/data.status/);
      expect(bridge.settleFromCallback).not.toHaveBeenCalled();
    });

    it('temporalSweepWatches sweeps only the caller\'s client', async () => {
      const { context, bridge } = makeContext(CALLERS.workflowAdmin);
      await resolverFor('temporalSweepWatches')({}, {}, context, {});
      expect(bridge.sweep).toHaveBeenCalledWith({ clientKey: 'acme' });
    });
  });
});
