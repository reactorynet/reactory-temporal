import { TemporalClientService } from '../../services/TemporalClientService';
import TemporalWorkflowWatchModel from '../../models/TemporalWorkflowWatch';
import {
  ALLOWED_EVENT_PREFIX,
  DEFAULT_SETTLED_EVENT,
  REPORTABLE_STATUSES,
  TEMPORAL_EVENT_BRIDGE_SERVICE_ID,
  ITemporalEventBridge,
} from '../../workflow/events';
import {
  callerClientKey,
  connectionForCaller,
  withRoleRules,
} from '../../security/temporalAccess';

/** Shape a watch document for the GraphQL layer. */
const mapWatch = (watch: any) => ({
  id: watch._id.toString(),
  workflowId: watch.workflowId,
  runId: watch.runId ?? null,
  eventName: watch.eventName,
  eventKey: watch.eventKey,
  status: watch.status,
  outcomeStatus: watch.outcome?.status ?? null,
  instanceId: watch.instanceId ?? null,
  stepId: watch.stepId ?? null,
  attempts: watch.attempts ?? 0,
  lastError: watch.lastError ?? null,
  awaitDeadline: watch.awaitDeadline?.toISOString() ?? null,
  createdAt: watch.createdAt?.toISOString() ?? null,
  settledAt: watch.settledAt?.toISOString() ?? null,
  ackedAt: watch.ackedAt?.toISOString() ?? null,
});

/** An operation's input without the caller's connectionConfig, which goes separately. */
const withoutConnection = (input: any) => {
  if (!input || typeof input !== 'object') return input;
  const { connectionConfig: _connection, ...rest } = input;
  return rest;
};

/**
 * The resolvers. Every one of them is wrapped by `withRoleRules`, which checks the
 * operation's role rule (security/temporalAccess.ts) before the resolver runs; a
 * resolver without a rule stops the module from loading. Operations that reach
 * Temporal first work out the connection the caller acts through
 * (`connectionForCaller`): the client's assigned connection, or for a platform role
 * the server-wide one or one it supplies. That happens before any service is
 * resolved, and a client without a connection is refused there.
 */
const TemporalResolvers = withRoleRules({
  Query: {
    temporalWorkflowStatus: async (_parent: any, { workflowId, runId, connectionConfig }: any, context: Reactory.Server.IReactoryContext) => {
      const connection = connectionForCaller(connectionConfig, context);
      try {
        const temporalService: TemporalClientService = context.getService('reactory.TemporalClientService@1.0.0');
        const client = await temporalService.getClient(connection);
        const handle = client.workflow.getHandle(workflowId, runId);
        const desc = await handle.describe();

        return {
          workflowId: desc.workflowId,
          runId: desc.runId,
          workflowType: desc.type,
          taskQueue: desc.taskQueue,
          status: desc.status.name,
          startTime: desc.startTime?.toISOString(),
          closeTime: desc.closeTime?.toISOString(),
          historyLength: desc.historyLength,
        };
      } catch (error: any) {
        context.log(`Error querying Temporal workflow status: ${error.message}`, { error }, 'error');
        throw error;
      }
    },

    temporalQueryWorkflow: async (_parent: any, { input }: any, context: Reactory.Server.IReactoryContext) => {
      const connection = connectionForCaller(input?.connectionConfig, context);
      try {
        const temporalService: TemporalClientService = context.getService('reactory.TemporalClientService@1.0.0');
        return await temporalService.queryWorkflow(withoutConnection(input), connection);
      } catch (error: any) {
        context.log(`Error executing Temporal workflow query: ${error.message}`, { error }, 'error');
        throw error;
      }
    },

    temporalWorkflowWatches: async (_parent: any, { filter }: any, context: Reactory.Server.IReactoryContext) => {
      // Scoped to the caller's client: a watch names the workflow instance it can
      // wake, so it must never be readable across clients.
      const clientKey = callerClientKey(context);
      if (!clientKey) return [];
      try {
        const query: Record<string, any> = { clientKey };
        if (filter?.status) query.status = filter.status;
        if (filter?.workflowId) query.workflowId = filter.workflowId;
        if (filter?.instanceId) query.instanceId = filter.instanceId;

        const watches = await TemporalWorkflowWatchModel.find(query)
          .sort({ updatedAt: -1 })
          .limit(Math.min(filter?.limit || 50, 200))
          .exec();

        return watches.map(mapWatch);
      } catch (error: any) {
        context.log(`Error listing Temporal watches: ${error.message}`, { error }, 'error');
        throw error;
      }
    },

    temporalPing: async (_parent: any, { connectionConfig }: any, context: Reactory.Server.IReactoryContext) => {
      const connection = connectionForCaller(connectionConfig, context);
      try {
        const temporalService: TemporalClientService = context.getService('reactory.TemporalClientService@1.0.0');
        const client = await temporalService.getClient(connection);
        await client.workflowService.getSystemInfo({});
        return true;
      } catch (error: any) {
        context.log(`Temporal ping failed: ${error.message}`, { error }, 'warn');
        return false;
      }
    },
  },

  Mutation: {
    temporalStartWorkflow: async (_parent: any, { input }: any, context: Reactory.Server.IReactoryContext) => {
      const connection = connectionForCaller(input?.connectionConfig, context);
      try {
        const temporalService: TemporalClientService = context.getService('reactory.TemporalClientService@1.0.0');
        const result = await temporalService.startWorkflow(withoutConnection(input), connection);
        return {
          workflowId: result.workflowId,
          runId: result.runId,
          status: 'RUNNING',
        };
      } catch (error: any) {
        context.log(`Error starting Temporal workflow: ${error.message}`, { error }, 'error');
        throw error;
      }
    },

    temporalSignalWorkflow: async (_parent: any, { input }: any, context: Reactory.Server.IReactoryContext) => {
      const connection = connectionForCaller(input?.connectionConfig, context);
      try {
        const temporalService: TemporalClientService = context.getService('reactory.TemporalClientService@1.0.0');
        await temporalService.signalWorkflow(withoutConnection(input), connection);
        return true;
      } catch (error: any) {
        context.log(`Error signaling Temporal workflow: ${error.message}`, { error }, 'error');
        throw error;
      }
    },

    temporalCancelWorkflow: async (_parent: any, { workflowId, runId, connectionConfig }: any, context: Reactory.Server.IReactoryContext) => {
      const connection = connectionForCaller(connectionConfig, context);
      try {
        const temporalService: TemporalClientService = context.getService('reactory.TemporalClientService@1.0.0');
        await temporalService.cancelWorkflow(workflowId, runId, connection);
        return true;
      } catch (error: any) {
        context.log(`Error cancelling Temporal workflow: ${error.message}`, { error }, 'error');
        throw error;
      }
    },

    temporalPublishWorkflowEvent: async (
      _parent: any,
      { eventName, eventKey, workflowId, runId, data }: any,
      context: Reactory.Server.IReactoryContext,
    ) => {
      const topic = eventName || DEFAULT_SETTLED_EVENT;
      // Same constraints as the REST callback.
      if (typeof topic !== 'string' || !topic.startsWith(ALLOWED_EVENT_PREFIX)) {
        throw new Error(`eventName must begin with "${ALLOWED_EVENT_PREFIX}"`);
      }
      const correlationKey = eventKey || workflowId;
      if (!correlationKey) throw new Error('eventKey (or workflowId) is required');
      if (data?.status !== undefined && !REPORTABLE_STATUSES.includes(data.status)) {
        throw new Error(`data.status must be one of: ${REPORTABLE_STATUSES.join(', ')}`);
      }
      const clientKey = callerClientKey(context);
      if (!clientKey) return false;

      try {
        const bridge = context.getService(
          TEMPORAL_EVENT_BRIDGE_SERVICE_ID,
        ) as unknown as ITemporalEventBridge;
        // Publishes only for a waiting watch of the caller's client, under that
        // watch's tenant; false when there is none.
        const result = await bridge.settleFromCallback({
          clientKey,
          workflowId: workflowId || correlationKey,
          runId,
          eventName: topic,
          eventKey: correlationKey,
          data: data || {},
        });
        return result.accepted;
      } catch (error: any) {
        context.log(`Error publishing Temporal workflow event: ${error.message}`, { error }, 'error');
        throw error;
      }
    },

    temporalSweepWatches: async (_parent: any, _args: any, context: Reactory.Server.IReactoryContext) => {
      const clientKey = callerClientKey(context);
      if (!clientKey) throw new Error('temporalSweepWatches needs a client');
      try {
        const bridge = context.getService(
          TEMPORAL_EVENT_BRIDGE_SERVICE_ID,
        ) as unknown as ITemporalEventBridge;
        // Only the caller's client's watches.
        return await bridge.sweep({ clientKey });
      } catch (error: any) {
        context.log(`Error sweeping Temporal watches: ${error.message}`, { error }, 'error');
        throw error;
      }
    },

    temporalTerminateWorkflow: async (_parent: any, { workflowId, reason, runId, connectionConfig }: any, context: Reactory.Server.IReactoryContext) => {
      const connection = connectionForCaller(connectionConfig, context);
      try {
        const temporalService: TemporalClientService = context.getService('reactory.TemporalClientService@1.0.0');
        await temporalService.terminateWorkflow(workflowId, reason, runId, connection);
        return true;
      } catch (error: any) {
        context.log(`Error terminating Temporal workflow: ${error.message}`, { error }, 'error');
        throw error;
      }
    },
  },
});

export default TemporalResolvers as Reactory.Graph.IReactoryResolvers;
