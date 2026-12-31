/**
 * Temporal REST surface.
 *
 * The callback endpoint exists for Temporal workers that Reactory did not start and
 * cannot watch in-process (externally hosted workers, other languages, other
 * clusters). Such a worker calls back with an outcome or a progress event, and the
 * bridge turns it into a workflow-engine event that resumes the waiting YAML step.
 *
 * AUTH: `ReactoryClientAuthenticationMiddleware` is installed globally (see
 * express/middleware/index.ts) ahead of route handling, so every request here has
 * already been authenticated with `x-client-key` / `x-client-pwd` and carries
 * `req.partner`.
 *
 * - `POST /events` needs the client key and password. It records and publishes an
 *   outcome only for a watch of the request's client that is still waiting for
 *   exactly that workflow id, event name and key, under that watch's tenant.
 *   Otherwise it does nothing, and answers the same way.
 * - `GET /watches` also needs a signed-in user (the `jwt` strategy, as the GraphQL
 *   endpoint) holding ADMIN, WORKFLOW_ADMIN or WORKFLOW_OPERATOR in the client: a
 *   watch names a run's instance and step.
 */

import express, { Response } from 'express';
import logger from '@reactory/server-core/logging';
import {
  ALLOWED_EVENT_PREFIX,
  DEFAULT_SETTLED_EVENT,
  REPORTABLE_STATUSES,
  TEMPORAL_EVENT_BRIDGE_SERVICE_ID,
  ITemporalEventBridge,
} from '../workflow/events';
import TemporalWorkflowWatchModel from '../models/TemporalWorkflowWatch';
import { requireSignedInUser, requireAnyRole } from './routeAccess';
import { TEMPORAL_READER_ROLES } from '../security/temporalAccess';

const router = express.Router();

/** Resolve the bridge from the request context, or 503 the caller. */
function resolveBridge(req: any, res: Response): ITemporalEventBridge | null {
  try {
    const bridge = req.context?.getService(TEMPORAL_EVENT_BRIDGE_SERVICE_ID) as ITemporalEventBridge;
    if (bridge) return bridge;
  } catch (error: any) {
    logger.error(`Temporal callback: bridge unavailable — ${error.message}`);
  }
  res.status(503).json({
    success: false,
    error: { message: `${TEMPORAL_EVENT_BRIDGE_SERVICE_ID} is not available` },
  });
  return null;
}

/**
 * @route POST /api/temporal/v1/events
 * @description Report a Temporal outcome to the step of the request's client that
 *              waits for it.
 * @access Partner (global client-key authentication): the client key and password.
 *
 * Body: { eventName?, eventKey, workflowId?, runId?, data? }
 *   eventName defaults to temporal.workflow.settled — the topic awaiting steps use.
 *   eventKey is the correlation key, which for the standard flow is the Temporal
 *   workflowId; workflowId defaults to eventKey.
 *
 * The outcome is recorded and published only when a watch of the request's client
 * exists for that workflow id, event name and key and is still waiting; it is
 * published under that watch's tenant. Otherwise nothing is recorded or published.
 * Both cases answer 200, with `accepted` saying which; the answer is the same
 * whether a matching watch is missing, has settled or belongs to another client.
 */
router.post('/events', async (req: any, res: Response) => {
  const partner = req.partner;
  if (!partner) {
    return res.status(401).json({ success: false, error: { message: 'Unauthenticated' } });
  }

  const { eventName = DEFAULT_SETTLED_EVENT, eventKey, workflowId, runId, data } = req.body || {};

  if (typeof eventName !== 'string' || !eventName.startsWith(ALLOWED_EVENT_PREFIX)) {
    // Constrained on purpose: this endpoint must not become a way to publish
    // arbitrary events into any workflow in the system.
    return res.status(400).json({
      success: false,
      error: { message: `eventName must be a string beginning with "${ALLOWED_EVENT_PREFIX}"` },
    });
  }

  const correlationKey = eventKey || workflowId;
  if (!correlationKey || typeof correlationKey !== 'string') {
    return res.status(400).json({
      success: false,
      error: { message: 'eventKey (or workflowId) is required' },
    });
  }

  if ((workflowId !== undefined && typeof workflowId !== 'string') || (runId !== undefined && typeof runId !== 'string')) {
    return res.status(400).json({
      success: false,
      error: { message: 'workflowId and runId must be strings' },
    });
  }

  if (data?.status !== undefined && !REPORTABLE_STATUSES.includes(data.status)) {
    return res.status(400).json({
      success: false,
      error: { message: `data.status must be one of: ${REPORTABLE_STATUSES.join(', ')}` },
    });
  }

  const bridge = resolveBridge(req, res);
  if (!bridge) return undefined;

  try {
    const result = await bridge.settleFromCallback({
      clientKey: String(partner.key),
      workflowId: workflowId || correlationKey,
      runId,
      eventName,
      eventKey: correlationKey,
      data: data || {},
    });
    logger.info(
      `Temporal callback '${eventName}' (key: ${correlationKey}): accepted ${result.accepted}, acked ${result.watchAcked}`,
    );
    return res.status(200).json({ success: true, accepted: result.accepted, watchAcked: result.watchAcked });
  } catch (error: any) {
    logger.error(`Temporal callback failed for '${eventName}' (${correlationKey}): ${error.message}`);
    return res.status(500).json({ success: false, error: { message: error.message } });
  }
});

/**
 * @route GET /api/temporal/v1/watches
 * @description Operational visibility into outstanding completion watches of the
 *              request's client — which runs the engine is still waiting on, and
 *              whether any delivery has been abandoned.
 * @access Signed-in user with ADMIN, WORKFLOW_ADMIN or WORKFLOW_OPERATOR in the client, or a platform role
 */
router.get('/watches', requireSignedInUser, requireAnyRole(TEMPORAL_READER_ROLES), async (req: any, res: Response) => {
  const partner = req.partner;
  const clientKey = partner?.key ? String(partner.key) : '';
  if (!clientKey) {
    return res.status(401).json({ success: false, error: { message: 'Unauthenticated' } });
  }

  const { status, workflowId, limit } = req.query;
  // Query values are taken as plain strings only, so an operator object cannot
  // widen the client filter or the others.
  const query: Record<string, any> = { clientKey };
  if (typeof status === 'string' && status) query.status = status;
  if (typeof workflowId === 'string' && workflowId) query.workflowId = workflowId;

  try {
    const watches = await TemporalWorkflowWatchModel.find(query)
      .sort({ updatedAt: -1 })
      .limit(Math.min(Number(limit) || 50, 200))
      .exec();

    return res.status(200).json({
      success: true,
      data: watches.map((watch) => ({
        id: watch._id.toString(),
        workflowId: watch.workflowId,
        runId: watch.runId,
        eventName: watch.eventName,
        eventKey: watch.eventKey,
        status: watch.status,
        outcomeStatus: watch.outcome?.status ?? null,
        instanceId: watch.instanceId,
        stepId: watch.stepId,
        attempts: watch.attempts,
        lastError: watch.lastError ?? null,
        awaitDeadline: watch.awaitDeadline ?? null,
        createdAt: watch.createdAt,
        settledAt: watch.settledAt ?? null,
        ackedAt: watch.ackedAt ?? null,
      })),
    });
  } catch (error: any) {
    logger.error(`Failed to list Temporal watches: ${error.message}`);
    return res.status(500).json({ success: false, error: { message: error.message } });
  }
});

/**
 * Module route map: mount path → router. ConfigureRoutes (express/routes/index.ts)
 * consumes this shape directly — the keys ARE the mount paths and the values must be
 * routers, not factories.
 */
export default {
  '/api/temporal/v1': router,
};
