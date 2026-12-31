/**
 * The YAML steps use the Temporal connection of the client their run belongs to.
 *
 * A run of a client with a connection assigned starts, awaits, signals and stops
 * its Temporal runs through that connection, so the client's administrators, who
 * act only through it, see what their workflows started. A step that names another
 * connection fails. A run of a client without one keeps today's behaviour, except
 * that it may not use a connection assigned to a client. The watch records the
 * connection, so the bridge reconnects to the same one.
 */
import { TemporalWorkflowStep } from '../TemporalWorkflowStep';
import { TemporalSignalStep } from '../TemporalSignalStep';
import { TemporalTerminateStep } from '../TemporalTerminateStep';
import { TEMPORAL_EVENT_BRIDGE_SERVICE_ID } from '../../events';
import { TEMPORAL_CLIENT_SERVICE_ID } from '../BaseTemporalStep';

const CONNECTION_ENV: Record<string, string> = {
  TEMPORAL_CLIENT_CONNECTIONS: 'acme=ACME_T,globex=GLOBEX_T',
  TEMPORAL_ACME_T_ADDRESS: 'acme.temporal.internal:7233',
  TEMPORAL_ACME_T_NAMESPACE: 'acme',
  TEMPORAL_GLOBEX_T_ADDRESS: 'globex.temporal.internal:7233',
  TEMPORAL_GLOBEX_T_NAMESPACE: 'globex',
};

function fakeTemporal() {
  return {
    startWorkflow: jest.fn(async (input: any, _connection?: any) => ({ workflowId: input.workflowId, runId: 'run-1', started: true, reattached: false })),
    describeWorkflow: jest.fn(async (workflowId: string) => ({ workflowId, runId: 'run-1', status: 'RUNNING' })),
    awaitOutcome: jest.fn(),
    signalWorkflow: jest.fn(async (..._args: any[]) => undefined),
    terminateWorkflow: jest.fn(async (..._args: any[]) => undefined),
  };
}

function fakeBridge() {
  return { watch: jest.fn(async () => ({ watchId: 'w1' })), unwatch: jest.fn(async () => undefined) };
}

function makeContext(tenantId: string | undefined, temporal: any, bridge?: any): any {
  const services: Record<string, any> = { [TEMPORAL_CLIENT_SERVICE_ID]: temporal };
  if (bridge) services[TEMPORAL_EVENT_BRIDGE_SERVICE_ID] = bridge;
  return {
    inputs: {},
    workflowInputs: {},
    variables: {},
    env: {},
    stepResults: {},
    logger: { log: jest.fn(), info: jest.fn(), warn: jest.fn(), error: jest.fn(), debug: jest.fn() },
    workflow: { id: 'ns.wf@1.0.0', instanceId: 'instance-1', nameSpace: 'ns', name: 'wf', version: '1.0.0', tenantId },
    reactoryContext: {
      getService: (id: string) => {
        if (!services[id]) throw new Error(`service ${id} not registered`);
        return services[id];
      },
      // The executing context's partner differs from the run's client on purpose:
      // the run's client decides.
      partner: { key: 'system-partner' },
      user: { email: 'runner@example.test' },
      utils: {},
    },
    control: { supportsSuspend: true, eventPublished: false },
  };
}

describe('Temporal steps and the client connection', () => {
  const savedEnv = { ...process.env };
  beforeEach(() => Object.assign(process.env, CONNECTION_ENV));
  afterEach(() => {
    Object.keys(CONNECTION_ENV).forEach((key) => {
      if (key in savedEnv) process.env[key] = savedEnv[key];
      else delete process.env[key];
    });
  });

  it.each([
    ['acme', 'ACME_T', 'acme.temporal.internal:7233'],
    ['globex', 'GLOBEX_T', 'globex.temporal.internal:7233'],
  ])('a run of %s starts its Temporal run on that client\'s connection, and the watch records it', async (client, key, address) => {
    const temporal = fakeTemporal();
    const bridge = fakeBridge();
    const step = new TemporalWorkflowStep('start', { workflowType: 'Batch', workflowId: 'batch_1', taskQueue: 'q', awaitMode: 'event' });

    const result = await step.execute(makeContext(client, temporal, bridge));

    expect(result.success).toBe(true);
    expect(temporal.startWorkflow.mock.calls[0][1]).toMatchObject({ connectionKey: key, address, exclusive: true });
    expect(bridge.watch).toHaveBeenCalledWith(expect.objectContaining({ connectionKey: key, address, clientKey: client }));
  });

  it('a signal step in a run of acme uses acme\'s connection', async () => {
    const temporal = fakeTemporal();
    const step = new TemporalSignalStep('signal', { workflowId: 'batch_1', signalName: 'approve' });

    await step.execute(makeContext('acme', temporal));

    expect(temporal.signalWorkflow.mock.calls[0][1]).toMatchObject({ connectionKey: 'ACME_T', exclusive: true });
  });

  it('a step in a run of acme that names another connection fails without reaching Temporal', async () => {
    const temporal = fakeTemporal();
    const step = new TemporalTerminateStep('stop', { workflowId: 'batch_1', reason: 'r', connectionKey: 'GLOBEX_T' });

    const result = await step.execute(makeContext('acme', temporal));

    expect(result.success).toBe(false);
    expect(String(result.error)).toMatch(/may not name another connection/);
    expect(temporal.terminateWorkflow).not.toHaveBeenCalled();
  });

  it('a step in a run of a client without a connection keeps the server-wide connection', async () => {
    const temporal = fakeTemporal();
    const step = new TemporalSignalStep('signal', { workflowId: 'batch_1', signalName: 'approve' });

    await step.execute(makeContext('initech', temporal));

    expect(temporal.signalWorkflow.mock.calls[0][1]).toBeUndefined();
  });

  it('a step in a run of a client without a connection may not use one assigned to a client', async () => {
    const temporal = fakeTemporal();
    const step = new TemporalTerminateStep('stop', { workflowId: 'batch_1', reason: 'r', connectionKey: 'ACME_T' });

    const result = await step.execute(makeContext('initech', temporal));

    expect(result.success).toBe(false);
    expect(String(result.error)).toMatch(/assigned to another client/);
    expect(temporal.terminateWorkflow).not.toHaveBeenCalled();
  });
});
