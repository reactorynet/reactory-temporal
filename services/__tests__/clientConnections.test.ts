/**
 * The Temporal connection assigned to each client.
 *
 * - The assignment and each connection are read from server configuration only;
 *   nothing comes from a client's settings, and an assigned connection takes
 *   nothing from the server-wide variables.
 * - A step in a client's run uses that client's connection and may not name another;
 *   a connection assigned to a client is not usable from another client's run.
 */
import {
  assignedConnectionName,
  clientConnection,
  readClientConnectionAssignments,
  readNamedConnection,
  stepConnection,
  TemporalConnectionUnavailableError,
} from '../clientConnections';
import { TemporalClientService } from '../TemporalClientService';

const ENV = {
  TEMPORAL_CLIENT_CONNECTIONS: 'acme=ACME_TEMPORAL, globex = globex-temporal ,broken, =x',
  TEMPORAL_ACME_TEMPORAL_ADDRESS: 'acme.temporal.internal:7233',
  TEMPORAL_ACME_TEMPORAL_NAMESPACE: 'acme',
  TEMPORAL_ACME_TEMPORAL_API_KEY: 'acme-key',
  TEMPORAL_GLOBEX_TEMPORAL_ADDRESS: 'globex.temporal.internal:7233',
  TEMPORAL_GLOBEX_TEMPORAL_NAMESPACE: 'globex',
  // Server-wide values an assigned connection must never borrow.
  TEMPORAL_ADDRESS: 'shared.temporal.internal:7233',
  TEMPORAL_NAMESPACE: 'default',
  TEMPORAL_API_KEY: 'server-wide-key',
  TEMPORAL_TLS_CERT_PATH: '/etc/server/cert.pem',
  TEMPORAL_TLS_KEY_PATH: '/etc/server/key.pem',
};

describe('client connections', () => {
  const saved = { ...process.env };
  beforeEach(() => {
    Object.assign(process.env, ENV);
  });
  afterEach(() => {
    Object.keys(process.env).forEach((key) => {
      if (!(key in saved)) delete process.env[key];
    });
    Object.assign(process.env, saved);
  });

  describe('the assignment', () => {
    it('reads clientKey=connection pairs and skips malformed entries', () => {
      expect(Array.from(readClientConnectionAssignments().entries())).toEqual([
        ['acme', 'ACME_TEMPORAL'],
        ['globex', 'globex-temporal'],
      ]);
    });

    it('keeps a client\'s first entry, so a later one cannot move it', () => {
      const env = { TEMPORAL_CLIENT_CONNECTIONS: 'acme=A,acme=B' };
      expect(assignedConnectionName('acme', env)).toBe('A');
    });

    it('a client not named has no connection', () => {
      expect(assignedConnectionName('initech')).toBeNull();
      expect(clientConnection('initech')).toBeNull();
      expect(assignedConnectionName('')).toBeNull();
      expect(assignedConnectionName(undefined)).toBeNull();
    });
  });

  describe('an assigned connection', () => {
    it('is read from its own variables only, marked exclusive', () => {
      expect(clientConnection('acme')).toEqual({
        connectionKey: 'ACME_TEMPORAL',
        address: 'acme.temporal.internal:7233',
        namespace: 'acme',
        apiKey: 'acme-key',
        tls: undefined,
        exclusive: true,
      });
    });

    it('takes no API key or certificate from the server-wide variables', () => {
      const globex = clientConnection('globex')!;
      expect(globex.apiKey).toBeUndefined();
      expect(globex.tls).toBeUndefined();
    });

    it('is refused when its address or namespace is not set, rather than falling back', () => {
      delete process.env.TEMPORAL_GLOBEX_TEMPORAL_NAMESPACE;
      expect(() => clientConnection('globex')).toThrow(TemporalConnectionUnavailableError);
      expect(() => readNamedConnection('nowhere')).toThrow(/TEMPORAL_NOWHERE_ADDRESS/);
    });

    it('is used as given by the client service: no client setting, no server-wide credentials', () => {
      // A client's settings are writable by its administrators; they must not
      // redirect or complete an assigned connection.
      const context: any = {
        partner: {
          getSetting: (name: string) => ({ data: { address: `elsewhere-for-${name}:7233`, apiKey: 'setting-key' } }),
        },
      };
      const service = new TemporalClientService({}, context);
      expect(service.resolveConnectionConfig(clientConnection('globex')!)).toEqual({
        connectionKey: 'globex-temporal',
        address: 'globex.temporal.internal:7233',
        namespace: 'globex',
        apiKey: undefined,
        tls: undefined,
        exclusive: true,
      });
    });
  });

  describe('the connection of a step', () => {
    it('in a run of a client with a connection: that connection', () => {
      expect(stepConnection('acme', undefined)).toMatchObject({ connectionKey: 'ACME_TEMPORAL', exclusive: true });
      expect(stepConnection('globex', undefined)).toMatchObject({ connectionKey: 'globex-temporal', exclusive: true });
    });

    it('in such a run, naming the client\'s own connection is allowed', () => {
      expect(stepConnection('acme', { connectionKey: 'acme_temporal' })).toMatchObject({ address: 'acme.temporal.internal:7233' });
      expect(stepConnection('acme', { connectionKey: 'ACME_TEMPORAL', namespace: 'acme' })).toMatchObject({ namespace: 'acme' });
    });

    it.each([
      ['another assigned connection', { connectionKey: 'globex-temporal' }],
      ['an unassigned named connection', { connectionKey: 'LEGACY' }],
      ['an inline address', { address: 'elsewhere:7233' }],
      ['another namespace', { namespace: 'globex' }],
      ['its own key with an inline address', { connectionKey: 'ACME_TEMPORAL', address: 'elsewhere:7233' }],
    ])('in such a run, naming %s is refused', (_label, requested) => {
      expect(() => stepConnection('acme', requested as any)).toThrow(TemporalConnectionUnavailableError);
    });

    it('in a run of a client without one: the step\'s own choice, or the server-wide connection', () => {
      expect(stepConnection('initech', undefined)).toBeUndefined();
      expect(stepConnection('initech', { connectionKey: 'LEGACY' })).toEqual({ connectionKey: 'LEGACY' });
      expect(stepConnection('initech', { namespace: 'jobs' })).toEqual({ namespace: 'jobs' });
    });

    it('in a run of a client without one, a connection assigned to a client is refused', () => {
      expect(() => stepConnection('initech', { connectionKey: 'ACME_TEMPORAL' })).toThrow(/assigned to another client/);
      expect(() => stepConnection('initech', { connectionKey: 'acme-temporal' })).toThrow(/assigned to another client/);
      expect(() => stepConnection(undefined, { connectionKey: 'globex-temporal' })).toThrow(/assigned to another client/);
    });

    it('an `exclusive` flag in a definition is ignored', () => {
      expect(stepConnection('initech', { address: 'x:7233', exclusive: true } as any)).toEqual({ address: 'x:7233' });
    });
  });
});
