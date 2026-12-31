/**
 * Temporal connections assigned to clients.
 *
 * Temporal runs carry no client, and a connection's credentials reach every run in
 * the namespaces they are allowed into. So a client is kept apart from the others by
 * giving it a connection of its own: its administrators act only through that
 * connection, and its workflows start their runs on it.
 *
 * The assignment is server configuration, set by the operator, never by a client:
 *
 *   TEMPORAL_CLIENT_CONNECTIONS="<clientKey>=<connection>,<clientKey>=<connection>"
 *
 * and each named connection is read from its own variables only:
 *
 *   TEMPORAL_<CONNECTION>_ADDRESS      required
 *   TEMPORAL_<CONNECTION>_NAMESPACE    required
 *   TEMPORAL_<CONNECTION>_API_KEY      optional
 *   TEMPORAL_<CONNECTION>_TLS_CERT_PATH / _TLS_KEY_PATH / _TLS_CA_PATH / _TLS_SERVER_NAME   optional
 *
 * An assigned connection never falls back to the server-wide variables
 * (`TEMPORAL_ADDRESS`, `TEMPORAL_API_KEY`, `TEMPORAL_TLS_*`) or to a client's
 * settings: a client's administrator can write the client's settings, and the
 * server-wide credentials must not be sent to a client's cluster by accident. The
 * environment can be changed at run time only by an administrator of every client
 * or a system administrator (the server's environment page), and only for declared
 * variables; `TEMPORAL_CLIENT_CONNECTIONS` is declared as secret, and the
 * per-connection variables are not declared, so no operation returns them.
 */
import { ITemporalConnectionConfig } from '../types';

/** The variable that assigns connections to clients. */
export const CLIENT_CONNECTIONS_ENV = 'TEMPORAL_CLIENT_CONNECTIONS';

/** Why a client has no usable connection. Its message is safe to show the caller. */
export class TemporalConnectionUnavailableError extends Error {
  readonly code = 'TEMPORAL_CONNECTION_UNAVAILABLE';
  constructor(message: string) {
    super(message);
    this.name = 'TemporalConnectionUnavailableError';
  }
}

type Env = Record<string, string | undefined>;

const clean = (value: unknown): string => (typeof value === 'string' ? value.trim() : '');

/** The variable prefix of a named connection, as the client service names it. */
export function connectionEnvPrefix(connection: string): string {
  return `TEMPORAL_${connection.toUpperCase().replace(/[^A-Z0-9]/g, '_')}`;
}

/**
 * The assignments, client key to connection name. Malformed entries are skipped;
 * a client named twice keeps its first entry, so a later line cannot move it.
 */
export function readClientConnectionAssignments(env: Env = process.env): Map<string, string> {
  const assignments = new Map<string, string>();
  clean(env[CLIENT_CONNECTIONS_ENV])
    .split(/[,;\n]/)
    .forEach((entry) => {
      const index = entry.indexOf('=');
      if (index <= 0) return;
      const clientKey = entry.slice(0, index).trim();
      const connection = entry.slice(index + 1).trim();
      if (!clientKey || !connection || assignments.has(clientKey)) return;
      assignments.set(clientKey, connection);
    });
  return assignments;
}

/** The connection assigned to a client, or null when it has none. */
export function assignedConnectionName(clientKey: string | null | undefined, env: Env = process.env): string | null {
  const key = clean(clientKey);
  if (!key) return null;
  return readClientConnectionAssignments(env).get(key) ?? null;
}

/** True when the named connection is assigned to some client. */
export function isAssignedConnection(connection: string | null | undefined, env: Env = process.env): boolean {
  const name = clean(connection);
  if (!name) return false;
  const prefix = connectionEnvPrefix(name);
  return Array.from(readClientConnectionAssignments(env).values()).some(
    (assigned) => connectionEnvPrefix(assigned) === prefix,
  );
}

/** True when both names select the same variables. */
export function sameConnection(a: string | null | undefined, b: string | null | undefined): boolean {
  const left = clean(a);
  const right = clean(b);
  return !!left && !!right && connectionEnvPrefix(left) === connectionEnvPrefix(right);
}

/**
 * A named connection, read from its own variables only. `exclusive` tells the
 * client service not to fill anything in from elsewhere.
 */
export function readNamedConnection(connection: string, env: Env = process.env): ITemporalConnectionConfig {
  const prefix = connectionEnvPrefix(connection);
  const address = clean(env[`${prefix}_ADDRESS`]);
  const namespace = clean(env[`${prefix}_NAMESPACE`]);
  if (!address || !namespace) {
    throw new TemporalConnectionUnavailableError(
      `The Temporal connection assigned to this client is not configured on the server; ask the operator to set ${prefix}_ADDRESS and ${prefix}_NAMESPACE`,
    );
  }
  const tls = {
    clientCertPath: clean(env[`${prefix}_TLS_CERT_PATH`]) || undefined,
    clientKeyPath: clean(env[`${prefix}_TLS_KEY_PATH`]) || undefined,
    serverRootCACertPath: clean(env[`${prefix}_TLS_CA_PATH`]) || undefined,
    serverNameOverride: clean(env[`${prefix}_TLS_SERVER_NAME`]) || undefined,
  };
  const hasTls = Object.values(tls).some((value) => value !== undefined);
  return {
    connectionKey: connection,
    address,
    namespace,
    apiKey: clean(env[`${prefix}_API_KEY`]) || undefined,
    tls: hasTls ? tls : undefined,
    exclusive: true,
  };
}

/** The connection assigned to a client, read and complete, or null when it has none. */
export function clientConnection(clientKey: string | null | undefined, env: Env = process.env): ITemporalConnectionConfig | null {
  const name = assignedConnectionName(clientKey, env);
  return name ? readNamedConnection(name, env) : null;
}

/**
 * The connection a workflow step of a run in `clientKey` uses.
 *
 * - The client has a connection: the step uses it. A step that names another
 *   connection (`connectionKey`, `connection`, `namespace`) is refused, so a
 *   definition cannot move a client's runs elsewhere.
 * - The client has none: the step's own choice, as before, except a connection
 *   assigned to a client, which only that client's runs may use. Nothing named
 *   means the server-wide connection.
 */
export function stepConnection(
  clientKey: string | null | undefined,
  requested: ITemporalConnectionConfig | undefined,
  env: Env = process.env,
): ITemporalConnectionConfig | undefined {
  const assigned = assignedConnectionName(clientKey, env);
  const { exclusive: _ignored, ...asked } = requested || ({} as ITemporalConnectionConfig);
  const namesSomething = Object.values(asked).some((value) => value !== undefined && value !== null && value !== '');

  if (assigned) {
    const own = readNamedConnection(assigned, env);
    if (namesSomething) {
      const onlyTheOwnKey = sameConnection(asked.connectionKey, assigned)
        && !asked.address && !asked.apiKey && !asked.tls
        && (!asked.namespace || asked.namespace === own.namespace);
      if (!onlyTheOwnKey) {
        throw new TemporalConnectionUnavailableError(
          'This client\'s runs use the Temporal connection assigned to it; a step may not name another connection',
        );
      }
    }
    return own;
  }

  if (asked.connectionKey && isAssignedConnection(asked.connectionKey, env)) {
    throw new TemporalConnectionUnavailableError(
      `The Temporal connection "${asked.connectionKey}" is assigned to another client`,
    );
  }
  return namesSomething ? (asked as ITemporalConnectionConfig) : undefined;
}
