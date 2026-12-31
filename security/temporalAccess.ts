/**
 * Who may call what in the Temporal module.
 *
 * Every GraphQL operation of the module has a role rule here, and the same rule is
 * written on the field in `graphql/schema/Temporal.graphql` with `@auth`. The
 * resolver checks it again before it contacts anything, so the rule holds even
 * where the schema directive is not applied (tests, a gateway that strips
 * directives, a tenant that pinned the directive's legacy mode).
 *
 * The rules:
 * - Starting, signalling, cancelling and terminating a Temporal workflow are for
 *   workflow administrators of the client (ADMIN, WORKFLOW_ADMIN). Querying and
 *   describing a workflow and pinging the cluster are read-only and also allow
 *   workflow operators (WORKFLOW_OPERATOR).
 * - A client's administrators and operators act only through the Temporal
 *   connection assigned to their client (services/clientConnections.ts): never the
 *   server-wide connection, never one they name. A client with no connection
 *   assigned is refused. Temporal runs carry no client, so this is what keeps one
 *   client's administrators away from another client's runs.
 * - Holders of a platform role (SYSADMIN, SYSTEM on the user record) may use the
 *   server-wide connection and may supply a `connectionConfig`.
 * - Publishing a workflow-engine event and sweeping watches act only on the
 *   caller's client's watches: ADMIN, WORKFLOW_ADMIN.
 * - Reading watches also allows WORKFLOW_OPERATOR: a watch names a run's instance
 *   id and step id, and administrators and operators are the roles that can read
 *   any run of their client.
 * - Platform roles are admitted to every operation.
 * - A plain signed-in user and an anonymous caller get nothing.
 *
 * Client roles are checked in the request's client (`context.hasRole(role)`), the
 * same rule as the `@auth` directive's TENANT scope; the server's `User.hasRole`
 * also answers yes for a platform role held on the user record.
 */
import { GraphQLError } from 'graphql';
import { ITemporalConnectionConfig } from '../types';
import { clientConnection, TemporalConnectionUnavailableError } from '../services/clientConnections';

/**
 * Platform roles, carried on the user record rather than on a client membership.
 * The server defines the same set as `WORKFLOW_PLATFORM_ROLES` (and
 * `isPlatformPrincipal`) in `src/modules/reactory-core/workflow/access/policy.ts`;
 * it is repeated here so the module loads on servers without that file.
 */
export const TEMPORAL_PLATFORM_ROLES: readonly string[] = Object.freeze(['SYSADMIN', 'SYSTEM']);

/** Workflow administrators of a client, and the platform roles. */
export const TEMPORAL_ADMIN_ROLES: readonly string[] = Object.freeze(['ADMIN', 'WORKFLOW_ADMIN', ...TEMPORAL_PLATFORM_ROLES]);

/**
 * Roles that can read any run of their client, and so the watches that name them
 * and the read-only Temporal operations; and the platform roles.
 */
export const TEMPORAL_READER_ROLES: readonly string[] = Object.freeze([
  'ADMIN',
  'WORKFLOW_ADMIN',
  'WORKFLOW_OPERATOR',
  ...TEMPORAL_PLATFORM_ROLES,
]);

/**
 * The role rule of every GraphQL operation the module defines. An operation that
 * is not listed here has no rule, and the resolver map refuses to build (see
 * `withRoleRules`); the schema test fails as well.
 */
export const TEMPORAL_OPERATION_ROLES: Readonly<Record<string, readonly string[]>> = Object.freeze({
  // Query
  temporalWorkflowStatus: TEMPORAL_READER_ROLES,
  temporalQueryWorkflow: TEMPORAL_READER_ROLES,
  temporalPing: TEMPORAL_READER_ROLES,
  temporalWorkflowWatches: TEMPORAL_READER_ROLES,
  // Mutation
  temporalStartWorkflow: TEMPORAL_ADMIN_ROLES,
  temporalSignalWorkflow: TEMPORAL_ADMIN_ROLES,
  temporalCancelWorkflow: TEMPORAL_ADMIN_ROLES,
  temporalTerminateWorkflow: TEMPORAL_ADMIN_ROLES,
  temporalPublishWorkflowEvent: TEMPORAL_ADMIN_ROLES,
  temporalSweepWatches: TEMPORAL_ADMIN_ROLES,
});

/** Ids the server uses for its guest user. */
const ANONYMOUS_IDS = ['anon', 'ANON', '-1'];

/**
 * True when the context carries a real signed-in user: present, not flagged
 * anonymous, with an id that is not the guest id, and not an account that holds
 * only the ANON role.
 */
export function isSignedIn(context: Reactory.Server.IReactoryContext | null | undefined): boolean {
  const user: any = context?.user;
  if (!user || typeof user !== 'object') return false;
  if (user.anon === true) return false;
  const id = user._id ?? user.id;
  if (id === undefined || id === null || id === '') return false;
  if (ANONYMOUS_IDS.includes(String(id))) return false;
  try {
    if (
      typeof context?.hasRole === 'function'
      && context.hasRole('ANON') === true
      && context.hasRole('USER') !== true
      && context.hasRole('ADMIN') !== true
    ) {
      return false;
    }
  } catch {
    /* a context whose role check throws is judged on the user record alone */
  }
  return true;
}

/** The key of the request's client, or null when there is none. */
export function callerClientKey(context: Reactory.Server.IReactoryContext | null | undefined): string | null {
  const key = (context?.partner as any)?.key;
  if (key === undefined || key === null) return null;
  const text = String(key).trim();
  return text.length > 0 ? text : null;
}

/**
 * True when the caller holds at least one of `roles`. A platform role counts only
 * on the user record (`holdsPlatformRole`), the same place `connectionForCaller`
 * reads it; every other role is checked as a membership role in the request's
 * client, so a client role that happens to carry a platform role's name is not
 * admitted by that name.
 */
export function holdsAnyRole(
  context: Reactory.Server.IReactoryContext | null | undefined,
  roles: readonly string[],
): boolean {
  if (!context) return false;
  if (roles.some((role) => TEMPORAL_PLATFORM_ROLES.includes(role)) && holdsPlatformRole(context)) return true;
  if (typeof context.hasRole !== 'function') return false;
  return roles.filter((role) => !TEMPORAL_PLATFORM_ROLES.includes(role)).some((role) => {
    try {
      return context.hasRole(role) === true;
    } catch {
      return false;
    }
  });
}

/** True when the signed-in user holds a platform role on the user record. */
export function holdsPlatformRole(context: Reactory.Server.IReactoryContext | null | undefined): boolean {
  if (!isSignedIn(context)) return false;
  const roles = (context?.user as any)?.roles;
  return Array.isArray(roles) && roles.some((role: unknown) => typeof role === 'string' && TEMPORAL_PLATFORM_ROLES.includes(role));
}

const unauthenticated = (): GraphQLError =>
  new GraphQLError('Sign-in required', { extensions: { code: 'UNAUTHENTICATED' } });

const forbidden = (message: string): GraphQLError =>
  new GraphQLError(message, { extensions: { code: 'FORBIDDEN' } });

/**
 * Throws unless the caller may call `operation`: a signed-in user, in a client,
 * holding one of the operation's roles there. An operation without a rule is
 * refused.
 */
export function assertOperationAllowed(
  operation: string,
  context: Reactory.Server.IReactoryContext | null | undefined,
): void {
  const roles = TEMPORAL_OPERATION_ROLES[operation];
  if (!roles) throw forbidden(`${operation} has no role rule`);
  if (!isSignedIn(context)) throw unauthenticated();
  if (!callerClientKey(context)) throw forbidden(`${operation} needs a client`);
  if (!holdsAnyRole(context, roles)) {
    throw forbidden(`${operation} requires one of the roles: ${roles.join(', ')}`);
  }
}

/** True when a connectionConfig argument names anything at all. */
export function namesConnection(connectionConfig: unknown): boolean {
  if (!connectionConfig || typeof connectionConfig !== 'object') return false;
  return Object.values(connectionConfig as Record<string, unknown>).some(
    (value) => value !== undefined && value !== null && String(value).trim() !== '',
  );
}

/**
 * The Temporal connection the caller acts through, checked before anything is
 * contacted:
 * - a `connectionConfig` the caller supplies: platform roles only, used as given
 *   (the client service fills in what it leaves out from the server-wide
 *   configuration, credentials included);
 * - otherwise the connection assigned to the caller's client;
 * - otherwise, for a platform role, the server-wide connection (undefined);
 * - otherwise refused, with the reason.
 */
export function connectionForCaller(
  connectionConfig: unknown,
  context: Reactory.Server.IReactoryContext | null | undefined,
): ITemporalConnectionConfig | undefined {
  const platform = holdsPlatformRole(context);
  if (namesConnection(connectionConfig)) {
    if (!platform) {
      throw forbidden('connectionConfig may be supplied only by a platform administrator; omit it to use your client\'s connection');
    }
    const { exclusive: _ignored, ...given } = connectionConfig as ITemporalConnectionConfig;
    return given;
  }
  let own: ITemporalConnectionConfig | null;
  try {
    own = clientConnection(callerClientKey(context));
  } catch (error) {
    if (error instanceof TemporalConnectionUnavailableError) throw forbidden(error.message);
    throw error;
  }
  if (own) return own;
  if (platform) return undefined;
  throw forbidden('No Temporal connection is assigned to this client; ask the server operator to assign one');
}

type Resolver = (parent: any, args: any, context: Reactory.Server.IReactoryContext, info?: any) => any;

/**
 * Wraps every resolver of a Query/Mutation map with its role rule, checked before
 * the resolver runs. Throws when a resolver has no rule, so an operation added
 * without one breaks the module at load rather than shipping open.
 */
export function withRoleRules<T extends Record<string, Record<string, Resolver>>>(resolvers: T): T {
  const guarded: Record<string, Record<string, Resolver>> = {};
  Object.entries(resolvers).forEach(([typeName, fields]) => {
    guarded[typeName] = {};
    Object.entries(fields).forEach(([fieldName, resolver]) => {
      if (!TEMPORAL_OPERATION_ROLES[fieldName]) {
        throw new Error(`Temporal resolver ${typeName}.${fieldName} has no role rule in TEMPORAL_OPERATION_ROLES`);
      }
      guarded[typeName][fieldName] = async (parent, args, context, info) => {
        assertOperationAllowed(fieldName, context);
        return resolver(parent, args, context, info);
      };
    });
  });
  return guarded as T;
}
