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
 * - Operations that start, signal, cancel, terminate, query or describe a Temporal
 *   workflow, ping a cluster, publish a workflow-engine event or sweep watches act
 *   with the server's network position and its Temporal credentials. They are for
 *   workflow administrators of the client (ADMIN, WORKFLOW_ADMIN).
 * - Reading watches also allows workflow operators (WORKFLOW_OPERATOR): a watch
 *   names a run's instance id and step id, and administrators and operators are
 *   the roles that can read any run of their client.
 * - A caller-supplied `connectionConfig` is accepted only from a holder of a
 *   platform role (SYSADMIN or SYSTEM on the user record). Everyone else acts
 *   through the module's own configuration.
 * - A plain signed-in user and an anonymous caller get nothing.
 *
 * Roles are checked in the request's client (`context.hasRole(role)`), the same
 * rule as the `@auth` directive's TENANT scope.
 */
import { GraphQLError } from 'graphql';

/** Workflow administrators of a client. */
export const TEMPORAL_ADMIN_ROLES: readonly string[] = Object.freeze(['ADMIN', 'WORKFLOW_ADMIN']);

/** Roles that can read any run of their client, and so the watches that name them. */
export const TEMPORAL_WATCH_READER_ROLES: readonly string[] = Object.freeze([
  'ADMIN',
  'WORKFLOW_ADMIN',
  'WORKFLOW_OPERATOR',
]);

/** Platform roles, carried on the user record rather than on a client membership. */
export const TEMPORAL_PLATFORM_ROLES: readonly string[] = Object.freeze(['SYSADMIN', 'SYSTEM']);

/**
 * The role rule of every GraphQL operation the module defines. An operation that
 * is not listed here has no rule, and the resolver map refuses to build (see
 * `withRoleRules`); the schema test fails as well.
 */
export const TEMPORAL_OPERATION_ROLES: Readonly<Record<string, readonly string[]>> = Object.freeze({
  // Query
  temporalWorkflowStatus: TEMPORAL_ADMIN_ROLES,
  temporalQueryWorkflow: TEMPORAL_ADMIN_ROLES,
  temporalPing: TEMPORAL_ADMIN_ROLES,
  temporalWorkflowWatches: TEMPORAL_WATCH_READER_ROLES,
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

/** True when the caller holds at least one of `roles` in the request's client. */
export function holdsAnyRole(
  context: Reactory.Server.IReactoryContext | null | undefined,
  roles: readonly string[],
): boolean {
  if (!context || typeof context.hasRole !== 'function') return false;
  return roles.some((role) => {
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
 * Throws unless the caller may choose the Temporal connection. A caller-supplied
 * address is used with the server's own Temporal credentials and from its network
 * position, so only a platform role may supply one; everyone else gets the
 * module's configuration.
 */
export function assertConnectionChoiceAllowed(
  connectionConfig: unknown,
  context: Reactory.Server.IReactoryContext | null | undefined,
): void {
  if (!namesConnection(connectionConfig)) return;
  if (!holdsPlatformRole(context)) {
    throw forbidden('connectionConfig may be supplied only by a platform administrator; omit it to use the configured connection');
  }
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
