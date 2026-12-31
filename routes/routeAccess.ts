/**
 * Sign-in and role gates for the module's REST routes.
 *
 * A route that shows runs needs a signed-in user, authenticated with the same `jwt`
 * strategy as the GraphQL endpoint. The anonymous token a client holds
 * before sign-in is refused: the strategy accepts it and returns a guest user, so
 * passing the strategy alone is not enough.
 *
 * Kept in the module (it mirrors the server's workflow route gates) so the module
 * does not depend on a server file that older servers lack.
 */
import type express from 'express';
import passport from 'passport';
import logger from '@reactory/server-core/logging';
import { holdsAnyRole, isSignedIn } from '../security/temporalAccess';

const unauthorized = (res: express.Response): void => {
  res.status(401).json({ success: false, error: { message: 'Sign-in required' } });
};

/**
 * Authenticates the request with the `jwt` strategy and refuses it with 401 unless
 * it carries a signed-in user. On success the user is on `req.user` and on the
 * request's Reactory context, as the GraphQL endpoint sets them.
 */
export const requireSignedInUser: express.RequestHandler = (req, res, next) => {
  passport.authenticate('jwt', { session: false }, (error: any, user: any) => {
    if (error) {
      next(error);
      return;
    }
    const request = req as any;
    if (!request.context) {
      logger.error('Temporal route: the request has no Reactory context');
      res.status(500).json({ success: false, error: { message: 'The request has no context' } });
      return;
    }
    const previousUser = request.context.user;
    request.context.user = user;
    if (request.partner) request.context.partner = request.partner;
    if (!isSignedIn(request.context)) {
      request.context.user = previousUser;
      unauthorized(res);
      return;
    }
    request.user = user;
    next();
  })(req, res, next);
};

/** Refuses the request with 403 unless the caller holds one of `roles` in the client. */
export const requireAnyRole = (roles: readonly string[]): express.RequestHandler => (req, res, next) => {
  if (holdsAnyRole((req as any).context, roles)) {
    next();
    return;
  }
  res.status(403).json({
    success: false,
    error: { message: `Requires one of the roles: ${roles.join(', ')}` },
  });
};
