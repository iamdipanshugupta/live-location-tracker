/**
 * auth.js — OIDC/OAuth 2.0 authentication via openid-client
 *
 * Flow:
 *  1. GET /auth/login  → redirect to OIDC provider (Google, Auth0, etc.)
 *  2. Provider redirects to GET /auth/callback
 *  3. We exchange the code for tokens, extract the user profile
 *  4. Store user in session; redirect to /
 *  5. GET /auth/logout → destroy session and redirect
 *
 * The provider is configured through environment variables so you can
 * swap Google for Auth0/Okta/Keycloak without touching this file.
 */

import { Issuer, generators } from 'openid-client';
import { Router } from 'express';
import 'dotenv/config';

let oidcClient = null;

/**
 * Discover and build the OIDC client once at startup.
 * Returns the client (or null if OIDC env vars are missing).
 */
export async function initOIDC() {
  const { OIDC_ISSUER, OIDC_CLIENT_ID, OIDC_CLIENT_SECRET, OIDC_REDIRECT_URI } = process.env;

  if (!OIDC_ISSUER || !OIDC_CLIENT_ID || !OIDC_CLIENT_SECRET) {
    console.warn(
      '[Auth] OIDC environment variables not set. Running in DEMO mode — all users are auto-authenticated.',
    );
    return null;
  }

  try {
    const issuer = await Issuer.discover(OIDC_ISSUER);
    console.log('[Auth] Discovered OIDC issuer:', issuer.issuer);

    oidcClient = new issuer.Client({
      client_id: OIDC_CLIENT_ID,
      client_secret: OIDC_CLIENT_SECRET,
      redirect_uris: [OIDC_REDIRECT_URI || 'http://localhost:8000/auth/callback'],
      response_types: ['code'],
    });

    return oidcClient;
  } catch (err) {
    console.error('[Auth] Failed to discover OIDC issuer:', err.message);
    console.warn('[Auth] Falling back to DEMO mode.');
    return null;
  }
}

/**
 * Express router that adds /auth/login, /auth/callback, /auth/logout, /auth/me
 */
export function buildAuthRouter() {
  const router = Router();

  // GET /auth/login — kick off OIDC authorization code flow
  router.get('/login', (req, res) => {
    if (!oidcClient) {
      // DEMO mode: create a fake user and skip OIDC
      req.session.user = {
        id: `demo-${Math.random().toString(36).slice(2, 8)}`,
        name: 'Demo User',
        email: 'demo@localhost',
        avatar: null,
        demo: true,
      };
      return req.session.save(() => res.redirect('/'));
    }

    const state = generators.state();
    const nonce = generators.nonce();

    req.session.oidcState = state;
    req.session.oidcNonce = nonce;

    const authUrl = oidcClient.authorizationUrl({
      scope: 'openid profile email',
      state,
      nonce,
    });

    res.redirect(authUrl);
  });

  // GET /auth/callback — OIDC provider redirects here after login
  router.get('/callback', async (req, res) => {
    if (!oidcClient) {
      return res.redirect('/');
    }

    try {
      const params = oidcClient.callbackParams(req);
      const tokenSet = await oidcClient.callback(
        process.env.OIDC_REDIRECT_URI || 'http://localhost:8000/auth/callback',
        params,
        {
          state: req.session.oidcState,
          nonce: req.session.oidcNonce,
        },
      );

      const userinfo = await oidcClient.userinfo(tokenSet);

      req.session.user = {
        id: userinfo.sub,
        name: userinfo.name || userinfo.preferred_username || 'Unknown',
        email: userinfo.email || null,
        avatar: userinfo.picture || null,
        demo: false,
      };

      delete req.session.oidcState;
      delete req.session.oidcNonce;

      req.session.save(() => res.redirect('/'));
    } catch (err) {
      console.error('[Auth] Callback error:', err.message);
      res.redirect('/auth/login?error=callback_failed');
    }
  });

  // GET /auth/logout
  router.get('/logout', (req, res) => {
    req.session.destroy(() => res.redirect('/'));
  });

  // GET /auth/me — returns current user JSON (used by frontend)
  router.get('/me', (req, res) => {
    if (req.session?.user) {
      return res.json({ authenticated: true, user: req.session.user });
    }
    res.json({ authenticated: false, user: null });
  });

  return router;
}

/**
 * Express middleware: reject unauthenticated requests to protected routes.
 */
export function requireAuth(req, res, next) {
  if (req.session?.user) return next();
  res.status(401).json({ error: 'Unauthorized. Please log in first.' });
}

/**
 * Socket.IO middleware: reject sockets from unauthenticated sessions.
 * Attaches session user to socket.data.user so handlers can reference it.
 */
export function socketAuthMiddleware(sessionMiddleware) {
  return (socket, next) => {
    // Wrap the express-session middleware for socket.io's handshake
    sessionMiddleware(socket.request, socket.request.res || {}, (err) => {
      if (err) return next(new Error('Session error'));

      const user = socket.request.session?.user;
      if (!user) {
        return next(new Error('Authentication required. Connect after logging in.'));
      }

      socket.data.user = user;
      next();
    });
  };
}
