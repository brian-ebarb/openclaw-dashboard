/**
 * Relay auth gate
 * ===============
 * Shared-secret protection for the Mission Control relay.
 *
 * - If RELAY_AUTH_TOKEN is set, EVERY /api/*, /mc/* and /openclaw/* request must
 *   carry the token. Accepted carriers:
 *     Authorization: Bearer <token>  |  X-Relay-Token: <token>  |  cookie relay_token=<token>
 *   WebSocket upgrades on /ws cannot send headers, so they may also carry
 *     ?token=<token> on the /ws URL, or the relay_token cookie.
 * - If RELAY_AUTH_TOKEN is NOT set, everything is allowed (dev mode) and the
 *   caller prints one loud warning — existing localhost installs don't brick.
 * - Static dashboard assets stay PUBLIC so the login modal can load its page.
 *
 * Token comparison is constant-time (crypto.timingSafeEqual after a length
 * check) to avoid leaking the secret through response timing.
 */

'use strict';

const crypto = require('crypto');

function getToken() {
  const t = process.env.RELAY_AUTH_TOKEN;
  return (typeof t === 'string' && t.trim()) ? t.trim() : '';
}

/** Constant-time string compare (length check first, then timingSafeEqual). */
function tokenEquals(a, b) {
  if (typeof a !== 'string' || typeof b !== 'string') return false;
  const ab = Buffer.from(a, 'utf8');
  const bb = Buffer.from(b, 'utf8');
  if (ab.length !== bb.length) return false;
  try {
    return crypto.timingSafeEqual(ab, bb);
  } catch {
    return false;
  }
}

/**
 * Extract a candidate token from a request object (anything with .headers and,
 * optionally, .query). Returns '' when nothing usable is present.
 */
function extractToken(req) {
  const h = req.headers || {};
  const auth = h['authorization'];
  if (typeof auth === 'string' && auth.startsWith('Bearer ')) {
    const t = auth.slice(7).trim();
    if (t) return t;
  }
  const xrt = h['x-relay-token'];
  if (typeof xrt === 'string' && xrt.trim()) return xrt.trim();
  const ck = h['cookie'];
  if (typeof ck === 'string') {
    const m = /(?:^|;\s*)relay_token=([^;]*)/.exec(ck);
    if (m && m[1]) {
      try { return decodeURIComponent(m[1]); } catch { return m[1]; }
    }
  }
  if (req.query && typeof req.query.token === 'string' && req.query.token) {
    return req.query.token;
  }
  return '';
}

/** True when a request carries a valid token (or when auth is disabled). */
function hasValidToken(req) {
  const expected = getToken();
  if (!expected) return true; // dev mode — no token configured
  return tokenEquals(extractToken(req), expected);
}

/**
 * Express middleware. When RELAY_AUTH_TOKEN is set, requires a valid token on
 * /api/*, /mc/* and /openclaw/* requests; otherwise 401 JSON. When unset,
 * passes everything through (dev mode).
 */
function requireRelayToken(req, res, next) {
  const expected = getToken();
  if (!expected) return next(); // dev mode
  if (hasValidToken(req)) return next();
  res.status(401).json({ ok: false, error: 'Unauthorized — relay token required' });
}

/**
 * Verify a WebSocket upgrade (req.url + headers). Returns {ok, reason?}.
 * Accepts the same carriers as the middleware PLUS ?token=<token> on the /ws URL.
 * Always OK when RELAY_AUTH_TOKEN is unset.
 */
function verifyWsUpgrade(req) {
  const expected = getToken();
  if (!expected) return { ok: true };
  // ?token=<token> the URL (browser WebSocket cannot set headers)
  try {
    const q = new URL(req.url, 'http://localhost').searchParams;
    const qt = q.get('token');
    if (qt && tokenEquals(qt, expected)) return { ok: true };
  } catch { /* fall through to header/cookie check */ }
  if (tokenEquals(extractToken(req), expected)) return { ok: true };
  return { ok: false, reason: 'Missing or invalid relay token' };
}

module.exports = {
  getToken,
  tokenEquals,
  extractToken,
  hasValidToken,
  requireRelayToken,
  verifyWsUpgrade,
};
