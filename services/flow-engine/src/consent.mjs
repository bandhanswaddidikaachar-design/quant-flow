import { createHmac, randomUUID, timingSafeEqual } from 'node:crypto';
import { canonicalJson, sha256Hex } from './canonical.mjs';

/**
 * Consent Sheet Gate.
 *
 * A Consent Grant is a compact HMAC-SHA256 token minted by the consent sheet after the
 * user reviews the exact action. It binds: user (sub), org, run, node, node type and the
 * SHA-256 of the canonical args, plus an expiry. Any mismatch, tamper, expiry or
 * revocation rejects the grant, and the step stays in AWAITING_CONSENT (fail-closed).
 *
 * Token format: base64url(canonical payload JSON) + "." + base64url(HMAC(payload part)).
 */
export const GRANT_VERSION = 1;
export const MAX_GRANT_TTL_MS = 24 * 60 * 60 * 1000;

export function argsHash(nodeType, params) {
  return sha256Hex(canonicalJson({ type: nodeType, params: params ?? {} }));
}

function assertKey(key) {
  if (!Buffer.isBuffer(key) || key.length < 32) throw new TypeError('consent signing key must be a Buffer of at least 32 bytes');
}

const b64u = (buf) => Buffer.from(buf).toString('base64url');

export function mintConsentGrant(key, { sub, orgId, runId, nodeId, nodeType, params, ttlMs = 15 * 60 * 1000, now = Date.now(), grantId = randomUUID() }) {
  assertKey(key);
  for (const [k, v] of Object.entries({ sub, orgId, runId, nodeId, nodeType })) {
    if (typeof v !== 'string' || v.length === 0) throw new TypeError(`${k} is required`);
  }
  if (!Number.isSafeInteger(ttlMs) || ttlMs <= 0 || ttlMs > MAX_GRANT_TTL_MS) throw new RangeError('ttlMs out of range');
  const payload = {
    v: GRANT_VERSION,
    grantId,
    sub,
    orgId,
    runId,
    nodeId,
    nodeType,
    argsHash: argsHash(nodeType, params),
    iat: now,
    exp: now + ttlMs,
  };
  const body = b64u(canonicalJson(payload));
  const sig = b64u(createHmac('sha256', key).update(body).digest());
  return `${body}.${sig}`;
}

/**
 * Verifies a grant against the exact step about to execute.
 * Returns { ok: true, grant } or { ok: false, reason } — never throws on bad input.
 */
export function verifyConsentGrant(key, token, { orgId, runId, nodeId, nodeType, params, now = Date.now(), isRevoked = () => false }) {
  assertKey(key);
  if (typeof token !== 'string' || token.length > 4096) return { ok: false, reason: 'CONSENT_MALFORMED' };
  const parts = token.split('.');
  if (parts.length !== 2 || !parts[0] || !parts[1]) return { ok: false, reason: 'CONSENT_MALFORMED' };
  const [body, sig] = parts;
  const expected = createHmac('sha256', key).update(body).digest();
  let given;
  try {
    given = Buffer.from(sig, 'base64url');
  } catch {
    return { ok: false, reason: 'CONSENT_MALFORMED' };
  }
  if (given.length !== expected.length || !timingSafeEqual(given, expected)) return { ok: false, reason: 'CONSENT_BAD_SIGNATURE' };
  let grant;
  try {
    grant = JSON.parse(Buffer.from(body, 'base64url').toString('utf8'));
  } catch {
    return { ok: false, reason: 'CONSENT_MALFORMED' };
  }
  if (!grant || grant.v !== GRANT_VERSION) return { ok: false, reason: 'CONSENT_VERSION' };
  if (!Number.isSafeInteger(grant.exp) || !Number.isSafeInteger(grant.iat)) return { ok: false, reason: 'CONSENT_MALFORMED' };
  if (grant.exp - grant.iat > MAX_GRANT_TTL_MS) return { ok: false, reason: 'CONSENT_TTL_TOO_LONG' };
  if (now >= grant.exp) return { ok: false, reason: 'CONSENT_EXPIRED' };
  if (grant.iat > now + 60_000) return { ok: false, reason: 'CONSENT_NOT_YET_VALID' };
  if (grant.orgId !== orgId) return { ok: false, reason: 'CONSENT_ORG_MISMATCH' };
  if (grant.runId !== runId) return { ok: false, reason: 'CONSENT_RUN_MISMATCH' };
  if (grant.nodeId !== nodeId) return { ok: false, reason: 'CONSENT_NODE_MISMATCH' };
  if (grant.nodeType !== nodeType) return { ok: false, reason: 'CONSENT_TYPE_MISMATCH' };
  if (grant.argsHash !== argsHash(nodeType, params)) return { ok: false, reason: 'CONSENT_ARGS_MISMATCH' };
  if (isRevoked(grant.grantId)) return { ok: false, reason: 'CONSENT_REVOKED' };
  return { ok: true, grant };
}
