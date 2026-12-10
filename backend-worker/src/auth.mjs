const GOOGLE_ID_TOKEN_JWKS_URL =
  "https://www.googleapis.com/service_accounts/v1/jwk/securetoken@system.gserviceaccount.com";
const FIREBASE_APP_CHECK_JWKS_URL = "https://firebaseappcheck.googleapis.com/v1/jwks";

const textEncoder = new TextEncoder();
const textDecoder = new TextDecoder();

/**
 * In-memory isolate cache for parsed CryptoKeys per JWKS URL.
 * Works on *.workers.dev subdomains where zone-level caches.default is a no-op.
 */
const jwksCache = new Map();

export function clearJwksCacheForTests() {
  jwksCache.clear();
}

export class AuthVerificationError extends Error {
  constructor(status, code, message) {
    super(message);
    this.name = "AuthVerificationError";
    this.status = status;
    this.code = code;
  }
}

function decodeBase64UrlToBytes(input) {
  if (typeof input !== "string" || input.length === 0) {
    throw new Error("Empty base64url segment");
  }
  const normalized = input.replace(/-/g, "+").replace(/_/g, "/");
  const paddingNeeded = (4 - (normalized.length % 4)) % 4;
  const padded = normalized + "=".repeat(paddingNeeded);
  const binary = atob(padded);
  const bytes = new Uint8Array(binary.length);
  for (let i = 0; i < binary.length; i += 1) {
    bytes[i] = binary.charCodeAt(i);
  }
  return bytes;
}

function parseJsonSegment(segment) {
  const bytes = decodeBase64UrlToBytes(segment);
  return JSON.parse(textDecoder.decode(bytes));
}

function parseCacheMaxAgeMs(cacheControlHeader) {
  if (!cacheControlHeader) return 3600_000;
  const match = /max-age=(\d+)/i.exec(cacheControlHeader);
  if (!match) return 3600_000;
  const seconds = Number.parseInt(match[1], 10);
  if (!Number.isFinite(seconds) || seconds <= 0) return 300_000;
  return Math.min(Math.max(seconds * 1000, 300_000), 21_600_000);
}

async function importRs256Keys(jwksPayload) {
  if (!jwksPayload || !Array.isArray(jwksPayload.keys)) {
    throw new Error("Invalid JWKS response");
  }
  const keyMap = new Map();
  for (const jwk of jwksPayload.keys) {
    if (!jwk || !jwk.kid || jwk.kty !== "RSA") continue;
    try {
      const cryptoKey = await crypto.subtle.importKey(
        "jwk",
        jwk,
        { name: "RSASSA-PKCS1-v1_5", hash: "SHA-256" },
        false,
        ["verify"]
      );
      keyMap.set(jwk.kid, cryptoKey);
    } catch {
      // Skip malformed/unsupported JWK entry
    }
  }
  return keyMap;
}

async function getVerificationKey(jwksUrl, kid, fetchImpl, nowMs) {
  const cached = jwksCache.get(jwksUrl);
  if (cached && cached.expiresAtMs > nowMs) {
    const existing = cached.keys.get(kid);
    if (existing) return existing;
    // Allow refresh on unknown kid only if outside 30s anti-flood window
    if (nowMs - cached.fetchedAtMs < 30_000) {
      return null;
    }
  }

  const response = await fetchImpl(jwksUrl, {
    method: "GET",
    headers: { Accept: "application/json" },
    signal: AbortSignal.timeout(8000),
  });
  if (!response.ok) {
    if (cached && cached.keys.has(kid)) {
      return cached.keys.get(kid);
    }
    throw new Error(`JWKS fetch failed with status ${response.status}`);
  }

  const payload = await response.json();
  const keys = await importRs256Keys(payload);
  const ttlMs = parseCacheMaxAgeMs(response.headers.get("cache-control"));
  jwksCache.set(jwksUrl, {
    keys,
    fetchedAtMs: nowMs,
    expiresAtMs: nowMs + ttlMs,
  });
  return keys.get(kid) || null;
}

async function verifyRs256Jwt(token, jwksUrl, { fetchImpl = fetch, nowMs = Date.now(), authStatus = 401, authCode = "UNAUTHORIZED" } = {}) {
  if (typeof token !== "string") {
    throw new AuthVerificationError(authStatus, authCode, "Missing authentication token.");
  }
  const trimmed = token.trim();
  if (!trimmed || trimmed.length > 8192) {
    throw new AuthVerificationError(authStatus, authCode, "Invalid authentication token.");
  }

  const parts = trimmed.split(".");
  if (parts.length !== 3) {
    throw new AuthVerificationError(authStatus, authCode, "Malformed JWT.");
  }

  let header;
  let claims;
  try {
    header = parseJsonSegment(parts[0]);
    claims = parseJsonSegment(parts[1]);
  } catch {
    throw new AuthVerificationError(authStatus, authCode, "Malformed JWT payload.");
  }

  if (!header || header.alg !== "RS256" || typeof header.kid !== "string" || !header.kid) {
    throw new AuthVerificationError(authStatus, authCode, "Unsupported JWT algorithm or key.");
  }

  let verificationKey;
  try {
    verificationKey = await getVerificationKey(jwksUrl, header.kid, fetchImpl, nowMs);
  } catch {
    throw new AuthVerificationError(503, "AUTH_KEY_FETCH_FAILED", "Temporary auth verification failure.");
  }
  if (!verificationKey) {
    throw new AuthVerificationError(authStatus, authCode, "Unknown JWT signing key.");
  }

  let signatureValid = false;
  try {
    const signatureBytes = decodeBase64UrlToBytes(parts[2]);
    const signingInput = textEncoder.encode(`${parts[0]}.${parts[1]}`);
    signatureValid = await crypto.subtle.verify(
      "RSASSA-PKCS1-v1_5",
      verificationKey,
      signatureBytes,
      signingInput
    );
  } catch {
    signatureValid = false;
  }

  if (!signatureValid) {
    throw new AuthVerificationError(authStatus, authCode, "Invalid JWT signature.");
  }

  const nowSec = Math.floor(nowMs / 1000);
  if (!claims || typeof claims.exp !== "number" || claims.exp <= nowSec) {
    throw new AuthVerificationError(authStatus, authCode, "Expired JWT.");
  }
  if (typeof claims.iat !== "number" || claims.iat > nowSec + 60) {
    throw new AuthVerificationError(authStatus, authCode, "Invalid JWT issued-at time.");
  }
  if (typeof claims.nbf === "number" && claims.nbf > nowSec + 60) {
    throw new AuthVerificationError(authStatus, authCode, "JWT not yet valid.");
  }

  return claims;
}

export async function verifyFirebaseIdToken(authorizationHeader, env, deps = {}) {
  const projectId = String(env.FIREBASE_PROJECT_ID || "").trim();
  if (!projectId) {
    throw new AuthVerificationError(500, "SERVER_MISCONFIGURED", "Missing FIREBASE_PROJECT_ID.");
  }
  if (typeof authorizationHeader !== "string" || !authorizationHeader.startsWith("Bearer ")) {
    throw new AuthVerificationError(401, "UNAUTHORIZED", "Missing Bearer token.");
  }
  const rawToken = authorizationHeader.slice("Bearer ".length).trim();
  const jwksUrl = env.FIREBASE_ID_TOKEN_JWKS_URL || GOOGLE_ID_TOKEN_JWKS_URL;
  const claims = await verifyRs256Jwt(rawToken, jwksUrl, {
    fetchImpl: deps.fetchImpl,
    nowMs: deps.nowMs,
    authStatus: 401,
    authCode: "UNAUTHORIZED",
  });

  const expectedIssuer = `https://securetoken.google.com/${projectId}`;
  if (claims.iss !== expectedIssuer || claims.aud !== projectId) {
    throw new AuthVerificationError(401, "UNAUTHORIZED", "Firebase ID token issuer/audience mismatch.");
  }
  if (typeof claims.sub !== "string" || claims.sub.length === 0 || claims.sub.length > 128) {
    throw new AuthVerificationError(401, "UNAUTHORIZED", "Firebase ID token missing valid sub.");
  }
  const nowSec = Math.floor((deps.nowMs ?? Date.now()) / 1000);
  if (typeof claims.auth_time === "number" && claims.auth_time > nowSec + 60) {
    throw new AuthVerificationError(401, "UNAUTHORIZED", "Invalid Firebase auth_time.");
  }

  return {
    uid: claims.sub,
    claims,
  };
}

export async function verifyFirebaseAppCheckToken(appCheckHeader, env, deps = {}) {
  const enforce = String(env.APP_CHECK_ENFORCE ?? "true").toLowerCase() !== "false";
  if (!enforce) {
    return { appId: "app-check-bypassed-dev" };
  }
  const projectNumber = String(env.FIREBASE_PROJECT_NUMBER || "").trim();
  const projectId = String(env.FIREBASE_PROJECT_ID || "").trim();
  if (!projectNumber) {
    throw new AuthVerificationError(500, "SERVER_MISCONFIGURED", "Missing FIREBASE_PROJECT_NUMBER.");
  }
  if (typeof appCheckHeader !== "string" || !appCheckHeader.trim()) {
    throw new AuthVerificationError(403, "APP_CHECK_FAILED", "Missing Firebase App Check token.");
  }

  const jwksUrl = env.FIREBASE_APP_CHECK_JWKS_URL || FIREBASE_APP_CHECK_JWKS_URL;
  const claims = await verifyRs256Jwt(appCheckHeader.trim(), jwksUrl, {
    fetchImpl: deps.fetchImpl,
    nowMs: deps.nowMs,
    authStatus: 403,
    authCode: "APP_CHECK_FAILED",
  });

  const expectedIssuer = `https://firebaseappcheck.googleapis.com/${projectNumber}`;
  const audiences = Array.isArray(claims.aud)
    ? claims.aud
    : typeof claims.aud === "string"
      ? [claims.aud]
      : [];
  const validAudience =
    audiences.includes(`projects/${projectNumber}`) ||
    (projectId && audiences.includes(`projects/${projectId}`));

  if (claims.iss !== expectedIssuer || !validAudience) {
    throw new AuthVerificationError(403, "APP_CHECK_FAILED", "Invalid Firebase App Check claims.");
  }
  if (typeof claims.sub !== "string" || claims.sub.length === 0) {
    throw new AuthVerificationError(403, "APP_CHECK_FAILED", "Firebase App Check token missing sub.");
  }

  return {
    appId: claims.sub,
    claims,
  };
}
