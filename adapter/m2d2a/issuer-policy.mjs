import { READ_SCOPE } from "./policy.mjs";

export const OFFLINE_SCOPE = "offline_access";
export const GOOGLE_ISSUERS = ["https://accounts.google.com", "accounts.google.com"];
export const GOOGLE_RETURN = "/oauth/google/callback";

export function isChatGPTCallback(input) {
  if (typeof input !== "string") return false;
  let u;
  try { u = new URL(input); } catch { return false; }
  if (u.origin !== "https://chatgpt.com" || u.username || u.password || u.search || u.hash) return false;
  return u.href === input && (
    u.pathname === "/connector_platform_oauth_redirect" ||
    /^\/connector\/oauth\/[A-Za-z0-9_-]{1,160}$/.test(u.pathname)
  );
}

export function acceptsRegistration(meta) {
  const { redirect_uris, grant_types, response_types } = meta ?? {};
  return Array.isArray(redirect_uris) && redirect_uris.length >= 1 && redirect_uris.length <= 4 &&
    redirect_uris.every(isChatGPTCallback) &&
    (!grant_types || (Array.isArray(grant_types) && grant_types.includes("authorization_code") &&
      grant_types.every(x => x === "authorization_code" || x === "refresh_token"))) &&
    (!response_types || (Array.isArray(response_types) && response_types.length === 1 && response_types[0] === "code"));
}

export function allowedScopes(scopes) {
  return Array.isArray(scopes) && scopes.includes(READ_SCOPE) &&
    scopes.every(x => x === READ_SCOPE || x === OFFLINE_SCOPE);
}

export function acceptsRequest(req, resource) {
  return req?.responseType === "code" && req.resource === resource && isChatGPTCallback(req.redirectUri) &&
    typeof req.state === "string" && req.state.length > 0 &&
    req.codeChallengeMethod === "S256" && /^[A-Za-z0-9_-]{43}$/.test(req.codeChallenge ?? "") &&
    allowedScopes(req.scope);
}

// Called only after the ID token signature, expiry, issuer and audience have been verified.
export function classifyOwner(claims, config, nonce) {
  const email = config.GOOGLE_OWNER_EMAIL?.trim().toLowerCase();
  if (!email || claims?.email_verified !== true || claims.email?.toLowerCase() !== email ||
      typeof nonce !== "string" || !nonce || claims.nonce !== nonce ||
      typeof claims.sub !== "string" || !/^[0-9]{1,40}$/.test(claims.sub) ||
      (claims.azp && claims.azp !== config.GOOGLE_CLIENT_ID) ||
      !([claims.aud].flat().length === 1 && [claims.aud].flat()[0] === config.GOOGLE_CLIENT_ID)) {
    return { kind: "deny" };
  }
  if (!config.OWNER_SUBJECT) return { kind: "bootstrap", subject: claims.sub };
  if (claims.sub !== config.OWNER_SUBJECT) return { kind: "deny" };
  return { kind: "owner", subject: claims.sub };
}
