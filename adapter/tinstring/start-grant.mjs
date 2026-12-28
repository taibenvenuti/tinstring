// Proposed opt-in, pure policy for initiating a single text conversation.
// This module alone exposes no MCP tool, sends nothing, and changes no
// reply permissions. Both identities must be pinned at every relay send.
import { parseGrantConfig } from "./grant.mjs";

const CROCKFORD = "0123456789ABCDEFGHJKMNPQRSTVWXYZ";
const REQUEST_ID_RE = /^[0-7][0-9A-HJKMNP-TV-Z]{25}$/;
// Request IDs age out before the ledger's seven-day receipt retention.
// An old or uncertain retry outside this window must not create new mail.
const REQUEST_LIFETIME_MS = 24 * 60 * 60 * 1000;
const CLOCK_SKEW_MS = 60 * 1000;
const deny = (code, detail) => ({ allow: false, code, detail });

function explicitInt(value, min, max) {
  if (typeof value !== "string" || !/^(?:0|[1-9][0-9]*)$/.test(value)) return null;
  const n = Number(value);
  return Number.isSafeInteger(n) && n >= min && n <= max ? n : null;
}

export function parseStartGrant(env) {
  // Preserve a separate start opt-in rather than making reply_to optional.
  if (env?.STARTS_ENABLED !== "true") {
    return { error: { code: "starts_disabled", detail: "owner has not enabled initiation" } };
  }
  const { config, error } = parseGrantConfig(env);
  const bad = detail => ({ error: { code: "start_grant_not_configured", detail } });
  // Initiation stays single-room: GRANT_ROOM must name that room
  // explicitly, even when GRANT_ROOMS widens replies to more rooms.
  if (error || !config?.repliesEnabled || !config.participantGuid ||
      !config.counterpartyGuid || !config.types.includes("message") ||
      env.GRANT_ROOM !== config.room) {
    return bad("initiation requires a valid enabled message reply grant and both GUID pins");
  }
  const expiresAt = Date.parse(env.GRANT_START_EXPIRES_AT ?? "");
  const grantEpoch = env.GRANT_START_ID;
  const roomEpoch = env.GRANT_START_ROOM_EPOCH;
  const maxStartsPerDay = explicitInt(env.GRANT_MAX_STARTS_PER_DAY, 0, 1000);
  const cooldownSeconds = explicitInt(env.GRANT_START_COOLDOWN_SECONDS, 0, 86400);
  if (!Number.isFinite(expiresAt) || expiresAt > config.expiresAt ||
      maxStartsPerDay === null || cooldownSeconds === null ||
      typeof grantEpoch !== "string" || !/^[A-Za-z0-9._-]{1,64}$/.test(grantEpoch) || typeof roomEpoch !== "string" || !/^[a-f0-9]{32}$/.test(roomEpoch)) {
    return bad("configure initiation expiry no later than reply expiry, daily start cap, cooldown, grant ID and room epoch");
  }
  return { config: { ...config, startExpiresAt: expiresAt, maxStartsPerDay, cooldownSeconds, grantEpoch, roomEpoch } };
}

function requestTime(id) {
  if (typeof id !== "string" || !REQUEST_ID_RE.test(id)) return null;
  let t = 0;
  for (const c of id.slice(0, 10)) t = t * 32 + CROCKFORD.indexOf(c);
  return t;
}

export function evaluateStart({ config, now, args }) {
  if (!config?.repliesEnabled || !config.participantGuid || !config.counterpartyGuid ||
      !Number.isFinite(config.startExpiresAt)) return deny("start_grant_not_configured", "no valid initiation grant");
  if (now >= config.startExpiresAt || now >= config.expiresAt) return deny("grant_expired", "initiation grant expired");
  if (!args || typeof args !== "object" || Array.isArray(args) ||
      Object.keys(args).sort().join(",") !== "body,request_id,subject") {
    return deny("invalid_start", "only request_id, subject and body are accepted");
  }
  const t = requestTime(args.request_id);
  if (t === null || t > now + CLOCK_SKEW_MS || now - t >= REQUEST_LIFETIME_MS) {
    return deny("invalid_request_id", "use a fresh ULID and persist it for identical retries for up to 24 hours");
  }
  if (typeof args.subject !== "string" || !args.subject.trim() || [...args.subject].length > 200) {
    return deny("invalid_subject", "subject must be text of 1..200 characters");
  }
  if (typeof args.body !== "string" || !args.body.trim() || [...args.body].length > config.maxBodyChars) {
    return deny("invalid_body", `body must be text of 1..${config.maxBodyChars} characters`);
  }
  return { allow: true };
}

// The ledger must transactionally bind request identity to this fingerprint
// even before returning an existing receipt. Changed scope/content cannot
// produce another envelope under the same initiator/request ID.
export function startClaimMaterial(config, args) {
  return {
    key: JSON.stringify(["tinstring/start/v1", config.participantGuid, args.request_id]),
    fingerprint: JSON.stringify(["tinstring/start/v1", config.participant,
      config.participantGuid, config.counterparty, config.counterpartyGuid,
      config.room, config.roomEpoch, config.grantEpoch, args.subject, args.body]),
  };
}

// Caller must pass only the immutable ledger reservation ID and creation
// instant, not mutable values from the agent or current time on retry.
export function buildStartEnvelope({ config, args, outgoingId, envelopeCreated }) {
  return { tinstring: 2, id: outgoingId, thread: outgoingId, reply_to: null,
    from: config.participant, to: [config.counterparty], channel: config.room,
    mentions: [], type: "message", created: envelopeCreated,
    subject: args.subject, body: args.body, requires_human_approval: false };
}
