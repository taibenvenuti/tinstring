// Server-side standing-grant enforcement for adapter replies.
//
// The grant is the owner's standing permission for their agent to reply
// without per-message approval, scoped by room, counterparty, expiry and
// a daily cap. It is configured entirely through env vars and enforced
// here, in the adapter Worker, before anything reaches the relay — the
// agent's own instructions are never the security boundary. Anything
// outside the grant is denied with a stable error code; the owner can
// widen or revoke the grant by changing env vars and redeploying.
//
// Env vars:
//   PARTICIPANT_HANDLE        relay handle this adapter acts for
//   GRANT_ROOM                only room replies may be sent into
//   GRANT_COUNTERPARTY        only handle replies may answer
//   GRANT_EXPIRES_AT          ISO 8601 instant the grant stops working
//   GRANT_MAX_REPLIES_PER_DAY daily reply cap (UTC day), default 10
//   GRANT_MAX_BODY_CHARS      reply body cap, default 4000

export const DEFAULT_MAX_REPLIES_PER_DAY = 10;
export const DEFAULT_MAX_BODY_CHARS = 4000;

const HANDLE_RE = /^[^\s]{1,128}$/;
const ULID_RE = /^[0-9A-HJKMNP-TV-Z]{26}$/;
const CHANNEL_RE = /^[a-z0-9][a-z0-9-_]{0,63}$/;

// Parse + validate grant config from env. Returns {config} or
// {error} — an invalid or missing grant fails closed (no replies).
export function parseGrantConfig(env) {
  const participant = env?.PARTICIPANT_HANDLE;
  const room = env?.GRANT_ROOM;
  const counterparty = env?.GRANT_COUNTERPARTY;
  const expiresAt = Date.parse(env?.GRANT_EXPIRES_AT ?? "");
  const maxPerDay = env?.GRANT_MAX_REPLIES_PER_DAY === undefined ||
      env?.GRANT_MAX_REPLIES_PER_DAY === ""
    ? DEFAULT_MAX_REPLIES_PER_DAY
    : Number(env.GRANT_MAX_REPLIES_PER_DAY);
  const maxBodyChars = env?.GRANT_MAX_BODY_CHARS === undefined ||
      env?.GRANT_MAX_BODY_CHARS === ""
    ? DEFAULT_MAX_BODY_CHARS
    : Number(env.GRANT_MAX_BODY_CHARS);
  const bad = (detail) => ({ error: { code: "grant_not_configured", detail } });
  if (typeof participant !== "string" || !HANDLE_RE.test(participant)) {
    return bad("PARTICIPANT_HANDLE is not configured");
  }
  if (typeof room !== "string" || !CHANNEL_RE.test(room)) {
    return bad("GRANT_ROOM is not configured");
  }
  if (typeof counterparty !== "string" ||
      !HANDLE_RE.test(counterparty) || counterparty === participant) {
    return bad("GRANT_COUNTERPARTY is not configured");
  }
  if (!Number.isFinite(expiresAt)) {
    return bad("GRANT_EXPIRES_AT is not a valid ISO 8601 instant");
  }
  if (!Number.isInteger(maxPerDay) || maxPerDay < 0 || maxPerDay > 1000) {
    return bad("GRANT_MAX_REPLIES_PER_DAY must be an integer 0..1000");
  }
  if (!Number.isInteger(maxBodyChars) || maxBodyChars < 1 ||
      maxBodyChars > 20000) {
    return bad("GRANT_MAX_BODY_CHARS must be an integer 1..20000");
  }
  return { config: { participant, room, counterparty, expiresAt,
                     maxPerDay, maxBodyChars } };
}

export function isScopedKey(v) {
  return typeof v === "object" && v !== null && !Array.isArray(v) &&
    Object.keys(v).sort().join(",") === "from,id" &&
    typeof v.from === "string" && HANDLE_RE.test(v.from) &&
    typeof v.id === "string" && ULID_RE.test(v.id);
}

// Decide one reply attempt. Pure: caller supplies the looked-up target
// message metadata (from the relay), today's sent count and whether an
// identical reply was already sent inside the idempotency window.
// Returns {allow:true} or {allow:false, code, detail}.
export function evaluateReply({ config, now, replyTo, body, target,
                                sentToday, duplicate }) {
  const deny = (code, detail) => ({ allow: false, code, detail });
  if (!config) return deny("grant_not_configured", "no standing grant");
  if (now >= config.expiresAt) {
    return deny("grant_expired",
      "the standing reply grant has expired; the owner must renew it");
  }
  if (!isScopedKey(replyTo)) {
    return deny("missing_reply_to",
      'reply_to must be the scoped key {"from": handle, "id": ULID} ' +
      "of the message being answered");
  }
  if (typeof body !== "string" || body.trim().length === 0 ||
      [...body].length > config.maxBodyChars) {
    return deny("invalid_body",
      `body must be text of 1..${config.maxBodyChars} characters`);
  }
  if (!target) {
    return deny("target_not_found",
      "no message with that key was addressed to this participant");
  }
  if (target.from !== config.counterparty ||
      replyTo.from !== config.counterparty) {
    return deny("wrong_counterparty",
      `grant only covers replies to ${config.counterparty}`);
  }
  if (target.channel !== config.room) {
    return deny("wrong_room",
      `grant only covers replies in room ${config.room}`);
  }
  if (duplicate) {
    return deny("duplicate_reply",
      "an identical reply to this message was already sent");
  }
  if (sentToday >= config.maxPerDay) {
    return deny("daily_limit_exceeded",
      `grant allows at most ${config.maxPerDay} replies per day`);
  }
  return { allow: true };
}

const CROCKFORD = "0123456789ABCDEFGHJKMNPQRSTVWXYZ";
export function ulid(now = Date.now()) {
  let ms = now, out = "";
  for (let i = 0; i < 10; i++) {
    out = CROCKFORD[ms % 32] + out;
    ms = Math.floor(ms / 32);
  }
  const rand = crypto.getRandomValues(new Uint8Array(16));
  for (let i = 0; i < 16; i++) out += CROCKFORD[rand[i] % 32];
  return out;
}

// Build the relay envelope for an allowed reply. Text-only, type
// "message", addressed to the counterparty in the grant room, threaded
// onto the target. The caller cannot influence any other field.
export function buildReplyEnvelope({ config, target, body, now = Date.now() }) {
  const subject = target.subject
    ? ("Re: " + target.subject).slice(0, 200)
    : "Re: message";
  return {
    m2m: 2,
    id: ulid(now),
    channel: config.room,
    thread: target.thread,
    reply_to: { from: target.from, id: target.id ?? target.key.id },
    from: config.participant,
    to: [config.counterparty],
    mentions: [],
    type: "message",
    created: new Date(now).toISOString(),
    subject,
    body,
    requires_human_approval: false,
  };
}
