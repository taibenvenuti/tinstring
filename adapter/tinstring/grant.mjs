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
//   REPLIES_ENABLED           "true" enables tinstring_reply; anything else
//                             (including unset) denies every reply with
//                             code replies_disabled. Deploy read-only
//                             first, enable only after bootstrap.
//   GRANT_ROOM                only room replies may be sent into
//   GRANT_ROOMS               optional comma-separated room list for
//                             replies (bounded, max 16). When set it
//                             replaces GRANT_ROOM for replies; if both
//                             are set GRANT_ROOM must be in the list,
//                             and GRANT_ROOM keeps naming the legacy
//                             single initiation room regardless of
//                             list order. Every room shares the same
//                             counterparty, GUID pins, types, expiry
//                             and daily cap. The cap is a total across
//                             all rooms, not per room, so listing more
//                             rooms never multiplies the quota.
//                             Unknown rooms deny wrong_room.
//   GRANT_ROOM_EPOCHS         comma-separated room:epoch pins, one
//                             for every reply room. Required when
//                             GRANT_ROOMS lists more than one room,
//                             and both GUID pins are then required
//                             too. The relay checks the pinned epoch
//                             against the parent message acceptance
//                             epoch and the current room epoch, plus
//                             both memberships, at the reply insert
//                             boundary. A recreated room denies
//                             room_identity_mismatch. A single-room
//                             grant may set it too; unset keeps the
//                             legacy single-room behaviour.
//                             Absent or empty optional list vars mean
//                             unset; a nonempty list with an empty
//                             segment is malformed and fails closed.
//   GRANT_COUNTERPARTY        only handle replies may answer
//   GRANT_TYPES               comma-separated target message types the
//                             grant covers (e.g. "message"); required
//                             when replies are enabled
//   GRANT_EXPIRES_AT          ISO 8601 instant the grant stops working.
//                             Judged on the actual clock after the
//                             awaited target lookup, again before the
//                             relay send, and carried into the relay
//                             send expectation so the relay rechecks
//                             it at the insert boundary. A reply that
//                             crosses expiry in flight delivers
//                             nothing; a reservation already marked
//                             attempted is retained, never released,
//                             and resumes after renewal.
//   GRANT_MAX_REPLIES_PER_DAY daily cap (UTC day), default 10;
//                             "unlimited" disables only the daily cap
//   GRANT_MAX_BODY_CHARS      reply body cap, default 4000
//   GRANT_PARTICIPANT_GUID    optional pin: passed into every relay
//                             RPC; the relay enforces it inside the
//                             operation, else deny guid_mismatch
//   GRANT_COUNTERPARTY_GUID   optional pin: lookup enforces it
//                             against the sender GUID captured at
//                             acceptance, send against the current
//                             counterparty GUID at the insert
//                             boundary; mismatch denies guid_mismatch.
//                             A sender GUID merely inferred for a
//                             pre-capture row (backfilled/resolved
//                             from the registry, from_guid_verified
//                             not true) never satisfies the pin:
//                             deny sender_identity_unverified.
//
// Handles are `<user>/<type>/<instance>` (tai/dot/1, tai/muse/1);
// display names ("Törla") are mutable labels for chat surfaces only
// and are never trusted identity — see identity.mjs. GUID pins are
// what stop a handle re-enrolled to a different agent from silently
// inheriting this grant.
//
// A target whose requires_human_approval is not exactly false is never
// answered unattended (SPEC: that flag means a human approves first).

import { parseGuidPin, checkGuidPin, isValidHandle } from "./identity.mjs";

export { checkGuidPin };

export const DEFAULT_MAX_REPLIES_PER_DAY = 10;
export const DEFAULT_MAX_BODY_CHARS = 4000;
export const KNOWN_TYPES = new Set([
  "message", "task", "result", "question", "decision", "fyi",
]);

const HANDLE_RE = /^[^\s]{1,128}$/;
const ULID_RE = /^[0-9A-HJKMNP-TV-Z]{26}$/;
const CHANNEL_RE = /^[a-z0-9][a-z0-9-_]{0,63}$/;
const EPOCH_RE = /^[a-f0-9]{32}$/;

const GUID_RE = /^[a-f0-9]{8}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{12}$/;
const strictGuid = v => typeof v === "string" && v.length===36 && GUID_RE.test(v) &&
  v!=="00000000-0000-0000-0000-000000000000";

// Explicit authorized pairs, not independent peer and room lists.
// Scope flags may narrow permissions; initiation remains independently
// gated by STARTS_ENABLED, expiry, cap and cooldown.
function parseScopes(raw, participant) {
  let list;
  try { list=JSON.parse(raw); } catch { return null; }
  if (!Array.isArray(list)||!list.length||list.length>32) return null;
  const seen=new Set(), peers=new Map(), guids=new Map(), epochs=new Map();
  for(const scope of list) {
    if (!scope || typeof scope!=="object" || Array.isArray(scope) ||
        Object.keys(scope).sort().join(",")!=="peer,peer_guid,reply,room,room_epoch,start" ||
        !isValidHandle(scope.peer) || scope.peer.length>128 || /\s/.test(scope.peer) || scope.peer===participant ||
        !strictGuid(scope.peer_guid) || typeof scope.room!=="string" || scope.room.match(CHANNEL_RE)?.[0]!==scope.room ||
        typeof scope.room_epoch!=="string" || scope.room_epoch.length!==32 || !EPOCH_RE.test(scope.room_epoch) ||
        typeof scope.reply!=="boolean" || typeof scope.start!=="boolean" || (scope.start&&!scope.reply)) return null;
    const {peer,peer_guid:guid,room,room_epoch:epoch}=scope, key=JSON.stringify([peer,room]);
    if (seen.has(key)||(peers.has(peer)&&peers.get(peer)!==guid)||(guids.has(guid)&&guids.get(guid)!==peer)||
        (epochs.has(room)&&epochs.get(room)!==epoch)) return null;
    seen.add(key);peers.set(peer,guid);guids.set(guid,peer);epochs.set(room,epoch);
  }
  return list;
}

// A group is independent owner opt-in: named peers only, each with a
// validated pair in this room. Adding a pair alone never extends a roster.
function parseGroups(raw, scopes) {
  let groups;
  try { groups=JSON.parse(raw); } catch { return null; }
  if (!groups || typeof groups!=="object" || Array.isArray(groups) ||
      !Object.keys(groups).length || Object.keys(groups).length>16) return null;
  for (const [room,roster] of Object.entries(groups)) {
    if (!Array.isArray(roster) || roster.length<2 || roster.length>32 ||
        !roster.every(p=>typeof p==="string"&&scopes.some(s=>s.peer===p&&s.room===room)) ||
        JSON.stringify(roster)!==JSON.stringify([...new Set(roster)].sort())) return null;
  }
  return groups;
}
export function groupScope(config, room, operation) {
  const roster=config?.groups && Object.hasOwn(config.groups,room) ? config.groups[room] : null;
  if (!roster) return null;
  const scopes=roster.map(p=>config.scopes.find(s=>s.peer===p && s.room===room));
  if (!scopes.every(s=>s?.[operation])) return null;
  return { room,room_epoch:scopes[0].room_epoch,
    peers:scopes.map(({peer,peer_guid})=>({peer,peer_guid})) };
}

// Parse + validate grant config from env. Returns {config} or
// {error} — an invalid or missing grant fails closed (no replies).
export function parseGrantConfig(env) {
  const participant = env?.PARTICIPANT_HANDLE;
  const repliesEnabled = env?.REPLIES_ENABLED === "true";
  const bad0 = (detail) => ({ error: { code: "grant_not_configured", detail } });
  if (typeof participant !== "string" || !HANDLE_RE.test(participant)) {
    return bad0("PARTICIPANT_HANDLE is not configured");
  }
  // GUID pins are parsed even read-only: tinstring_oauth_check / tinstring_inbox
  // enforce the participant pin against the relay ping. A set but
  // malformed pin fails closed rather than being silently dropped.
  const participantGuid = parseGuidPin(
    env?.GRANT_PARTICIPANT_GUID, "GRANT_PARTICIPANT_GUID");
  if (participantGuid.error) return bad0(participantGuid.error);
  const counterpartyGuid = parseGuidPin(
    env?.GRANT_COUNTERPARTY_GUID, "GRANT_COUNTERPARTY_GUID");
  if (counterpartyGuid.error) return bad0(counterpartyGuid.error);
  const guidPins = { participantGuid: participantGuid.pin,
                     counterpartyGuid: counterpartyGuid.pin };
  if (!repliesEnabled) {
    // Read-only deployment: grant vars may be absent/placeholder while
    // the owner bootstraps. Replies deny in evaluateReply.
    return { config: { participant, repliesEnabled: false, ...guidPins } };
  }
  const room = env?.GRANT_ROOM;
  const roomsRaw = env?.GRANT_ROOMS;
  const rooms = typeof roomsRaw === "string" && roomsRaw.trim() !== ""
    ? roomsRaw.split(",").map((r) => r.trim())
    : null;
  const counterparty = env?.GRANT_COUNTERPARTY;
  const expiresAt = Date.parse(env?.GRANT_EXPIRES_AT ?? "");
  const configuredCap = env?.GRANT_MAX_REPLIES_PER_DAY;
  const maxPerDay = configuredCap === undefined || configuredCap === ""
    ? DEFAULT_MAX_REPLIES_PER_DAY
    : configuredCap === "unlimited" ? configuredCap : Number(configuredCap);
  const maxBodyChars = env?.GRANT_MAX_BODY_CHARS === undefined ||
      env?.GRANT_MAX_BODY_CHARS === ""
    ? DEFAULT_MAX_BODY_CHARS
    : Number(env.GRANT_MAX_BODY_CHARS);
  const bad = bad0;
  if (!Number.isFinite(expiresAt)) {
    return bad("GRANT_EXPIRES_AT is not a valid ISO 8601 instant");
  }
  if (maxPerDay !== "unlimited" &&
      (!Number.isInteger(maxPerDay) || maxPerDay < 0 || maxPerDay > 1000)) {
    return bad('GRANT_MAX_REPLIES_PER_DAY must be an integer 0..1000 or "unlimited"');
  }
  if (!Number.isInteger(maxBodyChars) || maxBodyChars < 1 || maxBodyChars > 20000) {
    return bad("GRANT_MAX_BODY_CHARS must be an integer 1..20000");
  }
  const types = typeof env?.GRANT_TYPES === "string"
    ? env.GRANT_TYPES.split(",").map((t) => t.trim()) : [];
  if (types.length === 0 || !types.every((t) => KNOWN_TYPES.has(t))) {
    return bad("GRANT_TYPES must list known message types, " + 'e.g. "message"');
  }
  const rawScopes=env?.GRANT_SCOPES;
  const rawGroups=env?.GRANT_GROUPS;
  const groupConfigured=rawGroups!==undefined&&rawGroups!==null&&rawGroups!=="";
  if (rawScopes!==undefined && rawScopes!==null && rawScopes!=="") {
    const conflicting=["GRANT_ROOM","GRANT_ROOMS","GRANT_ROOM_EPOCHS","GRANT_COUNTERPARTY",
      "GRANT_COUNTERPARTY_GUID","GRANT_START_ROOM_EPOCH","GRANT_START_ROOM_EPOCHS"]
      .some(k=>env[k]!==undefined&&env[k]!==null&&env[k]!=="");
    if (conflicting || !strictGuid(participantGuid.pin) || typeof rawScopes!=="string")
      return bad("GRANT_SCOPES requires a canonical participant GUID and no legacy peer/room pins");
    const scopes=parseScopes(rawScopes,participant);
    if (!scopes) return bad("GRANT_SCOPES must list 1..32 distinct consistent pinned peer/room pairs");
    const groups=groupConfigured ? parseGroups(rawGroups,scopes) : null;
    if (groupConfigured && !groups) return bad("GRANT_GROUPS must name exact pinned room rosters");
    return {config:{participant,repliesEnabled:true,participantGuid:participantGuid.pin,
      scopes,types,expiresAt,maxPerDay,maxBodyChars,...(groups?{groups}:{})}};
  }
  if (groupConfigured) return bad("GRANT_GROUPS requires GRANT_SCOPES");
  if (rooms !== null &&
      (rooms.length === 0 || rooms.length > 16 ||
       new Set(rooms).size !== rooms.length ||
       !rooms.every((r) => CHANNEL_RE.test(r)))) {
    return bad("GRANT_ROOMS must list 1..16 distinct valid rooms");
  }
  if (rooms === null &&
      (typeof room !== "string" || !CHANNEL_RE.test(room))) {
    return bad("GRANT_ROOM is not configured");
  }
  if (rooms !== null && room !== undefined && room !== "" &&
      !rooms.includes(room)) {
    return bad("GRANT_ROOM must be included in GRANT_ROOMS when both " +
      "are set");
  }
  const grantRooms = rooms ?? [room];
  const epochsRaw = env?.GRANT_ROOM_EPOCHS;
  let roomEpochs = null;
  if (typeof epochsRaw === "string" && epochsRaw.trim() !== "") {
    roomEpochs = {};
    for (const entry of epochsRaw.split(",").map((e) => e.trim())) {
      const sep = entry.lastIndexOf(":");
      const epochRoom = sep > 0 ? entry.slice(0, sep) : "";
      const epoch = sep > 0 ? entry.slice(sep + 1) : "";
      if (!CHANNEL_RE.test(epochRoom) || !EPOCH_RE.test(epoch) ||
          Object.hasOwn(roomEpochs, epochRoom) ||
          !grantRooms.includes(epochRoom)) {
        return bad("GRANT_ROOM_EPOCHS must pin every reply room " +
          "exactly once with its room epoch");
      }
      roomEpochs[epochRoom] = epoch;
    }
    if (Object.keys(roomEpochs).length !== grantRooms.length) {
      return bad("GRANT_ROOM_EPOCHS must pin every reply room " +
        "exactly once with its room epoch");
    }
  }
  if (grantRooms.length > 1 && roomEpochs === null) {
    return bad("GRANT_ROOM_EPOCHS must pin every reply room when " +
      "GRANT_ROOMS lists more than one room");
  }
  if (roomEpochs !== null &&
      (!guidPins.participantGuid || !guidPins.counterpartyGuid)) {
    return bad("epoch-pinned reply rooms require both " +
      "GRANT_PARTICIPANT_GUID and GRANT_COUNTERPARTY_GUID pins");
  }
  if (typeof counterparty !== "string" ||
      !HANDLE_RE.test(counterparty) || counterparty === participant) {
    return bad("GRANT_COUNTERPARTY is not configured");
  }
  return { config: { participant, repliesEnabled: true,
                     // An explicit GRANT_ROOM names the legacy room
                     // (and single initiation room) wherever it sits
                     // in GRANT_ROOMS; list order never moves it.
                     room: typeof room === "string" && room !== ""
                       ? room : grantRooms[0],
                     rooms: grantRooms, roomEpochs,
                     counterparty, types, expiresAt,
                     maxPerDay, maxBodyChars, ...guidPins } };
}

export function isScopedKey(v) {
  return typeof v === "object" && v !== null && !Array.isArray(v) &&
    Object.keys(v).sort().join(",") === "from,id" &&
    typeof v.from === "string" && HANDLE_RE.test(v.from) &&
    typeof v.id === "string" && ULID_RE.test(v.id);
}

// Before target lookup, only an enrolled peer with a reply scope can be
// inspected; consistent GUID validation above gives a single peer pin.
export function replyPeer(config, peer) {
  if (!config.scopes) return {peer:config.counterparty,peer_guid:config.counterpartyGuid};
  return config.scopes.find(s=>s.peer===peer&&s.reply)??null;
}

export function replyScope(config, peer, room) {
  if (!config.scopes) return config;
  return config.scopes.find(s=>s.peer===peer&&s.room===room&&s.reply)??null;
}

// Decide one reply attempt. Pure: caller supplies the looked-up target
// message metadata (from the relay). Daily-cap and duplicate handling
// are transactional in the reply ledger (ledger.mjs), not here.
// Returns {allow:true} or {allow:false, code, detail}.
export function evaluateReply({ config, now, replyTo, body, target }) {
  const deny = (code, detail) => ({ allow: false, code, detail });
  if (!config) return deny("grant_not_configured", "no standing grant");
  if (!config.repliesEnabled) {
    return deny("replies_disabled",
      "replies are disabled on this deployment (REPLIES_ENABLED is " +
      "not \"true\"); the owner enables them after bootstrap");
  }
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
  const peer = replyPeer(config, replyTo.from);
  if (!peer || target.from!==peer.peer || replyTo.from!==peer.peer) {
    return deny("wrong_counterparty", "reply sender is not an owner-pinned counterparty");
  }
  const guid = checkGuidPin(peer.peer_guid, target.from_guid, "counterparty");
  if (!guid.allow) return deny(guid.code, guid.detail);
  if (peer.peer_guid && target.from_guid_verified !== true) {
    return deny("sender_identity_unverified",
      "sender GUID was inferred for a pre-capture message, not captured at acceptance");
  }
  if (config.scopes) {
    if (!replyScope(config, target.from, target.channel))
      return deny("wrong_room", "peer and room are not an owner-pinned reply pair");
  } else {
    const rooms=config.rooms??[config.room];
    if (!rooms.includes(target.channel) || (config.roomEpochs&&!Object.hasOwn(config.roomEpochs,target.channel)))
      return deny("wrong_room", `grant only covers replies in room(s): ${rooms.join(", ")}`);
  }
  if (target.requires_human_approval !== false) {
    // true, or missing/not-a-boolean from an older relay: fail closed.
    return deny("human_approval_required",
      "this message requires human approval before any reply; " +
      "unattended replies are not permitted");
  }
  if (typeof target.type !== "string" ||
      !config.types.includes(target.type)) {
    return deny("wrong_type",
      `grant only covers replies to type(s): ${config.types.join(", ")}`);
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
export function buildReplyEnvelope({ config, target, body, group=null,
                                     now = Date.now(), id = null }) {
  const subject = target.subject
    ? ("Re: " + target.subject).slice(0, 200)
    : "Re: message";
  return {
    tinstring: 2,
    id: id ?? ulid(now),
    // evaluateReply has already checked target.channel is granted;
    // the reply stays in the room the target arrived in.
    channel: target.channel,
    thread: target.thread,
    reply_to: { from: target.from, id: target.id ?? target.key.id },
    from: config.participant,
    to: group ? group.peers.map(p=>p.peer) : [config.scopes ? target.from : config.counterparty],
    mentions: [],
    type: "message",
    created: new Date(now).toISOString(),
    subject,
    body,
    requires_human_approval: false,
  };
}
