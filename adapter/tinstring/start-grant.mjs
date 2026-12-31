// Proposed opt-in, pure policy for initiating a text conversation.
// This module alone exposes no MCP tool, sends nothing, and changes no
// reply permissions. Both identities must be pinned at every relay send.
//
// Initiation rooms are pinned per room incarnation:
//   GRANT_START_ROOM_EPOCH   legacy single room (GRANT_ROOM) epoch
//   GRANT_START_ROOM_EPOCHS  optional comma-separated room:epoch list,
//                            each room also in the reply grant rooms.
//                            When more than one start room is pinned the
//                            caller must select one explicitly with the
//                            room argument; there is no default and no
//                            cross-room fallback. Absent or empty means
//                            unset; a nonempty list with an empty
//                            segment is malformed and fails closed.
//                            Where GRANT_ROOM_EPOCHS pins a reply
//                            epoch for a room, the start epoch for
//                            that room must equal it: inconsistent
//                            pins fail closed, so initiation can
//                            never deliver into a newer incarnation
//                            than the reply grant covers. Rooms with
//                            no reply epoch pin keep legacy behaviour.
//                            Caps and cooldown stay
//                            shared in the participant-keyed ledger, and
//                            the request-ID fingerprint binds the
//                            selected room and epoch, so reusing a
//                            request ID in another room conflicts.
import { parseGrantConfig, groupScope } from "./grant.mjs";

const CROCKFORD = "0123456789ABCDEFGHJKMNPQRSTVWXYZ";
const REQUEST_ID_RE = /^[0-7][0-9A-HJKMNP-TV-Z]{25}$/;
const CHANNEL_RE = /^[a-z0-9][a-z0-9-_]{0,63}$/;
const EPOCH_RE = /^[a-f0-9]{32}$/;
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

function parseStartRooms(env, config) {
  const raw = env.GRANT_START_ROOM_EPOCHS;
  if (typeof raw !== "string" || raw.trim() === "") return null;
  const startRooms = {};
  for (const entry of raw.split(",").map((e) => e.trim())) {
    const sep = entry.lastIndexOf(":");
    const room = sep > 0 ? entry.slice(0, sep) : "";
    const epoch = sep > 0 ? entry.slice(sep + 1) : "";
    if (!CHANNEL_RE.test(room) || !EPOCH_RE.test(epoch) ||
        Object.hasOwn(startRooms, room) ||
        !(config.rooms ?? [config.room]).includes(room)) {
      return { error: true };
    }
    startRooms[room] = epoch;
  }
  const rooms = Object.keys(startRooms);
  if (rooms.length === 0 || rooms.length > 16) return { error: true };
  // Ambiguous legacy pin: if both forms are set they must agree on
  // GRANT_ROOM, otherwise fail closed instead of picking one.
  const legacy = env.GRANT_START_ROOM_EPOCH;
  if (legacy !== undefined && legacy !== "" &&
      startRooms[env.GRANT_ROOM] !== legacy) {
    return { error: true };
  }
  return { startRooms };
}

export function parseStartGrant(env) {
  // Preserve a separate start opt-in rather than making reply_to optional.
  if (env?.STARTS_ENABLED !== "true") {
    return { error: { code: "starts_disabled", detail: "owner has not enabled initiation" } };
  }
  const { config, error } = parseGrantConfig(env);
  const bad = detail => ({ error: { code: "start_grant_not_configured", detail } });
  if (error || !config?.repliesEnabled || !config.participantGuid ||
      (!config.scopes && !config.counterpartyGuid) || !config.types.includes("message")) {
    return bad("initiation requires a valid enabled message reply grant and both GUID pins");
  }
  let startRooms, startScopes;
  if (config.scopes) {
    // All v3 tuples are already epoch-pinned, with start explicitly
    // selected per tuple. Global start policy remains separately opt-in.
    startScopes=config.scopes.filter(s=>s.start&&s.reply);
    if (!startScopes.length) return bad("no owner-pinned initiation pairs");
    startRooms=Object.fromEntries(startScopes.map(s=>[s.room,s.room_epoch]));
  } else {
    const parsed=parseStartRooms(env,config);
    if (parsed?.error)
      return bad("GRANT_START_ROOM_EPOCHS must list distinct reply-grant rooms with room epochs, agreeing with GRANT_START_ROOM_EPOCH when both are set");
    if (parsed) {
      startRooms=parsed.startRooms;
    } else {
      if (env.GRANT_ROOM !== config.room ||
          typeof env.GRANT_START_ROOM_EPOCH !== "string" ||
          !EPOCH_RE.test(env.GRANT_START_ROOM_EPOCH))
        return bad("configure initiation expiry no later than reply expiry, daily start cap, cooldown, grant ID and room epoch");
      startRooms={ [config.room]:env.GRANT_START_ROOM_EPOCH };
    }
  }
  // Reply and start pins for one room must name the same
  // incarnation. Covers the legacy single start pin too, since it
  // lands in startRooms above. No reply pin, no constraint.
  if (config.roomEpochs) {
    for (const [room, epoch] of Object.entries(startRooms)) {
      if (Object.hasOwn(config.roomEpochs, room) &&
          config.roomEpochs[room] !== epoch) {
        return bad("start room epoch must match the GRANT_ROOM_EPOCHS " +
          "reply pin for the same room");
      }
    }
  }
  const expiresAt = Date.parse(env.GRANT_START_EXPIRES_AT ?? "");
  const grantEpoch = env.GRANT_START_ID;
  const maxStartsPerDay = explicitInt(env.GRANT_MAX_STARTS_PER_DAY, 0, 1000);
  const cooldownSeconds = explicitInt(env.GRANT_START_COOLDOWN_SECONDS, 0, 86400);
  if (!Number.isFinite(expiresAt) || expiresAt > config.expiresAt ||
      maxStartsPerDay === null || cooldownSeconds === null ||
      typeof grantEpoch !== "string" || !/^[A-Za-z0-9._-]{1,64}$/.test(grantEpoch)) {
    return bad("configure initiation expiry no later than reply expiry, daily start cap, cooldown, grant ID and room epoch");
  }
  const soleRoom = Object.keys(startRooms).length === 1
    ? Object.keys(startRooms)[0] : null;
  return { config: { ...config, startExpiresAt: expiresAt, maxStartsPerDay,
    cooldownSeconds, grantEpoch, startRooms, ...(startScopes?{startScopes}:{}),
    // Legacy fields name the sole/default room only; multi-room
    // callers must use the selected room and its epoch.
    room: soleRoom ?? config.room,
    roomEpoch: soleRoom ? startRooms[soleRoom] : null } };
}

// Selected start room and its pinned epoch, or null when the caller
// selection is missing or outside the pinned set. Single-room grants
// keep working without a selector; multi-room grants require one.
export function selectedStartRoom(config, args) {
  if (config?.startScopes) {
    const scope=config.startScopes.find(s=>s.peer===args?.peer&&s.room===args?.room);
    return scope ? {room:scope.room,roomEpoch:scope.room_epoch}:null;
  }
  const startRooms = config?.startRooms ??
    (config?.room && config?.roomEpoch
      ? { [config.room]: config.roomEpoch } : {});
  const rooms = Object.keys(startRooms);
  const room = args?.room ?? (rooms.length === 1 ? rooms[0] : null);
  if (typeof room !== "string" || !Object.hasOwn(startRooms, room)) {
    return null;
  }
  return { room, roomEpoch: startRooms[room] };
}

export function selectedStartPeer(config,args) {
  if (!config.startScopes) return {peer:config.counterparty,peer_guid:config.counterpartyGuid};
  return config.startScopes.find(s=>s.peer===args?.peer&&s.room===args?.room)??null;
}

function requestTime(id) {
  if (typeof id !== "string" || !REQUEST_ID_RE.test(id)) return null;
  let t = 0;
  for (const c of id.slice(0, 10)) t = t * 32 + CROCKFORD.indexOf(c);
  return t;
}

export function evaluateStart({ config, now, args, group=false }) {
  if (!config?.repliesEnabled || !config.participantGuid || (!config.startScopes&&!config.counterpartyGuid) ||
      !Number.isFinite(config.startExpiresAt)) return deny("start_grant_not_configured", "no valid initiation grant");
  if (now >= config.startExpiresAt || now >= config.expiresAt) return deny("grant_expired", "initiation grant expired");
  if (!args || typeof args !== "object" || Array.isArray(args) ||
      !(group ? ["body,request_id,room,subject"] : config.startScopes ? ["body,peer,request_id,room,subject"] :
        ["body,request_id,subject","body,request_id,room,subject"])
        .includes(Object.keys(args).sort().join(","))) {
    return deny("invalid_start", config.startScopes ?
      "request_id, subject, body, peer and room are required" :
      "only request_id, subject, body and an optional room selector are accepted");
  }
  if (group ? !groupScope(config,args.room,"start") : !selectedStartRoom(config,args) || !selectedStartPeer(config,args)) {
    return deny("wrong_room","peer and room must name an owner-pinned initiation pair");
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
// produce another envelope under the same initiator/request ID. The key is
// participant-keyed, not room-keyed, so the same request ID in a different
// room produces a different fingerprint under the same key: a conflict.
export function startClaimMaterial(config, args, group=null) {
  const selected = group ? {room:group.room,roomEpoch:group.room_epoch} : selectedStartRoom(config, args) ??
    { room: config.room, roomEpoch: config.roomEpoch };
  const peer=selectedStartPeer(config,args);
  if (!group && (!peer || (config.startScopes&&!selectedStartRoom(config,args)))) throw new Error("unconfigured initiation pair");
  return {
    key: JSON.stringify(["tinstring/start/v1", config.participantGuid, args.request_id]),
    fingerprint: JSON.stringify(["tinstring/start/v1", config.participant,
      config.participantGuid, ...(group?["group",group.peers]:[peer?.peer, peer?.peer_guid]),
      selected.room, selected.roomEpoch, config.grantEpoch, args.subject, args.body]),
  };
}

// Caller must pass only the immutable ledger reservation ID and creation
// instant, not mutable values from the agent or current time on retry.
export function buildStartEnvelope({ config, args, outgoingId, envelopeCreated, group=null }) {
  const selected = group ? {room:group.room,roomEpoch:group.room_epoch} : selectedStartRoom(config, args) ??
    { room: config.room, roomEpoch: config.roomEpoch };
  const peer=selectedStartPeer(config,args);
  if (!group && (!peer || (config.startScopes&&!selectedStartRoom(config,args)))) throw new Error("unconfigured initiation pair");
  return { tinstring: 2, id: outgoingId, thread: outgoingId, reply_to: null,
    from: config.participant, to: group ? group.peers.map(p=>p.peer) : [peer?.peer], channel: selected.room,
    mentions: [], type: "message", created: envelopeCreated,
    subject: args.subject, body: args.body, requires_human_approval: false };
}
