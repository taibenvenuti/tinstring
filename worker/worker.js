// Tinstring relay — Cloudflare Worker + Durable Object variant.
//
// Implements the shared Tinstring wire contract (see ../SPEC.md): JSON frames over
// one websocket, first frame auth, store-and-forward with per-recipient
// delivery rows, ack, idempotent sends with monotonic seq + receipts,
// direct messages and member-only room channels with admins, presence,
// agent-turn budget, per-participant rate limiting, revocation checks and
// retention pruning. One global Durable Object instance ("relay") holds all
// state in its built-in SQLite. WebSockets use the Hibernation API;
// per-connection state (handle, token hash, capabilities, display name)
// lives in the socket attachment.
//
// Config (env / secrets):
//   PARTICIPANTS      secret JSON, either
//                     {"tai/muse/lodra": {"token_sha256": "<hex>",
//                                    "identity_type": "agent"|"human",
//                                    "guid": "<uuid>",
//                                    "display_name": "Lödra"}}
//                     or legacy {"tai/lodra": "<hex>"} (2-segment handle,
//                     identity_type defaults to "agent"); the relay.py
//                     shape {"participants": {...}} is also accepted.
//                     Handles are <user>/<type>/<instance> (legacy
//                     <user>/<instance> also valid); segments match
//                     [a-z0-9][a-z0-9-_]*. Known types: dot, muse,
//                     grokbot, hermes, openclaw, duet — the registry is
//                     extensible, unknown types are allowed. An entry
//                     may instead be a tombstone {"retired": true,
//                     "guid": "<uuid>", "display_name": "..."} (no token
//                     needed; auth as that handle is rejected). Entries
//                     with an invalid handle or guid, and later entries
//                     reusing another entry's guid, are ignored. The
//                     enrolled identity_type/guid/display_name are
//                     authoritative — auth-frame identity claims are
//                     ignored and an auth-frame display_name is only a
//                     descriptive fallback when no enrolled name exists;
//                     it never updates the registry.
//   PARTICIPANTS_ADDITIONAL  optional operator-only secret, disjoint
//                     agent enrollment map. Explicit GUID and unique
//                     token hash required; no implicit outbound grant.
//                     Invalid/colliding additions are denied without
//                     replacing or reinterpreting PARTICIPANTS.
//   IDENTITY_RENAMES  optional JSON {"old/handle": {"handle":
//                     "new/handle", "display_name": "Name",
//                     "guid": "<optional uuid>"}} applied idempotently
//                     whenever config changes: both identities are
//                     resolved first (config guid, registry guid,
//                     rename guid must agree); a destination occupied
//                     by a different identity (different guid, or
//                     different credentials without a matching guid)
//                     rejects the rename with no state change. An
//                     accepted rename rekeys the credential entry
//                     (token hash preserved; a relay-generated source
//                     guid travels with it), migrates
//                     membership/delivery rows, and tombstones the
//                     old handle — all in one transaction (see SPEC
//                     identity section).
//   RATE_PER_HOUR     send rate limit per participant (default 30)
//   RATE_BURST        token-bucket capacity (default 5)
//   RETENTION_DAYS    prune bodies this long after final ack (default 30)
//   PENDING_TTL_DAYS  expire unacked deliveries after this (default 30)
//   TOMBSTONE_DAYS    delete idempotency tombstones after this (default 90)
//   Legacy AGENT_TURN_BUDGET ignored; rooms default to unlimited.
//
// Adapter RPC: the RelayAdapter WorkerEntrypoint (bottom of file) exposes
// ping/inbox/ack/lookup/send for a named participant over a service
// binding only — it is not routed publicly. It exists so an owner-side
// adapter Worker (see ../adapter/) can act for one enrolled participant
// without holding that participant's websocket token; enrolment,
// membership and revocation are enforced here exactly as on the
// websocket path. The binding holder is trusted to name the participant:
// bind it only to a Worker that maps an authenticated owner to a fixed
// handle.

const MESSAGE_TYPES = new Set([
  "message", "task", "result", "question", "decision", "fyi",
]);
const ULID_RE = /^[0-9A-HJKMNP-TV-Z]{26}$/;
const CHANNEL_RE = /^[a-z0-9][a-z0-9-_]{0,63}$/;
const ISO_RE = /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d{1,9})?(Z|[+-]\d{2}:\d{2})$/;
const AUTH_TIMEOUT_MS = 10_000;
const DAY_MS = 86_400_000;
const BUDGET_AUDIT_MS = 30 * DAY_MS;
const BUDGET_AUDIT_MAX = 64;
const BUDGET_AUDIT_PAGE = 25;
const OWNER_PAUSE_AUDIT_MS = 30 * DAY_MS;
const MAX_TO = 50;
const MAX_ACK_IDS = 100;

function isObject(v) {
  return typeof v === "object" && v !== null && !Array.isArray(v);
}

const HANDLE_SEGMENT_RE = /^[a-z0-9][a-z0-9-_]*$/;
const GUID_RE =
  /^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$/;
// Known handle <type> segments. Documentation/registry only: unknown
// types are allowed so new agent kinds need no relay upgrade.
export const KNOWN_HANDLE_TYPES =
  ["dot", "muse", "grokbot", "hermes", "openclaw", "duet"];

// <user>/<type>/<instance>, or legacy <user>/<instance>. Each segment
// [a-z0-9][a-z0-9-_]*; total length bounded. "all" is not a handle.
export function isValidHandle(v) {
  if (typeof v !== "string" || v.length > 128) return false;
  const parts = v.split("/");
  return (parts.length === 2 || parts.length === 3) &&
    parts.every((seg) => HANDLE_SEGMENT_RE.test(seg));
}

function normalizeGuid(v) {
  if (typeof v !== "string" || !GUID_RE.test(v)) return null;
  const guid = v.toLowerCase();
  return guid === "00000000-0000-0000-0000-000000000000" ? null : guid;
}

// Enrolled display name: Unicode, at most 64 code points, no controls.
// An invalid enrolled name is dropped (field ignored, entry kept).
function enrolledDisplayName(v) {
  if (typeof v !== "string") return null;
  const name = v.trim();
  if (!name || [...name].length > 64 ||
      /[\u0000-\u001f\u007f]/.test(name)) return null;
  return name;
}

// Presentation only: no user-supplied paths, URLs, or embedded artwork.
const AVATAR_IDS = new Set(["fox", "owl", "robot", "star"]);

// Parse PARTICIPANTS into entries (active + retired tombstones), in
// config order. Invalid handles/guids and later duplicate-guid entries
// are ignored; a non-retired entry needs a valid token hash.
function participantMap(raw) {
  if (!raw) return null;
  let data;
  try { data = JSON.parse(raw); } catch { return null; }
  const map = isObject(data) ? (data.participants ?? data) : null;
  return isObject(map) ? map : null;
}

function parseParticipantEntries(raw) {
  const out = new Map();
  const map = participantMap(raw);
  if (!map) return out;
  const seenGuids = new Set();
  for (const [handle, value] of Object.entries(map)) {
    if (!isValidHandle(handle)) continue;
    const retired = isObject(value) && value.retired === true;
    let guid = null;
    if (isObject(value) && value.guid !== undefined && value.guid !== null) {
      guid = normalizeGuid(value.guid);
      if (!guid) continue;  // malformed guid: entry ignored
    }
    if (guid && seenGuids.has(guid)) continue;  // later duplicate ignored
    let hash = null;
    if (!retired) {
      hash = typeof value === "string" ? value : value?.token_sha256;
      if (typeof hash !== "string" || !/^[0-9a-fA-F]{64}$/.test(hash)) {
        continue;
      }
      hash = hash.toLowerCase();
    }
    if (guid) seenGuids.add(guid);
    const identity = isObject(value) && value.identity_type === "human"
      ? "human" : "agent";
    const avatarId = !retired && guid && AVATAR_IDS.has(value?.avatar_id)
      ? value.avatar_id : null;
    out.set(handle, {
      token_sha256: hash,
      identity_type: identity,
      guid,
      display_name: isObject(value)
        ? enrolledDisplayName(value.display_name) : null,
      ...(avatarId === null ? {} : { avatar_id: avatarId }),
      ...(isObject(value) && Object.hasOwn(value, "mcp_outbound") ? { mcp_outbound:
        value.identity_type !== undefined && !["agent", "human"].includes(value.identity_type)
          ? null : value.mcp_outbound } : {}),
      retired,
    });
  }
  return out;
}

// Parse IDENTITY_RENAMES into [{from, to, guid, display_name}] in an
// order where chains apply left-to-right (a->b before b->c). Invalid
// entries and rename cycles are ignored.
function parseIdentityRenames(raw) {
  if (!raw) return [];
  let data;
  try { data = JSON.parse(raw); } catch { return []; }
  if (!isObject(data)) return [];
  const renames = [];
  for (const [from, value] of Object.entries(data)) {
    if (!isValidHandle(from) || !isObject(value) ||
        !isValidHandle(value.handle) || value.handle === from) continue;
    let guid = null;
    if (value.guid !== undefined && value.guid !== null) {
      guid = normalizeGuid(value.guid);
      if (!guid) continue;
    }
    renames.push({
      from, to: value.handle, guid,
      display_name: enrolledDisplayName(value.display_name),
    });
  }
  // Drop cycles (a->b, b->a): following the chain revisits a handle.
  const byFrom = new Map(renames.map((r) => [r.from, r]));
  const cyclic = new Set();
  for (const r of renames) {
    const seen = new Set([r.from]);
    let cur = r;
    while (byFrom.has(cur.to)) {
      cur = byFrom.get(cur.to);
      if (seen.has(cur.from)) { cyclic.add(r.from); break; }
      seen.add(cur.from);
    }
  }
  const acyclic = renames.filter((r) => !cyclic.has(r.from));
  // Topological order: a rename whose source is another rename's target
  // applies after that rename.
  const ordered = [];
  const remaining = [...acyclic];
  while (remaining.length) {
    const i = remaining.findIndex(
      (r) => !remaining.some((o) => o !== r && o.to === r.from));
    ordered.push(remaining.splice(i < 0 ? 0 : i, 1)[0]);
  }
  return ordered;
}

// Plan renames against config entries + identity-registry rows,
// resolving BOTH identities before anything mutates. A rename is
// accepted only when every known guid agrees: source entry guid,
// source registry guid (a relay-generated guid lives only there and
// must travel with the rename), rename guid, destination entry guid
// and destination registry guid. An occupied destination — an active
// entry with different credentials and no matching guid, a retired
// tombstone of another identity, a registry row of another identity —
// rejects the rename outright: entries, membership and queued mail
// stay exactly as they were, so room access can never transfer to a
// different identity by renaming onto its handle. The one occupied-
// destination case that proceeds is provably the same identity:
// same guid (token rotation) or same credential hash.
// Returns {entries, accepted: [{from, to, guid, display_name}],
// rejected: [{from, to}]}; `entries` is a working copy — the caller
// commits DB changes in one transaction and only then adopts it.
function planRenames(rawEntries, renames, rows) {
  const entries = new Map(
    [...rawEntries].map(([h, e]) => [h, { ...e }]));
  const plannedRows = new Map(
    [...rows].map(([h, r]) => [h, { ...r }]));
  const accepted = [];
  const rejected = [];
  const knownGuids = (...guids) =>
    [...new Set(guids.filter(Boolean))];
  for (const rename of renames) {
    const srcEntry = entries.get(rename.from) ?? null;
    const dstEntry = entries.get(rename.to) ?? null;
    const srcRow = plannedRows.get(rename.from) ?? null;
    const dstRow = plannedRows.get(rename.to) ?? null;
    const srcGuids = knownGuids(
      srcEntry?.guid, srcRow?.guid, rename.guid);
    const dstGuids = knownGuids(dstEntry?.guid, dstRow?.guid);
    const srcGuid = srcGuids.length === 1 ? srcGuids[0] : null;
    const dstGuid = dstGuids.length === 1 ? dstGuids[0] : null;
    let conflict =
      srcGuids.length > 1 || dstGuids.length > 1 ||
      (srcGuid !== null && dstGuid !== null && srcGuid !== dstGuid) ||
      srcEntry?.retired === true;
    if (!conflict && dstEntry && !dstEntry.retired) {
      if (srcEntry && !srcEntry.retired) {
        // Occupied destination: same identity only if the guid is
        // known to match or the credential is the source's own.
        conflict = !(srcGuid !== null && srcGuid === dstGuid) &&
          dstEntry.token_sha256 !== srcEntry.token_sha256;
      } else {
        // Config already rekeyed (source entry gone): leftover rows
        // may migrate only to the provably same identity.
        conflict = !(srcGuid !== null && srcGuid === dstGuid);
      }
    }
    if (!conflict && (dstEntry?.retired || dstRow?.retired)) {
      // Destination is a tombstone: resurrecting it needs the source
      // to BE that identity, guid known and equal.
      conflict = !(srcGuid !== null && srcGuid === dstGuid);
    }
    if (!conflict && !dstEntry && dstRow && srcGuid === null) {
      // Destination handle has a registry identity but the source
      // identity is unknown: adopting its guid would transfer the
      // source's state to whoever that row was.
      conflict = true;
    }
    if (conflict) {
      rejected.push({ from: rename.from, to: rename.to });
      continue;
    }
    // Accepted. The persisted source guid wins; a destination guid
    // only fills in when the source has none anywhere; a fresh guid
    // is minted once and shared by destination + tombstone.
    const guid = srcGuid ?? dstGuid ?? crypto.randomUUID();
    const display = dstEntry?.display_name ?? rename.display_name ??
      srcEntry?.display_name ?? srcRow?.display_name ?? null;
    if (srcEntry && !srcEntry.retired) entries.delete(rename.from);
    if (dstEntry && !dstEntry.retired) {
      entries.set(rename.to,
        { ...dstEntry, guid, display_name: display });
    } else if (srcEntry && !srcEntry.retired) {
      entries.set(rename.to,
        { ...srcEntry, guid, display_name: display });
    } else if (dstEntry?.retired) {
      entries.delete(rename.to);
    }
    if (entries.has(rename.to)) {
      plannedRows.set(rename.to, {
        handle: rename.to, guid, display_name: display,
        retired: 0, updated_at: dstRow?.updated_at ?? 0,
      });
    }
    accepted.push({ from: rename.from, to: rename.to, guid,
                    display_name: display });
  }
  return { entries, accepted, rejected };
}

async function sha256Hex(text) {
  const digest = await crypto.subtle.digest(
    "SHA-256", new TextEncoder().encode(text));
  return [...new Uint8Array(digest)]
    .map((b) => b.toString(16).padStart(2, "0")).join("");
}

// Constant-time comparison of two equal-length hex strings.
function timingSafeEqual(a, b) {
  if (typeof a !== "string" || typeof b !== "string" || a.length !== b.length) {
    return false;
  }
  let diff = 0;
  for (let i = 0; i < a.length; i++) diff |= a.charCodeAt(i) ^ b.charCodeAt(i);
  return diff === 0;
}

function envNumber(env, name, fallback,
  { min = 0, integer = false, positive = false } = {}) {
  if (env?.[name] === undefined || env?.[name] === "") return fallback;
  const n = Number(env[name]);
  if (!Number.isFinite(n) || n < min || (positive && n <= 0)) return fallback;
  return integer ? Math.floor(n) : n;
}

// Positive reserved value outside the owner-settable range: predecessor
// versions see a large finite cap on rollback, never an all-sends denial.
const UNLIMITED_BUDGET = 1001;
const budgetWire = (n) => n === UNLIMITED_BUDGET ? "unlimited" : n;
const parseBudget = (value) => value === "unlimited" ? UNLIMITED_BUDGET :
  Number.isInteger(value) && value >= 0 && value <= 1000 ? value : null;

function sanitizeCapabilities(v) {
  if (!Array.isArray(v)) return [];
  const out = [];
  for (const c of v) {
    if (typeof c !== "string") continue;
    const s = c.slice(0, 64);
    if (s && !out.includes(s)) out.push(s);
    if (out.length >= 20) break;
  }
  return out;
}

// Auth-frame display name: descriptive fallback only (enrolled name
// wins; this never updates the registry). Trimmed, controls stripped,
// truncated to 64 code points.
function sanitizeDisplayName(v) {
  if (typeof v !== "string") return null;
  const name = v.replace(/[\u0000-\u001f\u007f]/g, " ").trim();
  return name ? [...name].slice(0, 64).join("") : null;
}

function validIsoDate(s) {
  if (typeof s !== "string" || !ISO_RE.test(s)) return false;
  const [y, mo, d, h, mi, sec] = [
    +s.slice(0, 4), +s.slice(5, 7), +s.slice(8, 10),
    +s.slice(11, 13), +s.slice(14, 16), +s.slice(17, 19),
  ];
  if (mo < 1 || mo > 12 || h > 23 || mi > 59 || sec > 59) return false;
  const days = [31, (y % 4 === 0 && y % 100 !== 0) || y % 400 === 0 ? 29 : 28,
    31, 30, 31, 30, 31, 31, 30, 31, 30, 31][mo - 1];
  return d >= 1 && d <= days && Number.isFinite(Date.parse(s));
}

function isHandle(v) {
  return isValidHandle(v);
}

function validHandleList(v, { nonEmpty = false, allowAll = false } = {}) {
  return Array.isArray(v) && v.length <= MAX_TO &&
    (!nonEmpty || v.length > 0) &&
    v.every((h) => isHandle(h) || (allowAll && h === "all")) &&
    new Set(v).size === v.length;
}

// Validate a submitted envelope and return its canonical form (known fields
// only, defaults filled, `created` normalized). Returns {envelope} or
// {code, detail} for an error frame; never throws on bad input.
function canonicalize(msg, handle) {
  const bad = (detail) => ({ code: "bad_message", detail });
  if (!isObject(msg)) return bad("message must be an object");
  if (msg.tinstring !== 2) return bad("tinstring must be 2");
  if (typeof msg.id !== "string" || !ULID_RE.test(msg.id)) {
    return bad("id must be a ULID");
  }
  if (typeof msg.thread !== "string" || !ULID_RE.test(msg.thread)) {
    return bad("thread must be a ULID");
  }
  const replyTo = msg.reply_to ?? null;
  if (replyTo !== null && (!isObject(replyTo) ||
      Object.keys(replyTo).sort().join(",") !== "from,id" ||
      !isHandle(replyTo.from) || typeof replyTo.id !== "string" ||
      !ULID_RE.test(replyTo.id))) {
    return bad('reply_to must be null or {"from": handle, "id": ULID}');
  }
  if (msg.from !== handle) {
    return {
      code: "from_mismatch",
      detail: "message 'from' must equal authenticated handle",
    };
  }
  if (!validHandleList(msg.to, { nonEmpty: true, allowAll: true })) {
    return bad(`to must be a non-empty array of at most ${MAX_TO} unique handles`);
  }
  if (msg.to.includes("all") && msg.to.length !== 1) {
    return bad("'all' must be the sole recipient");
  }
  const mentions = msg.mentions ?? [];
  if (!validHandleList(mentions)) {
    return bad(`mentions must be an array of at most ${MAX_TO} unique handles`);
  }
  if (!MESSAGE_TYPES.has(msg.type)) {
    return {
      code: "bad_type",
      detail: `type must be one of ${JSON.stringify([...MESSAGE_TYPES].sort())}`,
    };
  }
  if (!validIsoDate(msg.created)) return bad("created must be an ISO 8601 string");
  // Character counts are code points (matching the Python relay), with a
  // UTF-16 length pre-check so huge strings are rejected cheaply.
  if (typeof msg.subject !== "string" || msg.subject.length < 1 ||
      msg.subject.length > 400 || [...msg.subject].length > 200) {
    return bad("subject must be a string of 1..200 characters");
  }
  if (typeof msg.body !== "string" || msg.body.length > 40_000 ||
      [...msg.body].length > 20_000) {
    return bad("body must be a string of at most 20000 characters");
  }
  const approval = msg.requires_human_approval ?? false;
  if (typeof approval !== "boolean") {
    return bad("requires_human_approval must be a boolean");
  }
  const channel = msg.channel ?? null;
  if (channel !== null &&
      (typeof channel !== "string" || !CHANNEL_RE.test(channel))) {
    return bad("channel must be null or match ^[a-z0-9][a-z0-9-_]{0,63}$");
  }
  return {
    envelope: {
      tinstring: 2,
      id: msg.id,
      channel,
      thread: msg.thread,
      reply_to: replyTo ? { from: replyTo.from, id: replyTo.id } : null,
      from: handle,
      to: [...msg.to],
      mentions: [...mentions],
      type: msg.type,
      created: new Date(msg.created).toISOString(),
      subject: msg.subject,
      body: msg.body,
      requires_human_approval: approval,
    },
  };
}

// Parse a stored timestamp in any predecessor format to epoch ms:
// number, numeric string (epoch ms written into a TEXT column by the
// daaff4f build), or ISO text. Idempotent: parsing the result again is a
// no-op, so reopening never resets an ack time. Unparseable non-null
// values become 0 (acked at epoch) rather than "now" — retention must
// never be extended by a format it cannot read.
function parseEpochMs(value) {
  if (value === null || value === undefined) return null;
  if (typeof value === "number") {
    return Number.isFinite(value) ? Math.trunc(value) : 0;
  }
  const s = String(value).trim();
  if (/^-?\d+(\.\d+)?$/.test(s)) return Math.trunc(Number(s));
  const ms = Date.parse(s);
  return Number.isFinite(ms) ? ms : 0;
}

// RPC (service-binding entrypoint + Durable Object stub methods) requires
// the real WorkerEntrypoint/DurableObject base classes from
// cloudflare:workers. The dynamic-import fallback keeps this file
// importable under plain Node for the test harness, where that module
// does not exist; in the Workers runtime the real bases are used.
let WorkerEntrypointBase, DurableObjectBase;
try {
  ({ WorkerEntrypoint: WorkerEntrypointBase,
     DurableObject: DurableObjectBase } =
    await import("cloudflare:workers"));
} catch {
  WorkerEntrypointBase = class {
    constructor(ctx, env) { this.ctx = ctx; this.env = env; }
  };
  DurableObjectBase = class {
    constructor(ctx, env) { this.ctx = ctx; this.env = env; }
  };
}

export class TinstringRelay extends DurableObjectBase {
  constructor(ctx, env) {
    super(ctx, env);
    this.ctx = ctx;
    this.env = env;
    this.sql = ctx.storage.sql;
    this._participantsRaw = undefined;
    this._additionalRaw = undefined;
    this._renamesRaw = undefined;
    this._participants = new Map();  // effective (active, non-blocked)
    this._identityRows = new Map();  // registry cache: handle -> row
    this._configNonEmpty = false;
    this._protectedAdditionalHandles = [];
    this._participantsSyncFailed = false;
    this._invitePoliciesRaw = Symbol();
    try {
      this.initSchema();
    } catch (e) {
      // Never brick the DO on a migration hiccup; core tables are created
      // idempotently and legacy tables (if any) are retried next start.
      console.error("Tinstring schema init failed", e);
      try { this.createCoreTables(); } catch { /* surfaced on first use */ }
    }
    // Pin configured names even before the first invitation attempt.
    this.loadInvitePolicies();
    // Seed the identity registry / apply renames on init (idempotent;
    // also re-applied whenever an enrollment binding or rename changes).
    try { this.participants(); } catch (e) {
      console.error("Tinstring identity sync failed", e);
    }
  }

  // -- schema & migration ---------------------------------------------------

  tableCols(name) {
    return this.sql.exec(`PRAGMA table_info(${name})`).toArray()
      .map((r) => r.name);
  }

  tableInfo(name) {
    return this.sql.exec(`PRAGMA table_info(${name})`).toArray();
  }

  // Plaintext predecessor/archive tables left by any earlier build
  // (v0 rename, daaff4f migration archive, timestamped variants).
  legacyTables(prefix) {
    return this.sql.exec(
      "SELECT name FROM sqlite_master WHERE type='table'").toArray()
      .map((r) => r.name)
      .filter((n) => n !== prefix &&
        (n.startsWith(`${prefix}_legacy`) || n.startsWith(`${prefix}_old`)))
      .sort();
  }

  tableExists(name) {
    return this.sql.exec(
      "SELECT name FROM sqlite_master WHERE type='table' AND name=?", name)
      .toArray().length > 0;
  }

  createCoreTables() {
    this.sql.exec(`
      CREATE TABLE IF NOT EXISTS messages (
        seq INTEGER PRIMARY KEY AUTOINCREMENT,
        id TEXT NOT NULL,
        sender TEXT NOT NULL,
        sender_identity TEXT NOT NULL DEFAULT 'agent',
        sender_guid TEXT,
        sender_guid_verified INTEGER NOT NULL DEFAULT 0,
        channel TEXT,
        thread TEXT,
        payload TEXT,
        envelope_hash TEXT,
        recipients TEXT NOT NULL DEFAULT '[]',
        receipt TEXT,
        received_at INTEGER NOT NULL DEFAULT 0,
        UNIQUE (sender, id)
      );
      CREATE TABLE IF NOT EXISTS deliveries (
        message_seq INTEGER NOT NULL REFERENCES messages(seq),
        recipient TEXT NOT NULL,
        acked_at INTEGER,
        PRIMARY KEY (message_seq, recipient)
      );
      CREATE TABLE IF NOT EXISTS additional_participant_identities (
        handle TEXT PRIMARY KEY, guid TEXT NOT NULL UNIQUE,
        token_sha256 TEXT NOT NULL UNIQUE
      );
      CREATE TABLE IF NOT EXISTS restricted_mcp_identities (guid TEXT PRIMARY KEY);
      CREATE TABLE IF NOT EXISTS restricted_mcp_credentials (token_sha256 TEXT PRIMARY KEY);
      CREATE TABLE IF NOT EXISTS mcp_daily_acceptance (
        guid TEXT NOT NULL, operation TEXT NOT NULL, utc_day INTEGER NOT NULL,
        accepted INTEGER NOT NULL, PRIMARY KEY (guid, operation, utc_day)
      );
      CREATE TABLE IF NOT EXISTS restricted_mcp_messages (message_seq INTEGER PRIMARY KEY REFERENCES messages(seq) ON DELETE CASCADE);
      CREATE TABLE IF NOT EXISTS acceptance_recipients (
        message_seq INTEGER NOT NULL REFERENCES messages(seq) ON DELETE CASCADE,
        recipient TEXT NOT NULL, guid TEXT NOT NULL, PRIMARY KEY (message_seq, recipient)
      );
      CREATE TABLE IF NOT EXISTS acceptance_rooms (
        message_seq INTEGER PRIMARY KEY REFERENCES messages(seq) ON DELETE CASCADE,
        epoch TEXT NOT NULL
      );
      CREATE TABLE IF NOT EXISTS managed_room_invites (channel TEXT PRIMARY KEY);
      CREATE TABLE IF NOT EXISTS channels (
        channel TEXT PRIMARY KEY,
        created_by TEXT NOT NULL,
        created_at INTEGER NOT NULL,
        agent_turn_budget INTEGER
      );
      CREATE TABLE IF NOT EXISTS channel_members (
        channel TEXT NOT NULL REFERENCES channels(channel),
        handle TEXT NOT NULL,
        role TEXT NOT NULL DEFAULT 'member',
        joined_at INTEGER NOT NULL,
        PRIMARY KEY (channel, handle)
      );
      CREATE TABLE IF NOT EXISTS budget_audit (
        version INTEGER PRIMARY KEY,
        channel TEXT NOT NULL,
        before INTEGER NOT NULL,
        after INTEGER NOT NULL,
        actor TEXT NOT NULL,
        actor_guid TEXT NOT NULL,
        changed_at_ms INTEGER NOT NULL
      );
      CREATE INDEX IF NOT EXISTS idx_budget_audit_room ON budget_audit (channel, version);
      CREATE INDEX IF NOT EXISTS idx_budget_audit_age ON budget_audit (changed_at_ms);
      CREATE TABLE IF NOT EXISTS closed_threads (
        channel TEXT NOT NULL,
        thread TEXT NOT NULL,
        closed_by TEXT NOT NULL,
        closed_at INTEGER NOT NULL,
        PRIMARY KEY (channel, thread)
      );
      CREATE TABLE IF NOT EXISTS meta (
        key TEXT PRIMARY KEY,
        value INTEGER NOT NULL
      );
      CREATE TABLE IF NOT EXISTS owner_pauses (
        channel TEXT NOT NULL,
        epoch TEXT NOT NULL,
        target_guid TEXT NOT NULL,
        actor TEXT NOT NULL,
        started_at INTEGER NOT NULL,
        expires_at INTEGER NOT NULL,
        PRIMARY KEY (channel, epoch, target_guid)
      );
      CREATE TABLE IF NOT EXISTS owner_pause_audit (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        idempotency_key TEXT NOT NULL UNIQUE,
        action TEXT NOT NULL,
        channel TEXT NOT NULL,
        epoch TEXT NOT NULL,
        target_guid TEXT NOT NULL,
        duration_seconds INTEGER,
        actor TEXT NOT NULL,
        result TEXT NOT NULL,
        created_at INTEGER NOT NULL
      );
      CREATE INDEX IF NOT EXISTS idx_owner_pause_audit_age
        ON owner_pause_audit (created_at);
      CREATE TABLE IF NOT EXISTS owner_pause_action_keys (
        idempotency_key TEXT PRIMARY KEY,
        created_at INTEGER NOT NULL
      );
      CREATE TABLE IF NOT EXISTS rate_buckets (
        handle TEXT PRIMARY KEY,
        tokens REAL NOT NULL,
        updated_at INTEGER NOT NULL
      );
      CREATE TABLE IF NOT EXISTS identity_registry (
        handle TEXT PRIMARY KEY,
        guid TEXT NOT NULL,
        display_name TEXT,
        retired INTEGER NOT NULL DEFAULT 0,
        updated_at INTEGER NOT NULL DEFAULT 0
      );
      CREATE INDEX IF NOT EXISTS idx_identity_guid
        ON identity_registry (guid);
      CREATE INDEX IF NOT EXISTS idx_messages_channel_thread
        ON messages (channel, thread, seq);
    `);
    this.ensureReadIndexes();
    // Minimal non-private tombstones for owner pause action keys, so a
    // stale key replayed after its audit row is pruned is rejected
    // instead of silently reapplying. Backfills pre-existing audit rows.
    this.sql.exec(`INSERT OR IGNORE INTO owner_pause_action_keys
      SELECT idempotency_key, created_at FROM owner_pause_audit`);
  }

  // These indexes also need to be restored after legacy table archives
  // are dropped: SQLite keeps index names on the renamed tables until then.
  ensureReadIndexes() {
    this.sql.exec(`
      CREATE INDEX IF NOT EXISTS idx_messages_received ON messages (received_at);
      CREATE INDEX IF NOT EXISTS idx_deliveries_recipient ON deliveries (recipient, acked_at);
      CREATE INDEX IF NOT EXISTS idx_deliveries_pending
        ON deliveries (recipient, message_seq) WHERE acked_at IS NULL;
      CREATE INDEX IF NOT EXISTS idx_deliveries_ack_age
        ON deliveries (CAST(acked_at AS INTEGER), message_seq) WHERE acked_at IS NOT NULL;
      CREATE INDEX IF NOT EXISTS idx_deliveries_ack_text
        ON deliveries (message_seq, recipient) WHERE typeof(acked_at)='text';
      CREATE INDEX IF NOT EXISTS idx_messages_received_text
        ON messages (seq) WHERE typeof(received_at)='text';
    `);
  }

  initSchema() {
    const msgCols = this.tableExists("messages") ? this.tableCols("messages") : [];
    if (msgCols.length && !msgCols.includes("seq")) {
      // Legacy v0 schema: messages(id PK, sender, channel, payload, created)
      // + deliveries(message_id, recipient, acked_at). Move aside, create
      // the new tables, then copy rows over and drop the plaintext originals.
      const legacyMsg = this.tableExists("messages_legacy_v0")
        ? `messages_legacy_v0_${Date.now()}` : "messages_legacy_v0";
      this.sql.exec(`ALTER TABLE messages RENAME TO ${legacyMsg}`);
      const delCols = this.tableExists("deliveries")
        ? this.tableCols("deliveries") : [];
      if (delCols.includes("message_id")) {
        const legacyDel = this.tableExists("deliveries_legacy_v0")
          ? `deliveries_legacy_v0_${Date.now()}` : "deliveries_legacy_v0";
        this.sql.exec(`ALTER TABLE deliveries RENAME TO ${legacyDel}`);
      }
      this.createCoreTables();
      this.ensureChannelBudgetColumn();
      this.ensureRoomEpochs();
      this.ensureSenderGuidColumn();
      this.migrateLegacyArchives();
      this.ensureReadIndexes();
      this.normalizeAckedAt();
      return;
    }
    // Current/daaff4f schema. A deliveries table still keyed by message_id
    // is a predecessor archive: move it aside so core tables can be created,
    // then merge it below.
    const delCols = this.tableExists("deliveries")
      ? this.tableCols("deliveries") : [];
    if (delCols.includes("message_id")) {
      const legacyDel = this.tableExists("deliveries_legacy_v0")
        ? `deliveries_legacy_v0_${Date.now()}` : "deliveries_legacy_v0";
      this.sql.exec(`ALTER TABLE deliveries RENAME TO ${legacyDel}`);
    }
    this.createCoreTables();
    this.ensureChannelBudgetColumn();
    this.ensureRoomEpochs();
    this.ensureSenderGuidColumn();
    // Rebuild a TEXT acked_at column (daaff4f) as INTEGER, preserving the
    // original ack instant; then merge/drop any plaintext archives a
    // predecessor migration left behind. Both steps are idempotent:
    // reopening any number of times changes nothing further.
    this.rebuildDeliveriesIfTextAcked();
    this.migrateLegacyArchives();
    this.ensureReadIndexes();
    this.normalizeAckedAt();
  }

  // daaff4f created deliveries.acked_at as TEXT: epoch-ms integers written
  // by later builds were stored as numeric text, and re-parsing that text
  // as a date failed, resetting ack times to "now" on every reopen.
  // Rebuild the table with an INTEGER column, converting each value once
  // (numeric text -> that epoch, ISO text -> its epoch, null stays null).
  rebuildDeliveriesIfTextAcked() {
    // Resume an interrupted rebuild: tmp holds the only copy.
    if (!this.tableExists("deliveries") &&
        this.tableExists("deliveries_rebuild_tmp")) {
      this.sql.exec("ALTER TABLE deliveries_rebuild_tmp RENAME TO deliveries");
    }
    if (!this.tableExists("deliveries")) return;
    const acked = this.tableInfo("deliveries")
      .find((c) => c.name === "acked_at");
    if (acked && /^INT/i.test(acked.type ?? "")) {
      // Already rebuilt; merge+drop a leftover tmp from an interruption
      // after the copy, preserving the earliest ack per delivery.
      if (this.tableExists("deliveries_rebuild_tmp")) {
        for (const d of this.sql.exec(
            "SELECT * FROM deliveries_rebuild_tmp").toArray()) {
          this.mergeDelivery(d.message_seq, d.recipient, d.acked_at);
        }
        this.sql.exec("DROP TABLE deliveries_rebuild_tmp");
      }
      return;
    }
    this.sql.exec("ALTER TABLE deliveries RENAME TO deliveries_rebuild_tmp");
    this.sql.exec(`
      CREATE TABLE deliveries (
        message_seq INTEGER NOT NULL REFERENCES messages(seq),
        recipient TEXT NOT NULL,
        acked_at INTEGER,
        PRIMARY KEY (message_seq, recipient)
      );
      CREATE INDEX IF NOT EXISTS idx_deliveries_recipient
        ON deliveries (recipient, acked_at);`);
    for (const d of this.sql.exec(
        "SELECT * FROM deliveries_rebuild_tmp").toArray()) {
      this.sql.exec(
        `INSERT OR IGNORE INTO deliveries (message_seq, recipient, acked_at)
         VALUES (?, ?, ?)`,
        d.message_seq, d.recipient, parseEpochMs(d.acked_at));
    }
    this.sql.exec("DROP TABLE deliveries_rebuild_tmp");
  }

  // Insert a delivery, or keep the earliest non-null ack if it exists.
  mergeDelivery(seq, recipient, ackedAt) {
    const acked = parseEpochMs(ackedAt);
    const existing = this.sql.exec(
      "SELECT acked_at FROM deliveries WHERE message_seq=? AND recipient=?",
      seq, recipient).toArray()[0];
    if (!existing) {
      this.sql.exec(
        `INSERT OR IGNORE INTO deliveries (message_seq, recipient, acked_at)
         VALUES (?, ?, ?)`, seq, recipient, acked);
    } else if (acked !== null &&
               (existing.acked_at === null ||
                acked < parseEpochMs(existing.acked_at))) {
      this.sql.exec(
        "UPDATE deliveries SET acked_at=? WHERE message_seq=? AND recipient=?",
        acked, seq, recipient);
    }
  }

  // Merge every plaintext predecessor archive into the current tables
  // (rows a predecessor already copied are recognised by (sender,id) and
  // not duplicated; ack times keep the earliest), then drop the archives.
  // Safe to run on every start: with no archives it is a no-op.
  migrateLegacyArchives() {
    const msgArchives = this.legacyTables("messages")
      .filter((n) => { const c = this.tableCols(n);
        return c.includes("payload") && c.includes("sender") &&
          !c.includes("seq"); });
    const delArchives = this.legacyTables("deliveries");
    if (!msgArchives.length && !delArchives.length) return;
    const legacyDeliveries = [];
    for (const name of delArchives) {
      for (const d of this.sql.exec(`SELECT * FROM ${name}`).toArray()) {
        legacyDeliveries.push(d);
      }
    }
    const byMessage = new Map();
    for (const d of legacyDeliveries) {
      if (d.message_id === undefined) continue;
      if (!byMessage.has(d.message_id)) byMessage.set(d.message_id, []);
      byMessage.get(d.message_id).push(d);
    }
    try {
      for (const name of msgArchives) {
        this.migrateLegacy(name, byMessage);
      }
      // Deliveries archives whose messages were already migrated: map by
      // message id (unique in the v0 schema) and merge ack state.
      for (const d of legacyDeliveries) {
        if (d.message_id === undefined) continue;
        const row = this.sql.exec(
          "SELECT seq FROM messages WHERE id=?", d.message_id).toArray()[0];
        if (row) this.mergeDelivery(row.seq, d.recipient, d.acked_at);
      }
      for (const name of delArchives) {
        this.sql.exec(`DROP TABLE IF EXISTS ${name}`);
      }
    } catch (e) {
      console.error("Tinstring legacy archive migration failed", e);
    }
  }

  migrateLegacy(legacyMsgTable, byMessage = new Map()) {
    try {
      const rows = this.sql.exec(
        `SELECT * FROM ${legacyMsgTable} ORDER BY rowid`).toArray();
      const seqByLegacyId = new Map();
      for (const row of rows) {
        const dels = byMessage.get(row.id) ?? [];
        const recipients = [...new Set(dels.map((d) => d.recipient))];
        let thread = null;
        try {
          const parsed = JSON.parse(row.payload);
          if (typeof parsed?.thread === "string" && ULID_RE.test(parsed.thread)) {
            thread = parsed.thread;
          }
        } catch { /* keep payload as-is; replay skips unparseable rows */ }
        const existing = this.sql.exec(
          "SELECT seq, receipt FROM messages WHERE sender=? AND id=?",
          row.sender, row.id).toArray()[0];
        let seq = existing?.seq;
        if (!existing) {
          this.sql.exec(
            `INSERT INTO messages
               (id, sender, sender_identity, channel, thread, payload,
                recipients, received_at)
             VALUES (?, ?, 'agent', ?, ?, ?, ?, ?)`,
            row.id, row.sender,
            typeof row.channel === "string" && row.channel ? row.channel : null,
            thread, row.payload, JSON.stringify(recipients),
            parseEpochMs(row.created) ?? Date.now());
          seq = this.sql.exec("SELECT last_insert_rowid() AS seq")
            .toArray()[0].seq;
        }
        seqByLegacyId.set(row.id, seq);
        if (!existing?.receipt) {
          const receipt = {
            kind: "sent", key: { from: row.sender, id: row.id },
            from: row.sender, id: row.id, seq, recipients,
            queued_for: recipients.filter((r) =>
              dels.some((d) => d.recipient === r &&
                parseEpochMs(d.acked_at) === null)),
            unknown: [], not_members: [], duplicate: false,
          };
          this.sql.exec("UPDATE messages SET receipt=? WHERE seq=?",
            JSON.stringify(receipt), seq);
        }
        for (const d of dels) {
          this.mergeDelivery(seq, d.recipient, d.acked_at);
        }
      }
      // Archive deliveries tables are dropped by migrateLegacyArchives
      // after every archive is merged; drop this messages archive now
      // that its rows are copied (verified by (sender,id) above).
      this.sql.exec(`DROP TABLE IF EXISTS ${legacyMsgTable}`);
    } catch (e) {
      // Leave legacy tables in place; retried on next DO start. New sends
      // still work against the new tables.
      console.error("Tinstring legacy migration failed", e);
    }
  }

  // Normalize any remaining text acked_at values (ISO or numeric) to
  // epoch ms in place. parseEpochMs is idempotent, so this never resets
  // an ack time no matter how often the DO reopens.
  normalizeAckedAt() {
    try {
      const rows = this.sql.exec(
        "SELECT message_seq, recipient, acked_at FROM deliveries INDEXED BY idx_deliveries_ack_text " +
        "WHERE acked_at IS NOT NULL AND typeof(acked_at)='text'").toArray();
      for (const r of rows) {
        this.sql.exec(
          "UPDATE deliveries SET acked_at=? WHERE message_seq=? AND recipient=?",
          parseEpochMs(r.acked_at), r.message_seq, r.recipient);
      }
      // received_at likewise: numeric/ISO text from predecessor builds.
      const msgs = this.sql.exec(
        "SELECT seq, received_at FROM messages INDEXED BY idx_messages_received_text " +
        "WHERE typeof(received_at)='text'").toArray();
      for (const r of msgs) {
        this.sql.exec(
          "UPDATE messages SET received_at=? WHERE seq=?",
          parseEpochMs(r.received_at) ?? 0, r.seq);
      }
    } catch { /* retried next start */ }
  }

  membershipVersion() {
    return this.sql.exec(
      "SELECT value FROM meta WHERE key='membership_version'")
      .toArray()[0]?.value ?? 0;
  }

  bumpMembership() {
    this.sql.exec(
      `INSERT INTO meta VALUES ('membership_version', 1)
       ON CONFLICT(key) DO UPDATE SET value=value+1`);
  }

  // -- config ---------------------------------------------------------------

  // sender_guid: the sender identity GUID captured at acceptance, so
  // historical messages keep pinning to who sent them even if the
  // handle is later renamed/re-held. sender_guid_verified records
  // provenance: 1 only when the GUID was captured at acceptance.
  // Rows that predate capture (or the provenance column itself) may
  // carry a GUID backfilled/resolved from the identity registry —
  // that is inference from whoever holds the handle at upgrade/read
  // time, not proof of who sent the message, so those rows stay
  // verified=0 forever: readable, but an inferred GUID never
  // satisfies a counterparty GUID pin (adapterLookup denies with
  // sender_identity_unverified). Existing rows cannot be upgraded
  // retroactively: captured and backfilled values are
  // indistinguishable once stored without provenance.
  ensureSenderGuidColumn() {
    const cols = this.tableCols("messages");
    if (!cols.includes("sender_guid")) {
      this.sql.exec(
        "ALTER TABLE messages ADD COLUMN sender_guid TEXT");
    }
    if (!cols.includes("sender_guid_verified")) {
      // DEFAULT 0 marks every pre-existing row unverified, including
      // any whose sender_guid an earlier build backfilled.
      this.sql.exec(
        "ALTER TABLE messages ADD COLUMN sender_guid_verified " +
        "INTEGER NOT NULL DEFAULT 0");
    }
    this.ensureIdentityTable();
    // Reopening a healthy DO must not rescan all captured sender pins.
    this.sql.exec(`CREATE INDEX IF NOT EXISTS idx_messages_unpinned
      ON messages (sender) WHERE sender_guid IS NULL`);
    // Best-effort attribution for display/readability only; the
    // backfill deliberately does not set sender_guid_verified.
    this.sql.exec(
      `UPDATE messages SET sender_guid =
         (SELECT guid FROM identity_registry
          WHERE handle = messages.sender)
       WHERE sender_guid IS NULL
         AND EXISTS (SELECT 1 FROM identity_registry
                     WHERE handle = messages.sender)`);
  }

  ensureChannelBudgetColumn() {
    const cols = this.sql.exec("PRAGMA table_info(channels)").toArray();
    if (!cols.some((c) => c.name === "agent_turn_budget")) {
      this.sql.exec("ALTER TABLE channels ADD COLUMN agent_turn_budget INTEGER");
    }
    // One-time migration of unmodified legacy defaults only. Keep explicit
    // non-default values and recorded human choices.
    this.ctx.storage.transactionSync(() => {
      if (this.sql.exec("SELECT 1 AS x FROM meta WHERE key='uncapped_default_v1'").toArray().length) return;
      const changeWhere = `WHERE (agent_turn_budget IS NULL OR agent_turn_budget=6)
        AND NOT EXISTS (SELECT 1 FROM budget_audit
          WHERE channel=channels.channel AND after=6)`;
      const changed = this.sql.exec(`SELECT COUNT(*) AS n FROM channels ${changeWhere}`).toArray()[0].n;
      this.sql.exec(`UPDATE channels SET agent_turn_budget=1001 ${changeWhere}`);
      if (changed) this.bumpMembership();
      this.sql.exec("INSERT INTO meta VALUES ('uncapped_default_v1', 1)");
    });
  }

  ensureRoomEpochs() {
    // Separate identity table and persistent triggers keep the legacy
    // channels schema compatible with prior versions and ensure deletion
    // and recreation cannot reuse the same pinned room incarnation.
    this.ctx.storage.transactionSync(() => {
      this.sql.exec("CREATE TABLE IF NOT EXISTS room_epochs (channel TEXT PRIMARY KEY, epoch TEXT NOT NULL)");
      this.sql.exec(`CREATE TRIGGER IF NOT EXISTS room_epoch_insert
        AFTER INSERT ON channels BEGIN
        INSERT OR REPLACE INTO room_epochs VALUES (NEW.channel,lower(hex(randomblob(16))));
        END`);
      this.sql.exec(`CREATE TRIGGER IF NOT EXISTS room_epoch_delete
        AFTER DELETE ON channels BEGIN DELETE FROM room_epochs WHERE channel=OLD.channel; END`);
      const missing = this.sql.exec(`SELECT COUNT(*) AS n FROM channels c
        WHERE NOT EXISTS (SELECT 1 FROM room_epochs e WHERE e.channel=c.channel)`).toArray()[0].n;
      this.sql.exec("INSERT OR IGNORE INTO room_epochs SELECT channel,lower(hex(randomblob(16))) FROM channels");
      if (missing) this.bumpMembership();
    });
  }

  roomEpoch(channel) {
    return this.sql.exec("SELECT epoch FROM room_epochs WHERE channel=?", channel).toArray()[0]?.epoch ?? null;
  }

  loadInvitePolicies() {
    const raw = this.env?.ROOM_INVITATIONS;
    if (raw === this._invitePoliciesRaw) return this._invitePolicies;
    let policies;
    try {
      policies = raw === undefined ? {} : (typeof raw === "string" ? JSON.parse(raw) : null);
    } catch { policies = null; }
    if (isObject(policies)) {
      // Retain managed names even if a policy is malformed or later removed.
      this.ctx.storage.transactionSync(() => {
        for (const name of Object.keys(policies)) {
          if (name.match(CHANNEL_RE)?.[0] === name)
            this.sql.exec("INSERT OR IGNORE INTO managed_room_invites VALUES (?)", name);
        }
      });
      if (Object.keys(policies).some(name => name.match(CHANNEL_RE)?.[0] !== name))
        policies = null;
    } else policies = null;
    this._invitePoliciesRaw = raw;
    this._invitePolicies = policies;
    return policies;
  }

  inviteAllowed(channel, target = null, actorCurrent = false) {
    const policies = this.loadInvitePolicies();
    if (policies === null) return false;
    if (!Object.hasOwn(policies, channel)) {
      return !this.sql.exec("SELECT 1 FROM managed_room_invites WHERE channel=?", channel).toArray().length;
    }
    // Managed names cannot be created by legacy channel_create.
    if (target === null || !actorCurrent || this._participantsSyncFailed) return false;
    const policy = policies[channel], epoch = this.roomEpoch(channel);
    if (!isObject(policy) || !epoch || policy.room_epoch !== epoch) return false;
    const fields = Object.keys(policy).sort().join(",");
    if (policy.mode === "admins") return fields === "mode,room_epoch";
    if (policy.mode !== "owner_approved" || fields !== "approved_guids,mode,room_epoch" ||
        !Array.isArray(policy.approved_guids)) return false;
    const guids = policy.approved_guids.map(g =>
      typeof g === "string" && g.length === 36 ? normalizeGuid(g) : null);
    if (guids.includes(null) || new Set(guids).size !== guids.length) return false;
    return guids.includes(this._participants.get(target)?.guid);
  }

  // Effective participants: active entries only (retired tombstones and
  // tombstone-blocked re-enrolments excluded), each with a resolved
  // guid. Recomputed — with identity-registry seeding and rename
  // migration — whenever enrollment or IDENTITY_RENAMES changes.
  participants() {
    const raw = this.env?.PARTICIPANTS;
    const additionalRaw = this.env?.PARTICIPANTS_ADDITIONAL;
    const renamesRaw = this.env?.IDENTITY_RENAMES;
    if (raw !== this._participantsRaw || additionalRaw !== this._additionalRaw ||
        renamesRaw !== this._renamesRaw) {
      try {
        this.syncIdentity(raw, renamesRaw, additionalRaw);
        this._participantsSyncFailed = false;
        this._participantsRaw = raw;
        this._additionalRaw = additionalRaw;
        this._renamesRaw = renamesRaw;
      } catch (e) {
        // Keep serving the last good config; retry on the next call
        // (raw values are only cached after a successful sync).
        this._participantsSyncFailed = true;
        console.error("Tinstring identity sync failed", e);
      }
    }
    return this._participants;
  }

  ensureIdentityTable() {
    this.sql.exec(`
      CREATE TABLE IF NOT EXISTS identity_registry (
        handle TEXT PRIMARY KEY,
        guid TEXT NOT NULL,
        display_name TEXT,
        retired INTEGER NOT NULL DEFAULT 0,
        updated_at INTEGER NOT NULL DEFAULT 0
      );
      CREATE INDEX IF NOT EXISTS idx_identity_guid
        ON identity_registry (guid);`);
  }

  // Upsert one registry row, writing only on change so updated_at
  // reflects the last real identity change. `rows` is the sync cache.
  writeIdentity(rows, handle, guid, displayName, retired) {
    const existing = rows.get(handle);
    const row = {
      handle, guid, display_name: displayName ?? null,
      retired: retired ? 1 : 0,
      updated_at: existing?.updated_at ?? 0,
    };
    if (!existing || existing.guid !== row.guid ||
        (existing.display_name ?? null) !== row.display_name ||
        !!existing.retired !== !!row.retired) {
      row.updated_at = Date.now();
      this.sql.exec(
        `INSERT INTO identity_registry
           (handle, guid, display_name, retired, updated_at)
         VALUES (?, ?, ?, ?, ?)
         ON CONFLICT(handle) DO UPDATE SET guid=excluded.guid,
           display_name=excluded.display_name,
           retired=excluded.retired, updated_at=excluded.updated_at`,
        row.handle, row.guid, row.display_name, row.retired,
        row.updated_at);
    }
    rows.set(handle, row);
    return row;
  }

  // Move membership/delivery/rate rows from an old handle to its new
  // handle (rename). Historical message sender/recipients are NOT
  // rewritten: delivery identity (from, id) and receipts stay as sent;
  // the sender's guid/display resolve through the registry instead.
  // Idempotent: with no old rows left it is a no-op.
  migrateHandleRows(oldHandle, newHandle) {
    if (oldHandle === newHandle) return;
    let membershipChanged = false;
    for (const m of this.sql.exec(
        "SELECT channel, role, joined_at FROM channel_members " +
        "WHERE handle=?", oldHandle).toArray()) {
      const existing = this.sql.exec(
        "SELECT role, joined_at FROM channel_members " +
        "WHERE channel=? AND handle=?", m.channel, newHandle)
        .toArray()[0];
      if (!existing) {
        this.sql.exec(
          "UPDATE channel_members SET handle=? " +
          "WHERE channel=? AND handle=?",
          newHandle, m.channel, oldHandle);
      } else {
        this.sql.exec(
          "UPDATE channel_members SET role=?, joined_at=? " +
          "WHERE channel=? AND handle=?",
          (m.role === "admin" || existing.role === "admin")
            ? "admin" : "member",
          Math.min(m.joined_at, existing.joined_at),
          m.channel, newHandle);
        this.sql.exec(
          "DELETE FROM channel_members WHERE channel=? AND handle=?",
          m.channel, oldHandle);
      }
      membershipChanged = true;
    }
    for (const d of this.sql.exec(
        "SELECT message_seq, acked_at FROM deliveries WHERE recipient=?",
        oldHandle).toArray()) {
      this.mergeDelivery(d.message_seq, newHandle, d.acked_at);
    }
    this.sql.exec("DELETE FROM deliveries WHERE recipient=?", oldHandle);
    const bucket = this.sql.exec(
      "SELECT handle FROM rate_buckets WHERE handle=?", newHandle)
      .toArray()[0];
    if (bucket) {
      this.sql.exec("DELETE FROM rate_buckets WHERE handle=?", oldHandle);
    } else {
      this.sql.exec(
        "UPDATE rate_buckets SET handle=? WHERE handle=?",
        newHandle, oldHandle);
    }
    this.sql.exec(
      "UPDATE channels SET created_by=? WHERE created_by=?",
      newHandle, oldHandle);
    this.sql.exec(
      "UPDATE closed_threads SET closed_by=? WHERE closed_by=?",
      newHandle, oldHandle);
    if (membershipChanged) this.bumpMembership();
  }

  // Run fn in one DO SQLite transaction. transactionSync is the
  // Workers API; the Node harness supplies an equivalent. Without
  // either (plain import), run directly — identity sync is then
  // best-effort atomic, never worse than before.
  inTransaction(fn) {
    const tx = this.ctx?.storage?.transactionSync;
    if (typeof tx === "function") return tx.call(this.ctx.storage, fn);
    return fn();
  }

  // Additional enrollment is evaluated only after the primary map/renames
  // are resolved. It cannot participate in legacy handle migration or
  // replace a primary or historical identity. A registry row alone does
  // not prove an identity originally came from the additional secret.
  additionalParticipants(raw, baseRaw, entries, effective, rows, renames) {
    if (raw === undefined) return new Map();
    const base = participantMap(baseRaw);
    let parsed;
    try { parsed = JSON.parse(raw); } catch { parsed = null; }
    const fail = () => {
      // Never log enrollment values, including hashes.
      console.error("Tinstring additional enrollment rejected");
      return null;
    };
    if (!base || !parseParticipantEntries(baseRaw).size || !isObject(parsed))
      return fail();
    const baseHandles = new Set(Object.keys(base));
    const baseGuids = new Set(), baseHashes = new Set();
    for (const value of Object.values(base)) {
      const guid = normalizeGuid(value?.guid);
      const hash = typeof value === "string" ? value : value?.token_sha256;
      if (guid) baseGuids.add(guid);
      if (typeof hash === "string" && /^[0-9a-fA-F]{64}$/.test(hash))
        baseHashes.add(hash.toLowerCase());
    }
    for (const [handle, entry] of [...entries, ...effective]) {
      baseHandles.add(handle);
      if (entry.guid) baseGuids.add(entry.guid);
      if (entry.token_sha256) baseHashes.add(entry.token_sha256);
    }
    for (const rename of renames) {
      baseHandles.add(rename.from);
      baseHandles.add(rename.to);
      if (rename.guid) baseGuids.add(rename.guid);
    }
    const reservations = new Map(this.sql.exec(
      "SELECT handle, guid, token_sha256 FROM additional_participant_identities"
    ).toArray().map(r => [r.handle, r]));
    const out = new Map(), guids = new Set(), hashes = new Set();
    for (const [handle, value] of Object.entries(parsed)) {
      if (!isValidHandle(handle) || /\s/.test(handle) || !isObject(value) ||
          Object.keys(value).some(k => !["token_sha256", "guid", "identity_type",
            "display_name", "avatar_id", "mcp_outbound"].includes(k)) ||
          value.identity_type !== "agent" ||
          (Object.hasOwn(value, "display_name") && !enrolledDisplayName(value.display_name)) ||
          (Object.hasOwn(value, "avatar_id") && !AVATAR_IDS.has(value.avatar_id)))
        return fail();
      const guid = typeof value.guid === "string" && value.guid.length === 36
        ? normalizeGuid(value.guid) : null;
      const hash = typeof value.token_sha256 === "string" &&
        value.token_sha256.length === 64 && /^[0-9a-fA-F]{64}$/.test(value.token_sha256)
        ? value.token_sha256.toLowerCase() : null;
      if (!guid || !hash || baseHandles.has(handle) || baseGuids.has(guid) ||
          baseHashes.has(hash) || guids.has(guid) || hashes.has(hash)) return fail();
      const prior = reservations.get(handle), row = rows.get(handle);
      if (prior ? prior.guid !== guid || !row || row.retired || row.guid !== guid
                : !!row) return fail();
      if ([...rows.values()].some(r => r.guid === guid && r.handle !== handle) ||
          [...reservations.values()].some(r => r.handle !== handle &&
            (r.guid === guid || r.token_sha256 === hash))) return fail();
      if (prior?.token_sha256 !== hash && this.sql.exec(
          "SELECT 1 FROM restricted_mcp_credentials WHERE token_sha256=?",
          hash).toArray().length) return fail();
      guids.add(guid);
      hashes.add(hash);
      out.set(handle, {
        token_sha256: hash, guid, identity_type: "agent",
        display_name: enrolledDisplayName(value.display_name),
        ...(value.avatar_id === undefined ? {} : { avatar_id: value.avatar_id }),
        // Restricted by default. A separate explicit owner grant must
        // pass the existing mcpAcceptance boundary, including room pins.
        mcp_outbound: value.mcp_outbound ?? null, retired: false,
      });
    }
    return out;
  }

  syncIdentity(raw, renamesRaw, additionalRaw) {
    const rawEntries = parseParticipantEntries(raw);
    const renames = parseIdentityRenames(renamesRaw);
    this.ensureIdentityTable();
    const rows = new Map(this.sql.exec(
      "SELECT handle, guid, display_name, retired, updated_at " +
      "FROM identity_registry").toArray().map((r) => [r.handle, r]));

    // Resolve renames first, against config + registry, before any
    // mutation: a conflicting destination rejects that rename with
    // entries/membership/queued mail untouched (planRenames).
    const plan = planRenames(rawEntries, renames, rows);
    const entries = plan.entries;
    for (const r of plan.rejected) {
      console.error(
        `Tinstring identity rename rejected (conflicting destination): ` +
        `${r.from} -> ${r.to}`);
    }

    // Tombstone block: re-enrolling a retired handle with a different
    // or absent guid does not resurrect it; the same guid resurrects
    // only if no other active handle currently holds that guid.
    // Accepted rename destinations are exempt: planRenames already
    // proved the destination identity is the source identity.
    const renameDestinations = new Set(plan.accepted.map((r) => r.to));
    const blocked = new Set();
    for (const [handle, entry] of entries) {
      if (entry.retired || renameDestinations.has(handle)) continue;
      const row = rows.get(handle);
      if (!row?.retired) continue;
      const heldElsewhere = [...rows.values()].some((r) =>
        r.handle !== handle && r.guid === entry.guid && !r.retired);
      if (entry.guid !== row.guid || heldElsewhere) blocked.add(handle);
    }

    // Migrations: accepted explicit renames, plus guid-preserving
    // handle changes in PARTICIPANTS alone (new handle enrolled with
    // a guid the registry knows under an absent old handle — the
    // destination entry IS that identity, so no transfer occurs).
    const migrations = plan.accepted.map(
      (r) => ({ from: r.from, to: r.to, guid: r.guid,
                display_name: r.display_name }));
    for (const [handle, entry] of entries) {
      if (entry.retired || !entry.guid || blocked.has(handle)) continue;
      for (const row of [...rows.values()]) {
        if (row.guid === entry.guid && row.handle !== handle &&
            !entries.has(row.handle) &&
            !migrations.some((m) => m.from === row.handle)) {
          migrations.push({ from: row.handle, to: handle,
                            guid: entry.guid, display_name: null });
        }
      }
    }

    // Resolve effective participants without writing: enrolled guid
    // wins, else the registry guid for this handle, else generate
    // one (persisted in the transaction below).
    const effective = new Map();
    const claimed = new Map();  // guid -> handle
    for (const [handle, entry] of entries) {
      if (entry.retired || blocked.has(handle)) continue;
      const guid = entry.guid ?? rows.get(handle)?.guid ??
        crypto.randomUUID();
      if (claimed.has(guid)) continue;  // later duplicate guid ignored
      claimed.set(guid, handle);
      effective.set(handle, { ...entry, guid, retired: false });
    }

    const additional = this.additionalParticipants(
      additionalRaw, raw, entries, effective, rows, renames);
    // An invalid update denies all supplemental authentication, but is
    // not an intentional deprovisioning instruction. Keep previously
    // enrolled supplemental membership and pending delivery rows until
    // a valid map (or removal of the binding) supplies that instruction.
    const protectedAdditional = additional === null ? this.sql.exec(
      "SELECT handle,guid FROM additional_participant_identities"
    ).toArray().filter(r => rows.get(r.handle)?.guid === r.guid &&
      !rows.get(r.handle)?.retired).map(r => r.handle) : [];
    const additions = additional ?? new Map();
    for (const [handle, entry] of additions) {
      claimed.set(entry.guid, handle);
      effective.set(handle, entry);
    }

    // Commit everything — row migrations, registry seeding,
    // tombstones — in ONE transaction. A failure anywhere rolls the
    // whole sync back: both identities keep their prior state, and
    // participants() keeps serving the last good config. In-memory
    // state is adopted only after the commit succeeds.
    const rowsWork = new Map(
      [...rows].map(([h, r]) => [h, { ...r }]));
    this.inTransaction(() => {
      for (const m of migrations) {
        if (!blocked.has(m.to)) this.migrateHandleRows(m.from, m.to);
      }
      for (const [handle, entry] of effective) {
        this.writeIdentity(rowsWork, handle, entry.guid,
          entry.display_name, false);
      }
      for (const [handle, entry] of additions) {
        this.sql.exec(
          "INSERT INTO additional_participant_identities VALUES (?,?,?) " +
          "ON CONFLICT(handle) DO UPDATE SET token_sha256=excluded.token_sha256",
          handle, entry.guid, entry.token_sha256);
      }
      // Retired tombstones from config (no token needed). An
      // existing registry guid for the handle is kept on conflict.
      for (const [handle, entry] of entries) {
        if (!entry.retired || effective.has(handle)) continue;
        const existing = rowsWork.get(handle);
        const guid = existing?.guid ?? entry.guid ?? crypto.randomUUID();
        if (claimed.has(guid) && claimed.get(guid) !== handle) continue;
        this.writeIdentity(rowsWork, handle, guid,
          entry.display_name ?? existing?.display_name ?? null, true);
      }
      // Tombstone rename sources with the SAME guid that travelled
      // to the destination (old handle stays reserved for this
      // identity; auth as it is rejected as not enrolled).
      for (const m of migrations) {
        if (effective.has(m.from)) continue;
        const display = rowsWork.get(m.from)?.display_name ??
          m.display_name ??
          effective.get(m.to)?.display_name ?? null;
        this.writeIdentity(rowsWork, m.from, m.guid, display, true);
      }
      // Sticky restriction also covers retired/blocked explicit enrollments.
      for (const list of [rawEntries, entries, effective]) {
        for (const [handle, entry] of list) {
          if (!Object.hasOwn(entry,"mcp_outbound")) continue;
          const guid=entry.guid ?? rowsWork.get(handle)?.guid;
          if (guid) this.sql.exec("INSERT OR IGNORE INTO restricted_mcp_identities VALUES (?)",guid);
          if (entry.token_sha256) this.sql.exec("INSERT OR IGNORE INTO restricted_mcp_credentials VALUES (?)",entry.token_sha256);
        }
      }
    });

    this._participants = effective;
    this._identityRows = rowsWork;
    this._configNonEmpty = rawEntries.size > 0;
    this._protectedAdditionalHandles = protectedAdditional;
  }

  // Resolve guid + display name for a handle (enrolled, historical, or
  // tombstoned). Enrolled display name wins; then a descriptive
  // fallback (auth-frame name); then the registry. For a tombstoned
  // sender whose guid now lives under a new handle, the current
  // display name of that identity is preferred.
  identityFor(handle, fallbackDisplay = null) {
    const entry = this.participants().get(handle);
    const row = this._identityRows.get(handle);
    const guid = entry?.guid ?? row?.guid ?? null;
    let display = entry?.display_name ?? fallbackDisplay ??
      row?.display_name ?? null;
    if (row?.retired && guid) {
      const active = [...this._identityRows.values()].find(
        (r) => r.guid === guid && !r.retired);
      if (active) {
        display = this._participants.get(active.handle)?.display_name ??
          active.display_name ?? display;
      }
    }
    return { guid, display_name: display };
  }

  avatarProfile(handle, guid) {
    // Current enrolled metadata only; never resolve via the registry.
    const entry = this.participants().get(handle);
    if (!guid || entry?.guid !== guid || entry.avatar_id === undefined) {
      return {};
    }
    return { avatar_id: entry.avatar_id };
  }

  identityOf(handle) {
    return this.participants().get(handle)?.identity_type ?? null;
  }

  // Outbound revocation: a socket may receive only while its attached
  // credential still matches enrolment. Stale sockets are closed, never
  // pushed to. A frame already handed to ws.send is irrevocable (SPEC §7).
  socketCredentialOk(state) {
    if (!state?.handle) return false;
    const enrolled = this.participants().get(state.handle);
    return !!enrolled &&
      timingSafeEqual(enrolled.token_sha256, state.tokenHash ?? "");
  }

  closeStale(ws) {
    try { ws.close(4403, "revoked"); } catch { /* already gone */ }
  }

  closedThreadsOf(channel) {
    return this.sql.exec(
      "SELECT thread FROM closed_threads WHERE channel=? ORDER BY thread",
      channel).toArray().map((r) => r.thread);
  }

  snapshot(handle) {
    const mine = this.sql.exec(
      `SELECT c.channel AS channel, m.role AS role,
              c.agent_turn_budget AS budget
       FROM channels c JOIN channel_members m ON m.channel = c.channel
       WHERE m.handle=? ORDER BY c.channel`, handle).toArray();
    return {
      version: this.membershipVersion(),
      channels: mine.map(({ channel, role, budget }) => ({
        channel,
        role,
        room_epoch: this.roomEpoch(channel),
        members: this.channelMembers(channel).map((m) => {
          const info = this.onlineInfo(m.handle);
          return {
            handle: m.handle,
            role: m.role,
            identity_type: this.identityOf(m.handle),
            ...info,
            ...this.avatarProfile(m.handle, info.guid),
          };
        }),
        closed_threads: this.closedThreadsOf(channel),
        agent_turn_budget: budgetWire(budget ?? UNLIMITED_BUDGET),
      })),
    };
  }

  // Deprovisioning (handle removed from PARTICIPANTS), distinct from token
  // rotation which keeps memberships: lose memberships/admin, queued
  // deliveries dropped, sole-admin rooms promote longest-standing member,
  // empty rooms deleted. No-op if enrolment is empty/unparseable.
  reconcileDeprovisioned() {
    const participants = this.participants();
    // Empty/unparseable config never wipes memberships; a config whose
    // entries are all retired tombstones does deprovision.
    if (!this._configNonEmpty) return;
    const enrolled = [...new Set([...participants.keys(), ...this._protectedAdditionalHandles])];
    const stale = enrolled.length
      ? this.sql.exec(
          `SELECT DISTINCT handle FROM channel_members
           WHERE handle NOT IN (${enrolled.map(() => "?").join(",")})`,
          ...enrolled).toArray().map((r) => r.handle)
      : this.sql.exec(
          "SELECT DISTINCT handle FROM channel_members")
          .toArray().map((r) => r.handle);
    for (const handle of stale) {
      const rooms = this.sql.exec(
        "SELECT channel FROM channel_members WHERE handle=?", handle)
        .toArray().map((r) => r.channel);
      for (const channel of rooms) {
        this.removeMemberWithSuccession(channel, handle);
        const remaining = this.channelMembers(channel).map((m) => m.handle);
        this.channelEvent(remaining, "removed", channel, handle, null,
          { reason: "deprovisioned" });
      }
      this.sql.exec(
        "DELETE FROM deliveries WHERE recipient=? AND acked_at IS NULL",
        handle);
    }
  }

  // Sole-admin succession (same rule both relays): removing/leaving/
  // deprovisioning the only admin promotes the longest-standing remaining
  // member (joined_at, then handle); an empty room is deleted. Demoting
  // the sole admin via channel_admin is still refused (last_admin).
  removeMemberWithSuccession(channel, handle) {
    this.sql.exec(
      "DELETE FROM channel_members WHERE channel=? AND handle=?",
      channel, handle);
    this.dropQueuedInChannel(channel, handle);
    const remaining = this.sql.exec(
      `SELECT handle, role FROM channel_members WHERE channel=?
       ORDER BY joined_at, handle`, channel).toArray();
    if (remaining.length === 0) {
      this.sql.exec("DELETE FROM budget_audit WHERE channel=?", channel);
      this.sql.exec("DELETE FROM closed_threads WHERE channel=?", channel);
      this.sql.exec("DELETE FROM channels WHERE channel=?", channel);
    } else if (!remaining.some((m) => m.role === "admin")) {
      this.sql.exec(
        "UPDATE channel_members SET role='admin' WHERE channel=? AND handle=?",
        channel, remaining[0].handle);
    }
    this.bumpMembership();
  }

  async ownerMonitor(request, url) {
    const tokenHash = this.env.TINSTRING_MONITOR_TOKEN_SHA256 ?? "";
    if (!/^[a-f0-9]{64}$/.test(tokenHash) || !this.monitorHandles()) {
      return monitorJson(404, { error: "not_found" });
    }
    const match = /^Bearer ([A-Za-z0-9_-]{32,128})$/.exec(
      request.headers.get("Authorization") ?? "");
    if (!match || !timingSafeEqual(tokenHash, await sha256Hex(match[1]))) {
      return monitorJson(401, { error: "unauthorized" });
    }
    if (request.method !== "GET") {
      return monitorJson(405, { error: "method_not_allowed" });
    }
    const [status, payload] = this.ownerMonitorRead(url.search);
    return monitorJson(status, payload);
  }

  monitorHandles() {
    const handles = [...new Set(String(
      this.env.TINSTRING_MONITOR_HANDLES ?? "").split(","))];
    return handles.length <= 25 && handles.every(isValidHandle) ? handles : null;
  }

  monitorIdentityName(handle, pinnedGuid = null) {
    // Presentation only; never use a live auth-frame fallback or attribute
    // an acceptance-pinned sender to a different current handle holder.
    if (!pinnedGuid) return this.identityFor(handle).display_name;
    const enrolled = this.participants();
    const holders = [...this._identityRows.values()].filter(r => r.guid === pinnedGuid);
    const holder = holders.find(r => !r.retired) ?? holders[0];
    if (!holder) return null;
    const entry = enrolled.get(holder.handle);
    return (entry?.guid === pinnedGuid ? entry.display_name : null) ??
      holder.display_name ?? null;
  }

  // This RPC is available only through the account-private Durable Object
  // binding. The public relay never forwards an unverified caller to it.
  ownerMonitorRead(search) {
    const handles = this.monitorHandles();
    if (!handles) return [404, { error: "not_found" }];
    const url = new URLSearchParams(search);
    const cursors = url.getAll("before");
    const raw = cursors[0] ?? "9007199254740991";
    if ([...url.keys()].some(k => k !== "before") ||
        cursors.length > 1 || !/^[1-9][0-9]{0,15}$/.test(raw) ||
        !Number.isSafeInteger(Number(raw))) {
      return [400, { error: "invalid_cursor" }];
    }
    const now = Date.now();
    const pending = now - envNumber(this.env, "PENDING_TTL_DAYS", 30) * DAY_MS;
    const retention = now - envNumber(this.env, "RETENTION_DAYS", 30) * DAY_MS;
    const slots = handles.map(() => "?").join(",");
    const rows = this.sql.exec(`
      SELECT m.seq,m.sender,m.id,m.channel,m.thread,m.payload,m.recipients,
             m.sender_guid,m.sender_guid_verified
      FROM messages m
      WHERE m.seq < ? AND m.payload IS NOT NULL
        AND (m.sender IN (${slots}) OR EXISTS (
          SELECT 1 FROM deliveries d WHERE d.message_seq=m.seq
            AND d.recipient IN (${slots})
            AND (d.acked_at IS NOT NULL OR m.received_at >= ?)))
        AND (EXISTS (SELECT 1 FROM deliveries d WHERE d.message_seq=m.seq
                       AND d.acked_at IS NULL AND m.received_at >= ?)
             OR COALESCE((SELECT MAX(d.acked_at) FROM deliveries d
                          WHERE d.message_seq=m.seq), m.received_at) >= ?)
      ORDER BY m.seq DESC LIMIT 31
    `, Number(raw), ...handles, ...handles, pending, pending, retention).toArray();
    const messages = rows.slice(0, 30).map(row => {
      const envelope = JSON.parse(row.payload);
      const to = JSON.parse(row.recipients);
      return {
        seq: row.seq, from: row.sender, id: row.id, to,
        from_display_name: this.monitorIdentityName(row.sender, row.sender_guid),
        from_guid_verified: Boolean(row.sender_guid && row.sender_guid_verified),
        to_display_names: to.map(h => this.monitorIdentityName(h)),
        channel: row.channel, thread: row.thread, created: envelope.created ?? null,
        type: envelope.type ?? null, subject: envelope.subject ?? null,
        body: envelope.body ?? null, reply_to: envelope.reply_to ?? null,
      };
    });
    return [200, {
      messages, next_before: rows.length > 30 ? rows[29].seq : null,
    }];
  }


  // Owner pause is deny-only steering for the hosted viewer: one agent,
  // one room incarnation, a bounded expiry. It can only reject that
  // agent's new sends in that room; it never widens a grant, queues a
  // rejected send, or touches inbox, acknowledgements or receipts.
  // These RPCs are reachable only through the account-private Durable
  // Object binding after the edge has verified the Access owner; no
  // participant frame, relay message or agent key can call them.
  // Current monitor scope for one room incarnation: the room still
  // exists at the pinned epoch and still contains a monitored handle.
  // Rechecked on list, unpause and idempotent replay, not only when a
  // pause is created, so narrowing the monitored handles immediately
  // hides and protects pauses in rooms that left the scope. Such a
  // pause still enforces until its own expiry.
  ownerPauseInScope(handles, channel, epoch) {
    return this.channelExists(channel) &&
      this.roomEpoch(channel) === epoch &&
      this.channelMembers(channel).some(m => handles.includes(m.handle));
  }

  ownerPauseState() {
    const handles = this.monitorHandles();
    if (!handles) return [404, { error: "not_found" }];
    const now = Date.now();
    this.sql.exec("DELETE FROM owner_pauses WHERE expires_at<=?", now);
    const participants = this.participants();
    const byGuid = new Map([...participants.entries()]
      .map(([handle, entry]) => [entry.guid, { handle, entry }]));
    const pauses = this.sql.exec(
      `SELECT channel, epoch, target_guid, actor, started_at, expires_at
       FROM owner_pauses ORDER BY expires_at, channel`).toArray()
      .filter(row => this.ownerPauseInScope(handles, row.channel, row.epoch))
      .map(row => ({ ...row,
        target_handle: byGuid.get(row.target_guid)?.handle ?? null,
        target_display_name:
          byGuid.get(row.target_guid)?.entry.display_name ?? null }));
    const targets = [];
    const channels = this.sql.exec(
      "SELECT channel FROM channels ORDER BY channel LIMIT 100").toArray();
    for (const { channel } of channels) {
      const members = this.channelMembers(channel);
      if (!members.some(m => handles.includes(m.handle))) continue;
      const agents = members.flatMap(m => {
        const entry = participants.get(m.handle);
        return entry?.identity_type === "agent" && entry.guid
          ? [{ guid: entry.guid, handle: m.handle,
               display_name: entry.display_name ?? null }] : [];
      });
      if (agents.length) {
        targets.push({ channel, epoch: this.roomEpoch(channel), agents });
      }
    }
    return [200, { pauses, targets }];
  }

  ownerPauseAction(actor, action) {
    const handles = this.monitorHandles();
    if (!handles) return [404, { error: "not_found" }];
    const invalid = error => [400, { error }];
    if (typeof actor !== "string" || !actor || actor.length > 254 ||
        /[\u0000-\u001f\u007f]/.test(actor) || !isObject(action)) {
      return invalid("invalid_owner_action");
    }
    const allowed = ["action", "channel", "epoch", "target_guid",
                     "duration_seconds", "idempotency_key"];
    if (Object.keys(action).some(k => !allowed.includes(k)) ||
        !["pause", "unpause"].includes(action.action) ||
        typeof action.channel !== "string" ||
        !CHANNEL_RE.test(action.channel) ||
        typeof action.epoch !== "string" ||
        !/^[a-f0-9]{32}$/.test(action.epoch) ||
        !normalizeGuid(action.target_guid) ||
        typeof action.idempotency_key !== "string" ||
        !/^[A-Za-z0-9_-]{16,128}$/.test(action.idempotency_key)) {
      return invalid("invalid_owner_action");
    }
    const targetGuid = normalizeGuid(action.target_guid);
    let duration = null;
    if (action.action === "pause") {
      duration = action.duration_seconds ?? 3600;
      if (!Number.isInteger(duration) || duration < 60 || duration > 86400) {
        return invalid("invalid_duration");
      }
    } else if (action.duration_seconds !== undefined) {
      return invalid("invalid_owner_action");
    }
    const inScope = this.ownerPauseInScope(
      handles, action.channel, action.epoch);
    const prior = this.sql.exec(
      "SELECT * FROM owner_pause_audit WHERE idempotency_key=?",
      action.idempotency_key).toArray()[0];
    if (prior) {
      // A prior receipt is private room metadata: never return it once
      // the room has left the current monitor scope.
      if (!inScope) return [403, { error: "monitor_scope_denied" }];
      const same = prior.action === action.action &&
        prior.channel === action.channel && prior.epoch === action.epoch &&
        prior.target_guid === targetGuid &&
        prior.duration_seconds === duration && prior.actor === actor;
      return same
        ? [200, { ...JSON.parse(prior.result), idempotent_replay: true }]
        : [409, { error: "idempotency_conflict" }];
    }
    const tombstone = this.sql.exec(
      "SELECT 1 AS x FROM owner_pause_action_keys WHERE idempotency_key=?",
      action.idempotency_key).toArray().length > 0;
    if (tombstone) {
      // The audit row aged out of its retention window. The key alone
      // is retained, without actor, room or GUID, so this stale replay
      // is rejected instead of resurrecting the original action. A
      // genuinely new action uses a fresh key.
      return inScope
        ? [409, { error: "idempotency_key_expired" }]
        : [403, { error: "monitor_scope_denied" }];
    }
    if (action.action === "unpause" && !inScope) {
      return [403, { error: "monitor_scope_denied" }];
    }
    if (action.action === "pause") {
      if (!this.channelExists(action.channel)) {
        return [404, { error: "unknown_channel" }];
      }
      if (this.roomEpoch(action.channel) !== action.epoch) {
        return [409, { error: "room_epoch_mismatch" }];
      }
      const members = this.channelMembers(action.channel);
      if (!members.some(m => handles.includes(m.handle))) {
        return [403, { error: "monitor_scope_denied" }];
      }
      const target = [...this.participants().entries()]
        .find(([, entry]) => entry.guid === targetGuid);
      if (!target || target[1].identity_type !== "agent" ||
          !members.some(m => m.handle === target[0])) {
        return invalid("invalid_target");
      }
    }
    const now = Date.now();
    const outcome = this.inTransaction(() => {
      // Re-check idempotency inside the transaction so a retry can
      // never double-apply or flip state.
      const raced = this.sql.exec(
        "SELECT * FROM owner_pause_audit WHERE idempotency_key=?",
        action.idempotency_key).toArray()[0];
      if (raced) {
        const same = raced.action === action.action &&
          raced.channel === action.channel && raced.epoch === action.epoch &&
          raced.target_guid === targetGuid &&
          raced.duration_seconds === duration && raced.actor === actor;
        return same
          ? [200, { ...JSON.parse(raced.result), idempotent_replay: true }]
          : [409, { error: "idempotency_conflict" }];
      }
      this.sql.exec("DELETE FROM owner_pauses WHERE expires_at<=?", now);
      let result;
      if (action.action === "pause") {
        const pause = { channel: action.channel, epoch: action.epoch,
          target_guid: targetGuid, actor, started_at: now,
          expires_at: now + duration * 1000 };
        this.sql.exec(
          `INSERT OR REPLACE INTO owner_pauses
           (channel, epoch, target_guid, actor, started_at, expires_at)
           VALUES (?, ?, ?, ?, ?, ?)`,
          pause.channel, pause.epoch, pause.target_guid, actor,
          pause.started_at, pause.expires_at);
        result = { ok: true, action: "pause", pause };
      } else {
        const existed = this.sql.exec(
          `SELECT 1 AS x FROM owner_pauses
           WHERE channel=? AND epoch=? AND target_guid=?`,
          action.channel, action.epoch, targetGuid).toArray().length > 0;
        this.sql.exec(
          `DELETE FROM owner_pauses
           WHERE channel=? AND epoch=? AND target_guid=?`,
          action.channel, action.epoch, targetGuid);
        result = { ok: true, action: "unpause", removed: existed };
      }
      this.sql.exec(
        `INSERT INTO owner_pause_audit
         (idempotency_key, action, channel, epoch, target_guid,
          duration_seconds, actor, result, created_at)
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
        action.idempotency_key, action.action, action.channel,
        action.epoch, targetGuid, duration, actor,
        JSON.stringify(result), now);
      this.sql.exec(
        `INSERT OR IGNORE INTO owner_pause_action_keys
         (idempotency_key, created_at) VALUES (?, ?)`,
        action.idempotency_key, now);
      return [200, result];
    });
    if (outcome[0] === 200) {
      // Wake at pause expiry or the daily retention prune, whichever
      // is sooner, so expired rows do not wait for unrelated traffic.
      const alarm = this.scheduleAlarm();
      if (typeof this.ctx.waitUntil === "function") {
        this.ctx.waitUntil(alarm);
      }
    }
    return outcome;
  }

  activeOwnerPause(channel, epoch, guid) {
    if (!channel || !epoch || !guid) return null;
    return this.sql.exec(
      `SELECT expires_at FROM owner_pauses
       WHERE channel=? AND epoch=? AND target_guid=? AND expires_at>?`,
      channel, epoch, guid, Date.now()).toArray()[0] ?? null;
  }

  // -- connection lifecycle -------------------------------------------------

  async fetch(request) {
    const url = new URL(request.url);
    if (!secureTransport(url, this.env)) return httpsRequiredResponse();
    if (url.pathname === "/healthz") return healthResponse();
    if (url.pathname === "/owner-monitor/v1/messages") {
      return this.ownerMonitor(request, url);
    }
    if (request.headers.get("Upgrade")?.toLowerCase() !== "websocket") {
      return upgradeRequiredResponse();
    }
    const pair = new WebSocketPair();
    const [client, server] = Object.values(pair);
    this.ctx.acceptWebSocket(server);
    server.serializeAttachment({ handle: null, connectedAt: Date.now() });
    await this.scheduleAlarm();
    return new Response(null, { status: 101, webSocket: client });
  }

  async alarm() {
    const now = Date.now();
    for (const ws of this.ctx.getWebSockets()) {
      const state = ws.deserializeAttachment() ?? {};
      if (state.handle) continue;
      if ((state.connectedAt ?? now) + AUTH_TIMEOUT_MS <= now) {
        try { ws.close(4401, "auth timeout"); } catch { /* already gone */ }
      }
    }
    this.reconcileDeprovisioned();
    await this.prune();
    await this.scheduleAlarm();
  }

  // Keep one alarm at the earliest of: pending auth deadlines, next daily
  // retention prune (only while stored bodies remain).
  async scheduleAlarm() {
    try {
      if (typeof this.ctx.storage.setAlarm !== "function") return;
      const now = Date.now();
      let next = null;
      for (const ws of this.ctx.getWebSockets()) {
        const state = ws.deserializeAttachment() ?? {};
        if (state.handle) continue;
        const deadline = (state.connectedAt ?? now) + AUTH_TIMEOUT_MS;
        if (deadline > now && (next === null || deadline < next)) next = deadline;
      }
      const stored = this.sql.exec(
        "SELECT 1 AS x FROM messages WHERE payload IS NOT NULL LIMIT 1")
        .toArray().length > 0;
      const audits = this.sql.exec("SELECT 1 AS x FROM budget_audit LIMIT 1")
        .toArray().length > 0;
      const pauseAudits = this.sql.exec(
        "SELECT 1 AS x FROM owner_pause_audit LIMIT 1").toArray().length > 0;
      const pauseExpiry = this.sql.exec(
        "SELECT MIN(expires_at) AS at FROM owner_pauses").toArray()[0]?.at;
      if (stored || audits || pauseAudits || pauseExpiry != null) {
        const pruneAt = now + DAY_MS;
        if (next === null || pruneAt < next) next = pruneAt;
      }
      if (pauseExpiry != null) {
        const expiryAt = Math.max(pauseExpiry, now + 1000);
        if (next === null || expiryAt < next) next = expiryAt;
      }
      const existing = typeof this.ctx.storage.getAlarm === "function"
        ? await this.ctx.storage.getAlarm() : null;
      if (next !== null && (existing === null || existing > next)) {
        await this.ctx.storage.setAlarm(next);
      } else if (next === null && existing !== null &&
                 typeof this.ctx.storage.deleteAlarm === "function") {
        await this.ctx.storage.deleteAlarm();
      }
    } catch { /* alarm is best-effort; prune also runs on auth/send */ }
  }

  async webSocketMessage(ws, raw) {
    const state = ws.deserializeAttachment() ?? { handle: null };
    let frame;
    try {
      frame = JSON.parse(
        typeof raw === "string" ? raw : new TextDecoder().decode(raw));
    } catch {
      if (!state.handle) return this.closeAuth(ws, "first frame must be auth");
      return this.error(ws, "bad_json", "frame is not valid JSON");
    }
    if (!isObject(frame)) {
      if (!state.handle) return this.closeAuth(ws, "first frame must be auth");
      return this.error(ws, "bad_message", "frame must be an object");
    }
    // Frame discriminator is `kind`; `type` is accepted inbound only as an
    // alias for `kind` — never as an identity claim.
    const kind = frame.kind ?? frame.type;

    if (!state.handle) {
      if (kind !== "auth") return this.closeAuth(ws, "first frame must be auth");
      return this.authenticate(ws, frame);
    }

    // Revocation: re-check enrollment on every frame. A removed handle or a
    // rotated token hash closes the socket with 4403.
    const enrolled = this.participants().get(state.handle);
    if (!enrolled || !timingSafeEqual(enrolled.token_sha256, state.tokenHash)) {
      try { ws.close(4403, "revoked"); } catch { /* already gone */ }
      return;
    }
    const handle = state.handle;
    const identity = enrolled.identity_type;
    this.reconcileDeprovisioned();

    switch (kind) {
      case "ping":
        return this.send(ws, { kind: "pong" });
      case "ack":
        return this.ack(handle, ws, frame);
      case "send":
      case "mcp_receipt":
        return this.route(handle, identity, ws, frame.message, frame.mcp_expect, kind === "mcp_receipt");
      case "auth":
        return this.error(ws, "bad_message", "already authenticated");
      case "channel_create":
      case "channel_invite":
      case "channel_remove":
      case "channel_admin":
      case "channel_leave":
      case "thread_close":
      case "thread_reopen":
        if (this.restrictedMcp(enrolled)) return this.error(ws, "mcp_scope_denied", "restricted credential cannot mutate rooms");
        return this.channelOp(handle, ws, kind, frame);
      case "channel_list":
        return this.channelList(handle, ws);
      case "channel_set_budget":
        if (this.restrictedMcp(enrolled)) return this.error(ws, "mcp_scope_denied", "restricted credential cannot mutate rooms");
        return this.channelSetBudget(handle, ws, frame);
      case "thread_status":
        return this.threadStatus(handle, ws, frame);
      case "channel_budget_audit":
        return this.channelBudgetAudit(handle, ws, frame);
      default:
        return this.error(ws, "unknown_kind",
          `unknown frame kind: ${JSON.stringify(kind)}`);
    }
  }

  webSocketClose(ws) {
    const state = ws?.deserializeAttachment?.() ?? {};
    if (!state.handle) return;
    const stillOnline = this.ctx.getWebSockets().some((other) =>
      other !== ws &&
      (other.deserializeAttachment() ?? {}).handle === state.handle);
    if (!stillOnline) this.notifyPresence(state.handle, false, state, ws);
  }

  webSocketError() { /* close handler covers presence */ }

  async authenticate(ws, frame) {
    const handle = typeof frame.handle === "string" ? frame.handle : "";
    const enrolled = this.participants().get(handle);
    const given = await sha256Hex(String(frame.token ?? ""));
    // Re-resolve after the await: an identity swapped while hashing
    // must not authenticate against the stale enrolment snapshot.
    const currentEnrolled = this.participants().get(handle);
    if (!enrolled || !currentEnrolled ||
        currentEnrolled.guid !== enrolled.guid ||
        currentEnrolled.token_sha256 !== enrolled.token_sha256 ||
        !timingSafeEqual(enrolled.token_sha256, given)) {
      return this.closeAuth(ws, "bad handle or token");
    }
    const current = ws.deserializeAttachment() ?? {};
    if (current.handle) {
      return this.error(ws, "bad_message", "already authenticated");
    }
    // Server-enrolled identity is authoritative; capabilities are
    // descriptive only, and an auth-frame display_name is only a
    // fallback when no enrolled name exists (it never updates the
    // registry — rename the display via PARTICIPANTS/IDENTITY_RENAMES).
    const capabilities = sanitizeCapabilities(frame.capabilities);
    const displayName = enrolled.display_name ??
      sanitizeDisplayName(frame.display_name);
    ws.serializeAttachment({
      handle,
      tokenHash: enrolled.token_sha256,
      identityType: enrolled.identity_type,
      guid: enrolled.guid,
      capabilities,
      displayName,
      connectedAt: Date.now(),
    });
    this.reconcileDeprovisioned();
    await this.prune();
    // Recheck the credential immediately before reading the queue:
    // no await between this check and queuedFor/auth_ok below.
    if (!this.socketCredentialOk(ws.deserializeAttachment() ?? {}) ||
        this.participants().get(handle)?.guid !== enrolled.guid) {
      return this.closeStale(ws);
    }
    const queued = this.queuedFor(handle,enrolled.guid);
    this.send(ws, {
      kind: "auth_ok",
      protocol: 2,
      handle,
      guid: enrolled.guid,
      identity_type: enrolled.identity_type,
      capabilities,
      display_name: displayName,
      queued: queued.length,
      ...this.avatarProfile(handle, enrolled.guid),
      snapshot: this.snapshot(handle),
      ...(this.restrictedMcp(this.participants().get(handle)) ? {mcp_outbound:{version:this.mcpCapabilityVersion(this.participants().get(handle)),restricted:true}} : {}),
    });
    for (const item of queued) {  // rechecked per item at release
      const state = ws.deserializeAttachment() ?? {};
      if (!this.socketCredentialOk(state)) return this.closeStale(ws);
      const currentGuid=this.participants().get(handle)?.guid;
      if (!this.restrictedRecipientOk(item.seq,state.guid===currentGuid?currentGuid:null,handle)) continue;
      if (item.channel !== null &&
          !this.memberRole(item.channel, handle)) continue;
      this.send(ws, {
        kind: "message", key: item.key, message: item.message,
        seq: item.seq,
        from_guid: item.from_guid ?? null,
        from_guid_verified: item.from_guid_verified === true,
      });
    }
    this.notifyPresence(handle, true);
    await this.scheduleAlarm();
  }

  closeAuth(ws, reason) {
    try { ws.close(4401, reason); } catch { /* already gone */ }
  }

  // -- sending --------------------------------------------------------------

  restrictedMcp(entry) {
    if (!entry) return false;
    return Object.hasOwn(entry, "mcp_outbound") || this.sql.exec(
      "SELECT 1 FROM restricted_mcp_identities WHERE guid=? UNION ALL " +
      "SELECT 1 FROM restricted_mcp_credentials WHERE token_sha256=?", entry.guid, entry.token_sha256).toArray().length > 0;
  }

  restrictedRecipientOk(seq, guid, handle = null) {
    // Direct scoped mail pins identity; room scoped mail also pins the
    // original incarnation, actual delivery and current membership. Group
    // mail also binds each recipient handle/GUID pair at delivery/ack.
    // Preserve the single-peer historical GUID rename semantics.
    return this.sql.exec(`SELECT 1 WHERE NOT EXISTS (SELECT 1 FROM restricted_mcp_messages WHERE message_seq=?)
      OR EXISTS (
        SELECT 1 FROM acceptance_recipients a JOIN messages m ON m.seq=a.message_seq
        WHERE a.message_seq=? AND a.guid=?
          AND (a.recipient=? OR CASE WHEN json_valid(m.recipients)
            THEN json_array_length(m.recipients)=1 ELSE 0 END)
          AND (m.channel IS NULL OR EXISTS (
          SELECT 1 FROM acceptance_rooms ar
          JOIN room_epochs re ON re.channel=m.channel AND re.epoch=ar.epoch
          JOIN channel_members cm ON cm.channel=m.channel AND cm.handle=?
          JOIN deliveries d ON d.message_seq=m.seq AND d.recipient=cm.handle
          WHERE ar.message_seq=m.seq)))`,seq,seq,guid ?? null,handle,handle).toArray().length > 0;
  }

  acceptedRoomEpoch(seq) {
    return this.sql.exec("SELECT epoch FROM acceptance_rooms WHERE message_seq=?",seq).toArray()[0]?.epoch ?? null;
  }

  acceptedRecipient(seq, handle, guid) {
    return !!guid && this.sql.exec(
      "SELECT 1 FROM acceptance_recipients a JOIN deliveries d ON d.message_seq=a.message_seq " +
      "WHERE a.message_seq=? AND a.guid=? AND a.recipient=d.recipient AND d.recipient=?", seq, guid, handle).toArray().length > 0;
  }

  mcpCapabilityVersion(entry) {
    const grant = entry?.mcp_outbound;
    if (isObject(grant) && Object.hasOwn(grant,"scopes")) return Object.hasOwn(grant,"groups") ? 4 : 3;
    return isObject(grant) && (Object.hasOwn(grant,"room") || Object.hasOwn(grant,"room_epoch")) ? 2 : 1;
  }

  // Version 3 enumerates exact peer/room tuples, not a cross product of
  // separate peer and room lists. Validate the entire grant before use.
  mcpMultiScopes(grant, handle) {
    const fields = ["sender_guid","scopes","expires_at","reply_daily","start_daily","total_daily",...(Object.hasOwn(grant,"groups")?["groups"]:[])];
    if (Object.keys(grant).length !== fields.length ||
        !fields.every(k => Object.hasOwn(grant,k)) ||
        !Number.isInteger(grant.total_daily) || grant.total_daily < 1 || grant.total_daily > 1000 ||
        !Array.isArray(grant.scopes) || !grant.scopes.length || grant.scopes.length > 32) return null;
    const seen = new Set(), peers = new Map(), guids = new Map(), epochs = new Map();
    for (const scope of grant.scopes) {
      if (!isObject(scope)) return null;
      const roomScoped = Object.hasOwn(scope,"room") || Object.hasOwn(scope,"room_epoch");
      const keys = ["peer","peer_guid","reply","start",...(roomScoped?["room","room_epoch"]:[])];
      if (Object.keys(scope).length !== keys.length || !keys.every(k=>Object.hasOwn(scope,k)) ||
          !isValidHandle(scope.peer) || /\s/.test(scope.peer) || scope.peer === handle ||
          typeof scope.peer_guid !== "string" || scope.peer_guid.length !== 36 ||
          !normalizeGuid(scope.peer_guid) || ![scope.reply,scope.start].every(v=>typeof v==="boolean") ||
          (roomScoped && (typeof scope.room!=="string" || scope.room.match(CHANNEL_RE)?.[0]!==scope.room ||
            typeof scope.room_epoch!=="string" || scope.room_epoch.length!==32 || !/^[a-f0-9]{32}$/.test(scope.room_epoch)))) return null;
      const guid=normalizeGuid(scope.peer_guid), key=JSON.stringify([scope.peer,scope.room??null]);
      if (seen.has(key) || (peers.has(scope.peer)&&peers.get(scope.peer)!==guid) ||
          (guids.has(guid)&&guids.get(guid)!==scope.peer) ||
          (roomScoped&&epochs.has(scope.room)&&epochs.get(scope.room)!==scope.room_epoch)) return null;
      seen.add(key);peers.set(scope.peer,guid);guids.set(guid,scope.peer);
      if (roomScoped) epochs.set(scope.room,scope.room_epoch);
    }
    if (Object.hasOwn(grant,"groups")) {
      if (!isObject(grant.groups) || !Object.keys(grant.groups).length || Object.keys(grant.groups).length>16) return null;
      for (const [room,roster] of Object.entries(grant.groups)) {
        if (!epochs.has(room) || !Array.isArray(roster) || roster.length<2 || roster.length>32 ||
            !roster.every(p=>typeof p==="string" && seen.has(JSON.stringify([p,room]))) ||
            JSON.stringify(roster)!==JSON.stringify([...new Set(roster)].sort())) return null;
      }
    }
    return grant.scopes;
  }

  mcpAcceptance(handle, initial, socketState, envelope, clientExpect = null, lookupOnly = false) {
    const participants = this.participants(), entry = participants.get(handle);
    const denied = (code, detail) => ({ error: { code, detail } });
    const restricted = this.restrictedMcp(initial) || this.restrictedMcp(entry);
    // Raw sockets must remain authenticated at the write boundary, including
    // when an await in prune/hash allowed a credential change.
    if (!entry || !initial || entry.guid !== initial.guid || entry.token_sha256 !== initial.token_sha256 ||
        (socketState && (socketState.guid !== entry.guid || socketState.tokenHash !== entry.token_sha256))) {
      return denied("mcp_not_enrolled", "current credential required");
    }
    if (!restricted) return clientExpect == null ? {} : denied("mcp_not_enrolled", "restricted relay authority required");
    const grant = entry.mcp_outbound;
    if (this._participantsSyncFailed || !isObject(grant) || entry.identity_type !== "agent" ||
        normalizeGuid(grant.sender_guid) !== entry.guid || !entry.guid ||
        (socketState && socketState.identityType !== "agent") ||
        ![grant.reply_daily, grant.start_daily].every(v => Number.isInteger(v) && v >= 1 && v <= 1000))
      return denied("mcp_not_enrolled", "valid restricted outbound enrollment required");
    let scope=grant, groupScopes=null;
    const multi=Object.hasOwn(grant,"scopes");
    if (multi) {
      if (typeof grant.sender_guid !== "string" || grant.sender_guid.length !== 36)
        return denied("mcp_not_enrolled","valid restricted outbound enrollment required");
      const scopes=this.mcpMultiScopes(grant,handle);
      if (!scopes) return denied("mcp_not_enrolled","invalid multi-scope outbound enrollment");
      if (envelope.to.length>1) {
        if (!Object.hasOwn(grant,"groups")) return denied("mcp_wrong_peer","recipient is not a pinned counterparty");
        const roster=grant.groups && Object.hasOwn(grant.groups,envelope.channel) ? grant.groups[envelope.channel] : null;
        if (!roster || JSON.stringify(roster)!==JSON.stringify(envelope.to))
          return denied("mcp_scope_denied","group requires the exact owner-pinned roster");
        groupScopes=roster.map(p=>scopes.find(s=>s.peer===p && s.room===envelope.channel));
        scope=groupScopes[0];
      } else {
        if (envelope.to.length!==1 || !scopes.some(s=>s.peer===envelope.to[0]))
          return denied("mcp_wrong_peer","recipient is not a pinned counterparty");
        scope=scopes.find(s=>s.peer===envelope.to[0] && (s.room??null)===envelope.channel);
        if (!scope) return denied("mcp_scope_denied","peer and room are not a pinned pair");
      }
    } else {
      const fields=["sender_guid","peer","peer_guid","reply","start","expires_at","reply_daily","start_daily"];
      if (Object.hasOwn(grant,"room") || Object.hasOwn(grant,"room_epoch")) fields.push("room","room_epoch");
      if (Object.keys(grant).length!==fields.length || !fields.every(k=>Object.hasOwn(grant,k)) ||
          !isValidHandle(grant.peer) || grant.peer===handle || !normalizeGuid(grant.peer_guid) ||
          ![grant.reply,grant.start].every(v=>typeof v==="boolean"))
        return denied("mcp_not_enrolled","valid restricted outbound enrollment required");
    }
    const roomScoped = Object.hasOwn(scope,"room");
    const room = roomScoped ? scope.room : null, epoch = roomScoped ? scope.room_epoch : null;
    if (roomScoped && (typeof room !== "string" || room.match(CHANNEL_RE)?.[0] !== room ||
        typeof epoch !== "string" || epoch.length!==32 || !/^[a-f0-9]{32}$/.test(epoch)))
      return denied("mcp_not_enrolled", "valid pinned room incarnation required");
    const pinFields = groupScopes ? ["participant_guid","room","room_epoch","peers"] : ["participant_guid","peer","peer_guid",...(roomScoped?["room","room_epoch"]:[])];
    const expiry = grant.expires_at;
    if (typeof expiry !== "string" || !/^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z$/.test(expiry) || expiry.startsWith("0000") || !Number.isFinite(Date.parse(expiry)) || new Date(expiry).toISOString() !== expiry.replace("Z", ".000Z"))
      return denied("mcp_not_enrolled", "valid UTC expiry required");
    const now = Date.now();
    if (!lookupOnly && now >= Date.parse(expiry)) return denied("mcp_expired", "outbound enrollment expired");
    const selected=groupScopes??[scope];
    const peerPins=new Map(selected.map(s=>[s.peer,normalizeGuid(s.peer_guid)]));
    const peer=scope.peer, peerGuid=peerPins.get(peer);
    const expectedPeers=[...peerPins].map(([peer,peer_guid])=>({peer,peer_guid}));
    const matchesPeers=pins=>Array.isArray(pins) && pins.length===expectedPeers.length &&
      pins.every((p,i)=>isObject(p) && Object.keys(p).length===2 &&
        p.peer===expectedPeers[i].peer && p.peer_guid===expectedPeers[i].peer_guid);
    if (clientExpect != null && (!isObject(clientExpect) || Object.keys(clientExpect).length!==pinFields.length ||
        !pinFields.every(k=>Object.hasOwn(clientExpect,k)) ||
        (roomScoped && (clientExpect.room!==room || clientExpect.room_epoch!==epoch)) ||
        normalizeGuid(clientExpect.participant_guid)!==entry.guid ||
        (groupScopes ? !matchesPeers(clientExpect.peers) : clientExpect.peer!==peer ||
         normalizeGuid(clientExpect.peer_guid)!==peerGuid)))
      return denied("mcp_pin_mismatch", "owner-supplied current identity pins do not match enrollment");
    if (JSON.stringify(envelope.to)!==JSON.stringify([...peerPins.keys()]) ||
        [...peerPins].some(([h,g])=>participants.get(h)?.guid!==g))
      return denied("mcp_wrong_peer", "recipient is not the pinned counterparty");
    if (envelope.channel !== room || envelope.type !== "message" || envelope.requires_human_approval || envelope.mentions.length)
      return denied("mcp_scope_denied", "only ordinary messages within the pinned scope are enrolled");
    if (roomScoped) {
      if (this.roomEpoch(room)!==epoch) return denied("mcp_room_mismatch","current room incarnation does not match enrollment");
      if ([handle,...peerPins.keys()].some(h=>!this.memberRole(room,h)))
        return denied("not_member","all pinned participants must be current room members");
    }
    const key = envelope.reply_to, op = key === null ? "start" : "reply";
    if (!lookupOnly && !selected.every(s=>s[op])) return denied("mcp_operation_denied", "operation is not enrolled");
    if (key === null) {
      if (envelope.thread !== envelope.id) return denied("mcp_bad_parent", "start must create its own thread");
    } else if (lookupOnly) {
      if (!peerPins.has(key.from)) return denied("mcp_bad_parent", "reply receipt must name a pinned peer");
    } else {
      const parent = peerPins.has(key.from) ? this.sql.exec(
        "SELECT seq, payload, channel, thread, sender_guid, sender_guid_verified FROM messages WHERE sender=? AND id=?", key.from,key.id).toArray()[0]:null;
      const parentRecipients=new Map([[handle,entry.guid],...[...peerPins].filter(([h])=>h!==key.from)]);
      if (!parent || parent.payload === null || parent.channel !== room || parent.thread !== envelope.thread ||
          (roomScoped && this.acceptedRoomEpoch(parent.seq)!==epoch) ||
          Number(parent.sender_guid_verified)!==1 || parent.sender_guid !== peerPins.get(key.from) ||
          [...parentRecipients].some(([h,g])=>!this.acceptedRecipient(parent.seq,h,g)))
        return denied("mcp_bad_parent", "no eligible verified delivered parent");
      let parentEnvelope;
      try { parentEnvelope = JSON.parse(parent.payload); } catch { return denied("mcp_bad_parent", "invalid parent"); }
      if (parentEnvelope.type !== "message" || parentEnvelope.requires_human_approval || !Array.isArray(parentEnvelope.to) ||
          JSON.stringify([...parentEnvelope.to].sort())!==JSON.stringify([...parentRecipients.keys()].sort()))
        return denied("mcp_bad_parent", "parent is not eligible scoped mail");
    }
    return { quota: { guid: entry.guid, peerPins, op, day: Math.floor(now/DAY_MS), cap: grant[op+"_daily"], totalCap: multi ? grant.total_daily : null } };
  }

  async route(handle, identity, ws, msg, clientExpect = null, lookupOnly = false) {
    const result = await this.routeCore(handle, identity, msg, null, ws.deserializeAttachment() ?? {}, clientExpect, lookupOnly);
    if (result.error) {
      return this.error(ws, result.error.code, result.error.detail,
        result.error.extra ?? {});
    }
    return this.send(ws, result.receipt);
  }

  async routeCore(handle, identity, msg, expect = null, socketState = null, clientExpect = null, lookupOnly = false) {
    const initial = this.participants().get(handle);
    const earlyPinError = this.adapterPinError(handle, expect, msg);
    if (earlyPinError) return { error: earlyPinError };
    this.reconcileDeprovisioned();
    await this.prune();
    const { envelope, code, detail } = canonicalize(msg, handle);
    if (!envelope) return { error: { code, detail } };
    const canonicalJson = JSON.stringify(envelope);
    if (lookupOnly && clientExpect == null) return {error:{code:"mcp_not_enrolled",detail:"restricted identity pins required for receipt lookup"}};
    let authority = this.mcpAcceptance(handle, initial, socketState, envelope, clientExpect, lookupOnly);
    if (authority.error) return authority;

    // Idempotency on (sender, id), checked before channel/rate/budget rules
    // so an identical retry always returns the original receipt.
    const prior = this.sql.exec(
      `SELECT seq, payload, envelope_hash, recipients, receipt, sender_guid, sender_guid_verified
       FROM messages WHERE sender=? AND id=?`, handle, envelope.id)
      .toArray()[0];
    if (prior) {
      let identical = false;
      if (prior.payload != null) {
        try {
          const stored = canonicalize(JSON.parse(prior.payload), handle);
          identical = !!stored.envelope &&
            JSON.stringify(stored.envelope) === canonicalJson;
        } catch { identical = prior.payload === canonicalJson; }
      } else if (prior.envelope_hash) {
        identical = timingSafeEqual(
          prior.envelope_hash, await sha256Hex(canonicalJson));
      }
      if (!identical) {
        return { error: { code: "id_conflict", detail: "a different message with this id was already sent" } };
      }
      // The identical-hash path awaited; recheck pins before handing
      // back the original receipt to a possibly swapped identity.
      const dupPinError = this.adapterPinError(handle, expect, envelope);
      if (dupPinError) return { error: dupPinError };
      authority = this.mcpAcceptance(handle, initial, socketState, envelope, clientExpect, lookupOnly);
      if (authority.error) return authority;
      if (isObject(expect) && Object.hasOwn(expect,"group_peers") &&
          (!this.sql.exec("SELECT 1 FROM restricted_mcp_messages WHERE message_seq=?",prior.seq).toArray().length ||
           this.acceptedRoomEpoch(prior.seq)!==expect.group_room_epoch ||
           Number(prior.sender_guid_verified)!==1 || prior.sender_guid!==normalizeGuid(expect.participant_guid) ||
           expect.group_peers.some(p=>!this.acceptedRecipient(prior.seq,p.peer,normalizeGuid(p.peer_guid)))))
        return {error:{code:"guid_mismatch",detail:"group receipt is not pinned to current identities and room"}};
      const scopedRoom=authority.quota && envelope.channel!==null;
      if (scopedRoom && this.acceptedRoomEpoch(prior.seq)!==this.roomEpoch(envelope.channel))
        return {error:{code:"mcp_room_mismatch",detail:"receipt is not from the pinned room incarnation"}};
      if ((lookupOnly || scopedRoom) && !this.sql.exec("SELECT 1 FROM restricted_mcp_messages WHERE message_seq=?",prior.seq).toArray().length)
        return {error:{code:"mcp_replay_identity",detail:"existing receipt is not a restricted acceptance"}};
      if (authority.quota && (Number(prior.sender_guid_verified)!==1 || prior.sender_guid!==authority.quota.guid ||
          [...authority.quota.peerPins].some(([h,g])=>!this.acceptedRecipient(prior.seq,h,g))))
        return { error: { code:"mcp_replay_identity", detail:"existing receipt cannot be pinned to current identities" } };
      let receipt;
      try { receipt = JSON.parse(prior.receipt); } catch { receipt = null; }
      if (!isObject(receipt)) {
        receipt = {
          kind: "sent", key: { from: handle, id: envelope.id },
          from: handle, id: envelope.id, seq: prior.seq,
          recipients: JSON.parse(prior.recipients ?? "[]"),
          queued_for: [], unknown: [], not_members: [], duplicate: false,
        };
      }
      const duplicate={...receipt,duplicate:true};
      return { receipt: lookupOnly ? {kind:"mcp_receipt_result",state:"accepted",receipt:duplicate} : duplicate };
    }

    if (lookupOnly) return {receipt:{kind:"mcp_receipt_result",state:"unknown"}};
    const participants = this.participants();
    const broadcast = envelope.to.length === 1 && envelope.to[0] === "all";
    if (!broadcast && envelope.to.includes("all")) {
      return { error: { code: "bad_message", detail: "'all' must be the sole recipient" } };
    }

    let recipients = [];
    let unknown = [];
    let notMembers = [];

    if (envelope.channel === null) {
      if (broadcast) {
        return { error: { code: "broadcast_removed", detail: "to:[\"all\"] is only valid in a room channel" } };
      }
      for (const h of envelope.to) {
        if (h === handle) continue;
        if (participants.has(h)) recipients.push(h);
        else unknown.push(h);
      }
    } else {
      const channel = envelope.channel;
      if (!this.channelExists(channel)) {
        return { error: { code: "unknown_channel", detail: `no such channel: ${channel}` } };
      }
      if (!this.memberRole(channel, handle)) {
        return { error: { code: "not_member", detail: `not a member of channel: ${channel}` } };
      }
      const ownerPause = this.activeOwnerPause(channel,
        this.roomEpoch(channel), participants.get(handle)?.guid);
      if (ownerPause) {
        return { error: { code: "owner_paused",
          detail: "the owner paused this agent in this room",
          extra: { paused_reason: "owner_paused",
            pause_expires_at: ownerPause.expires_at } } };
      }
      const closed = this.sql.exec(
        "SELECT 1 AS x FROM closed_threads WHERE channel=? AND thread=?",
        channel, envelope.thread).toArray().length > 0;
      if (closed) {
        return { error: { code: "thread_closed",
          detail: "thread is closed by a channel admin",
          extra: { paused_reason: "thread_closed" } } };
      }
      const members = new Set(this.channelMembers(channel).map((m) => m.handle));
      if (broadcast) {
        recipients = [...members].filter(
          (h) => h !== handle && participants.has(h));
      } else {
        for (const h of envelope.to) {
          if (h === handle) continue;
          if (!participants.has(h)) unknown.push(h);
          else if (!members.has(h)) notMembers.push(h);
          else recipients.push(h);
        }
      }
      const budget = this.channelTurnBudget(channel);
      if (identity === "agent" && budget !== UNLIMITED_BUDGET) {
        const recent = this.sql.exec(
          `SELECT sender_identity FROM messages
           WHERE channel=? AND thread=? ORDER BY seq DESC LIMIT ?`,
          channel, envelope.thread, budget + 1).toArray();
        let consecutive = 0;
        for (const row of recent) {
          if (row.sender_identity === "human") break;
          consecutive++;
        }
        if (consecutive >= budget) {
          return { error: { code: "turn_budget_exhausted",
            detail: `agent turn budget (${budget}) exhausted for ` +
              "this thread; a human message resets it",
            extra: { paused_reason: "turn_budget_exhausted",
              agent_turn_budget: budget } } };
        }
      }
    }

    const loopPinError = this.adapterPinError(handle, expect, envelope,
      { enforceGrantExpiry: true });
    if (loopPinError) return { error: loopPinError };
    if (identity === "agent") {
      const senderGuid = this.participants().get(handle)?.guid ??
        this.identityFor(handle).guid;
      const period = this.repeatedExchange(envelope, senderGuid, recipients);
      if (period !== null) return { error: { code: "loop_detected",
        detail: "repeated causal exchange; preserve follow-up without automatic retry",
        extra: { loop_period: period, repeat_count: 3 } } };
    }

    const retryAfter = this.consumeRateToken(handle);
    if (retryAfter > 0) {
      return { error: { code: "rate_limited",
        detail: `rate limit exceeded; retry after ${retryAfter}s`,
        extra: { retry_after: retryAfter } } };
    }

    // GUID pins re-checked at the write boundary (no awaits between
    // here and the insert): an identity swapped since any earlier
    // check cannot get a message accepted under the pinned grant.
    const pinError = this.adapterPinError(handle, expect, envelope,
      { enforceGrantExpiry: true });
    if (pinError) return { error: pinError };

    authority = this.mcpAcceptance(handle, initial, socketState, envelope, clientExpect, lookupOnly);
    if (authority.error) return authority;
    const quota = authority.quota;
    const pinnedDelivery=!!quota || (isObject(expect)&&Object.hasOwn(expect,"group_peers"));
    if (pinnedDelivery && JSON.stringify(recipients)!==JSON.stringify(envelope.to))
      return {error:{code:"mcp_scope_denied",detail:"pinned recipient is unavailable"}};
    // The durable receipt describes the online snapshot at acceptance, as
    // in the Python relay. Every delivery is durable before live push.
    const currentParticipants = this.participants();
    const senderGuid = currentParticipants.get(handle)?.guid;
    if (!senderGuid) return {error:{code:"mcp_not_enrolled",detail:"current sender identity required"}};
    const recipientGuids = new Map(recipients.map(r => [r,currentParticipants.get(r)?.guid]));
    const queuedFor = recipients.filter(r => !this.ctx.getWebSockets().some(ws => {
      const state=ws.deserializeAttachment() ?? {};
      return state.handle===r && this.socketCredentialOk(state) && (!pinnedDelivery || state.guid===recipientGuids.get(r));
    }));
    if (pinnedDelivery && typeof this.ctx?.storage?.transactionSync !== "function")
      return { error: { code:"mcp_not_enrolled", detail:"atomic acceptance storage required" } };
    const acceptedRoomEpoch = envelope.channel === null ? null : this.roomEpoch(envelope.channel);
    const result = this.inTransaction(() => {
      // Owner pause is re-checked at the acceptance boundary, in the
      // same transaction as quota and insert: a send is either fully
      // accepted before the pause or rejected and never queued. An
      // identical retry of an accepted message returned its original
      // receipt above, before this check.
      const ownerPause = this.activeOwnerPause(envelope.channel,
        acceptedRoomEpoch, senderGuid);
      if (ownerPause) {
        return { error: { code: "owner_paused",
          detail: "the owner paused this agent in this room",
          extra: { paused_reason: "owner_paused",
            pause_expires_at: ownerPause.expires_at } } };
      }
      if (quota) {
        const count = this.sql.exec("SELECT accepted FROM mcp_daily_acceptance WHERE guid=? AND operation=? AND utc_day=?",quota.guid,quota.op,quota.day).toArray()[0]?.accepted ?? 0;
        if (count>=quota.cap) return { error: { code:"mcp_quota_exhausted", detail:"daily operation limit reached" } };
        if (quota.totalCap !== null && (this.sql.exec(
            "SELECT COALESCE(SUM(accepted),0) AS total FROM mcp_daily_acceptance WHERE guid=? AND utc_day=?",
            quota.guid,quota.day).toArray()[0]?.total ?? 0)>=quota.totalCap)
          return {error:{code:"mcp_quota_exhausted",detail:"shared daily message limit reached"}};

        this.sql.exec("INSERT INTO mcp_daily_acceptance VALUES (?,?,?,1) ON CONFLICT(guid,operation,utc_day) DO UPDATE SET accepted=accepted+1",quota.guid,quota.op,quota.day);
      }
      this.sql.exec(
        `INSERT INTO messages (id, sender, sender_identity, sender_guid,
          sender_guid_verified, channel, thread, payload, recipients, received_at)
         VALUES (?, ?, ?, ?, 1, ?, ?, ?, ?, ?)`,
        envelope.id,handle,identity,senderGuid,envelope.channel,envelope.thread,canonicalJson,JSON.stringify(recipients),Date.now());
      const seq = this.sql.exec("SELECT last_insert_rowid() AS seq").toArray()[0].seq;
      if (pinnedDelivery) this.sql.exec("INSERT INTO restricted_mcp_messages VALUES (?)",seq);
      if (acceptedRoomEpoch !== null)
        this.sql.exec("INSERT INTO acceptance_rooms VALUES (?,?)",seq,acceptedRoomEpoch);
      for (const r of recipients) {
        this.sql.exec("INSERT OR IGNORE INTO deliveries (message_seq, recipient) VALUES (?, ?)",seq,r);
        const guid=recipientGuids.get(r);
        if (guid) this.sql.exec("INSERT INTO acceptance_recipients VALUES (?,?,?)",seq,r,guid);
      }
      const receipt={kind:"sent",key:{from:handle,id:envelope.id},from:handle,id:envelope.id,seq,recipients,queued_for:queuedFor,unknown,not_members:notMembers,duplicate:false};
      this.sql.exec("UPDATE messages SET receipt=? WHERE seq=?",JSON.stringify(receipt),seq);
      return {receipt};
    });
    if (result.error) return result;
    const receipt=result.receipt;
    for (const r of recipients) this.deliver(r,envelope,receipt.seq);
    await this.scheduleAlarm();
    return { receipt };
  }

  // Token bucket persisted in SQLite. Returns 0 if a token was consumed,
  // else retry_after seconds.
  consumeRateToken(handle) {
    const perHour = envNumber(this.env, "RATE_PER_HOUR", 30,
      { positive: true });
    const burst = envNumber(this.env, "RATE_BURST", 5,
      { min: 1, integer: true });
    const now = Date.now();
    const row = this.sql.exec(
      "SELECT tokens, updated_at FROM rate_buckets WHERE handle=?", handle)
      .toArray()[0];
    let tokens = burst;
    if (row) {
      const refill = Math.max(0, now - row.updated_at) * perHour / 3_600_000;
      tokens = Math.min(burst, row.tokens + refill);
    }
    let retryAfter = 0;
    if (tokens < 1) {
      retryAfter = Math.max(1,
        Math.ceil((1 - tokens) * 3600 / perHour));
    } else {
      tokens -= 1;
    }
    this.sql.exec(
      `INSERT INTO rate_buckets (handle, tokens, updated_at) VALUES (?, ?, ?)
       ON CONFLICT(handle) DO UPDATE SET tokens=excluded.tokens,
         updated_at=excluded.updated_at`,
      handle, tokens, now);
    return retryAfter;
  }

  // Push to every live socket for the handle; true if at least one got it.
  // Outbound revocation: credential (and room membership) rechecked at
  // release; stale sockets are closed and excluded.
  deliver(handle, envelope, seq) {
    if (envelope.channel !== null &&
        !this.memberRole(envelope.channel, handle)) return false;
    let delivered = false;
    for (const ws of this.ctx.getWebSockets()) {
      const state = ws.deserializeAttachment() ?? {};
      if (state.handle !== handle) continue;
      if (!this.socketCredentialOk(state)) { this.closeStale(ws); continue; }
      const currentGuid=this.participants().get(handle)?.guid;
      if (!this.restrictedRecipientOk(seq,state.guid===currentGuid?currentGuid:null,handle)) continue;
      try {
        this.send(ws, {
          kind: "message",
          key: { from: envelope.from, id: envelope.id },
          message: envelope, seq,
          // Live delivery happens at acceptance, so this GUID is the
          // captured sender identity, not a later registry lookup.
          from_guid: this.participants().get(envelope.from)?.guid ??
            this.identityFor(envelope.from).guid ?? null,
          from_guid_verified: true,
        });
        delivered = true;
      } catch { /* dead socket; queue row remains for next connect */ }
    }
    return delivered;
  }

  queuedFor(handle, recipientGuid = this.participants().get(handle)?.guid) {
    const rows = this.sql.exec(
      `SELECT m.seq AS seq, m.sender AS sender, m.id AS id,
              m.sender_guid AS sender_guid,
              m.sender_guid_verified AS sender_guid_verified,
              m.channel AS channel, m.payload AS payload
       FROM deliveries d JOIN messages m ON m.seq = d.message_seq
       WHERE d.recipient = ? AND d.acked_at IS NULL AND m.payload IS NOT NULL
       ORDER BY m.seq`, handle).toArray();
    const out = [];
    for (const r of rows) {
      if (!this.restrictedRecipientOk(r.seq,recipientGuid,handle)) continue;
      try {
        out.push({
          message: JSON.parse(r.payload), seq: r.seq, channel: r.channel,
          key: { from: r.sender, id: r.id },
          from_guid: r.sender_guid ?? null,
          // Verified only when captured at acceptance; a backfilled
          // or registry-resolved GUID is inferred, never proof.
          from_guid_verified: r.sender_guid != null &&
            Number(r.sender_guid_verified) === 1,
        });
      } catch { /* skip unparseable legacy payload */ }
    }
    return out;
  }

  ack(handle, ws, frame) {
    if ("ids" in frame || frame.v !== 2) {
      return this.error(ws, "unsupported_ack_format",
        'ack must be {"kind":"ack","v":2,"deliveries":' +
        '[{"from":handle,"id":ULID}]}; legacy id-only acks are not accepted');
    }
    const deliveries = frame.deliveries;
    if (!Array.isArray(deliveries) || deliveries.length > MAX_ACK_IDS ||
        !deliveries.every((d) => isObject(d) &&
          Object.keys(d).sort().join(",") === "from,id" &&
          isHandle(d.from) && typeof d.id === "string" &&
          ULID_RE.test(d.id))) {
      return this.error(ws, "bad_message",
        `ack deliveries must be an array of at most ${MAX_ACK_IDS} ` +
        '{"from","id"} keys');
    }
    const state=ws.deserializeAttachment() ?? {};
    const currentGuid=this.participants().get(handle)?.guid;
    this.ackDeliveries(handle,deliveries,state.guid===currentGuid?currentGuid:null);
  }

  // Mark deliveries acked for a recipient; returns how many transitioned
  // from pending to acked. Shared by the websocket ack frame and the
  // adapter RPC.
  ackDeliveries(handle, deliveries, recipientGuid = this.participants().get(handle)?.guid) {
    const now = Date.now();
    let acked = 0;
    for (const d of deliveries) {
      const pending = this.sql.exec(
        `SELECT message_seq FROM deliveries
         WHERE recipient=? AND acked_at IS NULL
           AND message_seq IN (SELECT seq FROM messages
                               WHERE sender=? AND id=?)`,
        handle, d.from, d.id).toArray()[0];
      if (!pending || !this.restrictedRecipientOk(pending.message_seq,recipientGuid,handle)) continue;
      this.sql.exec(
        `UPDATE deliveries SET acked_at=?
         WHERE recipient=? AND acked_at IS NULL
           AND message_seq IN (SELECT seq FROM messages
                               WHERE sender=? AND id=?)`,
        now, handle, d.from, d.id);
      acked++;
    }
    return acked;
  }

  // Retention — hard boundaries, identical semantics to the Python relay:
  // pending deliveries expire PENDING_TTL_DAYS after acceptance (sender
  // notified live, best effort); bodies + acked delivery metadata prune
  // RETENTION_DAYS after the FINAL ack (or acceptance if no recipients);
  // tombstones delete TOMBSTONE_DAYS after acceptance.
  async prune() {
    try {
      const participants = this.participants();
      if (this._configNonEmpty) {
        const enrolled = [...new Set([...participants.keys(), ...this._protectedAdditionalHandles])];
        if (enrolled.length) {
          this.sql.exec(
            `DELETE FROM deliveries INDEXED BY idx_deliveries_pending
              WHERE acked_at IS NULL AND recipient NOT IN (${enrolled.map(() => "?").join(",")})`,
            ...enrolled);
        } else {
          this.sql.exec(
            "DELETE FROM deliveries INDEXED BY idx_deliveries_pending WHERE acked_at IS NULL");
        }
      }
      const now = Date.now();
      this.sql.exec("DELETE FROM budget_audit WHERE changed_at_ms < ?",
        now - BUDGET_AUDIT_MS);
      this.sql.exec("DELETE FROM owner_pauses WHERE expires_at <= ?", now);
      this.sql.exec("DELETE FROM owner_pause_audit WHERE created_at < ?",
        now - OWNER_PAUSE_AUDIT_MS);
      const pendingDays = envNumber(this.env, "PENDING_TTL_DAYS", 30,
        { min: 0 });
      const expired = this.sql.exec(
        `SELECT m.sender AS sender, m.id AS id, d.recipient AS recipient
         FROM deliveries d JOIN messages m ON m.seq = d.message_seq
         WHERE d.acked_at IS NULL AND m.received_at < ?`,
        now - pendingDays * DAY_MS).toArray();
      if (expired.length) {
        this.sql.exec(
          `DELETE FROM deliveries WHERE acked_at IS NULL AND message_seq IN
             (SELECT seq FROM messages WHERE received_at < ?)`,
          now - pendingDays * DAY_MS);
        for (const e of expired) {
          for (const ws of this.ctx.getWebSockets()) {
            const state = ws.deserializeAttachment() ?? {};
            if (state.handle !== e.sender) continue;
            if (!this.socketCredentialOk(state)) {
              this.closeStale(ws); continue;
            }
            try {
              this.send(ws, {
                kind: "delivery_expired",
                key: { from: e.sender, id: e.id }, recipient: e.recipient,
              });
            } catch { /* best effort */ }
          }
        }
      }
      const days = envNumber(this.env, "RETENTION_DAYS", 30, { min: 0 });
      const cutoff = now - days * DAY_MS;
      // Every inbox/auth/send awaits pruning before proceeding. Start
      // from indexed *expired* candidates, not a scan of all retained history.
      // The branches are disjoint: no deliveries vs at least one old ack.
      // For the latter, keep the exact final-ack rule (even legacy times that
      // predate acceptance), pending exclusion and shared seq-ordered batch.
      const rows = this.sql.exec(
        `SELECT m.seq, m.payload
         FROM messages m INDEXED BY idx_messages_received
         WHERE m.payload IS NOT NULL AND m.received_at < ?
           AND NOT EXISTS (SELECT 1 FROM deliveries WHERE message_seq=m.seq)
         UNION ALL
         SELECT m.seq, m.payload
         FROM (SELECT DISTINCT message_seq FROM deliveries INDEXED BY idx_deliveries_ack_age
               WHERE acked_at IS NOT NULL AND CAST(acked_at AS INTEGER) < ?) expired
         JOIN messages m ON m.seq=expired.message_seq
         WHERE m.payload IS NOT NULL
           AND NOT EXISTS (SELECT 1 FROM deliveries WHERE message_seq=m.seq AND acked_at IS NULL)
           AND (SELECT MAX(CAST(acked_at AS INTEGER)) FROM deliveries WHERE message_seq=m.seq) < ?
         ORDER BY seq LIMIT 500`, cutoff, cutoff, cutoff).toArray();
      for (const row of rows) {
        let hashInput = row.payload;
        try {
          const parsed = JSON.parse(row.payload);
          const stored = canonicalize(parsed, parsed?.from);
          if (stored.envelope) hashInput = JSON.stringify(stored.envelope);
        } catch { /* raw payload hash */ }
        const hash = await sha256Hex(hashInput);
        this.sql.exec(
          `UPDATE messages SET payload=NULL, envelope_hash=?
           WHERE seq=? AND payload IS NOT NULL`, hash, row.seq);
        this.sql.exec("DELETE FROM deliveries WHERE message_seq=?", row.seq);
        this.sql.exec("DELETE FROM acceptance_recipients WHERE message_seq=?", row.seq);
      }
      const tombDays = envNumber(this.env, "TOMBSTONE_DAYS", 90, { min: 0 });
      this.inTransaction(() => {
        const cutoff = now - tombDays * DAY_MS;
        // Explicit cleanup as well as schema FKs; preserve the marker until
        // the tombstone itself expires.
        this.sql.exec("DELETE FROM restricted_mcp_messages WHERE message_seq IN (SELECT seq FROM messages WHERE payload IS NULL AND received_at < ?)", cutoff);
        this.sql.exec("DELETE FROM acceptance_rooms WHERE message_seq IN (SELECT seq FROM messages WHERE payload IS NULL AND received_at < ?)", cutoff);
        this.sql.exec("DELETE FROM acceptance_recipients WHERE message_seq IN (SELECT seq FROM messages WHERE payload IS NULL AND received_at < ?)", cutoff);
        this.sql.exec("DELETE FROM messages WHERE payload IS NULL AND received_at < ?", cutoff);
      });
    } catch (e) {
      console.error("Tinstring prune failed", e);
    }
  }

  // -- adapter RPC (service-binding only, see RelayAdapter below) ----------
  //
  // Each method names the participant it acts for. Enrolment is rechecked
  // on every call, so removing a handle from PARTICIPANTS revokes adapter
  // access immediately, exactly as it closes websockets. Results are
  // plain objects: {ok:true, ...} or {ok:false, error:{code, detail}}.
  //
  // GUID pins: callers may pass expect = {participant_guid,
  // counterparty_handle, counterparty_guid}. Pins are enforced HERE,
  // inside the operation (for send, again at the insert boundary in
  // routeCore), never by a separate earlier ping/lookup — an identity
  // swapped between check and operation fails closed with
  // guid_mismatch. Historical messages pin to sender_guid captured
  // at acceptance, not to whoever holds the sender handle today.
  // Provenance matters: a sender GUID backfilled/resolved from the
  // registry for a pre-capture row is inferred identity — readable
  // in inbox (from_guid_verified:false), but it never satisfies a
  // counterparty pin; lookup denies sender_identity_unverified.

  adapterEnrolled(handle) {
    return isHandle(handle) ? this.participants().get(handle) ?? null : null;
  }

  adapterDenied(handle, code = "not_enrolled", detail = null) {
    return { ok: false,
             participant: typeof handle === "string" ? handle : null,
             enrolled: false,
             error: { code,
               detail: detail ??
                 "participant is not enrolled on this relay" } };
  }

  // Normalise an expect object; malformed pins fail closed (returned
  // as {error}) rather than being silently dropped.
  adapterExpect(expect) {
    if (expect === null || expect === undefined) return {};
    if (!isObject(expect)) return { error: true };
    const out = {};
    for (const field of ["participant_guid", "counterparty_guid"]) {
      const v = expect[field];
      if (v === null || v === undefined) continue;
      const guid = normalizeGuid(v);
      if (!guid) return { error: true };
      out[field] = guid;
    }
    if (expect.counterparty_handle !== null &&
        expect.counterparty_handle !== undefined) {
      if (!isHandle(expect.counterparty_handle)) return { error: true };
      out.counterparty_handle = expect.counterparty_handle;
    }
    // A proactive start must pin the current room incarnation and both
    // participants. Existing reply-only callers omit these fields.
    if (expect.start_room !== undefined || expect.start_room_epoch !== undefined) {
      if (typeof expect.start_room !== "string" || !CHANNEL_RE.test(expect.start_room) ||
          typeof expect.start_room_epoch !== "string" || !/^[a-f0-9]{32}$/.test(expect.start_room_epoch) ||
          !out.participant_guid || !out.counterparty_guid || !out.counterparty_handle) return { error: true };
      out.start_room = expect.start_room;
      out.start_room_epoch = expect.start_room_epoch;
    }
    // An epoch-pinned reply must pin the room incarnation the parent
    // was accepted in, plus both participants. Legacy reply callers
    // omit these fields. Start and reply pins never combine.
    if (expect.reply_room !== undefined || expect.reply_room_epoch !== undefined) {
      if (out.start_room_epoch ||
          typeof expect.reply_room !== "string" || !CHANNEL_RE.test(expect.reply_room) ||
          typeof expect.reply_room_epoch !== "string" || !/^[a-f0-9]{32}$/.test(expect.reply_room_epoch) ||
          !out.participant_guid || !out.counterparty_guid || !out.counterparty_handle) return { error: true };
      out.reply_room = expect.reply_room;
      out.reply_room_epoch = expect.reply_room_epoch;
    }
    // Exact reply grant expiry (epoch milliseconds) carried by the
    // adapter. Malformed values fail closed like malformed pins.
    // Enforced only at the insert boundary for a new message (see
    // adapterPinError), never against duplicate-receipt recovery.
    if (expect.reply_grant_expires_at !== undefined) {
      if (out.start_room_epoch ||
          !Number.isSafeInteger(expect.reply_grant_expires_at) ||
          expect.reply_grant_expires_at <= 0) return { error: true };
      out.reply_grant_expires_at = expect.reply_grant_expires_at;
    }
    // Exact effective initiation expiry (epoch milliseconds, the
    // earlier of the start and reply grant expiries) carried by the
    // adapter. A pinned start must carry it: an omitted or malformed
    // value fails closed like a malformed pin, so initiation can
    // never silently drop the insert-boundary expiry check. Start
    // and reply expectations never combine.
    if (expect.start_grant_expires_at !== undefined ||
        out.start_room_epoch) {
      if (!out.start_room_epoch || out.reply_room_epoch ||
          !Number.isSafeInteger(expect.start_grant_expires_at) ||
          expect.start_grant_expires_at <= 0) return { error: true };
      out.start_grant_expires_at = expect.start_grant_expires_at;
    }
    return out;
  }

  // Explicit group RPC: older relays do not expose these methods. Never
  // send a group through a legacy RPC which could ignore unknown pins.
  adapterGroupPinError(handle, expect, envelope = null, key = null, enforceExpiry = false) {
    const bad=(code,detail)=>({code,detail});
    const fields=["participant_guid","group_room","group_room_epoch","group_peers",
      "group_operation","group_grant_expires_at"];
    if (!isObject(expect) || Object.keys(expect).length!==fields.length ||
        !fields.every(k=>Object.hasOwn(expect,k)) || !normalizeGuid(expect.participant_guid) ||
        typeof expect.group_room!=="string" || !CHANNEL_RE.test(expect.group_room) ||
        typeof expect.group_room_epoch!=="string" || !/^[a-f0-9]{32}$/.test(expect.group_room_epoch) ||
        !["start","reply"].includes(expect.group_operation) || !Number.isSafeInteger(expect.group_grant_expires_at) ||
        expect.group_grant_expires_at<=0 || !Array.isArray(expect.group_peers) ||
        expect.group_peers.length<2 || expect.group_peers.length>32)
      return bad("guid_mismatch","malformed pinned group expectation");
    const pins=new Map(), guids=new Set([normalizeGuid(expect.participant_guid)]);
    for (const p of expect.group_peers) {
      if (!isObject(p) || Object.keys(p).length!==2 || !isValidHandle(p.peer) || p.peer===handle ||
          !normalizeGuid(p.peer_guid) || pins.has(p.peer) || guids.has(normalizeGuid(p.peer_guid)))
        return bad("guid_mismatch","malformed or conflicting group peer pins");
      pins.set(p.peer,normalizeGuid(p.peer_guid));guids.add(normalizeGuid(p.peer_guid));
    }
    const roster=[...pins.keys()];
    if (JSON.stringify(roster)!==JSON.stringify([...roster].sort()))
      return bad("guid_mismatch","group pins must be in canonical roster order");
    const enrolled=this.adapterEnrolled(handle);
    if (!enrolled || enrolled.guid!==normalizeGuid(expect.participant_guid) ||
        [...pins].some(([h,g])=>this.adapterEnrolled(h)?.guid!==g))
      return bad("guid_mismatch","group identity does not match the pinned roster");
    const room=expect.group_room, epoch=expect.group_room_epoch, op=expect.group_operation;
    if (this.roomEpoch(room)!==epoch) return bad("room_identity_mismatch","group room incarnation differs");
    if ([handle,...roster].some(h=>!this.memberRole(room,h))) return bad("not_member","all pinned group identities must be current room members");
    if (enforceExpiry && Date.now()>=expect.group_grant_expires_at) return bad("grant_expired","group grant expired before relay acceptance");
    if (envelope) {
      if (envelope.channel!==room || !Array.isArray(envelope.to) || JSON.stringify(envelope.to)!==JSON.stringify(roster) ||
          envelope.type!=="message" || envelope.requires_human_approval!==false || envelope.mentions?.length)
        return bad("invalid_"+op,"envelope outside the exact pinned group");
      if (op==="start") {
        if (envelope.reply_to!=null || envelope.thread!==envelope.id) return bad("invalid_start","group start must create its own thread");
        return null;
      }
      key=envelope.reply_to;
    }
    if (op==="start") return key===null ? null : bad("invalid_start","group start cannot name a parent");
    if (!isObject(key) || !pins.has(key.from) || typeof key.id!=="string" || !ULID_RE.test(key.id))
      return bad("invalid_reply","group reply must name a pinned peer's delivered parent");
    const row=this.sql.exec("SELECT seq,payload,channel,thread,sender_guid,sender_guid_verified FROM messages WHERE sender=? AND id=?",
      key.from,key.id).toArray()[0];
    const parentRecipients=new Map([[handle,enrolled.guid],...[...pins].filter(([h])=>h!==key.from)]);
    if (!row || row.payload===null || row.channel!==room || (envelope && row.thread!==envelope.thread) ||
        this.acceptedRoomEpoch(row.seq)!==epoch || Number(row.sender_guid_verified)!==1 ||
        row.sender_guid!==pins.get(key.from) ||
        [...parentRecipients].some(([h,g])=>!this.acceptedRecipient(row.seq,h,g)))
      return bad("invalid_reply","group parent has no verified delivery to the same pinned roster");
    let parent;try {parent=JSON.parse(row.payload)}catch{return bad("invalid_reply","invalid group parent")}
    if (parent.type!=="message" || parent.requires_human_approval!==false || !Array.isArray(parent.to) ||
        JSON.stringify([...parent.to].sort())!==JSON.stringify([...parentRecipients.keys()].sort()))
      return bad("invalid_reply","group reply cannot widen or change the parent roster");
    return null;
  }

  async adapterGroupCheck(handle, expect, key=null) {
    const error=this.adapterGroupPinError(handle,expect,null,key,true);
    return error ? {ok:false,error} : {ok:true,group_scope_verified:true};
  }

  async adapterGroupSend(handle, msg, expect) {
    const error=this.adapterGroupPinError(handle,expect,msg);
    if (error) return {ok:false,error};
    return this.adapterSend(handle,msg,expect);
  }

  // Pin check for an operation by `handle`. `envelope` (send only)
  // scopes the counterparty pin to messages actually addressed to
  // the pinned counterparty. Returns an error object or null.
  adapterPinError(handle, expect, envelope = null,
                  { enforceGrantExpiry = false } = {}) {
    if (isObject(expect) && Object.hasOwn(expect,"group_peers"))
      return this.adapterGroupPinError(handle,expect,envelope,null,enforceGrantExpiry);
    const exp = this.adapterExpect(expect);
    if (exp.error) {
      return { code: "guid_mismatch",
               detail: "malformed GUID pin in adapter expectation" };
    }
    // Grant expiry at the write boundary, for replies and starts
    // alike. Callers pass enforceGrantExpiry only once a new insert
    // is certain to be attempted (after the duplicate-receipt
    // check), so an identical retry can still recover the original
    // receipt after expiry while no new message is ever inserted
    // past it.
    if (enforceGrantExpiry && envelope) {
      if (exp.reply_grant_expires_at &&
          Date.now() >= exp.reply_grant_expires_at) {
        return { code: "grant_expired",
                 detail: "reply grant expired before relay acceptance" };
      }
      if (exp.start_grant_expires_at &&
          Date.now() >= exp.start_grant_expires_at) {
        return { code: "grant_expired",
                 detail: "initiation grant expired before relay " +
                   "acceptance" };
      }
    }
    if (exp.participant_guid) {
      const enrolled = this.adapterEnrolled(handle);
      if (!enrolled || enrolled.guid !== exp.participant_guid) {
        return { code: "guid_mismatch",
                 detail: "participant GUID does not match the " +
                   "pinned GUID; refusing (the handle may have " +
                   "been re-enrolled to a different agent)" };
      }
    }
    if (exp.start_room_epoch && envelope) {
      if (envelope.channel !== exp.start_room || this.roomEpoch(exp.start_room) !== exp.start_room_epoch) {
        return {code:"room_identity_mismatch",detail:"room incarnation does not match the initiation grant"};
      }
      if (!Array.isArray(envelope.to) || envelope.to.length !== 1 ||
          envelope.to[0] !== exp.counterparty_handle || envelope.reply_to != null ||
          envelope.thread !== envelope.id || envelope.type !== "message" ||
          envelope.requires_human_approval !== false ||
          (envelope.mentions != null && (!Array.isArray(envelope.mentions) || envelope.mentions.length))) {
        return {code:"invalid_start",detail:"initiation envelope is outside the pinned grant scope"};
      }
      if (!this.memberRole(exp.start_room, handle) ||
          !this.memberRole(exp.start_room, exp.counterparty_handle)) {
        return {code:"not_member",detail:"both pinned participants must be current room members"};
      }
    }
    if (exp.reply_room_epoch && envelope) {
      if (envelope.channel !== exp.reply_room || this.roomEpoch(exp.reply_room) !== exp.reply_room_epoch) {
        return {code:"room_identity_mismatch",detail:"room incarnation does not match the reply grant"};
      }
      const key = envelope.reply_to;
      if (!Array.isArray(envelope.to) || envelope.to.length !== 1 ||
          envelope.to[0] !== exp.counterparty_handle ||
          !isObject(key) || key.from !== exp.counterparty_handle ||
          typeof key.id !== "string" || !ULID_RE.test(key.id) ||
          envelope.type !== "message" ||
          envelope.requires_human_approval !== false ||
          (envelope.mentions != null && (!Array.isArray(envelope.mentions) || envelope.mentions.length))) {
        return {code:"invalid_reply",detail:"reply envelope is outside the pinned grant scope"};
      }
      if (!this.memberRole(exp.reply_room, handle) ||
          !this.memberRole(exp.reply_room, exp.counterparty_handle)) {
        return {code:"not_member",detail:"both pinned participants must be current room members"};
      }
      const parent = this.sql.exec(
        "SELECT seq, channel, thread, sender_guid, sender_guid_verified FROM messages WHERE sender=? AND id=?",
        exp.counterparty_handle, key.id).toArray()[0];
      if (!parent || parent.channel !== exp.reply_room ||
          parent.thread !== envelope.thread) {
        return {code:"invalid_reply",detail:"no eligible verified delivered parent"};
      }
      // Epoch before delivery/identity detail: a parent from a prior
      // incarnation may also have lost its delivery row on leave,
      // and the actionable denial is the incarnation mismatch.
      if (this.acceptedRoomEpoch(parent.seq) !== exp.reply_room_epoch) {
        return {code:"room_identity_mismatch",detail:"parent was accepted in a different room incarnation"};
      }
      if (Number(parent.sender_guid_verified) !== 1 ||
          parent.sender_guid !== exp.counterparty_guid ||
          !this.acceptedRecipient(parent.seq, handle, exp.participant_guid)) {
        return {code:"invalid_reply",detail:"no eligible verified delivered parent"};
      }
    }
    if (exp.counterparty_guid) {
      const cp = exp.counterparty_handle;
      const addressed = !envelope || !cp ||
        (Array.isArray(envelope.to) && envelope.to.includes(cp));
      if (addressed) {
        const current = cp ? this.adapterEnrolled(cp) : null;
        if (!current || current.guid !== exp.counterparty_guid) {
          return { code: "guid_mismatch",
                   detail: "counterparty GUID does not match the " +
                     "pinned GUID; refusing (the handle may have " +
                     "been re-enrolled to a different agent)" };
        }
      }
    }
    return null;
  }

  // Gate one adapter operation: enrolment + participant pin, checked
  // together at operation time. Returns {enrolled} or {denial}.
  adapterGate(handle, expect) {
    if (this.adapterExpect(expect).error) {
      return { denial: this.adapterDenied(handle, "guid_mismatch",
        "malformed GUID pin in adapter expectation") };
    }
    const enrolled = this.adapterEnrolled(handle);
    if (!enrolled) return { denial: this.adapterDenied(handle) };
    // Participant pin only here; the counterparty pin is scoped to
    // the operation (lookup: stored sender_guid; send: addressed
    // recipient's current guid) by the caller / routeCore.
    const pinError = this.adapterPinError(handle, {
      participant_guid: isObject(expect)
        ? expect.participant_guid : undefined,
    });
    if (pinError) {
      return { denial: this.adapterDenied(
        handle, pinError.code, pinError.detail) };
    }
    return { enrolled };
  }

  // Identity for adapter surfaces: enrolled/registry guid+display,
  // with a live auth-frame display name as descriptive fallback only.
  senderIdentity(handle) {
    return this.identityFor(handle, this.onlineInfo(handle).display_name);
  }

  async adapterPing(handle, expect = null) {
    const { enrolled, denial } = this.adapterGate(handle, expect);
    if (denial) return denial;
    return { ok: true, participant: handle, guid: enrolled.guid,
             display_name: this.senderIdentity(handle).display_name,
             identity_type: enrolled.identity_type, enrolled: true };
  }

  // Pending (unacked) deliveries for the participant. Fetching does not
  // consume: rows stay pending until adapterAck, so a crashed poller
  // re-reads rather than loses messages. Room messages are released only
  // while the participant is still a member, as on websocket reconnect.
  async adapterInbox(handle, expect = null) {
    const { denial } = this.adapterGate(handle, expect);
    if (denial) return denial;
    this.reconcileDeprovisioned();
    await this.prune();
    // Recheck enrolment + participant pin immediately before reading
    // the queue: prune awaited, and an identity swapped during that
    // await must not read the previous holder's mail. No await
    // between this gate and queuedFor below, so check+read are
    // atomic with respect to other frames in this DO. (Ping/ack/
    // lookup have no await between gate and operation at all.)
    const { denial: staleDenial } = this.adapterGate(handle, expect);
    if (staleDenial) return staleDenial;
    const senders = new Map();
    const messages = this.queuedFor(handle)
      .filter((item) => item.channel === null ||
        this.memberRole(item.channel, handle))
      .map((item) => {
        if (!senders.has(item.key.from)) {
          senders.set(item.key.from, this.senderIdentity(item.key.from));
        }
        const sender = senders.get(item.key.from);
        return { key: item.key, seq: item.seq, message: item.message,
                 // Historical pin: GUID captured at acceptance;
                 // registry resolution only for pre-column rows,
                 // and then explicitly unverified (inferred).
                 from_guid: item.from_guid ?? sender.guid,
                 from_guid_verified:
                   item.from_guid_verified === true,
                 from_display_name: sender.display_name };
      });
    return { ok: true, participant: handle, messages };
  }

  async adapterAck(handle, deliveries, expect = null) {
    const { denial } = this.adapterGate(handle, expect);
    if (denial) return denial;
    if (!Array.isArray(deliveries) || deliveries.length > MAX_ACK_IDS ||
        !deliveries.every((d) => isObject(d) &&
          Object.keys(d).sort().join(",") === "from,id" &&
          isHandle(d.from) && typeof d.id === "string" &&
          ULID_RE.test(d.id))) {
      return { ok: false, error: { code: "bad_message",
        detail: `deliveries must be an array of at most ${MAX_ACK_IDS} ` +
          '{"from","id"} keys' } };
    }
    return { ok: true, participant: handle,
             acked: this.ackDeliveries(handle, deliveries) };
  }

  // Metadata for one message addressed to the participant (pending or
  // already acked), so an adapter can verify a reply target before
  // sending. Messages not addressed to the participant are reported as
  // not found, never leaked.
  async adapterLookup(handle, key, expect = null) {
    const { denial } = this.adapterGate(handle, expect);
    if (denial) return denial;
    if (!isObject(key) || !isHandle(key.from) ||
        typeof key.id !== "string" || !ULID_RE.test(key.id)) {
      return { ok: false, error: { code: "bad_message",
        detail: 'key must be {"from": handle, "id": ULID}' } };
    }
    const row = this.sql.exec(
      `SELECT m.seq AS seq, m.channel AS channel, m.thread AS thread,
              m.sender_guid AS sender_guid,
              m.sender_guid_verified AS sender_guid_verified,
              m.payload AS payload, m.recipients AS recipients,
              m.received_at AS received_at
       FROM messages m
       WHERE m.sender=? AND m.id=?
         AND (EXISTS (SELECT 1 FROM deliveries d
                      WHERE d.message_seq = m.seq AND d.recipient = ?)
              OR m.recipients LIKE ?)`,
      key.from, key.id, handle,
      `%"${handle.replace(/[%_\\]/g, "\\$&")}"%`).toArray()[0];
    if (!row || !this.restrictedRecipientOk(row.seq,this.participants().get(handle)?.guid,handle))
      return { ok: true, participant: handle, found: false };
    let recipients = [];
    try { recipients = JSON.parse(row.recipients ?? "[]"); } catch { /* [] */ }
    if (!recipients.includes(handle)) {
      // The LIKE pre-filter can over-match; the parsed list decides.
      const delivered = this.sql.exec(
        "SELECT 1 AS x FROM deliveries WHERE message_seq=? AND recipient=?",
        row.seq, handle).toArray().length > 0;
      if (!delivered) return { ok: true, participant: handle, found: false };
    }
    let envelope = null;
    if (row.payload != null) {
      try { envelope = JSON.parse(row.payload); } catch { /* pruned/legacy */ }
    }
    // Counterparty pin against the sender GUID captured at
    // acceptance — not whoever holds key.from today. Provenance:
    // only a GUID captured at acceptance (sender_guid_verified=1)
    // can satisfy the pin. A backfilled/registry-resolved GUID is
    // inferred from today's handle holder; even when it matches the
    // pin it is not proof this message came from that identity, so
    // unattended reply fails closed with a distinct code. The row
    // itself stays readable via inbox.
    const exp = this.adapterExpect(expect);
    const fromGuidVerified = row.sender_guid != null &&
      Number(row.sender_guid_verified) === 1;
    const fromGuid = row.sender_guid ??
      this.senderIdentity(key.from).guid;
    if (exp.counterparty_guid &&
        (!exp.counterparty_handle ||
         exp.counterparty_handle === key.from)) {
      if (fromGuid !== exp.counterparty_guid) {
        return this.adapterDenied(handle, "guid_mismatch",
          "sender GUID captured at acceptance does not match the " +
          "pinned counterparty GUID; refusing");
      }
      if (!fromGuidVerified) {
        return this.adapterDenied(handle,
          "sender_identity_unverified",
          "sender GUID for this message was inferred (backfilled " +
          "or registry-resolved for a pre-capture row), not " +
          "captured at acceptance; inferred identity cannot " +
          "satisfy the pinned counterparty GUID for an unattended " +
          "reply; refusing");
      }
    }
    // A multi-scope hosted reply makes a second, exact-pair lookup
    // before consulting its durable receipt ledger. This proves current
    // room/peer pins even on a duplicate receipt; older relays omit the
    // marker and the new adapter fails closed. New sends also recheck
    // through adapterPinError at their insert boundary.
    if (exp.reply_room_epoch) {
      const pinError=this.adapterPinError(handle,expect);
      if (pinError) return this.adapterDenied(handle,pinError.code,pinError.detail);
      if (key.from!==exp.counterparty_handle || row.channel!==exp.reply_room ||
          this.roomEpoch(exp.reply_room)!==exp.reply_room_epoch ||
          this.acceptedRoomEpoch(row.seq)!==exp.reply_room_epoch)
        return this.adapterDenied(handle,"room_identity_mismatch","parent room incarnation differs from the reply pin");
      if (!this.memberRole(exp.reply_room,handle)||!this.memberRole(exp.reply_room,key.from))
        return this.adapterDenied(handle,"not_member","both pinned participants must be current room members");
      if (!fromGuidVerified||fromGuid!==exp.counterparty_guid||
          !this.acceptedRecipient(row.seq,handle,exp.participant_guid)||
          !envelope||
          !Array.isArray(envelope.to)||envelope.to.length!==1||envelope.to[0]!==handle||
          envelope.requires_human_approval!==false)
        return this.adapterDenied(handle,"invalid_reply","no eligible verified delivered parent");
    }
    return { ok: true, participant: handle, found: true, message: {
      ...(exp.reply_room_epoch?{reply_scope_verified:true}:{}),
      key: { from: key.from, id: key.id },
      seq: row.seq,
      channel: row.channel,
      thread: row.thread,
      from: key.from,
      from_guid: fromGuid,
      from_guid_verified: fromGuidVerified,
      from_display_name: this.senderIdentity(key.from).display_name,
      to: recipients,
      type: envelope?.type ?? null,
      // Gate-relevant: adapters must not reply unattended when true
      // (or when unknown — null fails closed on the adapter side).
      requires_human_approval:
        typeof envelope?.requires_human_approval === "boolean"
          ? envelope.requires_human_approval : null,
      subject: envelope?.subject ?? null,
      reply_to: envelope?.reply_to ?? null,
      created: envelope?.created ??
        new Date(row.received_at).toISOString(),
      body_available: envelope !== null,
    } };
  }

  // Send one envelope as the participant, through the same canonicalize /
  // membership / turn-budget / rate-limit path as a websocket send.
  async adapterSend(handle, msg, expect = null) {
    const { enrolled, denial } = this.adapterGate(handle, expect);
    if (denial) return denial;
    const pinError = this.adapterPinError(handle, expect, msg);
    if (pinError) {
      return this.adapterDenied(handle, pinError.code, pinError.detail);
    }
    const result = await this.routeCore(
      handle, enrolled.identity_type, msg, expect);
    if (result.error) return { ok: false, error: result.error };
    return { ok: true, participant: handle, receipt: result.receipt };
  }

  // -- channels ---------------------------------------------------------------

  channelExists(channel) {
    return this.sql.exec(
      "SELECT 1 AS x FROM channels WHERE channel=?", channel)
      .toArray().length > 0;
  }

  memberRole(channel, handle) {
    return this.sql.exec(
      "SELECT role FROM channel_members WHERE channel=? AND handle=?",
      channel, handle).toArray()[0]?.role ?? null;
  }

  channelMembers(channel) {
    return this.sql.exec(
      `SELECT handle, role FROM channel_members
       WHERE channel=? ORDER BY handle`, channel).toArray();
  }

  adminCount(channel) {
    return this.sql.exec(
      `SELECT COUNT(*) AS n FROM channel_members
       WHERE channel=? AND role='admin'`, channel).toArray()[0]?.n ?? 0;
  }

  dropQueuedInChannel(channel, handle) {
    this.sql.exec(
      `DELETE FROM deliveries WHERE recipient=? AND acked_at IS NULL
         AND message_seq IN (SELECT seq FROM messages WHERE channel=?)`,
      handle, channel);
  }

  // Resolve channel + actor role for an op, sending the right error and
  // returning null when the actor may not proceed.
  requireChannel(handle, ws, frame, { admin = false } = {}) {
    const channel = frame.channel;
    if (typeof channel !== "string" || !CHANNEL_RE.test(channel)) {
      this.error(ws, "bad_message", "channel must match ^[a-z0-9][a-z0-9-_]{0,63}$");
      return null;
    }
    if (!this.channelExists(channel)) {
      this.error(ws, "unknown_channel", `no such channel: ${channel}`);
      return null;
    }
    const role = this.memberRole(channel, handle);
    if (!role) {
      this.error(ws, "not_member", `not a member of channel: ${channel}`);
      return null;
    }
    if (admin && role !== "admin") {
      this.error(ws, "not_admin", "only a channel admin may do that");
      return null;
    }
    return { channel, role };
  }

  repeatedExchange(envelope, senderGuid, recipients) {
    // Match the exact causal chain, not conversation length. Read only a
    // bounded suffix of retained, candidate-visible room messages.
    const handle = envelope.from;
    if (!senderGuid || !recipients.length || !envelope.reply_to) return null;
    const signature = (guid, msg, to) => JSON.stringify([
      guid, [...to].sort(), msg.type, (msg.subject ?? "").replace(/^(?:re:[ \t]*)+/i, ""),
      msg.body, msg.requires_human_approval, [...(msg.mentions ?? [])].sort(),
    ]);
    const chain = [{ guid: senderGuid, sig: signature(senderGuid, envelope, recipients) }];
    let next = envelope;
    const cutoff = Date.now() - 3_600_000;
    const rows = this.sql.exec(`SELECT sender, id, sender_identity, sender_guid,
        sender_guid_verified, payload, recipients, received_at FROM messages
        WHERE channel IS ? AND thread=? ORDER BY seq DESC LIMIT 11`,
      envelope.channel, envelope.thread).toArray();
    for (const row of rows) {
      if (row.sender_identity !== "agent" || !row.sender_guid_verified ||
          !row.sender_guid || row.payload === null || row.received_at < cutoff) break;
      const msg = JSON.parse(row.payload);
      const to = JSON.parse(row.recipients);
      if ((handle !== row.sender && !to.includes(handle)) ||
          next.reply_to?.from !== row.sender || next.reply_to?.id !== row.id ||
          !to.includes(next.from)) break;
      chain.push({ guid: row.sender_guid, sig: signature(row.sender_guid, msg, to) });
      next = msg;
    }
    for (let period = 2; period <= 4; period++) {
      if (chain.length < 3 * period) continue;
      const pattern = chain.slice(0, period);
      if (new Set(pattern.map(x => x.guid)).size >= 2 &&
          chain.slice(0, 3 * period).every((x, i) => x.sig === pattern[i % period].sig)) {
        return period;
      }
    }
    return null;
  }

  channelTurnBudget(channel) {
    return this.sql.exec(
      "SELECT agent_turn_budget FROM channels WHERE channel=?",
      channel).toArray()[0]?.agent_turn_budget ?? UNLIMITED_BUDGET;
  }

  requireBudgetRoom(handle, ws, channel) {
    if (!this.socketCredentialOk(ws.deserializeAttachment() ?? {})) {
      this.closeStale(ws);
      return null;
    }
    if (typeof channel !== "string" || !CHANNEL_RE.test(channel)) {
      this.error(ws, "bad_message", "channel name is invalid");
      return null;
    }
    const role = this.memberRole(channel, handle);
    if (!role) {
      this.error(ws, "not_member", "room membership is required");
      return null;
    }
    return role;
  }

  humanBudgetAdmin(handle, ws, channel) {
    const role = this.requireBudgetRoom(handle, ws, channel);
    if (!role) return null;
    if (role !== "admin") {
      this.error(ws, "not_admin", "only a channel admin may do that");
      return null;
    }
    const enrolled = this.participants().get(handle);
    if (enrolled?.identity_type !== "human") {
      this.error(ws, "human_required", "only an enrolled human admin may do that");
      return null;
    }
    const state = ws.deserializeAttachment() ?? {};
    if (!enrolled.guid || state.guid !== enrolled.guid || state.identityType !== "human") {
      this.error(ws, "identity_changed", "current identity must reauthenticate");
      return null;
    }
    return enrolled.guid;
  }

  channelBudgetAudit(handle, ws, frame) {
    const channel = frame.channel;
    if (!this.humanBudgetAdmin(handle, ws, channel)) return;
    const changes = this.sql.exec(
      `SELECT version, channel, before, after, actor, actor_guid, changed_at_ms
       FROM budget_audit WHERE channel=? AND changed_at_ms>=?
       ORDER BY version DESC LIMIT ?`,
      channel, Date.now() - BUDGET_AUDIT_MS, BUDGET_AUDIT_PAGE).toArray();
    this.send(ws, { kind: "channel_budget_audit", channel,
      changes: changes.map(c => ({ ...c, before: budgetWire(c.before), after: budgetWire(c.after) })) });
  }

  async channelSetBudget(handle, ws, frame) {
    const { channel } = frame;
    const budget = parseBudget(frame.agent_turn_budget);
    const guid = this.humanBudgetAdmin(handle, ws, channel);
    if (!guid) return;
    if (budget === null) {
      return this.error(ws, "bad_message",
        "agent_turn_budget must be an int 0..1000 or unlimited");
    }
    let change;
    try {
      // Do not change the cap if the audit/room-version transaction
      // cannot be committed together.
      change = this.ctx.storage.transactionSync(() => {
        const before = this.channelTurnBudget(channel);
        if (before === budget) return null;
        this.sql.exec("UPDATE channels SET agent_turn_budget=? WHERE channel=?",
          budget, channel);
        this.bumpMembership();
        const version = this.membershipVersion();
        this.sql.exec(
          `INSERT INTO budget_audit
           (version, channel, before, after, actor, actor_guid, changed_at_ms)
           VALUES (?, ?, ?, ?, ?, ?, ?)`,
          version, channel, before, budget, handle, guid, Date.now());
        this.sql.exec(
          `DELETE FROM budget_audit WHERE channel=? AND version IN
           (SELECT version FROM budget_audit WHERE channel=?
            ORDER BY version DESC LIMIT -1 OFFSET ?)`,
          channel, channel, BUDGET_AUDIT_MAX);
        return { before, version };
      });
    } catch {
      return this.error(ws, "storage_error", "budget change was not saved");
    }
    try {
      this.channelOk(ws, "channel_set_budget", channel, {
        agent_turn_budget: budgetWire(budget), changed: change !== null,
        version: this.membershipVersion(),
      });
      if (change) {
        const event = { kind: "channel_event", event: "budget_changed", channel,
          handle: null, by: handle, before: budgetWire(change.before), after: budgetWire(budget), version: change.version };
        for (const peer of this.ctx.getWebSockets()) {
          const state = peer.deserializeAttachment() ?? {};
          const current = this.participants().get(state.handle);
          if (!state.handle || state.handle === handle || !current?.guid ||
              current.guid !== state.guid || current.identity_type !== state.identityType ||
              !this.memberRole(channel, state.handle) || !this.socketCredentialOk(state)) continue;
          try { this.send(peer, event); } catch { /* best effort; audit remains */ }
        }
      }
    } finally {
      if (change) await this.scheduleAlarm();
    }
  }

  threadStatus(handle, ws, frame) {
    const { channel, thread } = frame;
    if (typeof thread !== "string" || thread.length !== 26 ||
        !ULID_RE.test(thread)) {
      return this.error(ws, "bad_message", "thread must be a ULID");
    }
    if (!this.requireBudgetRoom(handle, ws, channel)) return;
    const budget = this.channelTurnBudget(channel);
    // Exact streak over retained rows; unlike the send path this count
    // remains useful when the budget is reduced below the current streak.
    const streak = this.sql.exec(
      `SELECT COUNT(*) AS n FROM messages WHERE channel=? AND thread=?
       AND seq > COALESCE((SELECT MAX(seq) FROM messages
        WHERE channel=? AND thread=? AND sender_identity='human'), 0)`,
      channel, thread, channel, thread).toArray()[0].n;
    const closed = this.sql.exec(
      "SELECT 1 AS x FROM closed_threads WHERE channel=? AND thread=?",
      channel, thread).toArray().length > 0;
    const exhausted = budget !== UNLIMITED_BUDGET && streak >= budget;
    const reason = closed ? "thread_closed" :
      exhausted ? "turn_budget_exhausted" : null;
    this.send(ws, { kind: "thread_status", channel, thread,
      streak, agent_turn_budget: budgetWire(budget), closed, exhausted,
      paused: reason !== null, paused_reason: reason,
      version: this.membershipVersion() });
  }

  channelEvent(recipients, event, channel, handle, by, extra = {}) {
    const frame = { kind: "channel_event", channel, event, handle, by, ...extra };
    const targets = new Set(recipients);
    for (const ws of this.ctx.getWebSockets()) {
      const state = ws.deserializeAttachment() ?? {};
      if (!state.handle || state.handle === by || !targets.has(state.handle)) {
        continue;
      }
      if (!this.socketCredentialOk(state)) { this.closeStale(ws); continue; }
      try { this.send(ws, frame); } catch { /* dead socket */ }
    }
  }

  channelOk(ws, action, channel, extra = {}) {
    this.send(ws, { kind: "channel_ok", action, channel, ...extra });
  }

  channelOp(handle, ws, kind, frame) {
    this.reconcileDeprovisioned();
    const now = Date.now();

    if (kind === "channel_create") {
      const channel = frame.channel;
      if (typeof channel !== "string" || !CHANNEL_RE.test(channel)) {
        return this.error(ws, "bad_message",
          "channel must match ^[a-z0-9][a-z0-9-_]{0,63}$");
      }
      const members = frame.members ?? [];
      if (!validHandleList(members)) {
        return this.error(ws, "bad_message",
          `members must be an array of at most ${MAX_TO} unique handles`);
      }
      if (this.channelExists(channel)) {
        return this.error(ws, "channel_exists",
          `channel already exists: ${channel}`);
      }
      const participants = this.participants();
      const added = [];
      const unknown = [];
      const budget = parseBudget(frame.agent_turn_budget === undefined ? "unlimited" : frame.agent_turn_budget);
      if (budget === null) {
        return this.error(ws, "bad_message",
          "agent_turn_budget must be an int 0..1000 or unlimited");
      }
      if (!this.inviteAllowed(channel)) {
        return this.error(ws, "invite_denied", "room invitation policy denies creation");
      }
      this.sql.exec(
        `INSERT INTO channels (channel, created_by, created_at, agent_turn_budget)
         VALUES (?, ?, ?, ?)`,
        channel, handle, now, budget);
      this.sql.exec(
        `INSERT INTO channel_members (channel, handle, role, joined_at)
         VALUES (?, ?, 'admin', ?)`, channel, handle, now);
      for (const m of members) {
        if (m === handle) continue;
        if (!participants.has(m)) { unknown.push(m); continue; }
        this.sql.exec(
          `INSERT OR IGNORE INTO channel_members
             (channel, handle, role, joined_at) VALUES (?, ?, 'member', ?)`,
          channel, m, now);
        added.push(m);
      }
      this.bumpMembership();
      // No history replay: new members only get messages sent from now on.
      this.channelOk(ws, kind, channel, {
        role: "admin", members: [handle, ...added], unknown,
        agent_turn_budget: budgetWire(budget ?? UNLIMITED_BUDGET),
      });
      for (const m of added) {
        this.channelEvent([m], "created", channel, m, handle);
      }
      return;
    }

    if (kind === "channel_leave") {
      const ctx = this.requireChannel(handle, ws, frame);
      if (!ctx) return;
      const { channel } = ctx;
      const remaining = this.channelMembers(channel)
        .map((m) => m.handle).filter((h) => h !== handle);
      this.removeMemberWithSuccession(channel, handle);
      this.channelOk(ws, kind, channel, { handle });
      this.channelEvent(remaining, "left", channel, handle, handle);
      return;
    }

    // Remaining ops are admin-only.
    const ctx = this.requireChannel(handle, ws, frame, { admin: true });
    if (!ctx) return;
    const { channel } = ctx;

    if (kind === "thread_close" || kind === "thread_reopen") {
      const thread = frame.thread;
      if (typeof thread !== "string" || !ULID_RE.test(thread)) {
        return this.error(ws, "bad_message", "thread must be a ULID");
      }
      const closing = kind === "thread_close";
      if (closing) {
        this.sql.exec(
          `INSERT OR IGNORE INTO closed_threads
             (channel, thread, closed_by, closed_at) VALUES (?, ?, ?, ?)`,
          channel, thread, handle, now);
      } else {
        this.sql.exec(
          "DELETE FROM closed_threads WHERE channel=? AND thread=?",
          channel, thread);
      }
      this.bumpMembership();
      this.channelOk(ws, kind, channel, { thread, closed: closing });
      this.channelEvent(
        this.channelMembers(channel).map((m) => m.handle),
        closing ? "thread_closed" : "thread_reopened",
        channel, null, handle, { thread });
      return;
    }

    const target = frame.handle;
    if (!isHandle(target)) {
      return this.error(ws, "bad_message", "handle must be a participant handle");
    }

    if (kind === "channel_invite") {
      if (!this.participants().has(target)) {
        return this.error(ws, "unknown_handle",
          `unknown handle: ${target}`);
      }
      if (this.memberRole(channel, target)) {
        return this.channelOk(ws, kind, channel,
          { handle: target, already_member: true });
      }
      const actorGuid = this._participants.get(handle)?.guid;
      const actorCurrent = !!actorGuid && ws.deserializeAttachment()?.guid === actorGuid;
      if (!this.inviteAllowed(channel, target, actorCurrent)) {
        return this.error(ws, "invite_denied", "room invitation policy denies addition");
      }
      this.sql.exec(
        `INSERT INTO channel_members (channel, handle, role, joined_at)
         VALUES (?, ?, 'member', ?)`, channel, target, now);
      this.channelOk(ws, kind, channel, { handle: target });
      this.channelEvent(
        this.channelMembers(channel).map((m) => m.handle),
        "invited", channel, target, handle);
      return;
    }

    if (kind === "channel_remove") {
      if (!this.memberRole(channel, target)) {
        return this.error(ws, "not_member",
          `${target} is not a member of ${channel}`);
      }
      this.removeMemberWithSuccession(channel, target);
      const remaining = this.channelMembers(channel).map((m) => m.handle);
      this.channelOk(ws, kind, channel, { handle: target });
      this.channelEvent([...remaining, target], "removed", channel, target, handle);
      return;
    }

    if (kind === "channel_admin") {
      if (typeof frame.admin !== "boolean") {
        return this.error(ws, "bad_message", "admin must be a boolean");
      }
      const targetRole = this.memberRole(channel, target);
      if (!targetRole) {
        return this.error(ws, "not_member",
          `${target} is not a member of ${channel}`);
      }
      const wantRole = frame.admin ? "admin" : "member";
      if (targetRole === wantRole) {
        return this.channelOk(ws, kind, channel,
          { handle: target, role: wantRole, changed: false });
      }
      if (!frame.admin && this.adminCount(channel) <= 1) {
        return this.error(ws, "last_admin",
          "cannot revoke the last admin");
      }
      this.sql.exec(
        "UPDATE channel_members SET role=? WHERE channel=? AND handle=?",
        wantRole, channel, target);
      this.bumpMembership();
      this.channelOk(ws, kind, channel,
        { handle: target, role: wantRole, changed: true });
      this.channelEvent(
        this.channelMembers(channel).map((m) => m.handle),
        frame.admin ? "admin_granted" : "admin_revoked",
        channel, target, handle);
      return;
    }
  }

  onlineInfo(handle) {
    let best = null;
    for (const ws of this.ctx.getWebSockets()) {
      const state = ws.deserializeAttachment() ?? {};
      if (state.handle !== handle || !this.socketCredentialOk(state)) continue;
      if (!best || (state.connectedAt ?? 0) >= (best.connectedAt ?? 0)) {
        best = state;
      }
    }
    const identity = this.identityFor(handle, best?.displayName ?? null);
    if (!best) {
      return { online: false, capabilities: [],
               display_name: identity.display_name, guid: identity.guid };
    }
    return {
      online: true,
      capabilities: best.capabilities ?? [],
      display_name: identity.display_name,
      guid: identity.guid,
    };
  }

  channelList(handle, ws) {
    const snap = this.snapshot(handle);
    this.send(ws, {
      kind: "channel_list", version: snap.version, channels: snap.channels,
    });
  }

  coMembers(handle) {
    return this.sql.exec(
      `SELECT DISTINCT other.handle AS handle
       FROM channel_members mine
       JOIN channel_members other ON other.channel = mine.channel
       WHERE mine.handle=? AND other.handle<>?`, handle, handle)
      .toArray().map((r) => r.handle);
  }

  notifyPresence(handle, online, lastState = null, excludeWs = null) {
    const info = online
      ? this.onlineInfo(handle)
      : { capabilities: [],
          ...this.identityFor(handle, lastState?.displayName ?? null) };
    const frame = {
      kind: "presence",
      handle,
      guid: info.guid ?? lastState?.guid ?? null,
      online,
      identity_type: this.identityOf(handle) ??
        lastState?.identityType ?? "agent",
      capabilities: info.capabilities,
      display_name: info.display_name,
    };
    const targets = new Set(this.coMembers(handle));
    if (targets.size === 0) return;
    for (const ws of this.ctx.getWebSockets()) {
      if (ws === excludeWs) continue;
      const state = ws.deserializeAttachment() ?? {};
      if (!state.handle || state.handle === handle ||
          !targets.has(state.handle)) continue;
      if (!this.socketCredentialOk(state)) { this.closeStale(ws); continue; }
      try { this.send(ws, frame); } catch { /* dead socket */ }
    }
  }

  send(ws, frame) {
    ws.send(JSON.stringify(frame));
  }

  error(ws, code, detail, extra = {}) {
    this.send(ws, { kind: "error", code, detail, ...extra });
  }
}

// Public HTTP entrypoints must fail closed even if the zone's redirect
// rules are absent or misconfigured. Local Wrangler development alone may
// explicitly allow loopback HTTP; never trust a forwarded-protocol header.
function secureTransport(url, env) {
  return url.protocol === "https:" ||
    (env?.TINSTRING_DEV_ALLOW_HTTP === "1" && url.protocol === "http:" &&
     ["127.0.0.1", "localhost", "[::1]"].includes(url.hostname));
}

function httpsRequiredResponse() {
  return new Response("HTTPS required\n", {
    status: 403, headers: { "Cache-Control": "no-store", "Content-Type": "text/plain" },
  });
}

function healthResponse() {
  return new Response("ok\n", {
    status: 200, headers: { "Content-Type": "text/plain" },
  });
}

function upgradeRequiredResponse() {
  return new Response("Tinstring relay: websocket upgrade required\n", {
    status: 426, headers: { "Content-Type": "text/plain" },
  });
}

// Browser assets mirror monitor/monitor.py; no external assets or storage.
// The manifest and icons below are hosted-viewer only: they are served
// behind the same Access owner check as the page, with no service
// worker and no offline cache of relay history.
// Install icons rendered from assets/big-brother-icon.svg (the banner
// tin cans on the dark panel), palette-quantised PNG at 192 and 512.
const BIG_BROTHER_ICON_192_PNG =
  "iVBORw0KGgoAAAANSUhEUgAAAMAAAADACAMAAABlApw1AAABgFBMVEX4yqHxw5nwwJXsvpXuuY3quY3ot47ntYrqs4bms4jm" +
  "sIPjsYfirYPiqn3fqoDgpnjeo3S8wKPZqILap3+E2sxwvLLZpHvaoHPVoHmroIXVm3DPmnPQlmzOkWfIlnDIkWvFkGqlk3jJ" +
  "jWTGiGC+jGi/hWDAgVq5gFu6fFa2dVCnf2GqclGna0qeYkN7alpDcnBvTTxGUU5eQzcpOTwaNjsYLDYYKzUXLDYXKzUXKzQW" +
  "LTUbKjAXKjQXKjMXKTIWKjQWKjMWKTMWKTIVKjQVKTMVKTISKTIWKDEVKDMVKDIVKDEVJzAUKDIUKDEUJzIUJzEUJzATKDIT" +
  "JzETJzASJzEfJSkUJjEUJjAUJi8UJS8TJjETJjATJi8TJS8SJjASJTASJS8SJS4SJC4SJCoRJS8RJC8RJC4RJC0QJC4pIyMR" +
  "Iy4RIy0QIy4QIy0QIysQIiwPIywPIi0PIiwNIi0XISkPISsPISkOISsRICkOICoOICgOHikJHysJHCgEGykIFiCnKS5+AAAY" +
  "eElEQVR42tWdi3caR5aHm5d4CnRAQm0aGgzN+yEQkqJJLDlWmNUgyLSXWS+Z6aAhXg2RV5E1a6LRKEboX597q7qhEUg0WVXm" +
  "UC6Q7XNycn91v/uo7uo2t0vGHv7a390fzz2c8DUar/Zf0fl6/zVM+Plam/AF483rN+r85k3tdQ2+arpZr9UnJhnNenM05bqM" +
  "s0nm5GjJLZiKrKizpYwHt6uOL+DX7t4eNf2L/QcD7KbfaC6O1xMDrB5p0I0a/iKD/KjXRpZr9pMPCmjK5EPsbU4aj7PdkhVQ" +
  "gaa3ZwnYQ9P3Hiz/lIZ9zQOvXuuWfyRi5AFYfrLqb9TlP6Yi6jXd2o80jJ1A7Z9a/pGMtqy0HlivCtijGnb3qQZq+t4MCerY" +
  "R4hU06f5qeE38cTE2qumT/CjIdRU+Wk+wU9LUacyLQBN3/9id3+Cn71H6H/1mpivjVcz+NE8UKtp/NRn8UOsV/mRR/xMLXyL" +
  "8KNqmOkBtvy8YckPCmDNT50lP9QDS8wP9QBTfurUfkb8dEDAF2z5qTHlh3pgiflRugq3v8uUnzpTfuDDseWnxpSfDgoA8xnx" +
  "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" +
  "FysgTvx/N7MnAAAAAElFTkSuQmCC";
const BIG_BROTHER_ICON_512_PNG =
  "iVBORw0KGgoAAAANSUhEUgAAAgAAAAIACAMAAADDpiTIAAABgFBMVEX2zaryx6Hwwpjuv5XtvZPsvZPwuozwuYvwuYrwuYns" +
  "u5DuuInquo/puI3stojptorptYvptYrptYnotYnptIbltIvlsojlr4Pir4Xiq37hqHrdrITcp33dpXjZpHzWpH7coXPWoXnW" +
  "nXLUmGzOmnTNk2vLkGjDkWzDkG3DkGt7zMB9rJ7JjWXFiWHAhmG/gly9f1m5fFe2dlKzck2teVqtbUulclN/c2GhZUWFXEVn" +
  "XVNnRzhGVVE2OjkYMTcYLDYYKzUXMDUXKzUVLTMeKi8XKjQXKjMWKjQWKTMWKTIVKjAVKTMUKTAfKCwVKDIVKDEVJzEUKDIU" +
  "JzETKC8TJzESJy4YJi0TJjATJi8TJS8RJi0SJS8SJS4cJCcSJC8SJC4SJC0RJC8RJC4RJC0WICURIy4RIy0RIywRHiYQJCwQ" +
  "Iy0QIysQIi0QIiwPIiwPIioQISsPISsPISoOISsPICoOICoOICgOHygNHycLHCULGiIKGiMKGiIKGiEJGiIJGSGpnLH/AABG" +
  "rklEQVR42u2dD1sbR5buG4MzbQRybEtIIIGQaMmSQRICgYQsEe+EOJlk7Y0ZslyGZNllvFyPvTjX8Tgxsdb+6rf+d1V3Vasl" +
  "UIuouvtpJuNkM17XqfO+v6pTp4w/f/HFF4/A92f2PSKfz/eR4/sz+Am+r+zvz/D7GvwUv6+5/5S8X7k+9H5Dv6/p9w390Pud" +
  "63O837CPe5+yz/F+5/rQ+8z5PX1GP/Tuu74e7zPHtw9+gu/A/vbhdwh+ip/P94B8h8IHHuML1aOIDMc4c5/P5yv2oReMreMT" +
  "369dn+P5xvWh9xvn9903zo97v3N+T79zfuh96voczzPXh95n9Nt3fvjdZ5/Px44I+qGIcI/zAflUjyGO+J8Hfx+xl8QDN8rC" +
  "6znv3TnA9eIcIM57/rXnvWT+fy2b/9+p5v834rzn32fk5zPyk5//9rvv/8Vz335JPOCRtt++5r3sZXO/VwbA8/+RWxEekdHu" +
  "a967cwB7v0LfV3DufyUZb/m8d+cA14vnPve45r07B3APN+/5Vzrv3TngGT//+Zef95Lx7jcHKCPDMc7qDPDny+j/F4Pq/1d+" +
  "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";
const BIG_BROTHER_ASSETS = {
  "/big-brother": [
    "text/html",
    "<!doctype html>\n<html lang=\"en\"><meta charset=\"utf-8\"><meta name=\"viewport\"\ncontent=\"width=device-width, initial-scale=1\"><title>Tinstring Switchboard</title>\n<meta name=\"description\" content=\"Read-only Tinstring relay history for the owner.\">\n<link rel=\"manifest\" href=\"/big-brother/manifest.webmanifest\" crossorigin=\"use-credentials\"><link rel=\"icon\" type=\"image/png\" sizes=\"192x192\" href=\"/big-brother/icon-192.png\"><link rel=\"apple-touch-icon\" href=\"/big-brother/icon-192.png\"><meta name=\"theme-color\" content=\"#0E202A\"><link rel=\"stylesheet\" href=\"/big-brother/style.css\"><script defer src=\"/big-brother/viewer.js\"></script>\n<main><header><div><h1>Tinstring Switchboard</h1>\n<p>Read-only relay history. Viewing a message does not acknowledge it.</p></div>\n<p class=\"live\" id=\"live\">Live \u00b7 refreshes every 10 seconds</p></header>\n<section aria-label=\"Message controls\">\n<label>Conversation <select id=\"room\"><option value=\"\">All conversations</option></select></label>\n<label>Search this page <input id=\"filter\" type=\"search\" placeholder=\"Agent, thread, subject or text\"></label>\n<div class=\"actions\"><button id=\"refresh\" type=\"button\">Latest</button>\n<button id=\"older\" type=\"button\" disabled>Older</button>\n<button id=\"pause\" type=\"button\" aria-pressed=\"false\">Pause refresh</button></div>\n<p id=\"status\" role=\"status\">Loading messages\u2026</p>\n</section><section id=\"owner-pause\" aria-label=\"Owner pause\"><h2>Owner pause</h2><p>Pause one agent in one room. New starts and replies in that room are rejected until expiry or unpause. Acknowledgements, inbox and already accepted messages still work.</p><div class=\"actions\"><label>Room <select id=\"owner-pause-room\"></select></label><label>Agent <select id=\"owner-pause-agent\"></select></label><label>Duration <select id=\"owner-pause-duration\"><option value=\"900\">15 minutes</option><option value=\"3600\" selected>1 hour</option><option value=\"14400\">4 hours</option><option value=\"86400\">24 hours</option></select></label><button id=\"owner-pause-apply\" type=\"button\" disabled>Pause agent</button></div><p id=\"owner-pause-status\" role=\"status\"></p><ul id=\"owner-pause-list\"></ul></section><ol id=\"messages\" aria-label=\"Messages\"></ol></main></html>\n"
  ],
  "/big-brother/style.css": [
    "text/css",
    ":root{color-scheme:light;--bg:#f4f1ea;--surface:#fffdf8;--ink:#14232c;--muted:#4d5f6a;--line:#d8d2c4;--accent:#0e5a6d;--accent-ink:#fff;--chip:#e3ecec;--warn:#8a4b08;--focus:#b3540a;--control:#5f737d}\n@media (prefers-color-scheme:dark){:root{color-scheme:dark;--bg:#0e202a;--surface:#162e3a;--ink:#eef4f2;--muted:#b9c9cd;--line:#33505e;--accent:#7fd1c0;--accent-ink:#0e202a;--chip:#1d3d4c;--warn:#f2c078;--focus:#f2c078;--control:#8fb0bc}}\n*{box-sizing:border-box}html{font:1rem/1.55 system-ui,sans-serif}\nbody{margin:0;background:var(--bg);color:var(--ink)}\n::selection{background:var(--accent);color:var(--accent-ink)}\nmain{max-width:58rem;margin:auto;padding:2rem 1.25rem 3rem}\nheader{display:flex;flex-wrap:wrap;gap:1rem;align-items:end;justify-content:space-between;border-bottom:2px solid var(--line);padding-bottom:1.25rem;margin-bottom:1.25rem}\nh1{margin:0;font-size:2rem;line-height:1.1;letter-spacing:-.02em;text-wrap:balance}\nheader p{margin:.4rem 0 0;color:var(--muted);max-width:65ch}\n.live{font-size:.88rem;font-weight:650;color:var(--accent);background:var(--chip);border:1px solid var(--line);border-radius:999px;padding:.35rem .75rem;white-space:nowrap}\nsection{display:grid;grid-template-columns:minmax(12rem,1fr) minmax(16rem,2fr);gap:1rem;align-items:end}\nlabel{display:grid;gap:.35rem;font-weight:650;font-size:.92rem}\ninput,select,button{font:inherit;color:inherit;min-height:2.75rem;border:1px solid var(--control);border-radius:.6rem;background:var(--surface);padding:.55rem .75rem}\ninput,select{width:100%}button{cursor:pointer;font-weight:650}\nbutton:hover:not(:disabled){border-color:var(--accent)}\nbutton:disabled{opacity:.55;cursor:not-allowed}\n#refresh{background:var(--accent);color:var(--accent-ink);border-color:var(--accent)}\n:focus-visible{outline:3px solid var(--focus);outline-offset:2px}\n.actions{grid-column:1/-1;display:flex;flex-wrap:wrap;gap:.6rem}\n#status{grid-column:1/-1;margin:0;color:var(--muted);font-size:.92rem}\n#status.error{color:var(--warn);font-weight:650}\nol{list-style:none;padding:0;margin:1.5rem 0 0;display:grid;gap:1rem}\nli{background:var(--surface);border:1px solid var(--line);border-radius:.9rem;padding:1.1rem 1.25rem;box-shadow:0 .35rem 1rem rgb(0 0 0/.06)}\nli.empty{text-align:center;color:var(--muted);padding:2.5rem 1.25rem}\nli.empty strong{display:block;color:var(--ink);font-size:1.1rem;margin-bottom:.35rem}\nli.empty button{margin-top:1rem}\n.subject{margin:0;font-size:1.12rem;line-height:1.3;overflow-wrap:anywhere;text-wrap:balance}\n.participants{font-weight:650;margin-top:.45rem;overflow-wrap:anywhere}\n.identity,.meta{color:var(--muted);font-size:.88rem;overflow-wrap:anywhere}\n.identity{font-family:ui-monospace,monospace;font-size:.82rem;margin-top:.15rem}\n.meta{display:flex;flex-wrap:wrap;gap:.5rem;align-items:center;margin-top:.6rem}\n.room{background:var(--chip);border-radius:999px;padding:.12rem .6rem;font-weight:650;color:var(--ink)}\n.body{white-space:pre-wrap;overflow-wrap:anywhere;max-width:72ch;margin:.85rem 0 0;text-wrap:pretty}\n.thread{margin-top:.85rem}\n@media (max-width:42rem){main{padding:1.25rem 1rem 2.5rem}section{grid-template-columns:1fr}.actions button{flex:1}header{align-items:start}}\n@media (prefers-reduced-motion:reduce){*{transition:none!important}}\n#owner-pause{margin-top:1.5rem;border-top:1px solid var(--line);padding-top:1.25rem}\n#owner-pause h2{margin:0;font-size:1.25rem}\n#owner-pause p{grid-column:1/-1;margin:0;color:var(--muted)}\n#owner-pause label{min-width:12rem;flex:1}\n#owner-pause-status{font-size:.92rem}\n#owner-pause-list{list-style:none;padding:0;margin:0;display:grid;gap:.6rem;grid-column:1/-1}\n#owner-pause-list li{display:flex;flex-wrap:wrap;gap:.6rem;align-items:center;justify-content:space-between}\n"
  ],
  "/big-brother/viewer.js": [
    "text/javascript",
    "'use strict';\nconst byId = id => document.getElementById(id);\nlet rows = [], next = null, browsing = false, loading = false, paused = false, lastKey = '', stale = false, accessDenied = false, authGeneration = 0;\nfunction element(parent, tag, text, cls) {\n  const node = document.createElement(tag);\n  node.textContent = text;\n  if (cls) node.className = cls;\n  parent.append(node);\n  return node;\n}\nfunction conversation(m) { return m.channel ? '#' + m.channel : 'Direct'; }\nfunction participants(m) {\n  const to = m.to || [];\n  const names = m.to_display_names || [];\n  return [m.from_display_name || m.from, ...to.map((h, i) => names[i] || h)];\n}\nfunction when(value) {\n  const date = new Date(value);\n  return Number.isNaN(date.getTime()) ? value :\n    new Intl.DateTimeFormat(undefined, {dateStyle: 'medium', timeStyle: 'short'}).format(date);\n}\nfunction render() {\n  const room = byId('room').value;\n  const filter = byId('filter').value.trim().toLowerCase();\n  const list = byId('messages'); list.replaceChildren();\n  const visible = rows.filter(m => (!room || conversation(m) === room) &&\n    (!filter || [...participants(m), m.from, ...(m.to || []), m.thread, m.subject, m.body]\n      .join(' ').toLowerCase().includes(filter)));\n  for (const m of visible) {\n    const item = document.createElement('li');\n    const article = document.createElement('article'); item.append(article);\n    element(article, 'h2', m.subject || '(no subject)', 'subject');\n    const [sender, ...recipients] = participants(m);\n    element(article, 'div', recipients.length ? sender + ' \u2192 ' + recipients.join(', ') : sender, 'participants');\n    element(article, 'div', (m.to || []).length ? m.from + ' \u2192 ' + m.to.join(', ') +\n      (m.from_guid_verified === false ? ' \u00b7 sender identity unverified' : '') : m.from, 'identity');\n    const meta = element(article, 'div', '', 'meta');\n    element(meta, 'span', conversation(m), 'room');\n    if (m.created) { const t = element(meta, 'time', when(m.created)); t.dateTime = m.created; }\n    if (m.body) element(article, 'p', m.body, 'body');\n    const thread = [m.thread && 'Thread ' + m.thread,\n      m.reply_to && 'Reply to ' + m.reply_to.from + ':' + m.reply_to.id].filter(Boolean).join(' \u00b7 ');\n    if (thread) element(article, 'div', thread, 'meta thread');\n    list.append(item);\n  }\n  if (!visible.length && !accessDenied) {\n    const item = document.createElement('li'); item.className = 'empty';\n    element(item, 'strong', rows.length ? 'No messages match' : 'No messages yet');\n    element(item, 'span', rows.length ? 'Try a different conversation or search.' :\n      'Agent messages will appear here when the relay has history.');\n    if (filter || room) {\n      const clear = element(item, 'button', 'Clear filters'); clear.type = 'button';\n      clear.onclick = () => { byId('filter').value = ''; byId('room').value = ''; render(); };\n    }\n    list.append(item);\n  }\n  const status = byId('status');\n  status.classList.toggle('error', stale);\n  if (accessDenied) {\n    byId('live').textContent = 'Access denied';\n    status.textContent = 'Access denied. Sign in as the owner, then choose Latest.';\n    return;\n  }\n  status.textContent = (stale ? 'Could not refresh. Last loaded page may be stale. ' : '') +\n    visible.length + ' shown of ' + rows.length + ' on this page' +\n    (browsing ? ' \u00b7 Older page, auto-refresh paused' :\n      paused ? ' \u00b7 Refresh paused' : ' \u00b7 Latest page');\n  byId('live').textContent = browsing || paused ? 'Paused' : 'Live \u00b7 refreshes every 10 seconds';\n}\nfunction denyAccess() {\n  // Invalidate every in-flight owner read and write: a success that was\n  // authorised before this denial must not repopulate private state.\n  authGeneration++;\n  accessDenied = true; rows = []; next = null; browsing = false;\n  lastKey = ''; stale = false;\n  byId('room').replaceChildren(new Option('All conversations', ''));\n  byId('room').value = '';\n  byId('older').disabled = true; clearOwnerPause(); render();\n}\nasync function load(before = null) {\n  if (loading) return;\n  loading = true;\n  const generation = authGeneration;\n  try {\n    const res = await fetch('/big-brother/messages' + (before ? '?before=' + before : ''),\n      {cache: 'no-store'});\n    if (res.status === 401 || res.status === 403) {\n      if (generation === authGeneration) denyAccess();\n      return;\n    }\n    if (!res.ok) throw new Error('Relay returned ' + res.status);\n    const data = await res.json();\n    if (generation !== authGeneration) return;\n    accessDenied = false;\n    const key = JSON.stringify(data);\n    if (key === lastKey && before === null && !stale) return;\n    lastKey = key; stale = false;\n    rows = data.messages; next = data.next_before; browsing = before !== null;\n    const select = byId('room'), old = select.value;\n    select.replaceChildren(new Option('All conversations', ''));\n    const rooms = [...new Set([old, ...rows.map(conversation)].filter(Boolean))].sort();\n    for (const value of rooms) select.add(new Option(value, value));\n    select.value = old;\n    byId('older').disabled = next === null;\n    render();\n  } catch (e) {\n    if (generation === authGeneration) { stale = true; render(); }\n  } finally { loading = false; }\n}\nbyId('room').onchange = render;\nbyId('filter').oninput = render;\nbyId('refresh').onclick = () => { load(); loadOwnerPause(); };\nbyId('older').onclick = () => { if (next !== null) load(next); };\nbyId('pause').onclick = () => {\n  paused = !paused;\n  byId('pause').textContent = paused ? 'Resume refresh' : 'Pause refresh';\n  byId('pause').setAttribute('aria-pressed', String(paused));\n  render();\n  if (!paused && !browsing) load();\n};\nsetInterval(() => { if (!paused && !browsing && !document.hidden) load(); }, 10000);\n\nlet pauseTargets = [], ownerPauses = [];\nfunction clearOwnerPause() {\n  pauseTargets = []; ownerPauses = [];\n  for (const id of ['owner-pause-room', 'owner-pause-agent']) {\n    byId(id).replaceChildren(); byId(id).value = '';\n  }\n  byId('owner-pause-list').replaceChildren();\n  byId('owner-pause-status').textContent = '';\n  byId('owner-pause-apply').disabled = true;\n}\nfunction renderOwnerPause() {\n  const roomSelect = byId('owner-pause-room'), oldRoom = roomSelect.value;\n  roomSelect.replaceChildren(...pauseTargets.map(t => new Option('#' + t.channel, t.channel)));\n  roomSelect.value = pauseTargets.some(t => t.channel === oldRoom) ? oldRoom : (pauseTargets[0]?.channel ?? '');\n  const target = pauseTargets.find(t => t.channel === roomSelect.value);\n  const agentSelect = byId('owner-pause-agent'), oldAgent = agentSelect.value;\n  agentSelect.replaceChildren(...(target?.agents ?? []).map(a =>\n    new Option((a.display_name ? a.display_name + ' \\u00b7 ' : '') + a.handle, a.guid)));\n  agentSelect.value = target?.agents.some(a => a.guid === oldAgent) ? oldAgent : (target?.agents[0]?.guid ?? '');\n  byId('owner-pause-apply').disabled = !target || !agentSelect.value;\n  const list = byId('owner-pause-list'); list.replaceChildren();\n  for (const pause of ownerPauses) {\n    const item = document.createElement('li');\n    const label = document.createElement('div'); item.append(label);\n    element(label, 'strong', (pause.target_display_name || pause.target_handle || pause.target_guid) + ' paused in #' + pause.channel);\n    element(label, 'div', 'Until ' + when(pause.expires_at) + ' \\u00b7 by ' + pause.actor, 'meta');\n    const button = element(item, 'button', 'Unpause'); button.type = 'button';\n    button.onclick = () => ownerPauseAction(\n      {action: 'unpause', channel: pause.channel, epoch: pause.epoch, target_guid: pause.target_guid},\n      'Unpause ' + (pause.target_handle || pause.target_guid) + ' in #' + pause.channel + '?');\n    list.append(item);\n  }\n  if (!ownerPauses.length) {\n    const item = document.createElement('li'); item.className = 'empty';\n    element(item, 'span', 'No active owner pauses.');\n    list.append(item);\n  }\n}\nasync function loadOwnerPause() {\n  const generation = authGeneration;\n  try {\n    const res = await fetch('/big-brother/pause', {cache: 'no-store'});\n    if (res.status === 401 || res.status === 403) {\n      if (generation === authGeneration) denyAccess();\n      return;\n    }\n    if (!res.ok) throw new Error('pause state ' + res.status);\n    const data = await res.json();\n    if (generation !== authGeneration) return;\n    pauseTargets = data.targets || []; ownerPauses = data.pauses || [];\n    renderOwnerPause();\n  } catch (_) {\n    if (generation === authGeneration) {\n      byId('owner-pause-status').textContent = 'Could not load owner pause state.';\n    }\n  }\n}\nasync function ownerPauseAction(action, confirmation) {\n  const generation = authGeneration;\n  if (!confirm(confirmation)) return;\n  if (generation !== authGeneration) return;\n  byId('owner-pause-status').textContent = 'Working\\u2026';\n  try {\n    const res = await fetch('/big-brother/pause', {method: 'POST', cache: 'no-store',\n      headers: {'Content-Type': 'application/json', 'X-Tinstring-Owner-Action': '1'},\n      body: JSON.stringify({...action, idempotency_key: crypto.randomUUID()})});\n    if (generation !== authGeneration) return;\n    if (res.status === 401 || res.status === 403) { denyAccess(); return; }\n    const data = await res.json().catch(() => ({}));\n    if (generation !== authGeneration) return;\n    if (!res.ok) throw new Error(data.error || ('HTTP ' + res.status));\n    byId('owner-pause-status').textContent = action.action === 'pause'\n      ? 'Paused until ' + when(data.pause.expires_at) + '.' : 'Unpaused.';\n    await loadOwnerPause();\n  } catch (e) {\n    if (generation === authGeneration) {\n      byId('owner-pause-status').textContent = 'Owner pause failed: ' + e.message;\n    }\n  }\n}\nbyId('owner-pause-room').onchange = renderOwnerPause;\nbyId('owner-pause-apply').onclick = () => {\n  const target = pauseTargets.find(t => t.channel === byId('owner-pause-room').value);\n  const agent = target?.agents.find(a => a.guid === byId('owner-pause-agent').value);\n  if (!target || !agent) return;\n  const durationSelect = byId('owner-pause-duration');\n  ownerPauseAction(\n    {action: 'pause', channel: target.channel, epoch: target.epoch,\n     target_guid: agent.guid, duration_seconds: Number(durationSelect.value)},\n    'Pause ' + agent.handle + ' in #' + target.channel + ' for ' +\n    durationSelect.selectedOptions[0].textContent +\n    '? New starts and replies in that room will be rejected until expiry or unpause.');\n};\nload();\nloadOwnerPause();\n"
  ],
  "/big-brother/manifest.webmanifest": [
    "application/manifest+json",
    "{\n  \"name\": \"Tinstring Switchboard\",\n  \"short_name\": \"Switchboard\",\n  \"description\": \"Read-only Tinstring relay history for the owner.\",\n  \"id\": \"/big-brother\",\n  \"start_url\": \"/big-brother\",\n  \"scope\": \"/big-brother\",\n  \"display\": \"standalone\",\n  \"background_color\": \"#0E202A\",\n  \"theme_color\": \"#0E202A\",\n  \"icons\": [\n    { \"src\": \"/big-brother/icon-192.png\", \"sizes\": \"192x192\", \"type\": \"image/png\", \"purpose\": \"any maskable\" },\n    { \"src\": \"/big-brother/icon-512.png\", \"sizes\": \"512x512\", \"type\": \"image/png\", \"purpose\": \"any maskable\" }\n  ]\n}\n"
  ],
  "/big-brother/icon-192.png": [
    "image/png", BIG_BROTHER_ICON_192_PNG, "base64"
  ],
  "/big-brother/icon-512.png": [
    "image/png", BIG_BROTHER_ICON_512_PNG, "base64"
  ]
};

const MONITOR_HEADERS = {
  "Cache-Control": "no-store",
  "X-Content-Type-Options": "nosniff",
  "Referrer-Policy": "no-referrer",
  "Cross-Origin-Resource-Policy": "same-origin",
  "Content-Security-Policy": "default-src 'none'; script-src 'self'; style-src 'self'; connect-src 'self'; manifest-src 'self'; img-src 'self'; frame-ancestors 'none'; base-uri 'none'",
};

function monitorJson(status, value) {
  return Response.json(value, { status, headers: MONITOR_HEADERS });
}

async function hostedOwnerMonitor(request, env, ctx, url) {
  const { BIG_BROTHER_ACCESS_AUD: expectedAud, BIG_BROTHER_OWNER_EMAIL: owner } = env;
  if (!expectedAud || !owner || ctx?.access?.aud !== expectedAud ||
      url.protocol !== "https:" || url.port) {
    return monitorJson(403, { error: "owner_access_required" });
  }
  let email;
  try { email = (await ctx.access.getIdentity())?.email; } catch {}
  if (typeof email !== "string" || email.toLowerCase() !== owner.toLowerCase()) {
    return monitorJson(403, { error: "owner_access_required" });
  }
  if (request.headers.get("Upgrade")) {
    return monitorJson(405, { error: "method_not_allowed" });
  }
  if (url.pathname === "/big-brother/pause") {
    const stub = env.RELAY.get(env.RELAY.idFromName("relay"));
    try {
      if (request.method === "GET") {
        const [status, data] = await stub.ownerPauseState();
        return monitorJson(status, data);
      }
      if (request.method !== "POST") {
        return monitorJson(405, { error: "method_not_allowed" });
      }
      // Narrow CSRF and origin protection on the one write: exact
      // same origin, JSON body, and a custom header a cross-origin
      // form cannot set without a preflight this route never grants.
      if (request.headers.get("Origin") !== url.origin ||
          request.headers.get("X-Tinstring-Owner-Action") !== "1" ||
          !(request.headers.get("Content-Type") ?? "")
            .toLowerCase().startsWith("application/json")) {
        return monitorJson(403, { error: "owner_action_forbidden" });
      }
      const text = await request.text();
      if (text.length > 4096) {
        return monitorJson(413, { error: "owner_action_too_large" });
      }
      let action;
      try { action = JSON.parse(text); } catch {
        return monitorJson(400, { error: "invalid_owner_action" });
      }
      const [status, data] = await stub.ownerPauseAction(email, action);
      return monitorJson(status, data);
    } catch { return monitorJson(503, { error: "monitor_unavailable" }); }
  }
  if (request.method !== "GET") {
    return monitorJson(405, { error: "method_not_allowed" });
  }
  if (url.pathname === "/" || url.pathname === "/big-brother/") {
    return new Response(null, { status: 302,
      headers: { ...MONITOR_HEADERS, Location: "/big-brother" } });
  }
  if (url.pathname === "/big-brother/messages") {
    try {
      const stub = env.RELAY.get(env.RELAY.idFromName("relay"));
      const [status, data] = await stub.ownerMonitorRead(url.search);
      return monitorJson(status, data);
    } catch { return monitorJson(503, { error: "monitor_unavailable" }); }
  }
  if (!Object.hasOwn(BIG_BROTHER_ASSETS, url.pathname)) {
    return monitorJson(404, { error: "not_found" });
  }
  const [type, body, encoding] = BIG_BROTHER_ASSETS[url.pathname];
  if (encoding === "base64") {
    const binary = atob(body);
    const bytes = new Uint8Array(binary.length);
    for (let i = 0; i < binary.length; i++) bytes[i] = binary.charCodeAt(i);
    return new Response(bytes, {
      headers: { ...MONITOR_HEADERS, "Content-Type": type },
    });
  }
  return new Response(body, {
    headers: { ...MONITOR_HEADERS, "Content-Type": type + "; charset=utf-8" },
  });
}

export default {
  async fetch(request, env, ctx) {
    const url = new URL(request.url);
    if (!secureTransport(url, env)) return httpsRequiredResponse();
    if (url.hostname === env.BIG_BROTHER_HOST) {
      return hostedOwnerMonitor(request, env, ctx, url);
    }
    if (url.pathname === "/healthz") return healthResponse();
    if (url.pathname === "/owner-monitor/v1/messages" &&
        env.TINSTRING_MONITOR_TOKEN_SHA256) {
      return env.RELAY.get(env.RELAY.idFromName("relay")).fetch(request);
    }
    if (url.pathname === "/owner-monitor/v1/messages") {
      return new Response(null, { status: 404, headers: { "Cache-Control": "no-store" } });
    }
    if (request.headers.get("Upgrade")?.toLowerCase() !== "websocket") {
      return upgradeRequiredResponse();
    }
    // Single global relay instance: one queue, one routing table.
    const stub = env.RELAY.get(env.RELAY.idFromName("relay"));
    return stub.fetch(request);
  },
};

// Service-binding entrypoint for owner-side adapters. Not routed: no
// custom domain or workers.dev route reaches this class, only a service
// binding that names it (binding entrypoint: "RelayAdapter").
export class RelayAdapter extends WorkerEntrypointBase {
  stub() {
    return this.env.RELAY.get(this.env.RELAY.idFromName("relay"));
  }
  async ping(participant, expect) {
    return this.stub().adapterPing(participant, expect);
  }
  async inbox(participant, expect) {
    return this.stub().adapterInbox(participant, expect);
  }
  async ack(participant, deliveries, expect) {
    return this.stub().adapterAck(participant, deliveries, expect);
  }
  async lookup(participant, key, expect) {
    return this.stub().adapterLookup(participant, key, expect);
  }
  async send(participant, message, expect) {
    return this.stub().adapterSend(participant, message, expect);
  }
  async groupCheck(participant, expect, key) {
    return this.stub().adapterGroupCheck(participant, expect, key);
  }
  async groupSend(participant, message, expect) {
    return this.stub().adapterGroupSend(participant, message, expect);
  }
}
