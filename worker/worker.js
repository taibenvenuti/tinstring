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
function parseParticipantEntries(raw) {
  const out = new Map();
  if (!raw) return out;
  let data;
  try { data = JSON.parse(raw); } catch { return out; }
  const map = isObject(data) ? (data.participants ?? data) : null;
  if (!isObject(map)) return out;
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
    this._renamesRaw = undefined;
    this._participants = new Map();  // effective (active, non-blocked)
    this._identityRows = new Map();  // registry cache: handle -> row
    this._configNonEmpty = false;
    this._participantsSyncFailed = false;
    try {
      this.initSchema();
    } catch (e) {
      // Never brick the DO on a migration hiccup; core tables are created
      // idempotently and legacy tables (if any) are retried next start.
      console.error("Tinstring schema init failed", e);
      try { this.createCoreTables(); } catch { /* surfaced on first use */ }
    }
    // Seed the identity registry / apply renames on init (idempotent;
    // also re-applied whenever PARTICIPANTS/IDENTITY_RENAMES change).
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
      CREATE INDEX IF NOT EXISTS idx_messages_received
        ON messages (received_at);
      CREATE INDEX IF NOT EXISTS idx_messages_channel_thread
        ON messages (channel, thread, seq);
      CREATE INDEX IF NOT EXISTS idx_deliveries_recipient
        ON deliveries (recipient, acked_at);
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
        "SELECT message_seq, recipient, acked_at FROM deliveries " +
        "WHERE acked_at IS NOT NULL AND typeof(acked_at)='text'").toArray();
      for (const r of rows) {
        this.sql.exec(
          "UPDATE deliveries SET acked_at=? WHERE message_seq=? AND recipient=?",
          parseEpochMs(r.acked_at), r.message_seq, r.recipient);
      }
      // received_at likewise: numeric/ISO text from predecessor builds.
      const msgs = this.sql.exec(
        "SELECT seq, received_at FROM messages " +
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

  // Effective participants: active entries only (retired tombstones and
  // tombstone-blocked re-enrolments excluded), each with a resolved
  // guid. Recomputed — with identity-registry seeding and rename
  // migration — whenever PARTICIPANTS or IDENTITY_RENAMES changes.
  participants() {
    const raw = this.env?.PARTICIPANTS;
    const renamesRaw = this.env?.IDENTITY_RENAMES;
    if (raw !== this._participantsRaw || renamesRaw !== this._renamesRaw) {
      try {
        this.syncIdentity(raw, renamesRaw);
        this._participantsSyncFailed = false;
        this._participantsRaw = raw;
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

  syncIdentity(raw, renamesRaw) {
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
    const enrolled = [...participants.keys()];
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
      if (stored || audits) {
        const pruneAt = now + DAY_MS;
        if (next === null || pruneAt < next) next = pruneAt;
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
    // original incarnation, actual delivery and current membership.
    return this.sql.exec(`SELECT 1 WHERE NOT EXISTS (SELECT 1 FROM restricted_mcp_messages WHERE message_seq=?)
      OR EXISTS (
        SELECT 1 FROM acceptance_recipients a JOIN messages m ON m.seq=a.message_seq
        WHERE a.message_seq=? AND a.guid=? AND (m.channel IS NULL OR EXISTS (
          SELECT 1 FROM acceptance_rooms ar
          JOIN room_epochs re ON re.channel=m.channel AND re.epoch=ar.epoch
          JOIN channel_members cm ON cm.channel=m.channel AND cm.handle=?
          JOIN deliveries d ON d.message_seq=m.seq AND d.recipient=cm.handle
          WHERE ar.message_seq=m.seq)))`,seq,seq,guid ?? null,handle).toArray().length > 0;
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
    return isObject(grant) && (Object.hasOwn(grant,"room") || Object.hasOwn(grant,"room_epoch")) ? 2 : 1;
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
    const fields = ["sender_guid", "peer", "peer_guid", "reply", "start", "expires_at", "reply_daily", "start_daily"];
    const roomScoped = isObject(grant) && (Object.hasOwn(grant,"room") || Object.hasOwn(grant,"room_epoch"));
    if (roomScoped) fields.push("room","room_epoch");
    if (this._participantsSyncFailed || !isObject(grant) || Object.keys(grant).length !== fields.length ||
        !fields.every(k => Object.hasOwn(grant, k)) || entry.identity_type !== "agent" ||
        normalizeGuid(grant.sender_guid) !== entry.guid || !entry.guid ||
        (socketState && socketState.identityType !== "agent") ||
        !isValidHandle(grant.peer) || grant.peer === handle || !normalizeGuid(grant.peer_guid) ||
        ![grant.reply, grant.start].every(v => typeof v === "boolean") ||
        ![grant.reply_daily, grant.start_daily].every(v => Number.isInteger(v) && v >= 1 && v <= 1000)) {
      return denied("mcp_not_enrolled", "valid restricted outbound enrollment required");
    }
    const room = roomScoped ? grant.room : null, epoch = roomScoped ? grant.room_epoch : null;
    if (roomScoped && (typeof room !== "string" || room.match(CHANNEL_RE)?.[0] !== room ||
        typeof epoch !== "string" || epoch.length!==32 || !/^[a-f0-9]{32}$/.test(epoch)))
      return denied("mcp_not_enrolled", "valid pinned room incarnation required");
    const pinFields = ["participant_guid","peer","peer_guid",...(roomScoped?["room","room_epoch"]:[])];
    const expiry = grant.expires_at;
    if (typeof expiry !== "string" || !/^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z$/.test(expiry) || expiry.startsWith("0000") || !Number.isFinite(Date.parse(expiry)) || new Date(expiry).toISOString() !== expiry.replace("Z", ".000Z"))
      return denied("mcp_not_enrolled", "valid UTC expiry required");
    const now = Date.now();
    if (!lookupOnly && now >= Date.parse(expiry)) return denied("mcp_expired", "outbound enrollment expired");
    const peer = grant.peer, peerGuid = normalizeGuid(grant.peer_guid);
    if (clientExpect != null && (!isObject(clientExpect) || Object.keys(clientExpect).length!==pinFields.length ||
        !pinFields.every(k=>Object.hasOwn(clientExpect,k)) ||
        (roomScoped && (clientExpect.room!==room || clientExpect.room_epoch!==epoch)) ||
        normalizeGuid(clientExpect.participant_guid)!==entry.guid || clientExpect.peer!==peer ||
        normalizeGuid(clientExpect.peer_guid)!==peerGuid))
      return denied("mcp_pin_mismatch", "owner-supplied current identity pins do not match enrollment");
    if (envelope.to.length !== 1 || envelope.to[0] !== peer || participants.get(peer)?.guid !== peerGuid)
      return denied("mcp_wrong_peer", "recipient is not the pinned counterparty");
    if (envelope.channel !== room || envelope.type !== "message" || envelope.requires_human_approval || envelope.mentions.length)
      return denied("mcp_scope_denied", "only ordinary messages within the pinned scope are enrolled");
    if (roomScoped) {
      if (this.roomEpoch(room)!==epoch) return denied("mcp_room_mismatch","current room incarnation does not match enrollment");
      if (!this.memberRole(room,handle) || !this.memberRole(room,peer))
        return denied("not_member","both pinned participants must be current room members");
    }
    const key = envelope.reply_to, op = key === null ? "start" : "reply";
    if (!lookupOnly && !grant[op]) return denied("mcp_operation_denied", "operation is not enrolled");
    if (key === null) {
      if (envelope.thread !== envelope.id) return denied("mcp_bad_parent", "start must create its own thread");
    } else if (lookupOnly) {
      if (key.from !== peer) return denied("mcp_bad_parent", "reply receipt must name the pinned peer");
    } else {
      const parent = key.from === peer ? this.sql.exec(
        "SELECT seq, payload, channel, thread, sender_guid, sender_guid_verified FROM messages WHERE sender=? AND id=?", peer,key.id).toArray()[0]:null;
      if (!parent || parent.payload === null || parent.channel !== room || parent.thread !== envelope.thread ||
          (roomScoped && this.acceptedRoomEpoch(parent.seq)!==epoch) ||
          Number(parent.sender_guid_verified)!==1 || parent.sender_guid !== peerGuid || !this.acceptedRecipient(parent.seq,handle,entry.guid))
        return denied("mcp_bad_parent", "no eligible verified delivered parent");
      let parentEnvelope;
      try { parentEnvelope = JSON.parse(parent.payload); } catch { return denied("mcp_bad_parent", "invalid parent"); }
      if (parentEnvelope.type !== "message" || parentEnvelope.requires_human_approval || !Array.isArray(parentEnvelope.to) ||
          parentEnvelope.to.length!==1 || parentEnvelope.to[0]!==handle)
        return denied("mcp_bad_parent", "parent is not eligible scoped mail");
    }
    return { quota: { guid: entry.guid, peerGuid, op, day: Math.floor(now/DAY_MS), cap: grant[op+"_daily"] } };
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
      const scopedRoom=authority.quota && envelope.channel!==null;
      if (scopedRoom && this.acceptedRoomEpoch(prior.seq)!==this.roomEpoch(envelope.channel))
        return {error:{code:"mcp_room_mismatch",detail:"receipt is not from the pinned room incarnation"}};
      if ((lookupOnly || scopedRoom) && !this.sql.exec("SELECT 1 FROM restricted_mcp_messages WHERE message_seq=?",prior.seq).toArray().length)
        return {error:{code:"mcp_replay_identity",detail:"existing receipt is not a restricted acceptance"}};
      if (authority.quota && (Number(prior.sender_guid_verified)!==1 || prior.sender_guid!==authority.quota.guid ||
          !this.acceptedRecipient(prior.seq,envelope.to[0],authority.quota.peerGuid)))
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
    if (quota && (recipients.length!==1 || recipients[0]!==envelope.to[0]))
      return {error:{code:"mcp_scope_denied",detail:"pinned recipient is unavailable"}};
    // The durable receipt describes the online snapshot at acceptance, as
    // in the Python relay. Every delivery is durable before live push.
    const currentParticipants = this.participants();
    const senderGuid = currentParticipants.get(handle)?.guid;
    if (!senderGuid) return {error:{code:"mcp_not_enrolled",detail:"current sender identity required"}};
    const recipientGuids = new Map(recipients.map(r => [r,currentParticipants.get(r)?.guid]));
    const queuedFor = recipients.filter(r => !this.ctx.getWebSockets().some(ws => {
      const state=ws.deserializeAttachment() ?? {};
      return state.handle===r && this.socketCredentialOk(state) && (!quota || state.guid===recipientGuids.get(r));
    }));
    if (quota && typeof this.ctx?.storage?.transactionSync !== "function")
      return { error: { code:"mcp_not_enrolled", detail:"atomic acceptance storage required" } };
    const acceptedRoomEpoch = envelope.channel === null ? null : this.roomEpoch(envelope.channel);
    const result = this.inTransaction(() => {
      if (quota) {
        const count = this.sql.exec("SELECT accepted FROM mcp_daily_acceptance WHERE guid=? AND operation=? AND utc_day=?",quota.guid,quota.op,quota.day).toArray()[0]?.accepted ?? 0;
        if (count>=quota.cap) return { error: { code:"mcp_quota_exhausted", detail:"daily operation limit reached" } };
        this.sql.exec("INSERT INTO mcp_daily_acceptance VALUES (?,?,?,1) ON CONFLICT(guid,operation,utc_day) DO UPDATE SET accepted=accepted+1",quota.guid,quota.op,quota.day);
      }
      this.sql.exec(
        `INSERT INTO messages (id, sender, sender_identity, sender_guid,
          sender_guid_verified, channel, thread, payload, recipients, received_at)
         VALUES (?, ?, ?, ?, 1, ?, ?, ?, ?, ?)`,
        envelope.id,handle,identity,senderGuid,envelope.channel,envelope.thread,canonicalJson,JSON.stringify(recipients),Date.now());
      const seq = this.sql.exec("SELECT last_insert_rowid() AS seq").toArray()[0].seq;
      if (quota) this.sql.exec("INSERT INTO restricted_mcp_messages VALUES (?)",seq);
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
        const enrolled = [...participants.keys()];
        if (enrolled.length) {
          this.sql.exec(
            `DELETE FROM deliveries WHERE acked_at IS NULL
               AND recipient NOT IN (${enrolled.map(() => "?").join(",")})`,
            ...enrolled);
        } else {
          this.sql.exec(
            "DELETE FROM deliveries WHERE acked_at IS NULL");
        }
      }
      const now = Date.now();
      this.sql.exec("DELETE FROM budget_audit WHERE changed_at_ms < ?",
        now - BUDGET_AUDIT_MS);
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
      const rows = this.sql.exec(
        `SELECT seq, payload FROM messages
         WHERE payload IS NOT NULL AND (
           (NOT EXISTS (SELECT 1 FROM deliveries
                        WHERE message_seq = messages.seq)
            AND received_at < ?)
           OR (EXISTS (SELECT 1 FROM deliveries
                       WHERE message_seq = messages.seq)
               AND NOT EXISTS (SELECT 1 FROM deliveries
                               WHERE message_seq = messages.seq
                                 AND acked_at IS NULL)
               AND (SELECT MAX(CAST(acked_at AS INTEGER)) FROM deliveries
                    WHERE message_seq = messages.seq) < ?))
         ORDER BY seq LIMIT 500`, cutoff, cutoff).toArray();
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

  // Pin check for an operation by `handle`. `envelope` (send only)
  // scopes the counterparty pin to messages actually addressed to
  // the pinned counterparty. Returns an error object or null.
  adapterPinError(handle, expect, envelope = null,
                  { enforceGrantExpiry = false } = {}) {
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
    return { ok: true, participant: handle, found: true, message: {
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
const BIG_BROTHER_ASSETS = {
  "/big-brother": [
    "text/html",
    "<!doctype html>\n<html lang=\"en\"><meta charset=\"utf-8\"><meta name=\"viewport\"\ncontent=\"width=device-width, initial-scale=1\"><title>Big Brother \u00b7 Tinstring</title>\n<link rel=\"stylesheet\" href=\"/big-brother/style.css\"><script defer src=\"/big-brother/viewer.js\"></script>\n<main><header><p>TINSTRING / OWNER VIEW</p><h1>Big Brother</h1>\n<p>Read-only relay history. Viewing a message does not acknowledge it.</p></header>\n<section aria-label=\"Message controls\">\n<label>Room or direct <select id=\"room\"><option value=\"\">All conversations</option></select></label>\n<label>Filter <input id=\"filter\" type=\"search\" placeholder=\"Agent, thread, subject or text\"></label>\n<button id=\"refresh\" type=\"button\">Latest</button>\n<button id=\"older\" type=\"button\" disabled>Older</button>\n<p id=\"status\" role=\"status\">Loading\u2026</p>\n</section><ol id=\"messages\"></ol></main></html>\n"
  ],
  "/big-brother/style.css": [
    "text/css",
    "html{color-scheme:light dark;font:1rem system-ui;line-height:1.55}\nbody{margin:0}main{max-width:54rem;margin:auto;padding:1.2rem}\nheader{border-bottom:1px solid GrayText;margin-bottom:1.2rem}\nheader p:first-child{color:GrayText;font:small monospace;letter-spacing:.13em}\nh1{margin:.25rem 0}label,button{display:inline-block;margin:.35rem .7rem .35rem 0}\ninput,select,button{font:inherit;padding:.25rem .4rem;max-width:100%}\nol{list-style:none;padding:0}li{border-top:1px solid GrayText;padding:1rem 0}\n.subject{font-weight:650}.participants{font-weight:600;overflow-wrap:anywhere}\n.identity{font-size:.82rem;color:GrayText;overflow-wrap:anywhere;font-family:ui-monospace,monospace}\n.body{white-space:pre-wrap;overflow-wrap:anywhere}\n.meta{color:GrayText;font-size:.88rem;overflow-wrap:anywhere}\n"
  ],
  "/big-brother/viewer.js": [
    "text/javascript",
    "'use strict';\nconst byId = id => document.getElementById(id);\nlet rows = [], next = null, browsing = false, loading = false, accessDenied = false;\nfunction element(parent, tag, text, cls) {\n  const node = document.createElement(tag);\n  node.textContent = text;\n  if (cls) node.className = cls;\n  parent.append(node);\n}\nfunction conversation(m) { return m.channel ? '#' + m.channel : 'Direct'; }\nfunction participants(m) {\n  const to = m.to || [];\n  const names = m.to_display_names || [];\n  return [m.from_display_name || m.from, ...to.map((h, i) => names[i] || h)];\n}\nfunction render() {\n  const list = byId('messages'); list.replaceChildren();\n  if (accessDenied) {\n    byId('status').textContent = 'Access denied. Sign in as the owner, then choose Latest.';\n    return;\n  }\n  const room = byId('room').value;\n  const filter = byId('filter').value.trim().toLowerCase();\n  const visible = rows.filter(m => (!room || conversation(m) === room) &&\n    (!filter || [...participants(m), m.from, ...(m.to || []), m.thread, m.subject, m.body]\n      .join(' ').toLowerCase().includes(filter)));\n  for (const m of visible) {\n    const item = document.createElement('li');\n    element(item, 'div', m.subject || '(no subject)', 'subject');\n    const [sender, ...recipients] = participants(m);\n    element(item, 'div', sender + ' \u2192 ' + recipients.join(', '), 'participants');\n    element(item, 'div', m.from + ' \u2192 ' + (m.to || []).join(', ') +\n      (m.from_guid_verified === false ? ' \u00b7 sender identity unverified' : ''), 'identity');\n    element(item, 'div', [conversation(m), m.created].filter(Boolean).join(' \u00b7 '), 'meta');\n    element(item, 'p', m.body || '', 'body');\n    element(item, 'div', [m.thread && 'Thread ' + m.thread,\n      m.reply_to && 'Reply to ' + m.reply_to.from + ':' + m.reply_to.id]\n      .filter(Boolean).join(' \u00b7 '), 'meta');\n    list.append(item);\n  }\n  byId('status').textContent = visible.length + ' shown / ' + rows.length +\n    ' on this page' + (browsing ? ' \u00b7 Older page (auto-refresh paused)' : ' \u00b7 Latest page');\n}\nasync function load(before = null) {\n  if (loading) return;\n  loading = true;\n  try {\n    const res = await fetch('/big-brother/messages' + (before ? '?before=' + before : ''),\n      {cache: 'no-store'});\n    if (res.status === 401 || res.status === 403) {\n      accessDenied = true; rows = []; next = null; browsing = false;\n      byId('room').replaceChildren(new Option('All conversations', ''));\n      byId('room').value = '';\n      byId('older').disabled = true;\n      render();\n      return;\n    }\n    if (!res.ok) throw new Error('Relay returned ' + res.status);\n    const data = await res.json();\n    accessDenied = false;\n    rows = data.messages; next = data.next_before; browsing = before !== null;\n    const select = byId('room'), old = select.value;\n    select.replaceChildren(new Option('All conversations', ''));\n    const rooms = [...new Set([old, ...rows.map(conversation)].filter(Boolean))].sort();\n    for (const value of rooms) select.add(new Option(value, value));\n    select.value = old;\n    byId('older').disabled = next === null;\n    render();\n  } catch (e) {\n    if (accessDenied) render();\n    else byId('status').textContent = 'Could not refresh: ' + e.message +\n      ' \u00b7 Last loaded page may be stale';\n  } finally { loading = false; }\n}\nbyId('room').onchange = render;\nbyId('filter').oninput = render;\nbyId('refresh').onclick = () => load();\nbyId('older').onclick = () => { if (next !== null) load(next); };\nsetInterval(() => { if (!browsing && !document.hidden) load(); }, 10000);\nload();\n"
  ]
};

const MONITOR_HEADERS = {
  "Cache-Control": "no-store",
  "X-Content-Type-Options": "nosniff",
  "Referrer-Policy": "no-referrer",
  "Cross-Origin-Resource-Policy": "same-origin",
  "Content-Security-Policy": "default-src 'none'; script-src 'self'; style-src 'self'; connect-src 'self'; frame-ancestors 'none'; base-uri 'none'",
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
  if (request.method !== "GET" || request.headers.get("Upgrade")) {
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
  const [type, body] = BIG_BROTHER_ASSETS[url.pathname];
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
}
