// m2m relay — Cloudflare Worker + Durable Object variant.
//
// Implements the same wire protocol as ../relay/relay.py (see ../SPEC.md):
// JSON frames over one websocket, first frame auth, store-and-forward with
// per-recipient delivery rows, ack, `sent` receipt with unknown recipients.
//
// One global Durable Object instance ("relay") holds all state, so routing
// and the queue are consistent. Storage is the DO's built-in SQLite.
// WebSockets use the Hibernation API: idle connections cost nothing and
// per-connection state (authenticated handle) lives in the socket attachment.
//
// Config:
//   PARTICIPANTS  secret, JSON map of handle -> sha256 hex of the token
//                 e.g. {"tai/lodra": "<hex>", "alex/pepper": "<hex>"}
//                 (the relay.py participants.json shape
//                 {"participants": {"tai/lodra": {"token_sha256": "<hex>"}}}
//                 is also accepted)

const MESSAGE_TYPES = new Set([
  "message", "task", "result", "question", "decision", "fyi",
]);
const REQUIRED_FIELDS = [
  "m2m", "id", "channel", "thread", "from", "to", "type",
  "created", "subject", "body",
];
const AUTH_TIMEOUT_MS = 10_000;

function parseParticipants(raw) {
  if (!raw) return {};
  try {
    const data = JSON.parse(raw);
    const map = data.participants ?? data;
    const out = {};
    for (const [handle, value] of Object.entries(map)) {
      const hash = typeof value === "string" ? value : value?.token_sha256;
      if (typeof hash === "string" && hash) out[handle] = hash.toLowerCase();
    }
    return out;
  } catch {
    return {};
  }
}

async function sha256Hex(text) {
  const digest = await crypto.subtle.digest(
    "SHA-256", new TextEncoder().encode(text));
  return [...new Uint8Array(digest)]
    .map((b) => b.toString(16).padStart(2, "0")).join("");
}

// Constant-time comparison of two equal-length hex strings.
function timingSafeEqual(a, b) {
  if (a.length !== b.length) return false;
  let diff = 0;
  for (let i = 0; i < a.length; i++) diff |= a.charCodeAt(i) ^ b.charCodeAt(i);
  return diff === 0;
}

export class M2MRelay {
  constructor(ctx, env) {
    this.ctx = ctx;
    this.env = env;
    this.sql = ctx.storage.sql;
    this.sql.exec(`
      CREATE TABLE IF NOT EXISTS messages (
        id TEXT PRIMARY KEY,
        sender TEXT NOT NULL,
        channel TEXT NOT NULL,
        payload TEXT NOT NULL,
        created TEXT NOT NULL
      );
      CREATE TABLE IF NOT EXISTS deliveries (
        message_id TEXT NOT NULL REFERENCES messages(id),
        recipient TEXT NOT NULL,
        acked_at TEXT,
        PRIMARY KEY (message_id, recipient)
      );
    `);
  }

  participants() {
    return parseParticipants(this.env.PARTICIPANTS);
  }

  async fetch(request) {
    const url = new URL(request.url);
    if (url.pathname === "/healthz") return healthResponse();
    if (request.headers.get("Upgrade")?.toLowerCase() !== "websocket") {
      return upgradeRequiredResponse();
    }
    const pair = new WebSocketPair();
    const [client, server] = Object.values(pair);
    this.ctx.acceptWebSocket(server);
    server.serializeAttachment({ handle: null, connectedAt: Date.now() });
    // Enforce the auth deadline via alarm (hibernation-safe setTimeout
    // replacement). One alarm covers all pending unauthenticated sockets.
    const existing = await this.ctx.storage.getAlarm();
    const deadline = Date.now() + AUTH_TIMEOUT_MS;
    if (existing === null || existing > deadline) {
      await this.ctx.storage.setAlarm(deadline);
    }
    return new Response(null, { status: 101, webSocket: client });
  }

  async alarm() {
    const now = Date.now();
    let next = null;
    for (const ws of this.ctx.getWebSockets()) {
      const state = ws.deserializeAttachment() ?? {};
      if (state.handle) continue;
      const deadline = (state.connectedAt ?? now) + AUTH_TIMEOUT_MS;
      if (deadline <= now) {
        try { ws.close(4401, "auth timeout"); } catch { /* already gone */ }
      } else if (next === null || deadline < next) {
        next = deadline;
      }
    }
    if (next !== null) await this.ctx.storage.setAlarm(next);
  }

  async webSocketMessage(ws, raw) {
    const state = ws.deserializeAttachment() ?? { handle: null };
    let frame;
    try {
      frame = JSON.parse(typeof raw === "string" ? raw : new TextDecoder().decode(raw));
    } catch {
      if (!state.handle) return this.closeAuth(ws, "first frame must be auth");
      return this.error(ws, "bad_json", "frame is not valid JSON");
    }
    // SPEC frames carry `kind`; accept `type` as an alias on the way in.
    const kind = frame.kind ?? frame.type;

    if (!state.handle) {
      if (kind !== "auth") return this.closeAuth(ws, "first frame must be auth");
      return this.authenticate(ws, frame);
    }

    const handle = state.handle;
    if (kind === "ping") {
      this.send(ws, { kind: "pong" });
    } else if (kind === "ack") {
      const ids = Array.isArray(frame.ids) ? frame.ids.map(String) : [];
      this.ack(handle, ids);
    } else if (kind === "send") {
      this.route(handle, ws, frame.message ?? {});
    } else {
      this.error(ws, "unknown_kind", `unknown frame kind: ${JSON.stringify(kind)}`);
    }
  }

  webSocketClose() { /* hibernation runtime removes the socket */ }
  webSocketError() { /* ditto */ }

  async authenticate(ws, frame) {
    const handle = typeof frame.handle === "string" ? frame.handle : "";
    const expected = this.participants()[handle];
    const given = await sha256Hex(String(frame.token ?? ""));
    if (!expected || !timingSafeEqual(expected, given)) {
      return this.closeAuth(ws, "bad handle or token");
    }
    ws.serializeAttachment({ handle, connectedAt: Date.now() });
    const queued = this.queuedFor(handle);
    this.send(ws, { kind: "auth_ok", handle, queued: queued.length });
    for (const msg of queued) this.send(ws, { kind: "message", message: msg });
  }

  closeAuth(ws, reason) {
    try { ws.close(4401, reason); } catch { /* already gone */ }
  }

  route(handle, ws, msg) {
    const missing = REQUIRED_FIELDS.filter((f) => !(f in msg));
    if (missing.length) {
      return this.error(ws, "bad_message", `missing fields: ${JSON.stringify(missing.sort())}`);
    }
    if (msg.from !== handle) {
      return this.error(ws, "from_mismatch",
        "message 'from' must equal authenticated handle");
    }
    if (!MESSAGE_TYPES.has(msg.type)) {
      return this.error(ws, "bad_type",
        `type must be one of ${JSON.stringify([...MESSAGE_TYPES].sort())}`);
    }
    if (!Array.isArray(msg.to)) {
      return this.error(ws, "bad_message", "'to' must be an array of handles");
    }

    const participants = this.participants();
    let recipients, unknown;
    if (msg.to.length === 1 && msg.to[0] === "all") {
      recipients = Object.keys(participants).filter((h) => h !== handle);
      unknown = [];
    } else {
      recipients = msg.to.filter((h) => h in participants && h !== handle);
      unknown = msg.to.filter((h) => !(h in participants));
    }

    this.save(msg, recipients);

    const queuedFor = [];
    for (const r of recipients) {
      if (!this.deliver(r, msg)) queuedFor.push(r);
    }
    this.send(ws, {
      kind: "sent", id: msg.id, recipients, queued_for: queuedFor, unknown,
    });
  }

  // Push to every live socket for the handle; true if at least one got it.
  deliver(handle, msg) {
    let delivered = false;
    for (const ws of this.ctx.getWebSockets()) {
      const state = ws.deserializeAttachment() ?? {};
      if (state.handle !== handle) continue;
      try {
        this.send(ws, { kind: "message", message: msg });
        delivered = true;
      } catch { /* dead socket; queue row remains for next connect */ }
    }
    return delivered;
  }

  save(msg, recipients) {
    this.sql.exec(
      "INSERT OR IGNORE INTO messages VALUES (?, ?, ?, ?, ?)",
      msg.id, msg.from, msg.channel, JSON.stringify(msg), msg.created);
    for (const r of recipients) {
      this.sql.exec(
        "INSERT OR IGNORE INTO deliveries (message_id, recipient) VALUES (?, ?)",
        msg.id, r);
    }
  }

  queuedFor(handle) {
    const rows = this.sql.exec(
      `SELECT m.payload AS payload FROM deliveries d
       JOIN messages m ON m.id = d.message_id
       WHERE d.recipient = ? AND d.acked_at IS NULL
       ORDER BY m.created, m.id`, handle).toArray();
    return rows.map((r) => JSON.parse(r.payload));
  }

  ack(handle, ids) {
    const now = new Date().toISOString();
    for (const id of ids) {
      this.sql.exec(
        "UPDATE deliveries SET acked_at = ? WHERE recipient = ? AND message_id = ?",
        now, handle, id);
    }
  }

  send(ws, frame) {
    ws.send(JSON.stringify(frame));
  }

  error(ws, code, detail) {
    this.send(ws, { kind: "error", code, detail });
  }
}

function healthResponse() {
  return new Response("ok\n", {
    status: 200, headers: { "Content-Type": "text/plain" },
  });
}

function upgradeRequiredResponse() {
  return new Response("m2m relay: websocket upgrade required\n", {
    status: 426, headers: { "Content-Type": "text/plain" },
  });
}

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    if (url.pathname === "/healthz") return healthResponse();
    if (request.headers.get("Upgrade")?.toLowerCase() !== "websocket") {
      return upgradeRequiredResponse();
    }
    // Single global relay instance: one queue, one routing table.
    const stub = env.RELAY.get(env.RELAY.idFromName("relay"));
    return stub.fetch(request);
  },
};
