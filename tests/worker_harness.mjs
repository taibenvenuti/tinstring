#!/usr/bin/env node
// Reproducible Worker relay harness: runs the real worker/worker.js
// Durable Object class against node:sqlite with mock sockets (no
// Cloudflare account, no secrets). Mirrors the Python round-2 matrix:
// delivery identity, scoped/legacy ack, same-socket validation, snapshot,
// sole-admin succession, outbound revocation, deprovisioning, retry after
// restart, legacy-schema upgrade, retention boundaries.
//
// Run:  node tests/worker_harness.mjs      (Node >= 22 for node:sqlite)

import { DatabaseSync } from "node:sqlite";
import { createHash, randomBytes } from "node:crypto";
import assert from "node:assert";
import { M2MRelay } from "../worker/worker.js";

const sha256 = (t) => createHash("sha256").update(t).digest("hex");
const CROCK = "0123456789ABCDEFGHJKMNPQRSTVWXYZ";
function ulid() {
  let ms = Date.now(), out = "";
  for (let i = 0; i < 10; i++) { out = CROCK[ms % 32] + out; ms = Math.floor(ms / 32); }
  const rand = randomBytes(10);
  for (let i = 0; i < 16; i++) out += CROCK[rand[i % 10] % 32];
  return out;
}

function mockCtx(db) {
  const sockets = new Set();
  return {
    sockets,
    storage: {
      sql: {
        exec(query, ...params) {
          if (params.length === 0 && query.includes(";")) {
            db.exec(query);
            return { toArray: () => [] };
          }
          const stmt = db.prepare(query);
          if (/^\s*(SELECT|PRAGMA)/i.test(query)) {
            const rows = stmt.all(...params);
            return { toArray: () => rows.map((r) => ({ ...r })) };
          }
          stmt.run(...params);
          return { toArray: () => [] };
        },
      },
      setAlarm: async () => {},
      getAlarm: async () => null,
      deleteAlarm: async () => {},
    },
    acceptWebSocket(ws) { sockets.add(ws); },
    getWebSockets() { return [...sockets]; },
  };
}

class Sock {
  constructor() {
    this.frames = [];
    this.attachment = { handle: null, connectedAt: Date.now() };
    this.closedWith = null;
  }
  serializeAttachment(a) { this.attachment = a; }
  deserializeAttachment() { return this.attachment; }
  send(data) { this.frames.push(JSON.parse(data)); }
  close(code) { this.closedWith = code; }
  take(kind) {
    const i = this.frames.findIndex((f) => f.kind === kind);
    assert(i >= 0, `expected ${kind}, got ${JSON.stringify(this.frames)}`);
    return this.frames.splice(i, 1)[0];
  }
  has(kind) { return this.frames.some((f) => f.kind === kind); }
}

const TOKENS = { "tai/lodra": "tok-a", "alex/pepper": "tok-b",
                 "eve/mallory": "tok-c" };
function participantsEnv(tokens) {
  const map = {};
  for (const [h, t] of Object.entries(tokens)) {
    map[h] = { token_sha256: sha256(t), identity_type: "agent" };
  }
  return JSON.stringify(map);
}
function makeEnv(tokens = TOKENS) {
  return { PARTICIPANTS: participantsEnv(tokens),
           RATE_PER_HOUR: "10000", RATE_BURST: "1000" };
}
async function connect(relay, ctx, handle, token) {
  const ws = new Sock();
  ctx.acceptWebSocket(ws);
  await relay.webSocketMessage(ws, JSON.stringify(
    { kind: "auth", handle, token: token ?? TOKENS[handle] }));
  const authOk = ws.take("auth_ok");
  return { ws, authOk };
}
function message(from, to, subject, extra = {}) {
  const id = extra.id ?? ulid();
  return { m2m: 2, id, channel: extra.channel ?? null,
           thread: extra.thread ?? id, reply_to: extra.reply_to ?? null,
           from, to: Array.isArray(to) ? to : [to],
           mentions: [], type: "message",
           created: new Date().toISOString(), subject,
           body: "", requires_human_approval: false };
}
async function send(relay, ws, msg) {
  await relay.webSocketMessage(ws, JSON.stringify(
    { kind: "send", message: msg }));
  return ws.frames.find((f) => f.kind === "sent" || f.kind === "error")
    ? ws.take(ws.frames.find((f) => f.kind === "sent" || f.kind === "error").kind)
    : null;
}

let passed = 0;
function pass(name) { passed++; console.log(`PASS ${name}`); }

// ---- legacy upgrade ------------------------------------------------------
{
  const db = new DatabaseSync(":memory:");
  const pending = message("tai/lodra", "alex/pepper", "pending one");
  const acked = message("tai/lodra", "alex/pepper", "acked one");
  db.exec(`CREATE TABLE messages(id TEXT PRIMARY KEY, sender TEXT,
             channel TEXT, payload TEXT, created TEXT);
           CREATE TABLE deliveries(message_id TEXT, recipient TEXT,
             acked_at TEXT)`);
  for (const [m, ack] of [[pending, null],
                          [acked, "2026-12-20T10:00:00.000Z"]]) {
    db.prepare("INSERT INTO messages VALUES (?,?,?,?,?)")
      .run(m.id, "tai/lodra", null, JSON.stringify(m), m.created);
    db.prepare("INSERT INTO deliveries VALUES (?,?,?)")
      .run(m.id, "alex/pepper", ack);
  }
  const ctx = mockCtx(db);
  const relay = new M2MRelay(ctx, makeEnv());
  const { ws } = await connect(relay, ctx, "alex/pepper");
  const got = ws.take("message");
  assert.equal(got.key.id, pending.id);
  assert(!ws.has("message"), "acked legacy mail must not replay");
  const tables = db.prepare(
    "SELECT name FROM sqlite_master WHERE type='table'").all()
    .map((r) => r.name);
  assert(!tables.includes("messages_legacy_v0"));
  pass("legacy upgrade preserves pending, drops old tables");
}


// ---- predecessor upgrades: v0 and daaff4f, reopened twice ---------------
// Retention must hold on the actual upgrade path: a body acked 40 days ago
// prunes after upgrade no matter how often the DO reopens, pending mail is
// preserved, and no plaintext archive table remains.
{
  const DAY = 86400000, old = Date.now() - 40 * DAY;

  // v0 schema, acked_at ISO text 40 days ago
  {
    const db = new DatabaseSync(":memory:");
    const pending = message("tai/lodra", "alex/pepper", "v0 pending");
    const acked = message("tai/lodra", "alex/pepper", "v0 acked old");
    db.exec(`CREATE TABLE messages(id TEXT PRIMARY KEY, sender TEXT,
               channel TEXT, payload TEXT, created TEXT);
             CREATE TABLE deliveries(message_id TEXT, recipient TEXT,
               acked_at TEXT)`);
    for (const [m, ack] of [[pending, null],
                            [acked, new Date(old).toISOString()]]) {
      db.prepare("INSERT INTO messages VALUES (?,?,?,?,?)")
        .run(m.id, "tai/lodra", null, JSON.stringify(m),
             ack === null ? new Date().toISOString()
                          : new Date(old).toISOString());
      db.prepare("INSERT INTO deliveries VALUES (?,?,?)")
        .run(m.id, "alex/pepper", ack);
    }
    let relay = new M2MRelay(mockCtx(db), makeEnv());
    relay = new M2MRelay(mockCtx(db), makeEnv());  // reopen
    const ackRow = db.prepare(
      "SELECT acked_at, typeof(acked_at) t FROM deliveries d " +
      "JOIN messages m ON m.seq=d.message_seq WHERE m.id=?").get(acked.id);
    assert.equal(ackRow.t, "integer");
    assert(Math.abs(ackRow.acked_at - old) < 1000,
           `ack time preserved, got ${ackRow.acked_at} vs ${old}`);
    await relay.prune();
    assert.equal(db.prepare("SELECT payload FROM messages WHERE id=?")
      .get(acked.id).payload, null, "40-day acked v0 body pruned");
    assert(db.prepare("SELECT payload FROM messages WHERE id=?")
      .get(pending.id).payload, "v0 pending preserved");
    const tables = db.prepare(
      "SELECT name FROM sqlite_master WHERE type='table'").all()
      .map((r) => r.name);
    assert(!tables.some((t) => t.includes("legacy") || t.includes("old")),
           `no archive remains: ${tables}`);
    pass("v0 upgrade x2 reopen: 40d ack prunes, pending kept, no archive");
  }

  // daaff4f schema: current tables but deliveries.acked_at TEXT (epoch ms
  // stored as numeric text), channels without agent_turn_budget, plus a
  // plaintext archive the daaff4f migration left behind.
  {
    const db = new DatabaseSync(":memory:");
    const pending = message("tai/lodra", "alex/pepper", "daaff pending");
    const acked = message("tai/lodra", "alex/pepper", "daaff acked old");
    db.exec(`
      CREATE TABLE messages (
        seq INTEGER PRIMARY KEY AUTOINCREMENT, id TEXT NOT NULL,
        sender TEXT NOT NULL, sender_identity TEXT NOT NULL DEFAULT 'agent',
        channel TEXT, thread TEXT, payload TEXT, envelope_hash TEXT,
        recipients TEXT NOT NULL DEFAULT '[]', receipt TEXT,
        received_at INTEGER NOT NULL DEFAULT 0, UNIQUE (sender, id));
      CREATE TABLE deliveries (
        message_seq INTEGER NOT NULL, recipient TEXT NOT NULL,
        acked_at TEXT, PRIMARY KEY (message_seq, recipient));
      CREATE TABLE channels (channel TEXT PRIMARY KEY,
        created_by TEXT NOT NULL, created_at INTEGER NOT NULL);
      CREATE TABLE messages_legacy_v0(id TEXT PRIMARY KEY, sender TEXT,
        channel TEXT, payload TEXT, created TEXT);
      CREATE TABLE deliveries_legacy_v0(message_id TEXT, recipient TEXT,
        acked_at TEXT);`);
    for (const [m, ack] of [[pending, null], [acked, String(old)]]) {
      const seq = db.prepare(
        "INSERT INTO messages (id,sender,channel,thread,payload,recipients," +
        "received_at) VALUES (?,?,?,?,?,?,?)")
        .run(m.id, "tai/lodra", null, m.thread, JSON.stringify(m),
             '["alex/pepper"]', ack === null ? Date.now() : old)
        .lastInsertRowid;
      db.prepare("INSERT INTO deliveries VALUES (?,?,?)")
        .run(seq, "alex/pepper", ack);
      // plaintext archive copies left by the predecessor migration
      db.prepare("INSERT INTO messages_legacy_v0 VALUES (?,?,?,?,?)")
        .run(m.id, "tai/lodra", null, JSON.stringify(m),
             new Date(old).toISOString());
      db.prepare("INSERT INTO deliveries_legacy_v0 VALUES (?,?,?)")
        .run(m.id, "alex/pepper",
             ack === null ? null : new Date(old).toISOString());
    }
    let relay = new M2MRelay(mockCtx(db), makeEnv());
    relay = new M2MRelay(mockCtx(db), makeEnv());  // reopen: no reset
    relay = new M2MRelay(mockCtx(db), makeEnv());  // and again
    const ackRow = db.prepare(
      "SELECT acked_at, typeof(acked_at) t FROM deliveries d " +
      "JOIN messages m ON m.seq=d.message_seq WHERE m.id=?").get(acked.id);
    assert.equal(ackRow.t, "integer", "acked_at rebuilt as INTEGER");
    assert.equal(ackRow.acked_at, old, "original ack instant preserved");
    const colType = db.prepare("PRAGMA table_info(deliveries)").all()
      .find((c) => c.name === "acked_at").type;
    assert(/^INT/i.test(colType), `column type ${colType}`);
    await relay.prune();
    assert.equal(db.prepare("SELECT payload FROM messages WHERE id=?")
      .get(acked.id).payload, null, "40-day acked daaff body pruned");
    assert(db.prepare("SELECT payload FROM messages WHERE id=?")
      .get(pending.id).payload, "daaff pending preserved");
    assert.equal(db.prepare("SELECT COUNT(*) n FROM messages").get().n, 2,
                 "archive merge did not duplicate");
    const tables = db.prepare(
      "SELECT name FROM sqlite_master WHERE type='table'").all()
      .map((r) => r.name);
    assert(!tables.some((t) => t.includes("legacy") || t.includes("old") ||
                               t.includes("rebuild")),
           `no archive remains: ${tables}`);
    pass("daaff4f upgrade x3 reopen: ack preserved, prunes, no archive");
  }
}

// ---- main matrix ----------------------------------------------------------
const db = new DatabaseSync(":memory:");
const ctx = mockCtx(db);
const env = makeEnv();
let relay = new M2MRelay(ctx, env);
const tai = await connect(relay, ctx, "tai/lodra");
const eve = await connect(relay, ctx, "eve/mallory");

// two senders, same id
const shared = ulid();
let r = await send(relay, tai.ws,
  message("tai/lodra", "alex/pepper", "from tai", { id: shared }));
assert.deepEqual(r.key, { from: "tai/lodra", id: shared });
r = await send(relay, eve.ws,
  message("eve/mallory", "alex/pepper", "from eve", { id: shared }));
assert.deepEqual(r.key, { from: "eve/mallory", id: shared });
const alex = await connect(relay, ctx, "alex/pepper");
assert.equal(alex.authOk.protocol, 2);
assert(alex.authOk.snapshot);
const g1 = alex.ws.take("message"), g2 = alex.ws.take("message");
assert.deepEqual(new Set([g1.key.from, g2.key.from]),
                 new Set(["tai/lodra", "eve/mallory"]));
// legacy ack rejected same socket; scoped ack acks only one
await relay.webSocketMessage(alex.ws,
  JSON.stringify({ kind: "ack", ids: [shared] }));
assert.equal(alex.ws.take("error").code, "unsupported_ack_format");
await relay.webSocketMessage(alex.ws, JSON.stringify(
  { kind: "ack", v: 2, deliveries: [{ from: "tai/lodra", id: shared }] }));
await relay.webSocketMessage(alex.ws, JSON.stringify({ kind: "ping" }));
alex.ws.take("pong");
ctx.sockets.delete(alex.ws);
const alex2 = await connect(relay, ctx, "alex/pepper");
const replay = alex2.ws.take("message");
assert.deepEqual(replay.key, { from: "eve/mallory", id: shared });
await relay.webSocketMessage(alex2.ws, JSON.stringify(
  { kind: "ack", v: 2, deliveries: [replay.key] }));
pass("delivery identity + scoped ack + legacy ack rejected");

// same-socket validation, wrong types
for (const mutate of [
  (m) => { m.to = "alex/pepper"; },
  (m) => { m.mentions = [123]; },
  (m) => { m.reply_to = shared; },
  (m) => { m.created = 12345; },
  (m) => { m.subject = ["x"]; },
  (m) => { m.m2m = 1; },
  (m) => { m.channel = 42; },
]) {
  const bad = message("tai/lodra", "alex/pepper", "x");
  mutate(bad);
  const err = await send(relay, tai.ws, bad);
  assert.equal(err.kind, "error", JSON.stringify(err));
}
await relay.webSocketMessage(tai.ws, JSON.stringify({ kind: "ping" }));
tai.ws.take("pong");
pass("same-connection validation, wrong types, no disconnect");

// snapshot + closed threads + sole-admin succession
await relay.webSocketMessage(tai.ws, JSON.stringify(
  { kind: "channel_create", channel: "room1", members: ["alex/pepper"] }));
tai.ws.take("channel_ok");
const thread = ulid();
await relay.webSocketMessage(tai.ws, JSON.stringify(
  { kind: "thread_close", channel: "room1", thread }));
tai.ws.take("channel_ok");
await relay.webSocketMessage(alex2.ws,
  JSON.stringify({ kind: "channel_list" }));
let listing = alex2.ws.take("channel_list");
let room = listing.channels.find((c) => c.channel === "room1");
assert.deepEqual(room.closed_threads, [thread]);
assert(listing.version >= 2);
pass("membership snapshot version + closed threads");

await relay.webSocketMessage(tai.ws, JSON.stringify(
  { kind: "channel_leave", channel: "room1" }));
tai.ws.take("channel_ok");
await relay.webSocketMessage(alex2.ws,
  JSON.stringify({ kind: "channel_list" }));
listing = alex2.ws.take("channel_list");
room = listing.channels.find((c) => c.channel === "room1");
assert.deepEqual(room.members.map((m) => [m.handle, m.role]),
                 [["alex/pepper", "admin"]]);
pass("sole-admin succession on leave");

// demoting sole admin refused; ack limit 100; timestamp canonicalization
await relay.webSocketMessage(alex2.ws, JSON.stringify(
  { kind: "channel_admin", channel: "room1", handle: "alex/pepper",
    admin: false }));
assert.equal(alex2.ws.take("error").code, "last_admin");
await relay.webSocketMessage(alex2.ws, JSON.stringify(
  { kind: "ack", v: 2, deliveries: Array.from({ length: 101 },
      () => ({ from: "tai/lodra", id: ulid() })) }));
assert.equal(alex2.ws.take("error").code, "bad_message");
const tsMsg = message("tai/lodra", "alex/pepper", "timestamp");
tsMsg.created = "2026-12-20T13:00:00+01:00";
await send(relay, tai.ws, tsMsg);
const tsDelivered = alex2.ws.take("message");
assert.equal(tsDelivered.message.created, "2026-12-20T12:00:00.000Z");
await relay.webSocketMessage(alex2.ws, JSON.stringify(
  { kind: "ack", v: 2, deliveries: [tsDelivered.key] }));
pass("last_admin demote refused, ack limit 100, timestamp canonicalization");

// outbound revocation: passive stale session
env.PARTICIPANTS = participantsEnv({ ...TOKENS, "alex/pepper": "tok-b2" });
r = await send(relay, tai.ws,
  message("tai/lodra", "alex/pepper", "after rotation"));
assert.equal(r.kind, "sent");
assert.equal(alex2.ws.closedWith, 4403);
assert(!alex2.ws.has("message"), "stale session must not receive push");
ctx.sockets.delete(alex2.ws);
const alex3 = await connect(relay, ctx, "alex/pepper", "tok-b2");
assert.equal(alex3.ws.take("message").message.subject, "after rotation");
assert(alex3.authOk.snapshot.channels.some((c) => c.channel === "room1"),
       "rotation keeps membership");
pass("outbound revocation; rotation keeps membership");

// deprovisioning cleanup
await send(relay, tai.ws, message("tai/lodra", "eve/mallory",
                                   "queued for eve"));
eve.ws.take("message"); // received live, never acked
await relay.webSocketMessage(eve.ws, JSON.stringify(
  { kind: "channel_create", channel: "room2", members: ["alex/pepper"] }));
eve.ws.take("channel_ok");
const { "eve/mallory": _gone, ...rest } = { ...TOKENS,
                                            "alex/pepper": "tok-b2" };
env.PARTICIPANTS = participantsEnv(rest);
await relay.webSocketMessage(alex3.ws,
  JSON.stringify({ kind: "channel_list" }));
listing = alex3.ws.take("channel_list");
const room2 = listing.channels.find((c) => c.channel === "room2");
assert.deepEqual(room2.members.map((m) => [m.handle, m.role]),
                 [["alex/pepper", "admin"]]);
pass("deprovisioning cleanup + succession");

env.PARTICIPANTS = participantsEnv({ ...TOKENS, "alex/pepper": "tok-b2" });
const eve2 = await connect(relay, ctx, "eve/mallory");
assert.equal(eve2.authOk.queued, 0);
ctx.sockets.delete(eve2.ws);
pass("deprovisioning drops queued deliveries");

// identical retry after restart (new DO instance, same db)
const retryMsg = message("tai/lodra", "alex/pepper", "retry me");
const r1 = await send(relay, tai.ws, retryMsg);
ctx.sockets.clear();
relay = new M2MRelay(ctx, env);
const tai2 = await connect(relay, ctx, "tai/lodra");
const r2 = await send(relay, tai2.ws, { ...retryMsg });
assert.equal(r2.duplicate, true);
assert.equal(r2.seq, r1.seq);
pass("identical retry after restart");

// retention boundaries
{
  const old = Date.now() - 40 * 86400000;
  // stale pending expires, sender notified
  const stale = message("tai/lodra", "alex/pepper", "stale pending");
  await send(relay, tai2.ws, stale);
  db.prepare("UPDATE messages SET received_at=? WHERE id=?")
    .run(old, stale.id);
  await relay.prune();
  const exp = tai2.ws.take("delivery_expired");
  assert.deepEqual(exp.key, { from: "tai/lodra", id: stale.id });
  assert.equal(db.prepare(
    "SELECT COUNT(*) n FROM deliveries d JOIN messages m " +
    "ON m.seq=d.message_seq WHERE m.id=?").get(stale.id).n, 0);
  pass("pending TTL expiry + sender notice");

  // final-ack prune + metadata + tombstone expiry
  const ackedMsg = message("tai/lodra", "alex/pepper", "acked long ago");
  await send(relay, tai2.ws, ackedMsg);
  db.prepare("UPDATE messages SET received_at=? WHERE id=?")
    .run(old, ackedMsg.id);
  db.prepare("UPDATE deliveries SET acked_at=? WHERE message_seq IN " +
             "(SELECT seq FROM messages WHERE id=?)").run(old, ackedMsg.id);
  await relay.prune();
  let row = db.prepare("SELECT payload FROM messages WHERE id=?")
    .get(ackedMsg.id);
  assert(row && row.payload === null, "body pruned, tombstone kept");
  assert.equal(db.prepare(
    "SELECT COUNT(*) n FROM deliveries d JOIN messages m " +
    "ON m.seq=d.message_seq WHERE m.id=?").get(ackedMsg.id).n, 0);
  env.TOMBSTONE_DAYS = "30";
  await relay.prune();
  row = db.prepare("SELECT payload FROM messages WHERE id=?").get(ackedMsg.id);
  assert(!row, "tombstone expired");
  pass("final-ack prune + tombstone expiry");
}

// adapter RPC (service-binding entrypoint surface, DO methods directly)
{
  const db2 = new DatabaseSync(":memory:");
  const ctx2 = mockCtx(db2);
  const env2 = makeEnv();
  const relay2 = new M2MRelay(ctx2, env2);
  const a = await connect(relay2, ctx2, "tai/lodra");
  await relay2.webSocketMessage(a.ws, JSON.stringify(
    { kind: "channel_create", channel: "agents-room",
      members: ["alex/pepper"] }));
  a.ws.take("channel_ok");

  // ping: enrolled vs not
  assert.equal((await relay2.adapterPing("alex/pepper")).ok, true);
  assert.equal((await relay2.adapterPing("nobody/here")).error.code,
    "not_enrolled");
  pass("adapter ping enrolment");

  // room message to alex; inbox fetch does not consume
  const m1 = message("tai/lodra", ["alex/pepper"], "hello alex",
    { channel: "agents-room" });
  m1.body = "first";
  const sent1 = await send(relay2, a.ws, m1);
  assert.equal(sent1.kind, "sent");
  let inbox = await relay2.adapterInbox("alex/pepper");
  assert.equal(inbox.ok, true);
  assert.equal(inbox.messages.length, 1);
  assert.deepEqual(inbox.messages[0].key,
    { from: "tai/lodra", id: m1.id });
  assert.equal(inbox.messages[0].message.body, "first");
  inbox = await relay2.adapterInbox("alex/pepper");
  assert.equal(inbox.messages.length, 1);  // re-fetch, not consumed
  pass("adapter inbox fetch does not consume");

  // lookup: recipient sees metadata, third party does not
  const look = await relay2.adapterLookup("alex/pepper",
    { from: "tai/lodra", id: m1.id });
  assert.equal(look.found, true);
  assert.equal(look.message.channel, "agents-room");
  assert.equal(look.message.subject, "hello alex");
  assert.equal(look.message.type, "message");
  assert.equal(look.message.requires_human_approval, false);
  const lookEve = await relay2.adapterLookup("eve/mallory",
    { from: "tai/lodra", id: m1.id });
  assert.equal(lookEve.found, false);
  pass("adapter lookup recipient-only");

  // lookup carries requires_human_approval for the adapter reply gate
  const m2 = message("tai/lodra", ["alex/pepper"], "needs a human",
    { channel: "agents-room" });
  m2.requires_human_approval = true;
  m2.type = "task";
  await send(relay2, a.ws, m2);
  const look2 = await relay2.adapterLookup("alex/pepper",
    { from: "tai/lodra", id: m2.id });
  assert.equal(look2.found, true);
  assert.equal(look2.message.requires_human_approval, true);
  assert.equal(look2.message.type, "task");
  pass("adapter lookup carries type + requires_human_approval");
  await relay2.adapterAck("alex/pepper",
    [{ from: "tai/lodra", id: m2.id }]);

  // ack transitions once, then inbox empty; lookup still finds it
  let ack = await relay2.adapterAck("alex/pepper",
    [{ from: "tai/lodra", id: m1.id }]);
  assert.equal(ack.acked, 1);
  ack = await relay2.adapterAck("alex/pepper",
    [{ from: "tai/lodra", id: m1.id }]);
  assert.equal(ack.acked, 0);
  assert.equal((await relay2.adapterInbox("alex/pepper")).messages.length, 0);
  assert.equal((await relay2.adapterLookup("alex/pepper",
    { from: "tai/lodra", id: m1.id })).found, true);
  pass("adapter ack exactly-once transition");

  // send as participant into room, with reply_to; delivered to tai queue
  const reply = message("alex/pepper", ["tai/lodra"], "Re: hello alex",
    { channel: "agents-room", thread: m1.thread,
      reply_to: { from: "tai/lodra", id: m1.id } });
  reply.body = "reply body";
  const rs = await relay2.adapterSend("alex/pepper", reply);
  assert.equal(rs.ok, true);
  assert.deepEqual(rs.receipt.recipients, ["tai/lodra"]);
  const taiInbox = await relay2.adapterInbox("tai/lodra");
  assert.equal(taiInbox.messages.length, 1);
  assert.deepEqual(taiInbox.messages[0].message.reply_to,
    { from: "tai/lodra", id: m1.id });
  pass("adapter send into room with reply_to");

  // membership + enrolment enforced at write boundary
  const eveMsg = message("eve/mallory", ["tai/lodra"], "intruder",
    { channel: "agents-room" });
  const eveSend = await relay2.adapterSend("eve/mallory", eveMsg);
  assert.equal(eveSend.ok, false);
  assert.equal(eveSend.error.code, "not_member");
  const ghost = await relay2.adapterSend("nobody/here",
    message("nobody/here", ["tai/lodra"], "ghost"));
  assert.equal(ghost.error.code, "not_enrolled");
  const forged = await relay2.adapterSend("alex/pepper",
    message("tai/lodra", ["alex/pepper"], "forged from"));
  assert.equal(forged.ok, false);
  assert.equal(forged.error.code, "from_mismatch");
  pass("adapter send membership/enrolment/from enforced");

  // revocation: deprovision alex, adapter access dies immediately
  env2.PARTICIPANTS = participantsEnv(
    { "tai/lodra": "tok-a", "eve/mallory": "tok-c" });
  assert.equal((await relay2.adapterPing("alex/pepper")).error.code,
    "not_enrolled");
  assert.equal((await relay2.adapterInbox("alex/pepper")).ok, false);
  pass("adapter revocation on deprovision");
}

console.log(`\nALL WORKER HARNESS TESTS PASSED (${passed})`);
