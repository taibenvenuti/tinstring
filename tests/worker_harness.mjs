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
import vm from "node:vm";
import { readFileSync } from "node:fs";
import edge, { TinstringRelay, isValidHandle, KNOWN_HANDLE_TYPES } from "../worker/worker.js";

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
      // DO transactionSync equivalent: BEGIN/COMMIT, rollback on throw.
      transactionSync(fn) {
        db.exec("BEGIN IMMEDIATE");
        try {
          const out = fn();
          db.exec("COMMIT");
          return out;
        } catch (e) {
          try { db.exec("ROLLBACK"); } catch { /* already rolled back */ }
          throw e;
        }
      },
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
  return { tinstring: 2, id, channel: extra.channel ?? null,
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

// ---- uncapped default, upgrade and causal loops -------------------------
{
  const owner = "alice/human/1", a = "alice/muse/1", b = "alice/dot/1", c = "alice/openclaw/1";
  const entries = Object.fromEntries([owner,a,b,c].map(h => [h,
    { token_sha256: sha256(h), identity_type: h === owner ? "human" : "agent" }]));
  const env = { ...makeEnv(), PARTICIPANTS: JSON.stringify(entries),
    AGENT_TURN_BUDGET: "6" }; // stale legacy env must not reinstate default
  const db = new DatabaseSync(":memory:");
  let ctx = mockCtx(db), relay = new TinstringRelay(ctx, env);
  for (const [room, budget] of [["old-default",6],["old-manual",3],["old-audited",6]]) {
    db.prepare("INSERT INTO channels VALUES (?,?,?,?)").run(room,owner,Date.now(),budget);
  }
  db.prepare("INSERT INTO budget_audit VALUES (?,?,?,?,?,?,?)")
    .run(1,"old-audited",4,6,owner,"synthetic-guid",Date.now());
  db.exec("DELETE FROM meta WHERE key='uncapped_default_v1'");
  ctx=mockCtx(db); relay=new TinstringRelay(ctx,env);
  assert.equal(db.prepare("SELECT agent_turn_budget FROM channels WHERE channel=?").get("old-default").agent_turn_budget,1001);
  assert.equal(db.prepare("SELECT agent_turn_budget FROM channels WHERE channel=?").get("old-manual").agent_turn_budget,3);
  assert.equal(db.prepare("SELECT agent_turn_budget FROM channels WHERE channel=?").get("old-audited").agent_turn_budget,6);
  const version=relay.membershipVersion();
  ctx=mockCtx(db); relay=new TinstringRelay(ctx,env);
  assert.equal(relay.membershipVersion(),version);
  const sockets = {};
  for (const h of [owner,a,b,c]) sockets[h] = (await connect(relay,ctx,h,h)).ws;
  const room = "loop-room";
  const req = async (ws, payload, expected) => {
    await relay.webSocketMessage(ws, JSON.stringify(payload));
    return ws.take(ws.has("error") ? "error" : expected);
  };
  const created = await req(sockets[owner],{kind:"channel_create",channel:room,members:[a,b,c]},"channel_ok");
  assert.equal(created.agent_turn_budget,"unlimited");
  const turn = async (sender,target,thread,body,previous=null,subject="progress",channel=room) => {
    const msg = {...message(sender,target,subject,{channel,thread,reply_to:previous}),body};
    return [await send(relay,sockets[sender],msg), {from:sender,id:msg.id}];
  };
  let thread = ulid(), previous = null;
  for (let i=0;i<1002;i++) {
    const [sender,target] = i%2===0 ? [a,b]:[b,a];
    const [r,key]=await turn(sender,target,thread,"real progress "+i,previous);
    assert.equal(r.kind,"sent"); previous=key;
  }
  const status=await req(sockets[a],{kind:"thread_status",channel:room,thread},"thread_status");
  assert.equal(status.streak,1002); assert(!status.paused);
  thread=ulid(); previous=null;
  for (let i=0;i<6;i++) {
    const [sender,target] = i%2===0 ? [a,b]:[b,a];
    const [r,key]=await turn(sender,target,thread,sender===a?"ping":"pong",previous,"Re: ".repeat(i)+"cycle");
    if (i<5) { assert.equal(r.kind,"sent"); previous=key; }
    else { assert.equal(r.code,"loop_detected"); assert.equal(r.loop_period,2); }
  }
  assert.equal((await turn(b,a,thread,"new finding",previous,"Re: cycle"))[0].kind,"sent");
  thread=ulid(); previous=null;
  for(let i=0;i<5;i++){
    const [sender,target]=i%2===0?[a,b]:[b,a];
    const [r,key]=await turn(sender,target,thread,sender===a?"ping":"pong",previous,"cycle");
    assert.equal(r.kind,"sent"); previous=key;
  }
  const [humanResult,humanKey]=await turn(owner,b,thread,"human intervention");
  assert.equal(humanResult.kind,"sent"); previous=humanKey;
  for(let i=0;i<5;i++){
    const [sender,target]=i%2===0?[b,a]:[a,b];
    const [r,key]=await turn(sender,target,thread,sender===a?"ping":"pong",previous,"cycle");
    assert.equal(r.kind,"sent"); previous=key;
  }
  thread=ulid();
  for(let i=0;i<8;i++) assert.equal((await turn(a,b,thread,"same alert"))[0].kind,"sent");
  thread=ulid(); previous=null;
  for(let i=0;i<9;i++){
    const [r,key]=await turn([a,b,c][i%3],"all",thread,"cycle phase "+i%3,previous);
    if(i<8) { assert.equal(r.kind,"sent"); previous=key; }
    else { assert.equal(r.code,"loop_detected"); assert.equal(r.loop_period,3); }
  }
  thread=ulid(); previous=null;
  for(let i=0;i<12;i++){
    const [r,key]=await turn([a,b,c][i%3],[b,c,a][i%3],thread,"cycle phase "+i%3,previous);
    assert.equal(r.kind,"sent"); previous=key;
  }
  thread=ulid(); previous=null;
  for(let i=0;i<6;i++) {
    const [sender,target]=i%2===0?[a,b]:[b,a];
    const [r,key]=await turn(sender,target,thread,sender===a?"ping":"pong",previous,"direct-cycle",null);
    if(i<5) { assert.equal(r.kind,"sent"); previous=key; }
    else assert.equal(r.code,"loop_detected");
  }
  for (const value of [0,"unlimited"]) {
    const r=await req(sockets[owner],{kind:"channel_set_budget",channel:room,agent_turn_budget:value},"channel_ok");
    assert.equal(r.agent_turn_budget,value);
  }
  const audit=await req(sockets[owner],{kind:"channel_budget_audit",channel:room},"channel_budget_audit");
  assert.equal(audit.changes[0].after,"unlimited");
  pass("uncapped defaults, legacy migration and causal loop detection");
}

// A room name is reusable; its incarnation is not. A pinned initiation
// cannot be sent into a newly recreated room, even with the same agents.
{
  const env = makeEnv(), db = new DatabaseSync(":memory:");
  let ctx = mockCtx(db), relay = new TinstringRelay(ctx, env);
  const a="tai/lodra", b="alex/pepper", room="epoch-room";
  let ax=await connect(relay,ctx,a), bx=await connect(relay,ctx,b);
  const req=async (ws,frame)=>{ await relay.webSocketMessage(ws,JSON.stringify(frame)); return ws.take("channel_ok"); };
  await req(ax.ws,{kind:"channel_create",channel:room,members:[b]});
  const first=relay.snapshot(a).channels[0].room_epoch; assert.match(first,/^[a-f0-9]{32}$/);
  const expect={participant_guid:ax.authOk.guid,counterparty_handle:b,counterparty_guid:bx.authOk.guid,start_room:room,start_room_epoch:first,start_grant_expires_at:Date.now()+60000};
  const initial=await relay.adapterSend(a,message(a,b,"first",{channel:room}),expect);
  assert.equal(initial.ok,true,JSON.stringify(initial));
  await req(bx.ws,{kind:"channel_leave",channel:room});
  await req(ax.ws,{kind:"channel_leave",channel:room});
  await req(ax.ws,{kind:"channel_create",channel:room,members:[b]});
  const second=relay.snapshot(a).channels[0].room_epoch; assert.notEqual(first,second);
  const stale=await relay.adapterSend(a,message(a,b,"stale",{channel:room}),expect);
  assert.equal(stale.error.code,"room_identity_mismatch");
  const fresh={...expect,start_room_epoch:second};
  const outOfScope=await relay.adapterSend(a,message(a,"eve/mallory","wrong",{channel:room}),fresh);
  assert.equal(outOfScope.error.code,"invalid_start");
  assert.equal((await relay.adapterSend(a,message(a,b,"new",{channel:room}),fresh)).ok,true);
  ctx=mockCtx(db); relay=new TinstringRelay(ctx,env);
  assert.equal(relay.snapshot(a).channels[0].room_epoch,second);
  assert.deepEqual(relay.snapshot("eve/mallory").channels,[]);
  pass("room epoch: recreation fences start pins; restart stable and membership scoped");
}

// Reply grant expiry carried into the relay send expectation is
// enforced at the insert boundary for new messages only: an
// identical retry still recovers the original receipt after expiry,
// and a malformed expiry fails closed.
{
  const env = makeEnv(), db = new DatabaseSync(":memory:");
  const ctx = mockCtx(db), relay = new TinstringRelay(ctx, env);
  const a="tai/lodra", b="alex/pepper";
  await connect(relay,ctx,a); await connect(relay,ctx,b);
  const parent=message(b,a,"parent");
  assert.equal((await relay.adapterSend(b,parent)).ok,true);
  const reply=message(a,b,"reply",{reply_to:{from:b,id:parent.id},thread:parent.thread});
  const live=await relay.adapterSend(a,reply,{reply_grant_expires_at:Date.now()+60000});
  assert.equal(live.ok,true,JSON.stringify(live));
  // Identical retry after expiry: original receipt, no new insert.
  const dupe=await relay.adapterSend(a,reply,{reply_grant_expires_at:Date.now()-1000});
  assert.equal(dupe.ok,true,JSON.stringify(dupe));
  assert.equal(dupe.receipt.duplicate,true);
  assert.equal(dupe.receipt.seq,live.receipt.seq);
  // A new reply past expiry inserts nothing.
  const fresh=message(a,b,"fresh",{reply_to:{from:b,id:parent.id},thread:parent.thread});
  const denied=await relay.adapterSend(a,fresh,{reply_grant_expires_at:Date.now()-1000});
  assert.equal(denied.ok,false);
  assert.equal(denied.error.code,"grant_expired");
  assert.equal(db.prepare("SELECT count(*) n FROM messages WHERE sender=?").get(a).n,1);
  // Malformed expiry fails closed rather than being dropped.
  for (const bad of ["soon",1.5,0,-5,null]) {
    const r=await relay.adapterSend(a,message(a,b,"bad",{reply_to:{from:b,id:parent.id},thread:parent.thread}),
      {reply_grant_expires_at:bad});
    assert.equal(r.ok,false,JSON.stringify(bad));
  }
  assert.equal(db.prepare("SELECT count(*) n FROM messages WHERE sender=?").get(a).n,1);
  pass("reply grant expiry: insert boundary denies new mail, duplicate receipt preserved, malformed fails closed");
}

// Initiation grant expiry carried into the relay send expectation is
// enforced at the insert boundary for new starts only, mirroring
// replies: an identical retry still recovers the original receipt
// after expiry, a new start past expiry inserts nothing, and a
// missing or malformed expiry on a pinned start fails closed.
{
  const env = makeEnv(), db = new DatabaseSync(":memory:");
  const ctx = mockCtx(db), relay = new TinstringRelay(ctx, env);
  const a="tai/lodra", b="alex/pepper", room="start-expiry-room";
  const ax=await connect(relay,ctx,a), bx=await connect(relay,ctx,b);
  const req=async (ws,frame)=>{ await relay.webSocketMessage(ws,JSON.stringify(frame)); return ws.take("channel_ok"); };
  await req(ax.ws,{kind:"channel_create",channel:room,members:[b]});
  const epoch=relay.snapshot(a).channels[0].room_epoch;
  const expect={participant_guid:ax.authOk.guid,counterparty_handle:b,counterparty_guid:bx.authOk.guid,start_room:room,start_room_epoch:epoch};
  const firstMsg=message(a,b,"first start",{channel:room});
  const live=await relay.adapterSend(a,firstMsg,
    {...expect,start_grant_expires_at:Date.now()+60000});
  assert.equal(live.ok,true,JSON.stringify(live));
  // Identical retry after expiry: original receipt, no new insert.
  const dupe=await relay.adapterSend(a,firstMsg,
    {...expect,start_grant_expires_at:Date.now()-1000});
  assert.equal(dupe.ok,true,JSON.stringify(dupe));
  assert.equal(dupe.receipt.duplicate,true);
  assert.equal(dupe.receipt.seq,live.receipt.seq);
  // A new start past expiry inserts nothing.
  const denied=await relay.adapterSend(a,message(a,b,"late start",{channel:room}),
    {...expect,start_grant_expires_at:Date.now()-1000});
  assert.equal(denied.ok,false);
  assert.equal(denied.error.code,"grant_expired");
  assert.equal(db.prepare("SELECT count(*) n FROM messages WHERE sender=?").get(a).n,1);
  // Missing or malformed expiry on a pinned start fails closed
  // rather than being dropped.
  for (const bad of [undefined,"soon",1.5,0,-5,null]) {
    const r=await relay.adapterSend(a,message(a,b,"bad start",{channel:room}),
      {...expect,start_grant_expires_at:bad});
    assert.equal(r.ok,false,JSON.stringify(bad));
  }
  // Start expiry without a start pin, and combined with a reply
  // expiry, also fail closed.
  assert.equal((await relay.adapterSend(a,message(a,b,"unpinned",{channel:room}),
    {start_grant_expires_at:Date.now()+60000})).ok,false);
  assert.equal((await relay.adapterSend(a,message(a,b,"combined",{channel:room}),
    {...expect,start_grant_expires_at:Date.now()+60000,
     reply_grant_expires_at:Date.now()+60000})).ok,false);
  assert.equal(db.prepare("SELECT count(*) n FROM messages WHERE sender=?").get(a).n,1);
  pass("start grant expiry: insert boundary denies new starts, duplicate receipt preserved, missing/malformed fails closed");
}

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
  const relay = new TinstringRelay(ctx, makeEnv());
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
    let relay = new TinstringRelay(mockCtx(db), makeEnv());
    relay = new TinstringRelay(mockCtx(db), makeEnv());  // reopen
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
    let relay = new TinstringRelay(mockCtx(db), makeEnv());
    relay = new TinstringRelay(mockCtx(db), makeEnv());  // reopen: no reset
    relay = new TinstringRelay(mockCtx(db), makeEnv());  // and again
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
let relay = new TinstringRelay(ctx, env);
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
  (m) => { m.tinstring = 1; },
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
relay = new TinstringRelay(ctx, env);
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
  const relay2 = new TinstringRelay(ctx2, env2);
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

// ---- human-admin budget and targeted thread status ------------------------
{
  const owner = "alice/human/1", human = "bob/human/1";
  const agent = "cy/muse/1", outsider = "dee/muse/1";
  const entries = Object.fromEntries([
    [owner, "human"], [human, "human"], [agent, "agent"], [outsider, "agent"],
  ].map(([h, identity_type]) => [
    h, { token_sha256: sha256(h), identity_type },
  ]));
  const originalGuid = "11111111-1111-4111-8111-111111111111";
  const replacementGuid = "22222222-2222-4222-8222-222222222222";
  entries[owner].guid = originalGuid;
  const env = { ...makeEnv(), PARTICIPANTS: JSON.stringify(entries) };
  const db = new DatabaseSync(":memory:");
  let ctx = mockCtx(db);
  let relay = new TinstringRelay(ctx, env);
  const channel = "budget-room", thread = ulid();
  const login = async (handle) => {
    const ws = new Sock();
    ctx.acceptWebSocket(ws);
    await relay.webSocketMessage(ws, JSON.stringify({
      kind: "auth", handle, token: handle, identity_type: "human",
    }));
    const auth = ws.take("auth_ok");
    assert.equal(auth.identity_type, entries[handle].identity_type);
    return { ws, auth };
  };
  const req = async (ws, payload, expected) => {
    await relay.webSocketMessage(ws, JSON.stringify(payload));
    return ws.take(ws.has("error") ? "error" : expected);
  };
  const budget = (ws, value, name = channel) => req(ws, {
    kind: "channel_set_budget", channel: name, agent_turn_budget: value,
  }, "channel_ok");
  const audit = (ws, name = channel) => req(ws, {
    kind: "channel_budget_audit", channel: name,
  }, "channel_budget_audit");
  const status = (ws, name = channel, key = thread) => req(ws, {
    kind: "thread_status", channel: name, thread: key,
  }, "thread_status");
  const turn = (ws, handle) => send(relay, ws,
    message(handle, ["all"], "synthetic turn", { channel, thread }));

  const { ws: a } = await login(owner), { ws: b } = await login(human);
  const { ws: c } = await login(agent), { ws: d } = await login(outsider);
  assert.equal((await req(a, { kind: "channel_create", channel,
    members: [human, agent], agent_turn_budget: 2 }, "channel_ok")).kind, "channel_ok");
  assert.equal((await req(a, { kind: "channel_admin", channel,
    handle: agent, admin: true }, "channel_ok")).kind, "channel_ok");

  const initial = await status(c);
  assert.equal(initial.streak, 0);
  assert(!initial.paused);
  assert.equal((await budget(b, 5)).code, "not_admin");
  assert.equal((await budget(c, 5)).code, "human_required");
  assert.equal((await budget(d, 5)).code, "not_member");
  assert.deepEqual(await status(d), await status(d, "nonexistent"));
  assert.equal((await status(d)).code, "not_member");
  for (const suffix of ["\n", "\r\n", "\u2028", "\u2029"]) {
    const badRoom = channel + suffix;
    assert.equal((await status(a, badRoom)).code, "bad_message");
    assert.equal((await budget(a, 2, badRoom)).code, "bad_message");
  }
  for (const key of [thread + "\n", thread.slice(0, -1), "U".repeat(26), null, []]) {
    assert.equal((await status(a, channel, key)).code, "bad_message");
  }
  for (const value of [undefined, null, true, "2", 1.5, -1, 1001, []]) {
    assert.equal((await budget(a, value)).code, "bad_message");
  }
  assert.equal((await status(c)).version, initial.version);
  assert.deepEqual((await audit(a)).changes, []);
  assert.equal((await audit(b)).code, "not_admin");
  assert.equal((await audit(c)).code, "human_required");
  assert.deepEqual(await audit(d), await audit(d, "nonexistent"));
  assert.equal((await audit(d)).code, "not_member");
  db.exec("CREATE TRIGGER reject_budget_audit BEFORE INSERT ON budget_audit " +
          "BEGIN SELECT RAISE(ABORT, 'synthetic write failure'); END");
  assert.equal((await budget(a, 1)).code, "storage_error");
  assert.deepEqual(await status(c), initial);
  assert.deepEqual((await audit(a)).changes, []);
  db.exec("DROP TRIGGER reject_budget_audit");

  assert.equal((await turn(c, agent)).kind, "sent");
  assert.equal((await turn(c, agent)).kind, "sent");
  const denied = await turn(c, agent);
  assert.equal(denied.code, "turn_budget_exhausted");
  assert.equal(denied.paused_reason, denied.code);
  const lowered = await budget(a, 1);
  assert.equal(lowered.changed, true);
  assert.equal(lowered.version, initial.version + 1);
  const same = await budget(a, 1);
  assert.equal(same.changed, false);
  assert.equal(same.version, lowered.version);
  const paused = await status(c);
  assert.equal(paused.streak, 2);
  assert(paused.exhausted && paused.paused);
  const records = (await audit(a)).changes;
  assert.equal(records.length, 1);
  const record = records[0];
  assert.equal(record.actor, owner);
  assert.equal(record.actor_guid, originalGuid);
  assert.deepEqual([record.before, record.after, record.version], [2, 1, lowered.version]);
  assert(record.changed_at_ms > 0 && record.changed_at_ms <= Date.now());
  const events = c.frames.filter((f) => f.event === "budget_changed");
  assert.equal(events.length, 1);
  assert.equal(events[0].version, record.version);
  assert(!("actor_guid" in events[0]));
  entries[owner].guid = replacementGuid;
  env.PARTICIPANTS = JSON.stringify(entries);
  assert.equal((await audit(a)).code, "identity_changed");
  assert.equal((await budget(a, 3)).code, "identity_changed");
  entries[owner].guid = originalGuid;
  env.PARTICIPANTS = JSON.stringify(entries);
  assert.equal((await budget(a, 3)).changed, true);
  assert.equal((await status(c)).streak, 2);
  assert.equal((await status(c)).paused, false);
  assert.equal((await turn(c, agent)).kind, "sent");
  assert.equal((await turn(c, agent)).code, "turn_budget_exhausted");

  assert.equal((await req(a, { kind: "thread_close", channel, thread },
    "channel_ok")).kind, "channel_ok");
  assert.equal((await budget(a, 4)).changed, true);
  const closed = await status(c);
  assert(closed.closed && closed.paused);
  assert.equal(closed.paused_reason, "thread_closed");
  assert.equal((await turn(a, owner)).code, "thread_closed");
  await req(a, { kind: "thread_reopen", channel, thread }, "channel_ok");
  assert.equal((await budget(a, 0)).changed, true);
  assert.equal((await turn(a, owner)).kind, "sent");
  assert.equal((await turn(c, agent)).code, "turn_budget_exhausted");
  const zero = await status(c);
  assert.equal(zero.streak, 0);
  assert(zero.exhausted && zero.agent_turn_budget === 0);
  const persisted = await budget(a, 2);
  assert.equal((await turn(c, agent)).kind, "sent");

  ctx = mockCtx(db);
  relay = new TinstringRelay(ctx, env);
  const { ws: resumed, auth } = await login(agent);
  assert.equal(auth.snapshot.version, persisted.version);
  const after = await status(resumed);
  assert.equal(after.agent_turn_budget, 2);
  assert.equal(after.streak, 1);
  db.prepare("UPDATE messages SET received_at=? WHERE seq=(SELECT MAX(seq) FROM messages)")
    .run(Date.now() - 100 * 86400000);
  await relay.prune();
  assert.equal((await status(resumed)).streak, 0);
  const { ws: ownerAgain } = await login(owner);
  assert(!ownerAgain.frames.some((f) => f.event === "budget_changed"));
  assert.equal((await audit(ownerAgain)).changes[0].version, persisted.version);
  // Remove a co-member after the mutation but before the synchronous
  // live release boundary. They must not receive the event.
  const realSend = ownerAgain.send.bind(ownerAgain);
  ownerAgain.send = (data) => {
    realSend(data);
    const frame = JSON.parse(data);
    if (frame.action === "channel_set_budget" && frame.changed) {
      relay.removeMemberWithSuccession(channel, agent);
    }
  };
  assert.equal((await budget(ownerAgain, 3)).changed, true);
  ownerAgain.send = realSend;
  assert.equal((await status(resumed)).code, "not_member");
  assert(!resumed.frames.some((f) => f.event === "budget_changed"));
  db.prepare("UPDATE budget_audit SET changed_at_ms=?").run(Date.now() - 31 * 86400000);
  assert.deepEqual((await audit(ownerAgain)).changes, []);
  await relay.prune();
  assert.equal(db.prepare("SELECT COUNT(*) AS n FROM budget_audit").get().n, 0);
  for (let i = 0; i < 70; i++) {
    assert.equal((await budget(ownerAgain, i + 10)).changed, true);
  }
  assert.equal((await audit(ownerAgain)).changes.length, 25);
  assert.equal(db.prepare("SELECT COUNT(*) AS n FROM budget_audit").get().n, 64);
  relay.removeMemberWithSuccession(channel, human);
  relay.removeMemberWithSuccession(channel, owner);
  assert.equal(db.prepare("SELECT COUNT(*) AS n FROM budget_audit").get().n, 0);
  pass("human-admin cap changes, targeted status, audit scope, rollback, and retention");
}

// ---- identity model -------------------------------------------------------
// Handle/GUID/display-name layers, tombstones, rename migration, and the
// adapter-facing identity fields (see SPEC identity section).
{
  const G1 = "11111111-1111-4111-8111-111111111111";
  const G2 = "22222222-2222-4222-8222-222222222222";
  const G3 = "33333333-3333-4333-8333-333333333333";
  const G4 = "44444444-4444-4444-8444-444444444444";
  const G9 = "99999999-9999-4999-8999-999999999999";
  const entry = (token, extra = {}) =>
    ({ token_sha256: sha256(token), identity_type: "agent", ...extra });
  async function connectAs(relay, ctx, handle, token, extra = {}) {
    const ws = new Sock();
    ctx.acceptWebSocket(ws);
    await relay.webSocketMessage(ws, JSON.stringify(
      { kind: "auth", handle, token, ...extra }));
    return { ws, authOk: ws.take("auth_ok") };
  }
  async function authRejected(relay, ctx, handle, token) {
    const ws = new Sock();
    ctx.acceptWebSocket(ws);
    await relay.webSocketMessage(ws, JSON.stringify(
      { kind: "auth", handle, token }));
    assert.equal(ws.closedWith, 4401, `${handle} auth must be rejected`);
    assert(!ws.has("auth_ok"));
    ctx.sockets.delete(ws);
  }

  // handle validation + type registry (unknown types allowed)
  assert.deepEqual(KNOWN_HANDLE_TYPES,
    ["dot", "muse", "grokbot", "hermes", "openclaw", "duet"]);
  for (const ok of ["tai/lodra", "tai/muse/lodra", "tai/dot/lodra-2",
                    "a1/grokbot/x_y", "kim/wibble/wobble"]) {
    assert(isValidHandle(ok), ok);
  }
  for (const bad of ["tai", "a/b/c/d", "Tai/lodra", "tai//lodra",
                     "-tai/lodra", "tai/_lodra", "tai/lodra/", "/tai/lodra",
                     "all", "", "tai/lo dra", 42, null]) {
    assert(!isValidHandle(bad), JSON.stringify(bad));
  }
  pass("identity: handle validation + extensible type registry");

  // enrolled guid/display, duplicate guid, invalid entries, tombstone,
  // legacy handle with generated guid, auth-frame name as fallback only
  const dbI = new DatabaseSync(":memory:");
  const ctxI = mockCtx(dbI);
  const envI = {
    PARTICIPANTS: JSON.stringify({ participants: {
      "tai/muse/lodra": entry("tok-a", { guid: G1, display_name: "Lödra ✨",
                                        avatar_id: "owl" }),
      "alex/dot/pepper": entry("tok-b", { guid: G2, display_name: "Pepper",
                                         avatar_id: "https://example.com/avatar.png" }),
      "eve/muse/mallory": entry("tok-c", { guid: G1 }),  // duplicate guid
      "Bad Handle": entry("tok-x"),
      "tai": entry("tok-x"),
      "sam/muse/old": { retired: true, guid: G3, display_name: "Old Sam" },
      "kim/wibble/wobble": entry("tok-k", { guid: G4 }),
      "jo/pepper": entry("tok-j", { avatar_id: "star" }), // no explicit GUID
    } }),
    RATE_PER_HOUR: "10000", RATE_BURST: "1000",
  };
  let relayI = new TinstringRelay(ctxI, envI);
  const taiI = await connectAs(relayI, ctxI, "tai/muse/lodra", "tok-a",
    { display_name: "Impostor", avatar_id: "fox" });
  assert.equal(taiI.authOk.guid, G1);
  assert.equal(taiI.authOk.avatar_id, "owl");
  assert.equal(taiI.authOk.display_name, "Lödra ✨",
    "enrolled display name wins over auth-frame name");
  await relayI.webSocketMessage(taiI.ws, JSON.stringify(
    { kind: "channel_create", channel: "id-room",
      members: ["alex/dot/pepper", "kim/wibble/wobble"] }));
  taiI.ws.take("channel_ok");
  const alexI = await connectAs(relayI, ctxI, "alex/dot/pepper", "tok-b");
  assert.equal(alexI.authOk.guid, G2);
  assert(!("avatar_id" in alexI.authOk));
  assert.equal(alexI.authOk.snapshot.channels[0].members
    .find((m) => m.guid === G1).avatar_id, "owl");
  const presence = taiI.ws.take("presence");
  assert.equal(presence.handle, "alex/dot/pepper");
  assert.equal(presence.guid, G2);
  assert.equal(presence.display_name, "Pepper");
  const kimI = await connectAs(relayI, ctxI, "kim/wibble/wobble", "tok-k",
    { display_name: "Kimmy" });
  assert.equal(kimI.authOk.guid, G4);
  assert.equal(kimI.authOk.display_name, "Kimmy",
    "auth-frame name is the fallback when none is enrolled");
  await relayI.webSocketMessage(taiI.ws,
    JSON.stringify({ kind: "channel_list" }));
  let members = taiI.ws.take("channel_list").channels
    .find((c) => c.channel === "id-room").members;
  const byHandle = Object.fromEntries(members.map((m) => [m.handle, m]));
  assert.equal(byHandle["tai/muse/lodra"].guid, G1);
  assert.equal(byHandle["tai/muse/lodra"].display_name, "Lödra ✨");
  assert.equal(byHandle["tai/muse/lodra"].avatar_id, "owl");
  assert(!("avatar_id" in byHandle["alex/dot/pepper"]));
  assert.equal(byHandle["alex/dot/pepper"].guid, G2);
  assert.equal(byHandle["kim/wibble/wobble"].display_name, "Kimmy");
  ctxI.sockets.delete(kimI.ws);  // kim offline: fallback name not persisted
  await relayI.webSocketMessage(taiI.ws,
    JSON.stringify({ kind: "channel_list" }));
  members = taiI.ws.take("channel_list").channels
    .find((c) => c.channel === "id-room").members;
  assert.equal(members.find((m) => m.handle === "kim/wibble/wobble")
    .display_name, null, "auth-frame display name must not persist");
  assert.equal(dbI.prepare(
    "SELECT display_name FROM identity_registry WHERE handle=?")
    .get("kim/wibble/wobble").display_name, null);
  pass("identity: auth_ok/presence/snapshot guid+display, enrolled wins");

  const outsider = await connectAs(relayI, ctxI, "jo/pepper", "tok-j",
    { avatar_id: "robot" });
  assert(!("avatar_id" in outsider.authOk));
  await relayI.webSocketMessage(outsider.ws,
    JSON.stringify({ kind: "channel_list" }));
  assert.deepEqual(outsider.ws.take("channel_list").channels, []);
  ctxI.sockets.delete(outsider.ws);
  const profileConfig = JSON.parse(envI.PARTICIPANTS);
  for (const avatarId of ["fox", null]) {
    const profileEntry = profileConfig.participants["tai/muse/lodra"];
    if (avatarId === null) delete profileEntry.avatar_id;
    else profileEntry.avatar_id = avatarId;
    envI.PARTICIPANTS = JSON.stringify(profileConfig);
    await relayI.webSocketMessage(alexI.ws,
      JSON.stringify({ kind: "channel_list" }));
    const profile = alexI.ws.take("channel_list").channels[0].members
      .find((m) => m.guid === G1);
    assert.equal(profile.avatar_id ?? null, avatarId);
    if (avatarId === null) assert(!("avatar_id" in profile));
  }
  pass("profile: GUID-bound roster icon, scope, replace and clear");

  await authRejected(relayI, ctxI, "eve/muse/mallory", "tok-c");
  await authRejected(relayI, ctxI, "sam/muse/old", "tok-anything");
  assert.equal((await relayI.adapterPing("eve/muse/mallory")).enrolled,
    false, "later duplicate-guid entry ignored");
  assert.equal((await relayI.adapterPing("sam/muse/old")).enrolled, false,
    "retired tombstone is not enrolled");
  const badRecipient = await send(relayI, taiI.ws,
    message("tai/muse/lodra", "Not A Handle", "bad"));
  assert.equal(badRecipient.code, "bad_message");
  const unknown = await send(relayI, taiI.ws,
    message("tai/muse/lodra", "ghost/muse/nobody", "ghost"));
  assert.deepEqual(unknown.unknown, ["ghost/muse/nobody"]);
  pass("identity: duplicate guid + invalid entries ignored, tombstone auth rejected");

  // adapter ping/inbox/lookup identity fields (exact contract shapes)
  const ping = await relayI.adapterPing("tai/muse/lodra");
  assert.deepEqual(
    { participant: ping.participant, guid: ping.guid,
      display_name: ping.display_name,
      identity_type: ping.identity_type, enrolled: ping.enrolled },
    { participant: "tai/muse/lodra", guid: G1,
      display_name: "Lödra ✨", identity_type: "agent", enrolled: true });
  const hello = message("alex/dot/pepper", "tai/muse/lodra", "hello");
  await send(relayI, alexI.ws, hello);
  const inboxI = await relayI.adapterInbox("tai/muse/lodra");
  assert.equal(inboxI.messages.length, 1);
  assert.equal(inboxI.messages[0].from_guid, G2);
  assert.equal(inboxI.messages[0].from_display_name, "Pepper");
  assert(!("avatar_id" in inboxI.messages[0]));
  assert(!("from_avatar_id" in inboxI.messages[0]));
  const lookI = await relayI.adapterLookup("tai/muse/lodra",
    { from: "alex/dot/pepper", id: hello.id });
  assert.equal(lookI.message.from_guid, G2);
  assert.equal(lookI.message.from_display_name, "Pepper");
  pass("identity: adapter ping/inbox/lookup from_guid+from_display_name");

  // no enrolled name: live auth-frame name is the adapter fallback too
  const kimI2 = await connectAs(relayI, ctxI, "kim/wibble/wobble", "tok-k",
    { display_name: "Kimmy" });
  assert.equal((await relayI.adapterPing("kim/wibble/wobble"))
    .display_name, "Kimmy");
  const kimMsg = message("kim/wibble/wobble", "tai/muse/lodra", "hi");
  await send(relayI, kimI2.ws, kimMsg);
  const kimInbox = (await relayI.adapterInbox("tai/muse/lodra")).messages
    .find((m) => m.key.id === kimMsg.id);
  assert.equal(kimInbox.from_guid, G4);
  assert.equal(kimInbox.from_display_name, "Kimmy");
  ctxI.sockets.delete(kimI2.ws);

  // legacy handle: guid generated, persisted, stable across restart
  const joPing = await relayI.adapterPing("jo/pepper");
  assert.match(joPing.guid,
    /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/);
  assert.equal(joPing.display_name, null);
  relayI = new TinstringRelay(ctxI, envI);
  assert.equal((await relayI.adapterPing("jo/pepper")).guid, joPing.guid);
  assert.equal((await relayI.adapterPing("tai/muse/lodra")).guid, G1);
  pass("identity: legacy handle compat, generated guid stable across restart");

  // tombstone re-enrolment with a different guid does not resurrect
  const withSam = JSON.parse(envI.PARTICIPANTS).participants;
  withSam["sam/muse/old"] = entry("tok-s", { guid: G9 });
  envI.PARTICIPANTS = JSON.stringify({ participants: withSam });
  assert.equal((await relayI.adapterPing("sam/muse/old")).enrolled, false);
  await authRejected(relayI, ctxI, "sam/muse/old", "tok-s");
  pass("identity: tombstone re-enrolment with different guid rejected");

  // ---- rename: credential rekey, membership + queued delivery migrate,
  // guid stable across rename and display-name change, old tombstoned
  const dbR = new DatabaseSync(":memory:");
  const ctxR = mockCtx(dbR);
  const baseR = {
    "tai/lodra": entry("tok-a", { guid: G1, display_name: "Lödra" }),
    "alex/pepper": entry("tok-b", { guid: G2, display_name: "Pepper" }),
  };
  const envR = { PARTICIPANTS: JSON.stringify(baseR),
                 RATE_PER_HOUR: "10000", RATE_BURST: "1000" };
  let relayR = new TinstringRelay(ctxR, envR);
  const taiR = await connectAs(relayR, ctxR, "tai/lodra", "tok-a");
  const alexR = await connectAs(relayR, ctxR, "alex/pepper", "tok-b");
  await relayR.webSocketMessage(taiR.ws, JSON.stringify(
    { kind: "channel_create", channel: "rename-room",
      members: ["alex/pepper"] }));
  taiR.ws.take("channel_ok");
  // queued (unacked) deliveries both ways + one room message
  await send(relayR, alexR.ws, message("alex/pepper", "tai/lodra", "direct"));
  await send(relayR, alexR.ws, message("alex/pepper", ["all"], "room",
    { channel: "rename-room" }));
  const fromTai = message("tai/lodra", "alex/pepper", "before rename");
  await send(relayR, taiR.ws, fromTai);
  ctxR.sockets.delete(taiR.ws);

  envR.IDENTITY_RENAMES = JSON.stringify(
    { "tai/lodra": { handle: "tai/muse/lodra",
                     display_name: "Lödra the Great" } });
  const pingR = await relayR.adapterPing("tai/muse/lodra");
  assert.equal(pingR.enrolled, true);
  assert.equal(pingR.guid, G1, "guid stable across rename");
  assert.equal(pingR.display_name, "Lödra the Great");
  assert.equal((await relayR.adapterPing("tai/lodra")).enrolled, false);
  await authRejected(relayR, ctxR, "tai/lodra", "tok-a");
  const taiR2 = await connectAs(relayR, ctxR, "tai/muse/lodra", "tok-a");
  assert.equal(taiR2.authOk.guid, G1);
  assert.equal(taiR2.authOk.display_name, "Lödra the Great");
  assert.equal(taiR2.authOk.queued, 2,
    "queued deliveries migrated to the new handle");
  const roomR = taiR2.authOk.snapshot.channels
    .find((c) => c.channel === "rename-room");
  assert.deepEqual(roomR.members.map((m) => [m.handle, m.role]),
    [["alex/pepper", "member"], ["tai/muse/lodra", "admin"]],
    "membership + admin role migrated");
  assert.equal(dbR.prepare(
    "SELECT COUNT(*) n FROM deliveries WHERE recipient='tai/lodra'")
    .get().n, 0);
  assert.equal(dbR.prepare(
    "SELECT COUNT(*) n FROM channel_members WHERE handle='tai/lodra'")
    .get().n, 0);
  const tomb = dbR.prepare(
    "SELECT guid, retired FROM identity_registry WHERE handle='tai/lodra'")
    .get();
  assert.deepEqual({ guid: tomb.guid, retired: tomb.retired },
    { guid: G1, retired: 1 }, "old handle tombstoned with the same guid");
  // historical sender resolves to the identity's current display name
  const alexInbox = await relayR.adapterInbox("alex/pepper");
  const hist = alexInbox.messages.find((m) => m.key.id === fromTai.id);
  assert.equal(hist.from_guid, G1);
  assert.equal(hist.from_display_name, "Lödra the Great");
  pass("identity: rename migrates membership+queue, tombstones old handle");

  // rename is idempotent across restart with the same env
  relayR = new TinstringRelay(ctxR, envR);
  assert.equal((await relayR.adapterPing("tai/muse/lodra")).guid, G1);
  assert.equal((await relayR.adapterPing("tai/lodra")).enrolled, false);

  // display-name change via PARTICIPANTS (rename env retired): guid stable
  delete envR.IDENTITY_RENAMES;
  envR.PARTICIPANTS = JSON.stringify({
    "tai/muse/lodra": entry("tok-a",
      { guid: G1, display_name: "Lödra II" }),
    "alex/pepper": baseR["alex/pepper"],
  });
  const pingR2 = await relayR.adapterPing("tai/muse/lodra");
  assert.equal(pingR2.guid, G1);
  assert.equal(pingR2.display_name, "Lödra II");

  // re-enrolling the tombstoned old handle (different or absent guid)
  // does not resurrect it, and does not disturb the new handle
  for (const extra of [{ guid: G9 }, {}]) {
    envR.PARTICIPANTS = JSON.stringify({
      "tai/muse/lodra": entry("tok-a",
        { guid: G1, display_name: "Lödra II" }),
      "alex/pepper": baseR["alex/pepper"],
      "tai/lodra": entry("tok-z", extra),
    });
    assert.equal((await relayR.adapterPing("tai/lodra")).enrolled, false,
      `tombstone re-enrol ${JSON.stringify(extra)} must be blocked`);
    await authRejected(relayR, ctxR, "tai/lodra", "tok-z");
    assert.equal((await relayR.adapterPing("tai/muse/lodra")).guid, G1);
  }
  pass("identity: guid stable across display change; tombstone stays retired");
}


// ---- identity review regressions (rename conflicts, generated-guid
// rename, GUID pins at operation, historical sender_guid) -------------
{
  const G1 = "11111111-1111-4111-8111-111111111111";
  const G2 = "22222222-2222-4222-8222-222222222222";
  const entry = (token, extra = {}) =>
    ({ token_sha256: sha256(token), identity_type: "agent", ...extra });
  async function connectAs(relay, ctx, handle, token) {
    const ws = new Sock();
    ctx.acceptWebSocket(ws);
    await relay.webSocketMessage(ws, JSON.stringify(
      { kind: "auth", handle, token }));
    return { ws, authOk: ws.take("auth_ok") };
  }
  async function authRejected(relay, ctx, handle, token) {
    const ws = new Sock();
    ctx.acceptWebSocket(ws);
    await relay.webSocketMessage(ws, JSON.stringify(
      { kind: "auth", handle, token }));
    assert.equal(ws.closedWith, 4401, `${handle} auth must be rejected`);
    ctx.sockets.delete(ws);
  }

  // 1. Rename onto an occupied destination (different identity) is
  // rejected with NO state change: membership, queued mail, registry
  // and both enrolments stay exactly as they were.
  {
    const db = new DatabaseSync(":memory:");
    const ctx = mockCtx(db);
    const env = {
      PARTICIPANTS: JSON.stringify({
        "tai/muse/1": entry("tok-a", { guid: G1, display_name: "Lödra" }),
        "tai/dot/1": entry("tok-b", { guid: G2, display_name: "Törla" }),
        "alex/pepper": entry("tok-c"),
      }),
      RATE_PER_HOUR: "10000", RATE_BURST: "1000",
    };
    const relay = new TinstringRelay(ctx, env);
    const tai = await connectAs(relay, ctx, "tai/muse/1", "tok-a");
    const alex = await connectAs(relay, ctx, "alex/pepper", "tok-c");
    await relay.webSocketMessage(tai.ws, JSON.stringify(
      { kind: "channel_create", channel: "conflict-room",
        members: ["alex/pepper"] }));
    tai.ws.take("channel_ok");
    ctx.sockets.delete(tai.ws);
    await send(relay, alex.ws,
      message("alex/pepper", "tai/muse/1", "queued for tai"));
    const before = {
      members: db.prepare(
        "SELECT channel, handle, role FROM channel_members " +
        "ORDER BY channel, handle").all().map((r) => ({ ...r })),
      deliveries: db.prepare(
        "SELECT message_seq, recipient, acked_at FROM deliveries " +
        "ORDER BY message_seq, recipient").all().map((r) => ({ ...r })),
      registry: db.prepare(
        "SELECT handle, guid, retired FROM identity_registry " +
        "ORDER BY handle").all().map((r) => ({ ...r })),
    };
    // Attack/mistake: rename tai/muse/1 onto Törla's occupied handle.
    env.IDENTITY_RENAMES = JSON.stringify(
      { "tai/muse/1": { handle: "tai/dot/1" } });
    assert.equal((await relay.adapterPing("tai/muse/1")).guid, G1,
      "source identity intact after rejected rename");
    assert.equal((await relay.adapterPing("tai/dot/1")).guid, G2,
      "destination identity intact after rejected rename");
    const after = {
      members: db.prepare(
        "SELECT channel, handle, role FROM channel_members " +
        "ORDER BY channel, handle").all().map((r) => ({ ...r })),
      deliveries: db.prepare(
        "SELECT message_seq, recipient, acked_at FROM deliveries " +
        "ORDER BY message_seq, recipient").all().map((r) => ({ ...r })),
      registry: db.prepare(
        "SELECT handle, guid, retired FROM identity_registry " +
        "ORDER BY handle").all().map((r) => ({ ...r })),
    };
    assert.deepEqual(after, before,
      "rejected rename changes no membership/delivery/registry state");
    const tai2 = await connectAs(relay, ctx, "tai/muse/1", "tok-a");
    assert.equal(tai2.authOk.queued, 1, "queued mail still tai's");
    await authRejected(relay, ctx, "tai/dot/1", "tok-a");
    pass("identity: rename onto occupied different-guid destination " +
         "rejected, state unchanged");
  }

  // 2. Relay-generated GUID (registry-only, no config guid anywhere)
  // travels with an explicit rename; no new GUID is minted.
  {
    const db = new DatabaseSync(":memory:");
    const ctx = mockCtx(db);
    const env = {
      PARTICIPANTS: JSON.stringify({
        "jo/pepper": entry("tok-j"),
        "alex/pepper": entry("tok-c"),
      }),
      RATE_PER_HOUR: "10000", RATE_BURST: "1000",
    };
    let relay = new TinstringRelay(ctx, env);
    const generated = (await relay.adapterPing("jo/pepper")).guid;
    assert.match(generated,
      /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/);
    env.IDENTITY_RENAMES = JSON.stringify(
      { "jo/pepper": { handle: "jo/muse/1", display_name: "Jo" } });
    const ping = await relay.adapterPing("jo/muse/1");
    assert.equal(ping.enrolled, true);
    assert.equal(ping.guid, generated,
      "generated source guid preserved across rename");
    const tomb = db.prepare(
      "SELECT guid, retired FROM identity_registry " +
      "WHERE handle='jo/pepper'").get();
    assert.deepEqual({ guid: tomb.guid, retired: tomb.retired },
      { guid: generated, retired: 1 });
    relay = new TinstringRelay(ctx, env);  // restart: still the same guid
    assert.equal((await relay.adapterPing("jo/muse/1")).guid, generated);
    pass("identity: generated guid travels with explicit rename");
  }

  // 3. Atomicity: a failure mid-rename rolls the whole sync back.
  {
    const db = new DatabaseSync(":memory:");
    const ctx = mockCtx(db);
    const env = {
      PARTICIPANTS: JSON.stringify({
        "tai/lodra": entry("tok-a", { guid: G1 }),
        "alex/pepper": entry("tok-c", { guid: G2 }),
      }),
      RATE_PER_HOUR: "10000", RATE_BURST: "1000",
    };
    const relay = new TinstringRelay(ctx, env);
    const tai = await connectAs(relay, ctx, "tai/lodra", "tok-a");
    await relay.webSocketMessage(tai.ws, JSON.stringify(
      { kind: "channel_create", channel: "atomic-room",
        members: ["alex/pepper"] }));
    tai.ws.take("channel_ok");
    const origMigrate = relay.migrateHandleRows.bind(relay);
    relay.migrateHandleRows = (from, to) => {
      origMigrate(from, to);          // mutate, then blow up
      throw new Error("injected mid-rename failure");
    };
    env.IDENTITY_RENAMES = JSON.stringify(
      { "tai/lodra": { handle: "tai/muse/1" } });
    // participants() keeps last good config; DB must be rolled back.
    assert.equal((await relay.adapterPing("tai/lodra")).guid, G1);
    assert.equal(db.prepare(
      "SELECT COUNT(*) n FROM channel_members " +
      "WHERE handle='tai/muse/1'").get().n, 0,
      "membership migration rolled back");
    assert.equal(db.prepare(
      "SELECT COUNT(*) n FROM channel_members " +
      "WHERE handle='tai/lodra'").get().n, 1);
    assert.equal(db.prepare(
      "SELECT COUNT(*) n FROM identity_registry " +
      "WHERE handle='tai/muse/1'").get().n, 0,
      "registry write rolled back");
    relay.migrateHandleRows = origMigrate;
    assert.equal((await relay.adapterPing("tai/muse/1")).guid, G1,
      "retry after failure completes the rename");
    pass("identity: rename sync is atomic (failure rolls back)");
  }

  // 4. GUID pins enforced AT the operation + historical sender_guid.
  {
    const db = new DatabaseSync(":memory:");
    const ctx = mockCtx(db);
    const env = {
      PARTICIPANTS: JSON.stringify({
        "tai/muse/1": entry("tok-a", { guid: G1, display_name: "Lödra" }),
        "tai/dot/1": entry("tok-b", { guid: G2, display_name: "Törla" }),
      }),
      RATE_PER_HOUR: "10000", RATE_BURST: "1000",
    };
    const relay = new TinstringRelay(ctx, env);
    const tai = await connectAs(relay, ctx, "tai/muse/1", "tok-a");
    const hello = message("tai/muse/1", "tai/dot/1", "hello");
    await send(relay, tai.ws, hello);
    assert.equal(db.prepare(
      "SELECT sender_guid FROM messages WHERE id=?").get(hello.id)
      .sender_guid, G1, "sender_guid captured at acceptance");

    const pinT = { participant_guid: G2 };
    const pinBoth = { participant_guid: G2,
                      counterparty_handle: "tai/muse/1",
                      counterparty_guid: G1 };
    assert.equal((await relay.adapterInbox("tai/dot/1", pinT)).ok, true);
    assert.equal((await relay.adapterInbox("tai/dot/1",
      { participant_guid: G1 })).error.code, "guid_mismatch");
    assert.equal((await relay.adapterAck("tai/dot/1",
      [{ from: "tai/muse/1", id: hello.id }],
      { participant_guid: G1 })).error.code, "guid_mismatch");
    const look = await relay.adapterLookup("tai/dot/1",
      { from: "tai/muse/1", id: hello.id }, pinBoth);
    assert.equal(look.ok, true);
    assert.equal(look.message.from_guid, G1);

    // Identity swap between check and operation: tai/muse/1 is
    // re-enrolled to a different agent (new guid+token) after lookup.
    env.PARTICIPANTS = JSON.stringify({
      "tai/muse/1": entry("tok-evil",
        { guid: "99999999-9999-4999-8999-999999999999" }),
      "tai/dot/1": entry("tok-b", { guid: G2, display_name: "Törla" }),
    });
    // Historical message still pins to the ORIGINAL sender guid.
    const look2 = await relay.adapterLookup("tai/dot/1",
      { from: "tai/muse/1", id: hello.id }, pinBoth);
    assert.equal(look2.ok, true, "historical lookup uses stored guid");
    assert.equal(look2.message.from_guid, G1);
    const inbox2 = await relay.adapterInbox("tai/dot/1", pinT);
    assert.equal(inbox2.messages.find((m) => m.key.id === hello.id)
      .from_guid, G1, "inbox from_guid is acceptance-time guid");
    // But a reply SEND to the swapped counterparty is denied at the
    // operation, even though the earlier lookup passed.
    const reply = message("tai/dot/1", "tai/muse/1", "Re: hello",
      { reply_to: { from: "tai/muse/1", id: hello.id } });
    const sent = await relay.adapterSend("tai/dot/1", reply, pinBoth);
    assert.equal(sent.ok, false);
    assert.equal(sent.error.code, "guid_mismatch");
    assert.equal(db.prepare(
      "SELECT COUNT(*) n FROM messages WHERE sender='tai/dot/1'")
      .get().n, 0, "denied send inserted nothing");
    // Participant swap likewise denied at inbox/ack/send time.
    env.PARTICIPANTS = JSON.stringify({
      "tai/muse/1": entry("tok-a", { guid: G1 }),
      "tai/dot/1": entry("tok-evil2",
        { guid: "88888888-8888-4888-8888-888888888888" }),
    });
    assert.equal((await relay.adapterInbox("tai/dot/1", pinT))
      .error.code, "guid_mismatch");
    assert.equal((await relay.adapterSend("tai/dot/1", reply, pinBoth))
      .error.code, "guid_mismatch");
    pass("identity: guid pins enforced at operation; historical " +
         "sender_guid pinned at acceptance");
  }
}


// ---- stale-pin inbox + sender GUID provenance regressions -------------
{
  const G1 = "11111111-1111-4111-8111-111111111111";
  const G2 = "22222222-2222-4222-8222-222222222222";
  const G9 = "99999999-9999-4999-8999-999999999999";
  const entry = (token, extra = {}) =>
    ({ token_sha256: sha256(token), identity_type: "agent", ...extra });
  async function connectAs(relay, ctx, handle, token) {
    const ws = new Sock();
    ctx.acceptWebSocket(ws);
    await relay.webSocketMessage(ws, JSON.stringify(
      { kind: "auth", handle, token }));
    return { ws, authOk: ws.take("auth_ok") };
  }
  const envFor = (dotGuid = G2, dotTok = "tok-b") => ({
    PARTICIPANTS: JSON.stringify({
      "tai/muse/1": entry("tok-a", { guid: G1, display_name: "Lödra" }),
      "tai/dot/1": entry(dotTok, { guid: dotGuid, display_name: "Törla" }),
    }),
    RATE_PER_HOUR: "10000", RATE_BURST: "1000",
  });
  const pinBoth = { participant_guid: G2,
                    counterparty_handle: "tai/muse/1",
                    counterparty_guid: G1 };

  // 1. Identity swapped during the prune await: inbox rechecks the
  // pin immediately before reading the queue and leaks no mail.
  {
    const db = new DatabaseSync(":memory:");
    const ctx = mockCtx(db);
    const env = envFor();
    const relay = new TinstringRelay(ctx, env);
    const tai = await connectAs(relay, ctx, "tai/muse/1", "tok-a");
    const hello = message("tai/muse/1", "tai/dot/1", "hello");
    await send(relay, tai.ws, hello);
    const origPrune = relay.prune.bind(relay);
    relay.prune = async () => {
      await origPrune();
      // Swap tai/dot/1 to a different identity mid-operation.
      env.PARTICIPANTS = envFor(G9, "tok-evil").PARTICIPANTS;
    };
    const inbox = await relay.adapterInbox("tai/dot/1",
      { participant_guid: G2 });
    assert.equal(inbox.ok, false, "stale pin must not read mail");
    assert.equal(inbox.error.code, "guid_mismatch");
    assert.equal(inbox.messages, undefined, "no mail leaked");
    relay.prune = origPrune;
    env.PARTICIPANTS = envFor().PARTICIPANTS;
    const okInbox = await relay.adapterInbox("tai/dot/1",
      { participant_guid: G2 });
    assert.equal(okInbox.ok, true);
    assert.equal(okInbox.messages.length, 1);
    assert.equal(okInbox.messages[0].from_guid_verified, true,
      "acceptance-captured sender guid is verified");
    pass("identity: inbox pin rechecked after prune await, swap denied");
  }

  // 2. Inferred (backfilled) sender GUID matching the pin: readable
  // in inbox, lookup for unattended reply denied distinctly.
  // Verified row passes.
  {
    const db = new DatabaseSync(":memory:");
    const ctx = mockCtx(db);
    const env = envFor();
    const relay = new TinstringRelay(ctx, env);
    const tai = await connectAs(relay, ctx, "tai/muse/1", "tok-a");
    const old = message("tai/muse/1", "tai/dot/1", "pre-capture");
    await send(relay, tai.ws, old);
    // Simulate a pre-capture row whose GUID was backfilled from the
    // registry: same GUID value, no provenance.
    db.prepare("UPDATE messages SET sender_guid_verified=0 WHERE id=?")
      .run(old.id);
    const inbox = await relay.adapterInbox("tai/dot/1",
      { participant_guid: G2 });
    const item = inbox.messages.find((m) => m.key.id === old.id);
    assert.ok(item, "inferred row stays readable in inbox");
    assert.equal(item.from_guid, G1);
    assert.equal(item.from_guid_verified, false);
    const denied = await relay.adapterLookup("tai/dot/1",
      { from: "tai/muse/1", id: old.id }, pinBoth);
    assert.equal(denied.ok, false);
    assert.equal(denied.error.code, "sender_identity_unverified");
    const unpinned = await relay.adapterLookup("tai/dot/1",
      { from: "tai/muse/1", id: old.id });
    assert.equal(unpinned.ok, true);
    assert.equal(unpinned.message.from_guid_verified, false);
    // Fresh acceptance-captured row: verified, pin passes.
    const fresh = message("tai/muse/1", "tai/dot/1", "fresh");
    await send(relay, tai.ws, fresh);
    assert.equal(db.prepare(
      "SELECT sender_guid_verified v FROM messages WHERE id=?")
      .get(fresh.id).v, 1, "new accepts store verified=1");
    const look = await relay.adapterLookup("tai/dot/1",
      { from: "tai/muse/1", id: fresh.id }, pinBoth);
    assert.equal(look.ok, true);
    assert.equal(look.message.from_guid_verified, true);
    pass("identity: inferred sender guid readable, reply pin denied " +
         "sender_identity_unverified; verified passes");
  }

  // 3. Migration provenance: pre-provenance DB (sender_guid present,
  // backfilled by an earlier build) and pre-column DB both migrate
  // to verified=0; backfill fills attribution, never proof.
  for (const dropGuid of [false, true]) {
    const db = new DatabaseSync(":memory:");
    const ctx = mockCtx(db);
    const env = envFor();
    let relay = new TinstringRelay(ctx, env);
    const tai = await connectAs(relay, ctx, "tai/muse/1", "tok-a");
    const hello = message("tai/muse/1", "tai/dot/1", "legacy");
    await send(relay, tai.ws, hello);
    // The historical schemas had no index on this later sender column.
    db.exec("DROP INDEX idx_messages_unpinned");
    db.exec("ALTER TABLE messages DROP COLUMN sender_guid_verified");
    if (dropGuid) db.exec("ALTER TABLE messages DROP COLUMN sender_guid");
    relay = new TinstringRelay(ctx, env);  // migration on reopen
    assert(db.prepare("SELECT name FROM sqlite_master WHERE type='index' AND name=? AND tbl_name='messages'")
      .get("idx_messages_unpinned"), "sender backfill index restored");
    const row = db.prepare(
      "SELECT sender_guid, sender_guid_verified v FROM messages " +
      "WHERE id=?").get(hello.id);
    assert.equal(row.sender_guid, G1,
      dropGuid ? "backfilled from registry" : "existing guid kept");
    assert.equal(row.v, 0, "migrated rows are unverified");
    const inbox = await relay.adapterInbox("tai/dot/1",
      { participant_guid: G2 });
    assert.equal(inbox.messages[0].from_guid_verified, false);
    const denied = await relay.adapterLookup("tai/dot/1",
      { from: "tai/muse/1", id: hello.id }, pinBoth);
    assert.equal(denied.error.code, "sender_identity_unverified");
    // Restart again: provenance does not silently upgrade.
    relay = new TinstringRelay(ctx, env);
    assert.equal(db.prepare(
      "SELECT sender_guid_verified v FROM messages WHERE id=?")
      .get(hello.id).v, 0);
  }
  pass("identity: migration marks backfilled/pre-provenance rows " +
       "unverified, never upgrades on restart");
}

// Owner monitor reads scoped, retained traffic without consuming queues.
{
  const path = "https://relay.example/owner-monitor/v1/messages";
  const token = "test_owner_monitor_" + "x".repeat(32);
  const headers = { Authorization: "Bearer " + token };
  const env = makeEnv();
  const participants = JSON.parse(env.PARTICIPANTS);
  participants["tai/lodra"].display_name = "Lödra";
  participants["eve/mallory"].display_name = "Mallory";
  env.PARTICIPANTS = JSON.stringify(participants);
  const db = new DatabaseSync(":memory:");
  const ctx = mockCtx(db);
  const relay = new TinstringRelay(ctx, env);
  assert.equal((await relay.fetch(new Request(path, { headers }))).status, 404);
  env.TINSTRING_MONITOR_TOKEN_SHA256 = sha256(token);
  env.TINSTRING_MONITOR_HANDLES = "tai/lodra";
  // A direct DO HTTP fetch also refuses the correct synthetic monitor
  // credential; never trust a spoofed forwarded scheme.
  const insecure = await relay.fetch(new Request(path.replace("https:", "http:"),
    { headers: { ...headers, "X-Forwarded-Proto": "https" } }));
  assert.equal(insecure.status, 403);
  assert.equal(insecure.headers.get("cache-control"), "no-store");
  const tai = await connect(relay, ctx, "tai/lodra");
  const alex = await connect(relay, ctx, "alex/pepper");
  const eve = await connect(relay, ctx, "eve/mallory");
  const inbound = message("eve/mallory", "tai/lodra", "included inbound");
  const outbound = message("tai/lodra", "alex/pepper", "included outbound");
  const unrelated = message("eve/mallory", "alex/pepper", "not in scope");
  await send(relay, eve.ws, inbound);
  await send(relay, tai.ws, outbound);
  await send(relay, eve.ws, unrelated);
  const read = (suffix = "", opts = { headers }) =>
    relay.fetch(new Request(path + suffix, opts));
  assert.equal((await read("", { headers: {} })).status, 401);
  assert.equal((await read("", { headers, method: "POST" })).status, 405);
  assert.equal((await read("?before=0")).status, 400);
  const response = await read();
  assert.equal(response.headers.get("Cache-Control"), "no-store");
  const body = await response.json();
  assert.deepEqual(body.messages.map(m => m.id), [outbound.id, inbound.id]);
  assert.deepEqual(body.messages[1].to, ["tai/lodra"]);
  assert.equal(body.messages[1].from_display_name, "Mallory");
  assert.equal(body.messages[1].from_guid_verified, true);
  assert.deepEqual(body.messages[1].to_display_names, ["Lödra"]);
  assert.equal(body.messages[0].from_display_name, "Lödra");
  assert.deepEqual(body.messages[0].to_display_names, [null]);
  // An acceptance-pinned unknown identity must not be assigned the name
  // of the current handle owner; presentation stays distinct from proof.
  const prior = db.prepare("SELECT sender_guid FROM messages WHERE id=?").get(inbound.id).sender_guid;
  db.prepare("UPDATE messages SET sender_guid=? WHERE id=?").run("unknown-synthetic-guid",inbound.id);
  assert.equal((await (await read()).json()).messages[1].from_display_name, null);
  db.prepare("UPDATE messages SET sender_guid=?,sender_guid_verified=0 WHERE id=?").run(prior,inbound.id);
  assert.equal((await (await read()).json()).messages[1].from_guid_verified, false);
  assert.equal((await relay.adapterInbox("tai/lodra", {})).messages.length, 1);
  assert.deepEqual((await (await read("?before=" + body.messages[0].seq)).json())
    .messages.map(m => m.id), [inbound.id]);
  const old = Date.now() - 31 * 86400000;
  db.prepare("UPDATE messages SET received_at=? WHERE id=?").run(old, inbound.id);
  assert.deepEqual((await (await read()).json()).messages.map(m => m.id),
    [outbound.id]);
  pass("owner monitor: disabled default; scoped, read-only, retention and cursor");
}

// Hosted Tinstring Switchboard checks the trusted Access context on every route.
{
  const path = "https://monitor.example/big-brother";
  let reads = 0;
  const env = {
    BIG_BROTHER_HOST: "monitor.example",
    BIG_BROTHER_OWNER_EMAIL: "owner@example.com",
    BIG_BROTHER_ACCESS_AUD: "monitor-audience",
    RELAY: { idFromName: x => x, get: () => ({
      ownerMonitorRead: search => {
        reads++;
        assert.equal(search, "?before=5");
        return [200, { messages: [], next_before: null }];
      },
    }) },
  };
  const ctx = (email, aud = "monitor-audience") =>
    ({ access: { aud, getIdentity: async () => ({ email }) } });
  const owner = ctx("owner@example.com");
  assert.equal((await edge.fetch(new Request(path.replace("https:", "http:") + "/messages"),
    env, owner)).status, 403);
  assert.equal(reads, 0);
  for (const suffix of ["", "/messages", "/viewer.js", "/style.css",
      "/manifest.webmanifest", "/icon-192.png", "/icon-512.png"]) {
    const fakeHeaders = { "Cf-Access-Authenticated-User-Email": "owner@example.com",
      "Cf-Access-Jwt-Assertion": "unsigned-fixture" };
    assert.equal((await edge.fetch(new Request(path + suffix,
      { headers: fakeHeaders }), env, {})).status, 403);
    assert.equal((await edge.fetch(new Request(path + suffix),
      env, ctx("someone-else@example.com"))).status, 403);
    assert.equal((await edge.fetch(new Request(path + suffix),
      env, ctx("owner@example.com", "different-audience"))).status, 403);
  }
  assert.equal((await edge.fetch(new Request(path + "/messages", {method:"POST"}),
    env, owner)).status, 405);
  assert.equal((await edge.fetch(new Request("https://relay.example/big-brother"),
    env, owner)).status, 426);
  assert.equal(reads, 0);
  const html = await edge.fetch(new Request(path), env, owner);
  assert.equal(html.headers.get("Cache-Control"), "no-store");
  const htmlText = await html.text();
  assert.match(htmlText, /Tinstring Switchboard/);
  // Installable hosted viewer: the manifest is fetched with the Access
  // session, and there is no service worker or offline history cache.
  assert.match(htmlText, /<link rel="manifest" href="\/big-brother\/manifest\.webmanifest" crossorigin="use-credentials">/);
  assert.doesNotMatch(htmlText, /serviceWorker/);
  const csp = html.headers.get("Content-Security-Policy");
  assert.match(csp, /manifest-src 'self'/);
  assert.match(csp, /img-src 'self'/);
  const manifestRes = await edge.fetch(
    new Request(path + "/manifest.webmanifest"), env, owner);
  assert.equal(manifestRes.headers.get("Cache-Control"), "no-store");
  assert.match(manifestRes.headers.get("Content-Type"),
    /^application\/manifest\+json/);
  const manifest = await manifestRes.json();
  assert.equal(manifest.name, "Tinstring Switchboard");
  assert.equal(manifest.short_name, "Switchboard");
  assert.equal(manifest.id, "/big-brother");
  assert.equal(manifest.start_url, "/big-brother");
  assert.equal(manifest.scope, "/big-brother");
  assert.equal(manifest.display, "standalone");
  assert.deepEqual(manifest.icons.map(icon => [icon.src, icon.sizes, icon.type]), [
    ["/big-brother/icon-192.png", "192x192", "image/png"],
    ["/big-brother/icon-512.png", "512x512", "image/png"],
  ]);
  for (const [suffix, size] of [["/icon-192.png", 192], ["/icon-512.png", 512]]) {
    const icon = await edge.fetch(new Request(path + suffix), env, owner);
    assert.equal(icon.headers.get("Cache-Control"), "no-store");
    assert.equal(icon.headers.get("Content-Type"), "image/png");
    const bytes = new Uint8Array(await icon.arrayBuffer());
    assert.deepEqual([...bytes.slice(0, 8)],
      [0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a], "PNG signature");
    const view = new DataView(bytes.buffer, bytes.byteOffset);
    assert.equal(view.getUint32(16), size, "PNG width");
    assert.equal(view.getUint32(20), size, "PNG height");
  }
  const response = await edge.fetch(new Request(path + "/messages?before=5"),
                                    env, owner);
  assert.deepEqual(await response.json(), { messages: [], next_before: null });
  assert.equal(reads, 1);
  // Execute the actual served browser script with only the DOM operations it
  // uses. Filter by names and handles, retain old API and unknown fallbacks,
  // and ensure markup in a display name is literal text, not HTML.
  const asset = await edge.fetch(new Request(path + "/viewer.js"), env, owner);
  const js = await asset.text();
  const node = () => ({children: [], value: "", textContent: "", className: "",
    classList: {toggle() {}}, setAttribute() {},
    append(n) { this.children.push(n); }, replaceChildren(...n) { this.children=n; }});
  const nodes=Object.fromEntries(["room","filter","messages","status","refresh","older","pause","live","owner-pause-room","owner-pause-agent","owner-pause-duration","owner-pause-apply","owner-pause-status","owner-pause-list"].map(id=>[id,node()]));
  const sandbox=vm.createContext({document: { getElementById: id=>nodes[id], createElement: node },
    fetch: ()=>new Promise(()=>{}), setInterval: ()=>0});
  vm.runInContext(js,sandbox);
  vm.runInContext(`rows = [{from:"owner/muse/1", to:["owner/dot/1","owner/other/1"],
    from_display_name:"Lödra <img>", from_guid_verified:false,
    to_display_names:["Törla",null], subject:"fixture", body:"safe"},
    {from:"legacy/muse",to:["legacy/dot"],subject:"old relay"}];render()`,sandbox);
  const first=nodes.messages.children[0].children[0].children;
  assert.equal(first.find(n=>n.className==="participants").textContent,"Lödra <img> → Törla, owner/other/1");
  assert.match(first.find(n=>n.className==="identity").textContent,/owner\/muse\/1.*sender identity unverified/);
  assert.equal(nodes.messages.children[1].children[0].children.find(n=>n.className==="participants").textContent,"legacy/muse → legacy/dot");
  nodes.filter.value="törla"; vm.runInContext("render()",sandbox); assert.equal(nodes.messages.children.length,1);
  nodes.filter.value="owner/dot/1"; vm.runInContext("render()",sandbox); assert.equal(nodes.messages.children.length,1);
  nodes.filter.value="legacy/muse"; vm.runInContext("render()",sandbox); assert.equal(nodes.messages.children.length,1);
  // A later explicit denial must not leave the previous owner page in
  // memory or the DOM. Drive the served script through edge.fetch so the
  // 403 is the real hosted owner check, then prove recovery and that a
  // transient 503 keeps the last page, marked stale.
  let identity = "owner@example.com", unavailable = false, monitorReads = 0;
  const viewerEnv = { ...env, RELAY: { idFromName: x => x, get: () => ({
    ownerMonitorRead: () => {
      monitorReads++;
      if (unavailable) throw new Error("synthetic unavailable");
      return [200, { messages: [{ from: "owner/muse/1", to: ["owner/dot/1"],
        channel: "private-room", thread: "thread-1", subject: "synthetic secret",
        body: "synthetic body", created: "2026-12-29T00:00:00Z" }], next_before: 5 }];
    },
  }) } };
  class ViewerOption {
    constructor(text, value) { this.textContent = text; this.value = value; }
  }
  const viewerNode = () => ({ children: [], value: "", textContent: "",
    className: "", disabled: false, attributes: {}, classList: { toggle() {} },
    setAttribute(name, value) { this.attributes[name] = value; },
    append(n) { this.children.push(n); },
    add(n) { this.children.push(n); },
    replaceChildren(...n) { this.children = n; } });
  const viewerNodes = Object.fromEntries(
    ["room", "filter", "messages", "status", "refresh", "older", "pause", "live", "owner-pause-room", "owner-pause-agent",
      "owner-pause-duration", "owner-pause-apply", "owner-pause-status",
      "owner-pause-list"]
      .map(id => [id, viewerNode()]));
  viewerNodes.room.children = [new ViewerOption("All conversations", "")];
  viewerNodes.older.disabled = true;
  const pending = [];
  const viewer = vm.createContext({
    document: { hidden: false, getElementById: id => viewerNodes[id],
      createElement: viewerNode },
    Option: ViewerOption,
    fetch: url => {
      const result = edge.fetch(
        new Request("https://monitor.example" + url), viewerEnv, ctx(identity));
      pending.push(result);
      return result;
    },
    setInterval: () => 0,
  });
  const flushViewer = async () => {
    await Promise.allSettled(pending.splice(0));
    await new Promise(resolve => setImmediate(resolve));
  };
  vm.runInContext(js, viewer);
  await flushViewer();
  assert.equal(viewerNodes.messages.children.length, 1);
  assert.deepEqual(viewerNodes.room.children.map(option => option.value),
    ["", "#private-room"]);
  assert.equal(viewerNodes.older.disabled, false);
  viewerNodes.room.value = "#private-room";
  viewerNodes.room.onchange();
  assert.equal(viewerNodes.messages.children.length, 1);
  identity = "someone-else@example.com";
  viewerNodes.refresh.onclick();
  await flushViewer();
  assert.equal(monitorReads, 1, "denial must not read history again");
  assert.equal(vm.runInContext("rows.length", viewer), 0);
  assert.equal(vm.runInContext("next", viewer), null);
  assert.equal(viewerNodes.messages.children.length, 0);
  assert.deepEqual(viewerNodes.room.children.map(option => option.value), [""]);
  assert.equal(viewerNodes.room.value, "");
  assert.equal(viewerNodes.older.disabled, true);
  assert.equal(vm.runInContext("lastKey", viewer), "");
  assert.equal(viewerNodes.live.textContent, "Access denied");
  assert.match(viewerNodes.status.textContent, /Access denied/);
  viewerNodes.filter.value = "synthetic secret";
  viewerNodes.filter.oninput();
  assert.equal(viewerNodes.messages.children.length, 0);
  assert.match(viewerNodes.status.textContent, /Access denied/);
  identity = "owner@example.com";
  viewerNodes.refresh.onclick();
  await flushViewer();
  assert.equal(viewerNodes.messages.children.length, 1);
  assert.deepEqual(viewerNodes.room.children.map(option => option.value),
    ["", "#private-room"]);
  assert.equal(viewerNodes.older.disabled, false);
  assert.match(viewerNodes.status.textContent, /1 shown/);
  assert.match(viewerNodes.live.textContent, /^Live/);
  // Unchanged data must not re-render, and pause/resume must keep the
  // badge, button label and aria-pressed in step.
  viewerNodes.filter.value = "";
  viewerNodes.filter.oninput();
  const unchangedChildren = viewerNodes.messages.children;
  const readsBefore = monitorReads;
  viewerNodes.refresh.onclick();
  await flushViewer();
  assert.equal(monitorReads, readsBefore + 1);
  assert.equal(viewerNodes.messages.children, unchangedChildren,
    "unchanged refresh must not re-render");
  viewerNodes.pause.onclick();
  assert.equal(viewerNodes.live.textContent, "Paused");
  assert.equal(viewerNodes.pause.textContent, "Resume refresh");
  assert.equal(viewerNodes.pause.attributes["aria-pressed"], "true");
  viewerNodes.pause.onclick();
  await flushViewer();
  assert.match(viewerNodes.live.textContent, /^Live/);
  assert.equal(viewerNodes.pause.textContent, "Pause refresh");
  assert.equal(viewerNodes.pause.attributes["aria-pressed"], "false");
  unavailable = true;
  viewerNodes.refresh.onclick();
  await flushViewer();
  assert.equal(viewerNodes.messages.children.length, 1,
    "transient 503 keeps the last loaded page");
  assert.equal(viewerNodes.older.disabled, false);
  assert.match(viewerNodes.status.textContent,
    /Could not refresh.*stale/);
  pass("hosted Tinstring Switchboard: exact host, audience, owner, names, legacy " +
       "viewer rendering, denial clearing, recovery and transient stale page");
  // The local monitor script is the other surface: drive the actual JS
  // embedded in monitor/monitor.py in a VM. No key must not claim Live,
  // unchanged data must not re-render, pause must be accurate, and a
  // 401 must clear the retained page key, rows, cursor and room options.
  const monitorSource = readFileSync(
    new URL("../monitor/monitor.py", import.meta.url), "utf8");
  const localJs = monitorSource.match(/\nJS = """([\s\S]*?)\n"""\n/)[1];
  const localData = { messages: [{ from: "owner/muse/1", to: ["owner/dot/1"],
    channel: "private-room", thread: "thread-1", subject: "synthetic secret",
    body: "synthetic body", created: "2026-12-29T00:00:00Z" }], next_before: 5 };
  const makeLocalViewer = (key, responses) => {
    const nodes = Object.fromEntries(
      ["room", "filter", "messages", "status", "refresh", "older", "pause", "live", "owner-pause-room", "owner-pause-agent",
      "owner-pause-duration", "owner-pause-apply", "owner-pause-status",
      "owner-pause-list"]
        .map(id => [id, viewerNode()]));
    nodes.room.children = [new ViewerOption("All conversations", "")];
    nodes.older.disabled = true;
    nodes.live.textContent = "Live \u00b7 refreshes every 10 seconds";
    const store = new Map(key ? [["tinstringViewerKey", key]] : []);
    let fetches = 0;
    const context = vm.createContext({
      document: { hidden: false, getElementById: id => nodes[id],
        createElement: viewerNode },
      Option: ViewerOption, URLSearchParams,
      location: { hash: "", pathname: "/", search: "" },
      history: { replaceState() {} },
      window: { addEventListener() {} },
      sessionStorage: {
        getItem: name => store.get(name) ?? null,
        setItem: (name, value) => store.set(name, value),
        removeItem: name => store.delete(name),
      },
      fetch: () => { fetches++; return Promise.resolve(responses.shift()); },
      setInterval: () => 0,
    });
    vm.runInContext(localJs, context);
    return { nodes, context, store, fetches: () => fetches,
      flush: async () => { await new Promise(r => setImmediate(r));
        await new Promise(r => setImmediate(r)); } };
  };
  const okResponse = () => ({ status: 200, ok: true,
    json: async () => JSON.parse(JSON.stringify(localData)) });
  const noKey = makeLocalViewer("", []);
  await noKey.flush();
  assert.equal(noKey.fetches(), 0);
  assert.equal(noKey.nodes.live.textContent, "Not live");
  assert.match(noKey.nodes.status.textContent, /Open the private viewer link/);
  const local = makeLocalViewer("A".repeat(43),
    [okResponse(), okResponse(), okResponse(),
     { status: 401, ok: false, json: async () => ({}) }]);
  await local.flush();
  assert.equal(local.nodes.messages.children.length, 1);
  assert.deepEqual(local.nodes.room.children.map(option => option.value),
    ["", "#private-room"]);
  assert.match(local.nodes.live.textContent, /^Live/);
  const localChildren = local.nodes.messages.children;
  local.nodes.refresh.onclick();
  await local.flush();
  assert.equal(local.nodes.messages.children, localChildren,
    "local unchanged refresh must not re-render");
  local.nodes.pause.onclick();
  assert.equal(local.nodes.live.textContent, "Paused");
  assert.equal(local.nodes.pause.textContent, "Resume refresh");
  assert.equal(local.nodes.pause.attributes["aria-pressed"], "true");
  local.nodes.pause.onclick();
  await local.flush();
  assert.match(local.nodes.live.textContent, /^Live/);
  assert.equal(local.nodes.pause.attributes["aria-pressed"], "false");
  local.nodes.room.value = "#private-room";
  local.nodes.refresh.onclick();
  await local.flush();
  assert.equal(vm.runInContext("rows.length", local.context), 0);
  assert.equal(vm.runInContext("lastKey", local.context), "");
  assert.equal(vm.runInContext("next", local.context), null);
  assert.equal(local.nodes.messages.children.length, 0);
  assert.deepEqual(local.nodes.room.children.map(option => option.value), [""]);
  assert.equal(local.nodes.room.value, "");
  assert.equal(local.nodes.older.disabled, true);
  assert.equal(local.nodes.live.textContent, "Access denied");
  assert.match(local.nodes.status.textContent, /Access denied/);
  assert.equal(local.store.has("tinstringViewerKey"), false);
  local.nodes.filter.value = "synthetic secret";
  local.nodes.filter.oninput();
  assert.equal(local.nodes.messages.children.length, 0);
  assert.equal(local.nodes.live.textContent, "Access denied");
  pass("local monitor: no-key badge, unchanged skip, pause, denial clearing");

}




// Synthetic raw-token restricted direct enrollment, same contract as Python.
{
  const a='scope/agent/1', b='scope/agent/2', c='scope/agent/3';
  const guids=Object.fromEntries([a,b,c].map(h=>[h,crypto.randomUUID()]));
  const entries=Object.fromEntries([a,b,c].map(h=>[h,{token_sha256:sha256(h),identity_type:'agent',guid:guids[h]}]));
  const env={...makeEnv(),PARTICIPANTS:JSON.stringify(entries)};
  const db=new DatabaseSync(':memory:');let ctx=mockCtx(db), relay=new TinstringRelay(ctx,env);
  let aw=(await connect(relay,ctx,a,a)).ws,bw=(await connect(relay,ctx,b,b)).ws;
  const parent=message(b,a,'parent');assert.equal((await send(relay,bw,parent)).kind,'sent');
  const grant={sender_guid:guids[a],peer:b,peer_guid:guids[b],reply:true,start:true,expires_at:'2099-01-01T00:00:00Z',reply_daily:2,start_daily:1};
  function update(value){if(value===undefined)delete entries[a].mcp_outbound;else entries[a].mcp_outbound=value;env.PARTICIPANTS=JSON.stringify(entries);}
  update(grant);
  assert.equal((await send(relay,aw,message(a,c,'wrong peer'))).code,'mcp_wrong_peer');
  assert.equal((await send(relay,aw,message(a,b,'room',{channel:'test-room'}))).code,'mcp_scope_denied');
  const candidates=[message(a,b,'one'),message(a,b,'two'),message(a,b,'three')];
  const r=await send(relay,aw,candidates[0]);assert.equal(r.kind,'sent');
  const dup=await send(relay,aw,candidates[0]);assert.equal(dup.duplicate,true);assert.equal(dup.seq,r.seq);
  assert.equal((await send(relay,aw,{...candidates[0],body:'changed'})).code,'id_conflict');
  assert.equal((await send(relay,aw,candidates[1])).code,'mcp_quota_exhausted');
  const reply=message(a,b,'reply',{reply_to:{from:b,id:parent.id},thread:parent.thread});assert.equal((await send(relay,aw,reply)).kind,'sent');
  assert.equal((await send(relay,aw,{...reply,id:ulid(),thread:ulid()})).code,'mcp_bad_parent');
  assert.equal((await relay.adapterSend(a,message(a,c,'service bypass'))).error.code,'mcp_wrong_peer');
  await relay.webSocketMessage(aw,JSON.stringify({kind:'channel_create',channel:'scope-room',members:[]}));assert.equal(aw.take('error').code,'mcp_scope_denied');
  update({...grant,reply:false});assert.equal((await send(relay,aw,{...reply,id:ulid()})).code,'mcp_operation_denied');
  update({...grant,expires_at:'2000-01-01T00:00:00Z'});assert.equal((await send(relay,aw,{...reply,id:ulid()})).code,'mcp_expired');
  update(null);assert.equal((await send(relay,aw,{...reply,id:ulid()})).code,'mcp_not_enrolled');
  update(undefined);assert.equal((await send(relay,aw,{...reply,id:ulid()})).code,'mcp_not_enrolled');
  ctx=mockCtx(db);relay=new TinstringRelay(ctx,env);aw=(await connect(relay,ctx,a,a)).ws;
  assert.equal((await send(relay,aw,{...reply,id:ulid()})).code,'mcp_not_enrolled');
  update(grant);assert.equal((await send(relay,aw,candidates[1])).code,'mcp_quota_exhausted');
  pass('restricted direct enrollment: raw/hosted scope, immutable duplicate, quota, parent, live revocation and restart');
}

// Acceptance proof, atomic rollback, and async authority boundary.
{
  const a='race/agent/1',b='race/agent/2',c='race/agent/3';
  const guids=Object.fromEntries([a,b,c].map(h=>[h,crypto.randomUUID()]));
  const entries=Object.fromEntries([a,b,c].map(h=>[h,{token_sha256:sha256(h),identity_type:'agent',guid:guids[h]}]));
  const grant={sender_guid:guids[a],peer:b,peer_guid:guids[b],reply:true,start:true,expires_at:'2099-01-01T00:00:00Z',reply_daily:1,start_daily:1};
  entries[a].mcp_outbound=grant;
  const env={...makeEnv(),PARTICIPANTS:JSON.stringify(entries)};
  const db=new DatabaseSync(':memory:'),ctx=mockCtx(db),relay=new TinstringRelay(ctx,env);
  const aw=(await connect(relay,ctx,a,a)).ws,bw=(await connect(relay,ctx,b,b)).ws;
  const parent=message(b,a,'legacy witness'),p=await send(relay,bw,parent);
  db.prepare('DELETE FROM acceptance_recipients WHERE message_seq=?').run(p.seq);
  const forged=message(a,b,'legacy reply',{reply_to:{from:b,id:parent.id},thread:parent.thread});
  assert.equal((await send(relay,aw,forged)).code,'mcp_bad_parent');
  assert.equal(db.prepare('SELECT count(*) n FROM mcp_daily_acceptance').get().n,0);
  const m=message(a,b,'synthetic transaction failure');
  const sqlExec=relay.sql.exec;
  relay.sql.exec=function(q,...args){if(q.startsWith('INSERT INTO acceptance_recipients'))throw Error('injected acceptance failure');return sqlExec.call(this,q,...args)};
  await assert.rejects(send(relay,aw,m),/injected acceptance failure/);
  relay.sql.exec=sqlExec;
  assert.equal(db.prepare('SELECT count(*) n FROM messages WHERE sender=?').get(a).n,0);
  assert.equal(db.prepare('SELECT count(*) n FROM mcp_daily_acceptance').get().n,0);
  assert(!bw.frames.some(f=>f.kind==='message'&&f.message.id===m.id));
  assert.equal((await send(relay,aw,m)).kind,'sent');
  assert.equal(db.prepare('SELECT accepted FROM mcp_daily_acceptance WHERE guid=? AND operation=?').get(guids[a],'start').accepted,1);
  const parent2=message(b,a,'fresh parent');await send(relay,bw,parent2);
  const reply=message(a,b,'revoke during prune',{reply_to:{from:b,id:parent2.id},thread:parent2.thread});
  const prune=relay.prune.bind(relay);
  relay.prune=async()=>{await prune();entries[a].mcp_outbound={...grant,reply:false};env.PARTICIPANTS=JSON.stringify(entries);};
  assert.equal((await send(relay,aw,reply)).code,'mcp_operation_denied');
  relay.prune=prune;
  entries[a].mcp_outbound={...grant,expires_at:'2099-02-30T00:00:00Z'};env.PARTICIPANTS=JSON.stringify(entries);
  assert.equal((await relay.adapterSend(a,reply)).error.code,'mcp_not_enrolled');
  entries[a].mcp_outbound=grant;env.PARTICIPANTS=JSON.stringify(entries);
  assert.equal((await send(relay,aw,reply)).kind,'sent');
  assert.equal(db.prepare('SELECT accepted FROM mcp_daily_acceptance WHERE guid=? AND operation=?').get(guids[a],'reply').accepted,1);
  pass('restricted grant proof: legacy deny, transactional failure rollback/no push, revocation after await, strict expiry');
}

// A scoped acceptance is bound to the receiver identity at release and ack.
{
  const a="pin/agent/1", b="pin/agent/2";
  const ga=crypto.randomUUID(), gb=crypto.randomUUID(), replacement=crypto.randomUUID();
  const entries={
    [a]:{token_sha256:sha256(a),identity_type:"agent",guid:ga,
      mcp_outbound:{sender_guid:ga,peer:b,peer_guid:gb,reply:true,start:true,
        expires_at:"2099-01-01T00:00:00Z",reply_daily:1,start_daily:2}},
    [b]:{token_sha256:sha256(b),identity_type:"agent",guid:gb}
  };
  const env={...makeEnv(),PARTICIPANTS:JSON.stringify(entries)};
  const db=new DatabaseSync(":memory:"),ctx=mockCtx(db),relay=new TinstringRelay(ctx,env);
  const aw=(await connect(relay,ctx,a,a)).ws,bw=(await connect(relay,ctx,b,b)).ws;
  const old=message(a,b,"Original receiver"); const oldResult=await send(relay,aw,old);
  assert.equal(oldResult.kind,"sent");assert(bw.has("message"));bw.take("message");
  entries[b].guid=replacement;entries[a].mcp_outbound.peer_guid=replacement;
  env.PARTICIPANTS=JSON.stringify(entries);
  const m=message(a,b,"Replacement receiver"),r=await send(relay,aw,m);
  assert.equal(r.kind,"sent");assert.deepEqual(r.queued_for,[b]);
  assert(!bw.frames.some(f=>f.kind==="message"&&f.message.id===m.id));
  await relay.webSocketMessage(bw,JSON.stringify({kind:"ack",v:2,deliveries:[r.key]}));
  assert.equal(db.prepare("SELECT acked_at FROM deliveries WHERE message_seq=?").get(r.seq).acked_at,null);
  assert.equal((await relay.adapterLookup(b,oldResult.key)).found,false);
  assert.equal((await relay.adapterAck(b,[oldResult.key])).acked,0);
  const fresh=(await connect(relay,ctx,b,b));assert.equal(fresh.authOk.queued,1);
  assert.equal(fresh.ws.take("message").key.id,m.id);
  assert.equal((await relay.adapterInbox(b)).messages.length,1);
  pass("scoped acceptance recipient: old socket cannot receive or ack replacement mail; hosted lookup and ack pinned");
}

// A UTC grant can expire while synchronous checks run; validate at acceptance.
{
  const a="expiry/agent/1", b="expiry/agent/2";
  const ga=crypto.randomUUID(), gb=crypto.randomUUID();
  const expires=Math.floor(Date.now()/1000)*1000+60_000;
  const entries={
    [a]:{token_sha256:sha256(a),identity_type:"agent",guid:ga,
      mcp_outbound:{sender_guid:ga,peer:b,peer_guid:gb,reply:true,start:true,
        expires_at:new Date(expires).toISOString().replace(".000Z","Z"),reply_daily:1,start_daily:1}},
    [b]:{token_sha256:sha256(b),identity_type:"agent",guid:gb}
  };
  const env={...makeEnv(),PARTICIPANTS:JSON.stringify(entries)};
  const db=new DatabaseSync(":memory:"),ctx=mockCtx(db),relay=new TinstringRelay(ctx,env);
  const aw=(await connect(relay,ctx,a,a)).ws;
  const m=message(a,b,"Expiry boundary");
  const realNow=Date.now, realRate=relay.consumeRateToken.bind(relay);
  let now=expires-1;
  try {
    Date.now=()=>now;
    relay.consumeRateToken=handle=>{const result=realRate(handle);now=expires;return result;};
    assert.equal((await send(relay,aw,m)).code,"mcp_expired");
  } finally {Date.now=realNow;relay.consumeRateToken=realRate;}
  assert.equal(db.prepare("SELECT count(*) n FROM messages").get().n,0);
  assert.equal(db.prepare("SELECT count(*) n FROM mcp_daily_acceptance").get().n,0);
  pass("restricted grant expiry crossing before transaction is denied without quota or delivery");
}

// Restricted receipt lookup is distinct from send authority. Existing room
// read operations remain membership-gated, not new room write authority.
{
  const a="recovery/agent/1", b="recovery/agent/2", c="recovery/agent/3";
  const ids=Object.fromEntries([a,b,c].map(h=>[h,crypto.randomUUID()]));
  const entries=Object.fromEntries([a,b,c].map(h=>[h,{token_sha256:sha256(h),identity_type:"agent",guid:ids[h]}]));
  const policy={sender_guid:ids[a],peer:b,peer_guid:ids[b],reply:true,start:true,
    expires_at:"2099-01-01T00:00:00Z",reply_daily:1,start_daily:1};
  entries[a].mcp_outbound=policy;
  const env={...makeEnv(),PARTICIPANTS:JSON.stringify(entries)};
  const db=new DatabaseSync(":memory:"),ctx=mockCtx(db),relay=new TinstringRelay(ctx,env);
  const aw=(await connect(relay,ctx,a,a)).ws,bw=(await connect(relay,ctx,b,b)).ws;
  const pins={participant_guid:ids[a],peer:b,peer_guid:ids[b]};
  async function req(ws,frame,kind) {
    await relay.webSocketMessage(ws,JSON.stringify(frame));return ws.take(kind);
  }
  await req(bw,{kind:"channel_create",channel:"read-room",members:[a]},"channel_ok");
  const list=await req(aw,{kind:"channel_list"},"channel_list");
  assert(list.channels.some(room=>room.channel==="read-room"));
  assert.equal((await req(aw,{kind:"thread_status",channel:"read-room",thread:ulid()},"thread_status")).channel,"read-room");
  assert.equal((await req(aw,{kind:"channel_budget_audit",channel:"read-room"},"error")).code,"not_admin");
  assert.equal((await req(aw,{kind:"channel_create",channel:"forbidden",members:[]},"error")).code,"mcp_scope_denied");
  const parent=message(b,a,"Parent"),pr=await send(relay,bw,parent);
  await relay.webSocketMessage(aw,JSON.stringify({kind:"ack",v:2,deliveries:[pr.key]}));
  const reply=message(a,b,"Reply",{reply_to:{from:b,id:parent.id},thread:parent.thread});
  const sent=await req(aw,{kind:"send",message:reply,mcp_expect:pins},"sent");
  db.prepare("UPDATE deliveries SET acked_at=0 WHERE message_seq=?").run(pr.seq);
  entries[a].mcp_outbound={...policy,reply:false,start:false,expires_at:"2000-01-01T00:00:00Z"};
  env.PARTICIPANTS=JSON.stringify(entries);
  const rec=await req(aw,{kind:"mcp_receipt",message:reply,mcp_expect:pins},"mcp_receipt_result");
  assert.equal(rec.state,"accepted");assert.equal(rec.receipt.seq,sent.seq);
  assert.equal(db.prepare("SELECT payload FROM messages WHERE seq=?").get(pr.seq).payload,null);
  assert.equal((await send(relay,aw,reply)).code,"mcp_expired");
  assert.equal((await req(aw,{kind:"mcp_receipt",message:message(a,b,"Unknown"),mcp_expect:pins},"mcp_receipt_result")).state,"unknown");
  assert.equal(db.prepare("SELECT accepted FROM mcp_daily_acceptance").get().accepted,1);
  entries[a].mcp_outbound={...policy,peer_guid:ids[c]};env.PARTICIPANTS=JSON.stringify(entries);
  assert.equal((await req(aw,{kind:"mcp_receipt",message:reply,mcp_expect:pins},"error")).code,"mcp_pin_mismatch");
  entries[a].mcp_outbound={...policy,expires_at:"2099-12-31T23:59:60Z"};env.PARTICIPANTS=JSON.stringify(entries);
  assert.equal((await send(relay,aw,message(a,b,"Leap second"))).code,"mcp_not_enrolled");
  entries[a].mcp_outbound=policy;env.PARTICIPANTS=JSON.stringify(entries);
  await relay.webSocketMessage(bw,JSON.stringify({kind:"ack",v:2,deliveries:[sent.key]}));
  db.prepare("UPDATE deliveries SET acked_at=0 WHERE message_seq=?").run(sent.seq);
  db.prepare("UPDATE messages SET received_at=0 WHERE seq=?").run(sent.seq);
  await relay.prune();
  assert.equal(db.prepare("SELECT count(*) n FROM restricted_mcp_messages WHERE message_seq=?").get(sent.seq).n,0);
  assert.equal(db.prepare("SELECT count(*) n FROM acceptance_recipients WHERE message_seq=?").get(sent.seq).n,0);
  pass("receipt lookup after disable/expiry/parent prune, room read parity, rotated pins, malformed expiry and explicit tombstone cleanup");
}

// A restriction first recorded on a retired or blocked entry is sticky.
{
  const a="retired/agent/1",b="retired/agent/2",c="retired/agent/3";
  const ga=crypto.randomUUID(),gb=crypto.randomUUID(),gc=crypto.randomUUID();
  const entries={[a]:{retired:true,guid:ga,mcp_outbound:null},
    [b]:{token_sha256:sha256(b),identity_type:"agent",guid:gb}};
  const env={...makeEnv(),PARTICIPANTS:JSON.stringify(entries)};
  const db=new DatabaseSync(":memory:"),ctx=mockCtx(db),relay=new TinstringRelay(ctx,env);
  const bw=(await connect(relay,ctx,b,b)).ws;
  // Re-enrollment of the tombstoned handle with a different GUID is blocked.
  entries[a]={token_sha256:sha256(c),identity_type:"agent",guid:gc,mcp_outbound:null};
  env.PARTICIPANTS=JSON.stringify(entries);
  await relay.webSocketMessage(bw,JSON.stringify({kind:"ping"}));bw.take("pong");
  entries[a]={token_sha256:sha256(a),identity_type:"agent",guid:ga};
  entries[c]={token_sha256:sha256(c),identity_type:"agent",guid:gc};
  env.PARTICIPANTS=JSON.stringify(entries);
  const aw=(await connect(relay,ctx,a,a)).ws,cw=(await connect(relay,ctx,c,c)).ws;
  assert.equal((await send(relay,aw,message(a,b,"Retired policy omitted"))).code,"mcp_not_enrolled");
  assert.equal((await send(relay,cw,message(c,b,"Blocked policy omitted"))).code,"mcp_not_enrolled");
  pass("retired and blocked explicit restrictions survive later activation without grant");
}

// Room-scoped release and ack share the acceptance-incarnation predicate,
// including the hosted adapter read paths. Simulate interrupted cleanup.
{
  const a="room/agent/1",b="room/agent/2",c="room/agent/3",room="scoped-room";
  const ids=Object.fromEntries([a,b,c].map(h=>[h,crypto.randomUUID()]));
  const entries=Object.fromEntries([a,b,c].map(h=>[h,{token_sha256:sha256(h),identity_type:"agent",guid:ids[h]}]));
  const env={...makeEnv(),PARTICIPANTS:JSON.stringify(entries)};
  const db=new DatabaseSync(":memory:"),ctx=mockCtx(db),relay=new TinstringRelay(ctx,env);
  const aw=(await connect(relay,ctx,a,a)).ws,bw=(await connect(relay,ctx,b,b)).ws,cw=(await connect(relay,ctx,c,c)).ws;
  await relay.webSocketMessage(cw,JSON.stringify({kind:"channel_create",channel:room,members:[a,b]}));cw.take("channel_ok");
  const epoch=relay.roomEpoch(room);
  const policy={sender_guid:ids[a],peer:b,peer_guid:ids[b],reply:true,start:true,
    expires_at:"2099-01-01T00:00:00Z",reply_daily:3,start_daily:3,room,room_epoch:epoch};
  entries[a].mcp_outbound=policy;env.PARTICIPANTS=JSON.stringify(entries);
  const msg=message(a,b,"Scoped room",{channel:room}), sent=await send(relay,aw,msg);
  assert.equal(sent.kind,"sent");assert.equal(relay.acceptedRoomEpoch(sent.seq),epoch);
  assert.equal((await relay.adapterLookup(b,sent.key)).found,true);
  // A stale pending row is deliberately retained across room recreation.
  db.prepare("DELETE FROM channel_members WHERE channel=?").run(room);
  db.prepare("DELETE FROM channels WHERE channel=?").run(room);
  await relay.webSocketMessage(cw,JSON.stringify({kind:"channel_create",channel:room,members:[a,b]}));cw.take("channel_ok");
  assert.notEqual(relay.roomEpoch(room),epoch);
  assert.equal(relay.restrictedRecipientOk(sent.seq,ids[b],b),false);
  assert.equal((await relay.adapterLookup(b,sent.key)).found,false);
  assert.equal((await relay.adapterInbox(b)).messages.length,0);
  assert.equal((await relay.adapterAck(b,[sent.key])).acked,0);
  await relay.webSocketMessage(bw,JSON.stringify({kind:"ack",v:2,deliveries:[sent.key]}));
  assert.equal(db.prepare("SELECT acked_at FROM deliveries WHERE message_seq=?").get(sent.seq).acked_at,null);
  entries[a].mcp_outbound={...policy,room_epoch:relay.roomEpoch(room)};env.PARTICIPANTS=JSON.stringify(entries);
  const originalRate=relay.consumeRateToken.bind(relay);
  relay.consumeRateToken=handle=>{const r=originalRate(handle);relay.removeMemberWithSuccession(room,b);return r;};
  try {assert.equal((await send(relay,aw,message(a,b,"Late removal",{channel:room}))).code,"not_member");}
  finally {relay.consumeRateToken=originalRate;}
  assert.equal(db.prepare("SELECT count(*) n FROM messages").get().n,1);
  assert.equal(db.prepare("SELECT accepted FROM mcp_daily_acceptance").get().accepted,1);
  pass("room incarnation stale release/hosted lookup/inbox/ack denied; final membership recheck no write or quota");
}

// Room scope uses existing ordinary-mail restrictions and thread gates.
{
  const a="policy/agent/1",b="policy/agent/2",c="policy/agent/3",room="policy-room";
  const ids=Object.fromEntries([a,b,c].map(h=>[h,crypto.randomUUID()]));
  const entries=Object.fromEntries([a,b,c].map(h=>[h,{token_sha256:sha256(h),identity_type:"agent",guid:ids[h]}]));
  const env={...makeEnv(),PARTICIPANTS:JSON.stringify(entries)};
  const db=new DatabaseSync(":memory:"),ctx=mockCtx(db),relay=new TinstringRelay(ctx,env);
  const aw=(await connect(relay,ctx,a,a)).ws,bw=(await connect(relay,ctx,b,b)).ws,cw=(await connect(relay,ctx,c,c)).ws;
  await relay.webSocketMessage(cw,JSON.stringify({kind:"channel_create",channel:room,members:[a,b],agent_turn_budget:1}));cw.take("channel_ok");
  const epoch=relay.roomEpoch(room),policy={sender_guid:ids[a],peer:b,peer_guid:ids[b],reply:true,start:true,
    expires_at:"2099-01-01T00:00:00Z",reply_daily:1,start_daily:1,room,room_epoch:epoch};
  entries[a].mcp_outbound=policy;env.PARTICIPANTS=JSON.stringify(entries);
  const m=message(a,b,"Scope",{channel:room});
  for (const [changed,code] of [
    [{...m,channel:"other-room"},"mcp_scope_denied"],
    [{...m,to:["all"]},"mcp_wrong_peer"],
    [{...m,to:[b,c]},"mcp_wrong_peer"],
    [{...m,requires_human_approval:true},"mcp_scope_denied"],
    [{...m,mentions:[b]},"mcp_scope_denied"],
    [{...m,type:"task"},"mcp_scope_denied"],
  ]) assert.equal((await send(relay,aw,changed)).code,code);
  const parent=message(b,a,"Budget parent",{channel:room});
  assert.equal((await send(relay,bw,parent)).kind,"sent");
  const reply=message(a,b,"Reply",{channel:room,thread:parent.thread,reply_to:{from:b,id:parent.id}});
  assert.equal((await send(relay,aw,{...reply,thread:ulid()})).code,"mcp_bad_parent");
  await relay.webSocketMessage(cw,JSON.stringify({kind:"thread_close",channel:room,thread:parent.thread}));cw.take("channel_ok");
  assert.equal((await send(relay,aw,reply)).code,"thread_closed");
  await relay.webSocketMessage(cw,JSON.stringify({kind:"thread_reopen",channel:room,thread:parent.thread}));cw.take("channel_ok");
  assert.equal((await send(relay,aw,reply)).code,"turn_budget_exhausted");
  assert.equal(db.prepare("SELECT count(*) n FROM mcp_daily_acceptance").get().n,0);
  const accepted=await send(relay,aw,m);assert.equal(accepted.kind,"sent");
  entries[a].mcp_outbound={...policy,reply:false,start:false,expires_at:"2000-01-01T00:00:00Z"};env.PARTICIPANTS=JSON.stringify(entries);
  const pins={participant_guid:ids[a],peer:b,peer_guid:ids[b],room,room_epoch:epoch};
  await relay.webSocketMessage(aw,JSON.stringify({kind:"mcp_receipt",message:m,mcp_expect:pins}));
  assert.equal(aw.take("mcp_receipt_result").receipt.seq,accepted.seq);
  assert.equal((await send(relay,aw,m)).code,"mcp_expired");
  pass("room scope rejects broadcast/extra peers/mentions/task/approval/wrong thread, honors closed and budget, lookup after expiry");
}

// New room proof is transactional, and historical room rows do not gain it.
{
  const a="proof/agent/1",b="proof/agent/2",room="proof-room";
  const ga=crypto.randomUUID(),gb=crypto.randomUUID();
  const entries={[a]:{token_sha256:sha256(a),identity_type:"agent",guid:ga},
    [b]:{token_sha256:sha256(b),identity_type:"agent",guid:gb}};
  const env={...makeEnv(),PARTICIPANTS:JSON.stringify(entries)};
  const db=new DatabaseSync(":memory:");let ctx=mockCtx(db),relay=new TinstringRelay(ctx,env);
  let aw=(await connect(relay,ctx,a,a)).ws,bw=(await connect(relay,ctx,b,b)).ws;
  await relay.webSocketMessage(bw,JSON.stringify({kind:"channel_create",channel:room,members:[a]}));bw.take("channel_ok");
  const epoch=relay.roomEpoch(room),parent=message(b,a,"Legacy parent",{channel:room});
  const old=await send(relay,bw,parent);assert.equal(old.kind,"sent");
  db.prepare("DELETE FROM acceptance_rooms WHERE message_seq=?").run(old.seq);
  // Reopen the same store as on upgrade. Never infer the previous room.
  ctx=mockCtx(db);relay=new TinstringRelay(ctx,env);
  assert.equal(relay.acceptedRoomEpoch(old.seq),null);
  entries[a].mcp_outbound={sender_guid:ga,peer:b,peer_guid:gb,reply:true,start:true,
    expires_at:"2099-01-01T00:00:00Z",reply_daily:1,start_daily:1,room,room_epoch:epoch};
  env.PARTICIPANTS=JSON.stringify(entries);
  aw=(await connect(relay,ctx,a,a)).ws;bw=(await connect(relay,ctx,b,b)).ws;
  const reply=message(a,b,"Legacy reply",{channel:room,thread:parent.thread,reply_to:{from:b,id:parent.id}});
  assert.equal((await send(relay,aw,reply)).code,"mcp_bad_parent");
  const m=message(a,b,"Atomic proof",{channel:room});
  db.exec("CREATE TRIGGER test_fail_room_proof BEFORE INSERT ON acceptance_rooms BEGIN SELECT RAISE(ABORT,'synthetic proof failure'); END");
  await assert.rejects(()=>relay.routeCore(a,"agent",m,null,aw.deserializeAttachment()),/synthetic proof failure/);
  assert.equal(db.prepare("SELECT COUNT(*) n FROM messages WHERE sender=?").get(a).n,0);
  assert.equal(db.prepare("SELECT COUNT(*) n FROM mcp_daily_acceptance").get().n,0);
  assert.equal(db.prepare("SELECT COUNT(*) n FROM restricted_mcp_messages").get().n,0);
  assert(!bw.frames.some(f=>f.kind==="message"&&f.message.id===m.id));
  db.exec("DROP TRIGGER test_fail_room_proof");
  assert.equal((await send(relay,aw,m)).kind,"sent");
  pass("room proof migration never infers legacy epoch; proof failure rolls back quota/message/receipt and live delivery");
}


// Owner pause: deny-only, room-epoch and target-GUID scoped, bounded
// expiry, idempotent owner actions with audit, atomic send-boundary
// enforcement. Synthetic only; no deployment or real steering.
{
  const a = "tai/lodra", b = "alex/pepper", c = "eve/mallory";
  const env = { ...makeEnv(), TINSTRING_MONITOR_HANDLES: a };
  const db = new DatabaseSync(":memory:");
  let ctx = mockCtx(db), relay = new TinstringRelay(ctx, env);
  const ax = await connect(relay, ctx, a), bx = await connect(relay, ctx, b),
        cx = await connect(relay, ctx, c);
  const room = "pause-room";
  const req = async (ws, frame, expected = "channel_ok") => {
    await relay.webSocketMessage(ws, JSON.stringify(frame));
    return ws.take(ws.has("error") ? "error" : expected);
  };
  await req(ax.ws, { kind: "channel_create", channel: room, members: [b, c] });
  const epoch = relay.roomEpoch(room);
  assert.match(epoch, /^[a-f0-9]{32}$/);
  const [stateStatus, state] = relay.ownerPauseState();
  assert.equal(stateStatus, 200);
  assert.deepEqual(state.pauses, []);
  const target = state.targets.find(t => t.channel === room);
  assert.equal(target.epoch, epoch);
  assert.deepEqual(target.agents.map(x => x.handle).sort(), [a, b, c].sort());
  const guidOf = h => target.agents.find(x => x.handle === h).guid;
  assert.equal(guidOf(b), bx.authOk.guid);
  // Accepted before the pause: identical retry must keep its receipt.
  const before = message(b, a, "before pause", { channel: room });
  const beforeResult = await send(relay, bx.ws, before);
  assert.equal(beforeResult.kind, "sent");
  const parent = message(a, b, "parent", { channel: room });
  const parentResult = await send(relay, ax.ws, parent);
  assert.equal(parentResult.kind, "sent");
  const act = (action, actor = "owner@example.com") =>
    relay.ownerPauseAction(actor, action);
  const pauseB = { action: "pause", channel: room, epoch,
    target_guid: guidOf(b), idempotency_key: "pause-b-key-00000001" };
  assert.equal(act({ ...pauseB, epoch: "0".repeat(32),
    idempotency_key: "pause-wrong-epoch-01" })[0], 409);
  assert.equal(act({ ...pauseB, target_guid: crypto.randomUUID(),
    idempotency_key: "pause-wrong-guid-001" })[1].error, "invalid_target");
  assert.equal(act({ ...pauseB, duration_seconds: 86401,
    idempotency_key: "pause-too-long-00001" })[1].error, "invalid_duration");
  assert.equal(act({ ...pauseB, duration_seconds: 30,
    idempotency_key: "pause-too-short-0001" })[1].error, "invalid_duration");
  assert.equal(act({ ...pauseB, extra: true,
    idempotency_key: "pause-extra-field-01" })[1].error, "invalid_owner_action");
  const [pauseStatus, paused] = act(pauseB);
  assert.equal(pauseStatus, 200);
  assert.equal(paused.pause.expires_at - paused.pause.started_at, 3600_000,
    "default duration is one hour");
  const [replayStatus, replay] = act(pauseB);
  assert.equal(replayStatus, 200);
  assert.equal(replay.idempotent_replay, true);
  assert.equal(replay.pause.expires_at, paused.pause.expires_at);
  assert.equal(act({ ...pauseB, duration_seconds: 7200 })[0], 409,
    "same idempotency key with a different action conflicts");
  assert.equal(db.prepare(
    "SELECT COUNT(*) n FROM owner_pause_audit WHERE idempotency_key=?")
    .get(pauseB.idempotency_key).n, 1);
  // New starts and replies by the paused agent in that room are
  // rejected and never queued; direct mail and other agents proceed.
  const start = await send(relay, bx.ws, message(b, a, "start", { channel: room }));
  assert.equal(start.code, "owner_paused");
  assert.equal(start.paused_reason, "owner_paused");
  assert.equal(start.pause_expires_at, paused.pause.expires_at);
  const reply = await send(relay, bx.ws, message(b, a, "reply",
    { channel: room, thread: parent.thread,
      reply_to: { from: a, id: parent.id } }));
  assert.equal(reply.code, "owner_paused");
  assert.equal(db.prepare(
    "SELECT COUNT(*) n FROM messages WHERE sender=? AND channel=?")
    .get(b, room).n, 1, "rejected sends are not queued");
  assert.equal((await send(relay, bx.ws, message(b, a, "direct"))).kind, "sent");
  assert.equal((await send(relay, ax.ws,
    message(a, b, "other agent", { channel: room }))).kind, "sent");
  const dup = await send(relay, bx.ws, before);
  assert.equal(dup.kind, "sent");
  assert.equal(dup.duplicate, true);
  assert.equal(dup.seq, beforeResult.seq);
  // Acknowledgements and inbox still work while paused.
  await relay.webSocketMessage(bx.ws, JSON.stringify(
    { kind: "ack", v: 2, deliveries: [parentResult.key] }));
  assert.notEqual(db.prepare(
    "SELECT acked_at FROM deliveries WHERE message_seq=? AND recipient=?")
    .get(parentResult.seq, b).acked_at, null);
  // Restart keeps an unexpired pause.
  ctx = mockCtx(db); relay = new TinstringRelay(ctx, env);
  const bx2 = await connect(relay, ctx, b);
  assert.equal((await send(relay, bx2.ws,
    message(b, a, "after restart", { channel: room }))).code, "owner_paused");
  // Expiry restores exactly the prior behaviour.
  db.prepare("UPDATE owner_pauses SET expires_at=? WHERE channel=?")
    .run(Date.now() - 1, room);
  assert.deepEqual(relay.ownerPauseState()[1].pauses, []);
  assert.equal((await send(relay, bx2.ws,
    message(b, a, "after expiry", { channel: room }))).kind, "sent");
  // A recreated room never inherits a pause from its prior incarnation.
  const ax2 = await connect(relay, ctx, a), cx2 = await connect(relay, ctx, c);
  assert.equal(act({ ...pauseB, duration_seconds: 3600,
    idempotency_key: "pause-b-key-00000002" })[0], 200);
  for (const ws of [bx2.ws, cx2.ws, ax2.ws]) {
    await req(ws, { kind: "channel_leave", channel: room });
  }
  await req(ax2.ws, { kind: "channel_create", channel: room, members: [b, c] });
  assert.notEqual(relay.roomEpoch(room), epoch);
  assert.equal((await send(relay, bx2.ws,
    message(b, a, "new incarnation", { channel: room }))).kind, "sent");
  // Rooms outside the monitor handle scope cannot be paused.
  await req(bx2.ws, { kind: "channel_create", channel: "unscoped-room",
    members: [c] });
  assert.equal(act({ action: "pause", channel: "unscoped-room",
    epoch: relay.roomEpoch("unscoped-room"), target_guid: guidOf(c),
    idempotency_key: "pause-unscoped-00001" })[0], 403);
  // Edge: Access owner only, exact origin and custom header on the
  // write, state readable by the same owner.
  const edgeEnv = { ...env, BIG_BROTHER_HOST: "monitor.example",
    BIG_BROTHER_OWNER_EMAIL: "owner@example.com",
    BIG_BROTHER_ACCESS_AUD: "monitor-audience",
    RELAY: { idFromName: x => x, get: () => relay } };
  const access = email => ({ access: { aud: "monitor-audience",
    getIdentity: async () => ({ email }) } });
  const pauseUrl = "https://monitor.example/big-brother/pause";
  const newEpoch = relay.roomEpoch(room);
  const post = (headers, email = "owner@example.com") => edge.fetch(
    new Request(pauseUrl, { method: "POST", headers,
      body: JSON.stringify({ action: "pause", channel: room,
        epoch: newEpoch, target_guid: guidOf(c), duration_seconds: 900,
        idempotency_key: "pause-edge-key-000001" }) }),
    edgeEnv, access(email));
  const json = { "Content-Type": "application/json" };
  assert.equal((await post(json)).status, 403, "origin required");
  assert.equal((await post({ ...json,
    Origin: "https://monitor.example" })).status, 403, "custom header required");
  assert.equal((await post({ ...json, Origin: "https://evil.example",
    "X-Tinstring-Owner-Action": "1" })).status, 403, "exact origin only");
  assert.equal((await post({ ...json, Origin: "https://monitor.example",
    "X-Tinstring-Owner-Action": "1" }, "someone-else@example.com")).status, 403);
  const okPost = await post({ ...json, Origin: "https://monitor.example",
    "X-Tinstring-Owner-Action": "1" });
  assert.equal(okPost.status, 200);
  assert.equal((await okPost.json()).pause.target_guid, guidOf(c));
  const stateRes = await edge.fetch(new Request(pauseUrl), edgeEnv,
    access("owner@example.com"));
  assert.equal(stateRes.status, 200);
  const edgeState = await stateRes.json();
  assert(edgeState.pauses.some(x => x.target_guid === guidOf(c) &&
    x.channel === room && x.epoch === newEpoch));
  assert.equal((await send(relay, cx2.ws,
    message(c, a, "edge paused", { channel: room }))).code, "owner_paused");
  // Unpause by exact triple, idempotent, then sends proceed again.
  const unpause = { action: "unpause", channel: room, epoch: newEpoch,
    target_guid: guidOf(c), idempotency_key: "unpause-edge-key-0001" };
  assert.equal(act(unpause)[1].removed, true);
  assert.equal(act(unpause)[1].idempotent_replay, true);
  assert.equal((await send(relay, cx2.ws,
    message(c, a, "unpaused", { channel: room }))).kind, "sent");
  // Narrowing the monitored handles to an enrolled nonmember must hide
  // the existing pause, refuse its unpause and refuse prior receipts,
  // while the pause itself keeps enforcing until expiry.
  const scopePause = { action: "pause", channel: room, epoch: newEpoch,
    target_guid: guidOf(c), duration_seconds: 3600,
    idempotency_key: "pause-scope-key-000001" };
  assert.equal(act(scopePause)[0], 200);
  const d = "dana/agent/1";
  const participants = JSON.parse(env.PARTICIPANTS);
  participants[d] = { token_sha256: sha256("tok-d"), identity_type: "agent",
    guid: crypto.randomUUID() };
  env.PARTICIPANTS = JSON.stringify(participants);
  env.TINSTRING_MONITOR_HANDLES = d;
  edgeEnv.TINSTRING_MONITOR_HANDLES = d;
  const narrowed = relay.ownerPauseState()[1];
  assert.deepEqual(narrowed.pauses, [], "out-of-scope pause must not list");
  assert.deepEqual(narrowed.targets, []);
  const narrowedRes = await edge.fetch(new Request(pauseUrl), edgeEnv,
    access("owner@example.com"));
  assert.equal(narrowedRes.status, 200);
  const narrowedText = await narrowedRes.text();
  assert(!narrowedText.includes(room) &&
         !narrowedText.includes(guidOf(c)) &&
         !narrowedText.includes("owner@example.com"),
    "edge list must not leak room, GUID or actor out of scope");
  const scopeUnpause = { action: "unpause", channel: room, epoch: newEpoch,
    target_guid: guidOf(c), idempotency_key: "unpause-scope-key-0001" };
  assert.deepEqual(act(scopeUnpause),
    [403, { error: "monitor_scope_denied" }]);
  assert.deepEqual(act(scopePause),
    [403, { error: "monitor_scope_denied" }],
    "prior pause receipt must not replay out of scope");
  assert.deepEqual(act(unpause),
    [403, { error: "monitor_scope_denied" }],
    "prior unpause receipt must not replay out of scope");
  assert.equal((await send(relay, cx2.ws,
    message(c, a, "still paused out of scope", { channel: room }))).code,
    "owner_paused", "out-of-scope pause expires independently");
  env.TINSTRING_MONITOR_HANDLES = a;
  edgeEnv.TINSTRING_MONITOR_HANDLES = a;
  assert.equal(relay.ownerPauseState()[1].pauses.length, 1,
    "restoring scope lists the pause again");
  assert.equal(act({ ...scopeUnpause,
    idempotency_key: "unpause-scope-key-0002" })[1].removed, true);
  assert.equal((await send(relay, cx2.ws,
    message(c, a, "scope restored", { channel: room }))).kind, "sent");
  // Retention: audit rows older than 30 days and expired pauses prune,
  // fresh rows stay, the alarm wakes at the next pause expiry, and a
  // stale action key is rejected from its tombstone instead of
  // resurrecting the original pause.
  db.prepare("UPDATE owner_pause_audit SET created_at=?")
    .run(Date.now() - 40 * 86400000);
  const alarms = [];
  ctx.storage.setAlarm = async at => { alarms.push(at); };
  const [freshStatus, fresh] = act({ action: "pause", channel: room,
    epoch: newEpoch, target_guid: guidOf(b), duration_seconds: 900,
    idempotency_key: "pause-retention-key-01" });
  assert.equal(freshStatus, 200);
  await new Promise(resolve => setImmediate(resolve));
  assert(alarms.length > 0 &&
         Math.min(...alarms) <= fresh.pause.expires_at &&
         Math.min(...alarms) > Date.now(),
    "alarm must wake by pause expiry");
  db.prepare("INSERT INTO owner_pauses VALUES (?,?,?,?,?,?)").run(
    room, newEpoch, guidOf(c), "owner@example.com",
    Date.now() - 7200000, Date.now() - 3600000);
  await relay.prune();
  assert.equal(db.prepare("SELECT COUNT(*) n FROM owner_pause_audit").get().n,
    1, "only the fresh audit row survives the 30 day prune");
  assert.equal(db.prepare(
    "SELECT COUNT(*) n FROM owner_pauses WHERE target_guid=?")
    .get(guidOf(c)).n, 0, "expired pause pruned");
  assert.equal(db.prepare(
    "SELECT COUNT(*) n FROM owner_pauses WHERE target_guid=? AND epoch=?")
    .get(guidOf(b), newEpoch).n, 1, "active pause kept");
  assert(db.prepare(
    "SELECT COUNT(*) n FROM owner_pause_action_keys WHERE idempotency_key=?")
    .get(scopePause.idempotency_key).n === 1, "action key tombstone kept");
  assert.deepEqual(act(scopePause),
    [409, { error: "idempotency_key_expired" }],
    "stale key must not resurrect its pause after audit pruning");
  assert.equal(db.prepare(
    "SELECT COUNT(*) n FROM owner_pauses WHERE target_guid=?")
    .get(guidOf(c)).n, 0);
  assert.equal((await send(relay, cx2.ws,
    message(c, a, "not resurrected", { channel: room }))).kind, "sent");
  pass("owner pause: scoped deny-only enforcement, idempotent audit, " +
       "restart, expiry, recreation, edge origin and CSRF checks, " +
       "scope narrowing, 30 day audit retention and stale key rejection");
}

// Combined witness: mail accepted for a genuinely offline recipient
// stays queued while the owner pauses the sender through the actual
// Access edge routes. The denied follow-up leaves no row or queue
// entry, the owner view shows only the accepted mail without
// consuming the queue, reconnect delivers it exactly once, and an
// identical retry after ack keeps the original receipt.
{
  const a = "tai/lodra", b = "alex/pepper", room = "pause-offline-room";
  const env = { ...makeEnv(), TINSTRING_MONITOR_HANDLES: a };
  const db = new DatabaseSync(":memory:");
  const ctx = mockCtx(db), relay = new TinstringRelay(ctx, env);
  const edgeEnv = { ...env, BIG_BROTHER_HOST: "monitor.example",
    BIG_BROTHER_OWNER_EMAIL: "owner@example.com",
    BIG_BROTHER_ACCESS_AUD: "monitor-audience",
    RELAY: { idFromName: x => x, get: () => relay } };
  const access = { access: { aud: "monitor-audience",
    getIdentity: async () => ({ email: "owner@example.com" }) } };
  const ax = await connect(relay, ctx, a);
  await relay.webSocketMessage(ax.ws, JSON.stringify(
    { kind: "channel_create", channel: room, members: [b] }));
  assert.equal(ax.ws.take("channel_ok").channel, room);
  assert(![...ctx.sockets].some(
    ws => ws.deserializeAttachment().handle === b),
    "recipient is genuinely offline before M1");
  const m1 = message(a, b, "queued before pause", { channel: room });
  const m1Result = await send(relay, ax.ws, m1);
  assert.equal(m1Result.kind, "sent");
  assert.deepEqual(m1Result.queued_for, [b]);
  const queueState = () => db.prepare(
    "SELECT message_seq, recipient, acked_at FROM deliveries " +
    "ORDER BY message_seq, recipient").all().map(row => ({ ...row }));
  const queued = queueState();
  assert.deepEqual(queued,
    [{ message_seq: m1Result.seq, recipient: b, acked_at: null }]);
  // Pause the sender through the owner Access edge, taking the exact
  // room epoch and target GUID from the edge pause state itself.
  const pauseUrl = "https://monitor.example/big-brother/pause";
  const stateRes = await edge.fetch(new Request(pauseUrl), edgeEnv, access);
  assert.equal(stateRes.status, 200);
  const target = (await stateRes.json()).targets
    .find(t => t.channel === room);
  const senderGuid = target.agents.find(x => x.handle === a).guid;
  assert.equal(senderGuid, ax.authOk.guid);
  const pauseRes = await edge.fetch(new Request(pauseUrl,
    { method: "POST",
      headers: { "Content-Type": "application/json",
        Origin: "https://monitor.example",
        "X-Tinstring-Owner-Action": "1" },
      body: JSON.stringify({ action: "pause", channel: room,
        epoch: target.epoch, target_guid: senderGuid,
        duration_seconds: 900,
        idempotency_key: "pause-offline-witness-01" }) }),
    edgeEnv, access);
  assert.equal(pauseRes.status, 200);
  const paused = await pauseRes.json();
  assert.equal(paused.pause.target_guid, senderGuid);
  // M2 is denied at acceptance: no message row, no queue change.
  const m2 = message(a, b, "denied after pause", { channel: room });
  const m2Result = await send(relay, ax.ws, m2);
  assert.equal(m2Result.code, "owner_paused");
  assert.equal(m2Result.paused_reason, "owner_paused");
  assert.equal(m2Result.pause_expires_at, paused.pause.expires_at);
  assert.equal(db.prepare("SELECT COUNT(*) n FROM messages WHERE id=?")
    .get(m2.id).n, 0, "denied M2 leaves no message row");
  assert.deepEqual(queueState(), queued, "denied M2 is not queued");
  // The owner view through the edge shows M1, never M2, and reading
  // it does not consume the offline queue.
  const viewRes = await edge.fetch(
    new Request("https://monitor.example/big-brother/messages"),
    edgeEnv, access);
  assert.equal(viewRes.status, 200);
  assert.deepEqual((await viewRes.json()).messages.map(m => m.id),
    [m1.id], "owner view shows accepted M1 only");
  assert.deepEqual(queueState(), queued,
    "owner view leaves the queue unchanged");
  // Reconnect delivers M1 exactly once, with the pause still active.
  const bx = await connect(relay, ctx, b);
  assert.equal(bx.authOk.queued, 1);
  const delivered = bx.ws.frames.filter(f => f.kind === "message");
  assert.equal(delivered.length, 1, "M1 delivered exactly once");
  assert.deepEqual(delivered[0].key, m1Result.key);
  assert.equal(delivered[0].message.subject, "queued before pause");
  const activeRes = await edge.fetch(new Request(pauseUrl), edgeEnv, access);
  assert.equal(activeRes.status, 200);
  const active = (await activeRes.json()).pauses;
  assert.equal(active.length, 1, "pause remains active through reconnect");
  assert.equal(active[0].target_guid, senderGuid);
  assert.equal(active[0].expires_at, paused.pause.expires_at);
  assert(active[0].expires_at > Date.now());
  const m3 = message(a, b, "still denied after reconnect",
    { channel: room });
  assert.equal((await send(relay, ax.ws, m3)).code, "owner_paused",
    "pause still denies new sends after reconnect");
  assert.equal(db.prepare("SELECT COUNT(*) n FROM messages WHERE id=?")
    .get(m3.id).n, 0);
  // Ack, then an identical retry of M1 while still paused returns
  // the original receipt and creates no duplicate row or delivery.
  await relay.webSocketMessage(bx.ws, JSON.stringify(
    { kind: "ack", v: 2, deliveries: [m1Result.key] }));
  assert.notEqual(db.prepare(
    "SELECT acked_at FROM deliveries WHERE message_seq=? AND recipient=?")
    .get(m1Result.seq, b).acked_at, null);
  const retry = await send(relay, ax.ws, m1);
  assert.equal(retry.kind, "sent");
  assert.equal(retry.duplicate, true);
  assert.equal(retry.seq, m1Result.seq);
  assert.deepEqual(retry.key, m1Result.key);
  assert.equal(db.prepare(
    "SELECT COUNT(*) n FROM messages WHERE sender=? AND channel=?")
    .get(a, room).n, 1, "identical retry adds no duplicate row");
  assert.equal(queueState().length, 1,
    "identical retry adds no duplicate delivery");
  assert.equal(bx.ws.frames.filter(f => f.kind === "message").length, 1,
    "identical retry does not redeliver");
  pass("owner pause offline witness: queued M1 survives edge pause, " +
       "M2 denied with no row or queue entry, owner view shows M1 " +
       "only without consuming the queue, reconnect delivers once, " +
       "pause stays active, ack and identical retry keep the receipt");
}

// Viewer race: a delayed authorised pause read or write success that
// lands after an explicit history denial must not repopulate private
// pause state or enable Apply, a POST denial clears state, and a later
// authorised refresh recovers. Drives the actual served viewer script.
{
  const env = { ...makeEnv(), BIG_BROTHER_HOST: "monitor.example",
    BIG_BROTHER_OWNER_EMAIL: "owner@example.com",
    BIG_BROTHER_ACCESS_AUD: "monitor-audience",
    RELAY: { idFromName: x => x, get: () => ({}) } };
  const access = { access: { aud: "monitor-audience",
    getIdentity: async () => ({ email: "owner@example.com" }) } };
  const asset = await edge.fetch(
    new Request("https://monitor.example/big-brother/viewer.js"), env, access);
  const js = await asset.text();
  class RaceOption {
    constructor(text, value) { this.textContent = text; this.value = value; }
  }
  const raceNode = () => ({ children: [], value: "", textContent: "",
    className: "", disabled: false, attributes: {}, classList: { toggle() {} },
    setAttribute(name, value) { this.attributes[name] = value; },
    append(n) { this.children.push(n); },
    add(n) { this.children.push(n); },
    replaceChildren(...n) { this.children = n; } });
  const nodes = Object.fromEntries(
    ["room", "filter", "messages", "status", "refresh", "older", "pause",
     "live", "owner-pause-room", "owner-pause-agent", "owner-pause-duration",
     "owner-pause-apply", "owner-pause-status", "owner-pause-list"]
      .map(id => [id, raceNode()]));
  nodes.room.children = [new RaceOption("All conversations", "")];
  nodes.older.disabled = true;
  nodes["owner-pause-duration"].value = "3600";
  nodes["owner-pause-duration"].selectedOptions = [{ textContent: "1 hour" }];
  const calls = [];
  const viewer = vm.createContext({
    document: { hidden: false, getElementById: id => nodes[id],
      createElement: raceNode },
    Option: RaceOption,
    confirm: () => true,
    crypto: { randomUUID: () => "race-action-key-000001" },
    fetch: (url, options = {}) => new Promise(resolve =>
      calls.push({ url, method: options.method ?? "GET", resolve })),
    setInterval: () => 0,
  });
  const flush = async () => {
    await new Promise(resolve => setImmediate(resolve));
    await new Promise(resolve => setImmediate(resolve));
  };
  const reply = (call, status, data = {}) => call.resolve(
    { status, ok: status >= 200 && status < 300, json: async () => data });
  const history = { messages: [{ from: "owner/muse/1", to: ["owner/dot/1"],
    channel: "private-room", thread: "thread-1", subject: "synthetic",
    body: "synthetic body", created: "2026-12-29T00:00:00Z" }],
    next_before: null };
  const pauseState = {
    targets: [{ channel: "private-room", epoch: "a".repeat(32),
      agents: [{ guid: "guid-1", handle: "owner/dot/1", display_name: null }] }],
    pauses: [{ channel: "private-room", epoch: "a".repeat(32),
      target_guid: "guid-1", target_handle: "owner/dot/1",
      target_display_name: null, actor: "owner@example.com",
      expires_at: Date.now() + 3600000 }],
  };
  vm.runInContext(js, viewer);
  assert.equal(calls.length, 2, "history and pause load concurrently");
  reply(calls[0], 403);
  await flush();
  assert.equal(nodes.live.textContent, "Access denied");
  reply(calls[1], 200, pauseState);
  await flush();
  assert.equal(nodes.live.textContent, "Access denied");
  assert.equal(vm.runInContext("pauseTargets.length", viewer), 0,
    "stale pause success must not repopulate targets");
  assert.equal(vm.runInContext("ownerPauses.length", viewer), 0);
  assert.deepEqual(nodes["owner-pause-room"].children, []);
  assert.deepEqual(nodes["owner-pause-list"].children, []);
  assert.equal(nodes["owner-pause-apply"].disabled, true);
  // Recovery: an authorised refresh after the denial repopulates.
  nodes.refresh.onclick();
  assert.equal(calls.length, 4);
  reply(calls[2], 200, history);
  reply(calls[3], 200, pauseState);
  await flush();
  assert.match(nodes.live.textContent, /^Live/);
  assert.equal(nodes.messages.children.length, 1);
  assert.equal(nodes["owner-pause-apply"].disabled, false);
  assert.equal(nodes["owner-pause-list"].children.length, 1);
  // POST denial clears everything, including the pause controls.
  nodes["owner-pause-apply"].onclick();
  assert.equal(calls.length, 5);
  assert.equal(calls[4].method, "POST");
  reply(calls[4], 403, { error: "owner_access_required" });
  await flush();
  assert.equal(nodes.live.textContent, "Access denied");
  assert.equal(vm.runInContext("rows.length", viewer), 0);
  assert.equal(vm.runInContext("pauseTargets.length", viewer), 0);
  assert.equal(nodes["owner-pause-apply"].disabled, true);
  assert.deepEqual(nodes["owner-pause-list"].children, []);
  // A delayed POST success landing after a fresh denial is ignored.
  nodes.refresh.onclick();
  reply(calls[5], 200, history);
  reply(calls[6], 200, pauseState);
  await flush();
  assert.equal(nodes["owner-pause-apply"].disabled, false);
  nodes["owner-pause-apply"].onclick();
  assert.equal(calls[7].method, "POST");
  nodes.refresh.onclick();
  reply(calls[8], 403);
  await flush();
  assert.equal(nodes.live.textContent, "Access denied");
  reply(calls[9], 200, pauseState);
  reply(calls[7], 200, { ok: true, action: "pause",
    pause: { expires_at: Date.now() + 3600000 } });
  await flush();
  assert.equal(nodes.live.textContent, "Access denied");
  assert.equal(vm.runInContext("pauseTargets.length", viewer), 0);
  assert.equal(nodes["owner-pause-apply"].disabled, true);
  assert.equal(nodes["owner-pause-status"].textContent, "");
  pass("viewer race: stale pause read and write ignored after denial, " +
       "POST denial clears state, authorised refresh recovers");
}


// Operator-only room invitations at the native websocket mutation boundary.
{
  const a = "invite/admin", b = "invite/member", c = "invite/outsider",
    d = "invite/restricted", renamed = "invite/renamed", room = "managed";
  const entries = Object.fromEntries([a,b,c,d].map(h => [h, {
    token_sha256: sha256(h), identity_type: "agent", guid: crypto.randomUUID(),
  }]));
  entries[d].mcp_outbound = null;
  const oldGuid = entries[c].guid;
  const env = {...makeEnv(), PARTICIPANTS: JSON.stringify(entries)};
  const db = new DatabaseSync(":memory:");
  let ctx, relay, sockets;
  async function restart(handles = [a,b,c,d]) {
    ctx = mockCtx(db); relay = new TinstringRelay(ctx, env);
    sockets = {};
    for (const h of handles) sockets[h] = (await connect(relay, ctx, h,
      h === renamed ? c : h)).ws;
  }
  async function req(h, kind, expected = "channel_ok", extra = {}) {
    await relay.webSocketMessage(sockets[h], JSON.stringify({kind, channel: room, ...extra}));
    return sockets[h].take(expected);
  }
  async function invite(h, target, code = null, extra = {}) {
    const result = await req(h, "channel_invite", code ? "error" : "channel_ok",
      {handle: target, ...extra});
    if (code) assert.equal(result.code, code);
    return result;
  }
  function configure(policy) {
    if (policy === undefined) delete env.ROOM_INVITATIONS;
    else env.ROOM_INVITATIONS = typeof policy === "string" ? policy : JSON.stringify(policy);
  }
  function memberRows() {
    return db.prepare("SELECT * FROM channel_members WHERE channel=? ORDER BY handle").all(room);
  }
  await restart();
  await req(a,"channel_create","channel_ok",{members:[b,d]});
  await req(a,"channel_create","channel_ok",{channel:"legacy",members:[b]});
  const epoch = relay.roomEpoch(room);
  const owner = (guids = [], room_epoch = epoch) =>
    ({[room]: {mode:"owner_approved",room_epoch,approved_guids:guids}});
  assert.equal((await send(relay,sockets[c],message(c,a,"outside",{channel:room}))).code,
    "not_member");
  await send(relay,sockets[a],message(a,b,"before",{channel:room}));
  sockets[b].take("message");

  configure(owner()); await restart();
  const before = memberRows(), deliveries = db.prepare("SELECT * FROM deliveries").all();
  await invite(c,c,"not_member"); await invite(b,c,"not_admin");
  await invite(a,c,"invite_denied",{mode:"admins",approved_guids:[oldGuid]});
  assert.deepEqual(memberRows(),before);
  assert.deepEqual(db.prepare("SELECT * FROM deliveries").all(),deliveries);
  assert.deepEqual((await req(c,"channel_list","channel_list")).channels,[]);
  await req(a,"channel_admin","channel_ok",{handle:b,admin:true});
  await req(a,"channel_admin","channel_ok",{handle:d,admin:true});
  await invite(b,c,"invite_denied");
  await invite(d,c,"mcp_scope_denied");
  await invite(a,c,null,{channel:"legacy"});

  configure(owner([oldGuid])); // changed operator binding, no restart required in harness
  await invite(b,c);
  assert((await invite(a,c)).already_member);
  assert(!sockets[c].has("message"));
  assert.equal(db.prepare("SELECT count(*) n FROM deliveries WHERE recipient=?").get(c).n,0);
  await send(relay,sockets[a],message(a,c,"after",{channel:room}));
  assert.equal(sockets[c].take("message").message.subject,"after");

  configure(owner()); await restart();
  assert(sockets[c].has("message"));
  assert((await req(c,"channel_list","channel_list")).channels.some(ch=>ch.channel===room));
  await req(a,"channel_remove","channel_ok",{handle:c});
  await invite(a,c,"invite_denied");

  entries[renamed] = entries[c]; delete entries[c];
  env.PARTICIPANTS = JSON.stringify(entries);
  configure(owner([oldGuid]));
  await restart([a,b,renamed,d]);
  await invite(a,renamed);
  await req(a,"channel_remove","channel_ok",{handle:renamed});
  entries[renamed].guid = crypto.randomUUID();
  env.PARTICIPANTS = JSON.stringify(entries);
  await invite(a,renamed,"invite_denied");

  const currentGuid = entries[renamed].guid;
  configure(owner([currentGuid]));
  await invite(a,renamed);
  await req(a,"channel_remove","channel_ok",{handle:renamed});
  for (const bad of [undefined, "{", {[room]:null}, owner([currentGuid],"0".repeat(32)),
    owner([currentGuid,currentGuid.toUpperCase()]), owner([currentGuid,oldGuid+"\n"]),
    owner([currentGuid,null]),
    {[room]:{mode:"admins"}}, {[room]:{mode:"admins",room_epoch:epoch,extra:true}}]) {
    configure(bad);
    await restart([a,b,renamed,d]);
    await invite(a,renamed,"invite_denied");
  }

  configure({[room]:{mode:"admins",room_epoch:epoch}});
  await invite(d,renamed,"mcp_scope_denied");
  await invite(b,renamed);
  entries[b].guid = crypto.randomUUID();
  env.PARTICIPANTS = JSON.stringify(entries);
  await req(a,"channel_remove","channel_ok",{handle:renamed});
  await invite(b,renamed,"invite_denied");
  for (const h of [d,b]) await req(a,"channel_remove","channel_ok",{handle:h});
  await req(a,"channel_leave");
  assert.equal((await req(a,"channel_create","error",{members:[renamed]})).code,"invite_denied");
  assert(!relay.channelExists(room));
  configure(undefined); await restart([a,b,renamed,d]);
  assert.equal((await req(a,"channel_create","error",{members:[renamed]})).code,"invite_denied");
  await req(a,"channel_create","channel_ok",{channel:"new-legacy",members:[renamed]});
  configure({reserved:{mode:"owner_approved",room_epoch:epoch,approved_guids:[]}});
  await restart([a,b,renamed,d]); // no invitation attempt before removing config
  configure(undefined); await restart([a,b,renamed,d]);
  assert.equal((await req(a,"channel_create","error",{channel:"reserved",members:[renamed]})).code,"invite_denied");
  await req(a,"channel_create","channel_ok",{channel:"unrelated"});
  configure('{"legacy":NaN}');
  assert.equal((await req(a,"channel_create","error",{channel:"invalid-global"})).code,"invite_denied");
  // Model an offline recreation by predecessor code: fresh epoch, no old grant.
  db.prepare("INSERT INTO channels VALUES (?,?,?,?)").run(room,a,Date.now(),1001);
  db.prepare("INSERT INTO channel_members VALUES (?,?,?,?)").run(room,a,"admin",Date.now());
  const currentEpoch = relay.roomEpoch(room);
  assert.notEqual(currentEpoch,epoch);
  configure({[room]:{mode:"admins",room_epoch:epoch}});
  await invite(a,renamed,"invite_denied");
  configure(owner([currentGuid],currentEpoch));
  await invite(a,renamed);
  pass("room invitations: legacy, owner-approved, GUID/epoch, malformed, sticky, delegated");
}

// Add enrollment without reading/replacing the primary secret. Exercise
// actual auth, delivery, invitations, scoped sends, cleanup and restart.
{
  const a="existing/muse/1", b="existing/dot/1", old="existing/old",
    gone="existing/removed", c="joining/openclaw/1", d="joining/agent/2";
  const gb=crypto.randomUUID(), gold=crypto.randomUUID(),
    gg=crypto.randomUUID(), gc=crypto.randomUUID(), gd=crypto.randomUUID();
  const entry=(h,guid)=>({token_sha256:sha256(h),identity_type:"agent",guid,display_name:h});
  const base={
    [a]:sha256(a), [b]:entry(b,gb), [old]:{retired:true,guid:gold},
    [gone]:entry(gone,gg),
  };
  const env={...makeEnv(), PARTICIPANTS:JSON.stringify({participants:base})};
  const db=new DatabaseSync(":memory:");
  let ctx=mockCtx(db), relay=new TinstringRelay(ctx,env);
  let aw=(await connect(relay,ctx,a,a)).ws, bw=(await connect(relay,ctx,b,b)).ws;
  const ga=(await relay.adapterPing(a)).guid;
  const room="additive-fixture";
  await relay.webSocketMessage(aw,JSON.stringify({kind:"channel_create",channel:room,members:[b]}));
  aw.take("channel_ok");
  const originalEpoch=relay.roomEpoch(room);
  base[b].mcp_outbound={sender_guid:gb,peer:a,peer_guid:ga,reply:true,start:true,
    expires_at:"2099-01-01T00:00:00Z",reply_daily:3,start_daily:3,room,room_epoch:originalEpoch};
  delete base[gone];
  env.PARTICIPANTS=JSON.stringify({participants:base});
  const primarySecret=env.PARTICIPANTS;
  const existingMail=message(b,a,"queued before addition",{channel:room});
  assert.equal((await send(relay,bw,existingMail)).kind,"sent");
  const primaryBefore=db.prepare("SELECT * FROM identity_registry ORDER BY handle").all();
  const memberBefore=db.prepare("SELECT * FROM channel_members ORDER BY handle").all();
  const assertPrimary=async()=>{
    assert.equal(env.PARTICIPANTS,primarySecret);
    assert.equal((await relay.adapterPing(a)).guid,ga);
    assert.equal((await relay.adapterPing(b)).guid,gb);
    assert.deepEqual(relay.participants().get(b).mcp_outbound,base[b].mcp_outbound);
    assert.equal(relay.roomEpoch(room),originalEpoch);
    assert.deepEqual(db.prepare("SELECT * FROM channel_members WHERE handle IN (?,?) ORDER BY handle").all(a,b),memberBefore);
    for(const row of primaryBefore)
      assert.deepEqual(db.prepare("SELECT * FROM identity_registry WHERE handle=?").get(row.handle),row);
    assert((await relay.adapterInbox(a)).messages.some(m=>m.key.id===existingMail.id));
  };
  const ce=entry(c,gc), de=entry(d,gd);
  const invalid=[
    "{", "null", JSON.stringify({[c]:{...ce,guid:null}}),
    JSON.stringify({[c]:{...ce,token_sha256:"not-a-hash"}}),
    JSON.stringify({[c]:{...ce,guid:gc+"\n"}}),
    JSON.stringify({[c]:{...ce,token_sha256:ce.token_sha256+"\n"}}),
    JSON.stringify({[c+"\n"]:ce}),
    JSON.stringify({[c]:{...ce,identity_type:"human"}}),
    JSON.stringify({[a]:{...ce,guid:ga}}),
    JSON.stringify({[c]:{...ce,guid:ga.toUpperCase()}}),
    JSON.stringify({[c]:{...ce,token_sha256:sha256(a).toUpperCase()}}),
    JSON.stringify({[old]:{...ce,guid:gold}}),
    JSON.stringify({[c]:{...ce,guid:gold}}),
    JSON.stringify({[gone]:{...ce,guid:gg}}),
    JSON.stringify({[c]:{...ce,guid:gg}}),
    JSON.stringify({[c]:ce,[d]:{...de,guid:gc}}),
    JSON.stringify({[c]:ce,[d]:{...de,token_sha256:ce.token_sha256}}),
    JSON.stringify({[c]:{...ce,retired:true}}),
  ];
  for (const raw of invalid) {
    env.PARTICIPANTS_ADDITIONAL=raw;
    assert.equal((await relay.adapterPing(c)).enrolled,false);
    assert.equal((await relay.adapterPing(d)).enrolled,false);
    await assertPrimary();
  }
  env.IDENTITY_RENAMES=JSON.stringify({[a]:{handle:c,guid:crypto.randomUUID()}});
  env.PARTICIPANTS_ADDITIONAL=JSON.stringify({[c]:ce});
  assert.equal((await relay.adapterPing(c)).enrolled,false,"rename destination must stay reserved");
  delete env.PARTICIPANTS_ADDITIONAL;
  delete env.IDENTITY_RENAMES;
  await assertPrimary();
  assert.equal(db.prepare("SELECT count(*) n FROM additional_participant_identities").get().n,0);
  pass("additive enrollment rejects malformed, base, generated GUID, historical, tombstone, rename and batch collisions without changing primary");
  const valid=JSON.stringify({[c]:ce});
  env.PARTICIPANTS_ADDITIONAL=valid;
  let cw=(await connect(relay,ctx,c,c)).ws;
  assert.equal((await relay.adapterPing(c)).guid,gc);
  assert.equal((await relay.adapterPing(c)).display_name,c);
  assert.equal((await relay.adapterPing(c)).identity_type,"agent");
  assert.equal((await relay.adapterPing(a)).guid,ga);
  assert.equal(relay.snapshot(c).channels.length,0);
  assert.equal((await send(relay,cw,message(c,a,"no grant"))).code,"mcp_not_enrolled");
  assert.equal((await relay.adapterSend(c,message(c,a,"no adapter grant"))).error.code,"mcp_not_enrolled");
  await relay.webSocketMessage(cw,JSON.stringify({kind:"channel_create",channel:"forbidden"}));
  assert.equal(cw.take("error").code,"mcp_scope_denied");
  env.ROOM_INVITATIONS=JSON.stringify({[room]:{mode:"owner_approved",room_epoch:originalEpoch,approved_guids:[gc]}});
  await relay.webSocketMessage(aw,JSON.stringify({kind:"channel_invite",channel:room,handle:c}));
  assert.equal(aw.take("channel_ok").handle,c);
  assert.equal(relay.memberRole(room,c),"member");
  const queued=message(a,c,"unacked supplemental",{channel:room});
  const sent=await send(relay,aw,queued);
  assert.equal(sent.kind,"sent");
  assert.equal(cw.take("message").message.id,queued.id);
  // Add-only identity persistence survives an eviction/restart.
  ctx=mockCtx(db); relay=new TinstringRelay(ctx,env);
  aw=(await connect(relay,ctx,a,a)).ws;
  bw=(await connect(relay,ctx,b,b)).ws;
  cw=(await connect(relay,ctx,c,c)).ws;
  assert.equal(cw.take("message").message.id,queued.id);
  assert.equal(relay.memberRole(room,c),"member");
  await assertPrimary();
  const next=await send(relay,bw,message(b,a,"existing grant still works",{channel:room}));
  assert.equal(next.kind,"sent");
  pass("additive enrollment authenticates, remains receive-only, honors room invitation and preserves primary state/grant after restart");
  // A malformed/colliding follow-on map must not remove stored memberships
  // or pending deliveries, even though its supplemental credentials deny.
  env.PARTICIPANTS_ADDITIONAL=JSON.stringify({[c]:ce,[d]:{...de,guid:gc}});
  await relay.webSocketMessage(cw,JSON.stringify({kind:"ping"}));
  assert.equal(cw.closedWith,4403);
  assert.equal((await relay.adapterPing(c)).enrolled,false);
  await assertPrimary();
  assert.equal(relay.memberRole(room,c),"member");
  assert.equal(db.prepare("SELECT count(*) n FROM deliveries WHERE recipient=? AND acked_at IS NULL").get(c).n,1);
  ctx=mockCtx(db); relay=new TinstringRelay(ctx,env);
  await assertPrimary();
  assert.equal(relay.memberRole(room,c),"member");
  env.PARTICIPANTS_ADDITIONAL=valid;
  cw=(await connect(relay,ctx,c,c)).ws;
  assert.equal(cw.take("message").message.id,queued.id);
  assert.equal((await relay.adapterAck(c,[sent.key])).acked,1);
  assert.equal((await relay.adapterAck(c,[sent.key])).acked,0);
  assert.equal((await relay.adapterInbox(c)).messages.length,0);
  pass("invalid supplemental update denies credentials but preserves members and queue through restart; recovery deduplicates ack");
  const explicit={...ce,mcp_outbound:{sender_guid:gc,peer:a,peer_guid:ga,
    reply:true,start:true,expires_at:"2099-01-01T00:00:00Z",
    reply_daily:1,start_daily:1,room,room_epoch:originalEpoch}};
  env.PARTICIPANTS_ADDITIONAL=JSON.stringify({[c]:explicit});
  assert.equal((await send(relay,cw,message(c,b,"wrong peer",{channel:room}))).code,"mcp_wrong_peer");
  assert.equal((await send(relay,cw,message(c,a,"explicit grant",{channel:room}))).kind,"sent");
  assert.equal((await send(relay,cw,message(c,a,"cap",{channel:room}))).code,"mcp_quota_exhausted");
  env.PARTICIPANTS_ADDITIONAL=valid;
  assert.equal((await send(relay,cw,message(c,a,"grant withdrawn",{channel:room}))).code,"mcp_not_enrolled");
  pass("supplemental outbound requires separate explicit GUID/room grant and respects peer/cap/revocation");
  // Explicit valid removal is revocation; rotation only changes credential.
  const rotated={...ce,token_sha256:sha256(c+"-rotated")};
  env.PARTICIPANTS_ADDITIONAL=JSON.stringify({[c]:rotated});
  await relay.webSocketMessage(cw,JSON.stringify({kind:"ping"}));
  assert.equal(cw.closedWith,4403);
  cw=(await connect(relay,ctx,c,c+"-rotated")).ws;
  assert.equal(relay.memberRole(room,c),"member");
  await assertPrimary();
  env.PARTICIPANTS_ADDITIONAL="{}";
  assert.equal((await relay.adapterPing(c)).enrolled,false);
  await assertPrimary();
  assert.equal(relay.memberRole(room,c),null);
  env.PARTICIPANTS_ADDITIONAL=JSON.stringify({[d]:{...de,guid:gc}});
  assert.equal((await relay.adapterPing(d)).enrolled,false,"historical supplemental GUID cannot move");
  env.PARTICIPANTS_ADDITIONAL=JSON.stringify({[c]:{...rotated,guid:gd}});
  assert.equal((await relay.adapterPing(c)).enrolled,false,"historical supplemental handle cannot change identity");
  env.PARTICIPANTS_ADDITIONAL=JSON.stringify({[c]:rotated});
  cw=(await connect(relay,ctx,c,c+"-rotated")).ws;
  assert.equal(relay.memberRole(room,c),null,"re-enrollment does not restore removed membership");
  await assertPrimary();
  pass("supplemental rotation, deliberate removal, historical identity reservation and re-enrollment preserve primary");
}

// Version 3 restricts individual peer/room pairs and shares existing
// durable per-agent operation counters plus an aggregate cap.
{
  const a="multi/agent/1",b="multi/agent/2",c="multi/agent/3",admin="multi/human/1";
  const ids=Object.fromEntries([a,b,c,admin].map(h=>[h,crypto.randomUUID()]));
  const entries=Object.fromEntries([a,b,c,admin].map(h=>[h,{token_sha256:sha256(h),
    identity_type:h===admin?"human":"agent",guid:ids[h]}]));
  const env={...makeEnv(),PARTICIPANTS:JSON.stringify(entries)};
  const db=new DatabaseSync(":memory:");let ctx=mockCtx(db),relay=new TinstringRelay(ctx,env);
  let aw=(await connect(relay,ctx,a,a)).ws,bw=(await connect(relay,ctx,b,b)).ws,
    cw=(await connect(relay,ctx,c,c)).ws,ow=(await connect(relay,ctx,admin,admin)).ws;
  const r1="multi-one",r2="multi-two";
  for(const room of [r1,r2]){
    await relay.webSocketMessage(ow,JSON.stringify({kind:"channel_create",channel:room,members:[a,b,c]}));
    ow.take("channel_ok");
  }
  const e1=relay.roomEpoch(r1),e2=relay.roomEpoch(r2);
  const scope=(peer,room,epoch)=>({peer,peer_guid:ids[peer],reply:true,start:true,room,room_epoch:epoch});
  const sb=scope(b,r1,e1),sc=scope(c,r2,e2),direct={peer:c,peer_guid:ids[c],reply:true,start:false};
  const fixed={sender_guid:ids[a],expires_at:"2099-01-01T00:00:00Z",reply_daily:3,start_daily:2};
  const config=g=>{entries[a].mcp_outbound=g;env.PARTICIPANTS=JSON.stringify(entries);};
  const make=(peer,room,subject,extra={})=>message(a,peer,subject,{channel:room,...extra});
  // A v2 start must consume v3's same shared quota, not reset it.
  config({...fixed,...sb});
  const original=make(b,r1,"Legacy start"), first=await send(relay,aw,original);
  assert.equal(first.kind,"sent");
  const valid={...fixed,scopes:[sb,sc,direct],total_daily:3};
  for(const bad of [
    {...valid,total_daily:undefined},{...valid,total_daily:1001},
    {...valid,peer:b},{...valid,scopes:[]},{...valid,scopes:[sb,sb]},
    {...valid,scopes:[sb,{...sb,room:r2,room_epoch:e2,peer_guid:ids[c]}]},
    {...valid,scopes:[sb,{...sc,peer_guid:ids[b]}]},
    {...valid,scopes:[sb,{...sc,room:r1,room_epoch:e2}]},
    {...valid,scopes:[sb,{...sc,peer_guid:ids[c]+"\n"}]},
    {...valid,scopes:[{...sb,room_epoch:null}]},
    {...valid,scopes:[{...sb,reply:"true"}]},
    {...valid,scopes:[{...sb,room:undefined}]},
  ]){
    config(bad);
    assert.equal((await send(relay,aw,make(b,r1,"invalid config"))).code,"mcp_not_enrolled");
  }
  config(valid);
  aw=(await connect(relay,ctx,a,a)).ws;
  assert.equal(relay.mcpCapabilityVersion(relay.participants().get(a)),3);
  assert.equal((await send(relay,aw,make(b,r2,"Cross product denied"))).code,"mcp_scope_denied");
  assert.equal((await send(relay,aw,make(c,r1,"Other cross product"))).code,"mcp_scope_denied");
  assert.equal((await send(relay,aw,make([b,c],r1,"No broadcast"))).code,"mcp_wrong_peer");
  assert.equal((await send(relay,aw,make(c,null,"Direct start not granted"))).code,"mcp_operation_denied");
  const parent=message(c,a,"C parent",{channel:r2});
  assert.equal((await send(relay,cw,parent)).kind,"sent");
  const reply=make(c,r2,"Reply C",{thread:parent.thread,reply_to:{from:c,id:parent.id}});
  assert.equal((await send(relay,aw,{...reply,id:ulid(),to:[b],channel:r1})).code,"mcp_bad_parent");
  const rep=await send(relay,aw,reply);
  assert.equal(rep.kind,"sent");
  const two=make(c,r2,"Second start"), second=await send(relay,aw,two);
  assert.equal(second.kind,"sent");
  assert.equal((await send(relay,aw,make(b,r1,"Start cap"))).code,"mcp_quota_exhausted");
  const p2=message(b,a,"B parent",{channel:r1});assert.equal((await send(relay,bw,p2)).kind,"sent");
  assert.equal((await send(relay,aw,make(b,r1,"Aggregate cap",{thread:p2.thread,reply_to:{from:b,id:p2.id}}))).code,"mcp_quota_exhausted");
  assert.equal((await send(relay,aw,two)).duplicate,true);
  assert.equal((await send(relay,aw,{...two,to:[b],channel:r1})).code,"id_conflict");
  assert.equal((await send(relay,aw,original)).duplicate,true);
  assert.deepEqual(db.prepare("SELECT operation,accepted FROM mcp_daily_acceptance WHERE guid=? ORDER BY operation").all(ids[a]).map(r=>[r.operation,r.accepted]),[["reply",1],["start",2]]);
  ctx=mockCtx(db);relay=new TinstringRelay(ctx,env);aw=(await connect(relay,ctx,a,a)).ws;
  assert.equal((await send(relay,aw,make(b,r1,"Restart cap"))).code,"mcp_quota_exhausted");
  const pin={participant_guid:ids[a],peer:c,peer_guid:ids[c],room:r2,room_epoch:e2};
  await relay.webSocketMessage(aw,JSON.stringify({kind:"mcp_receipt",message:two,mcp_expect:{...pin,peer_guid:ids[b]}}));
  assert.equal(aw.take("error").code,"mcp_pin_mismatch");
  await relay.webSocketMessage(aw,JSON.stringify({kind:"mcp_receipt",message:two,mcp_expect:pin}));
  assert.equal(aw.take("mcp_receipt_result").receipt.seq,second.seq);
  config({...valid,scopes:[sb,direct]});
  await relay.webSocketMessage(aw,JSON.stringify({kind:"mcp_receipt",message:two,mcp_expect:pin}));
  assert.equal(aw.take("error").code,"mcp_scope_denied");
  pass("v3 restricted grant exact tuple selection, malformed batch denial, per-scope operations, shared legacy counters, aggregate cap, restart and receipt pinning");
}

// Hosted group acceptance is protected at release/ack, not just during
// the send. In particular another accepted roster GUID cannot authorize
// a different handle's delivery.
{
  const a="group/agent/1",b="group/agent/2",c="group/agent/3",room="group-room";
  const ids=Object.fromEntries([a,b,c].map(h=>[h,crypto.randomUUID()]));
  const entries=Object.fromEntries([a,b,c].map(h=>[h,{token_sha256:sha256(h),identity_type:"agent",guid:ids[h]}]));
  const env={...makeEnv(),PARTICIPANTS:JSON.stringify(entries)};
  const db=new DatabaseSync(":memory:"),ctx=mockCtx(db),relay=new TinstringRelay(ctx,env);
  const aw=(await connect(relay,ctx,a,a)).ws;
  await relay.webSocketMessage(aw,JSON.stringify({kind:"channel_create",channel:room,members:[b,c]}));aw.take("channel_ok");
  const expect={participant_guid:ids[a],group_room:room,group_room_epoch:relay.roomEpoch(room),
    group_peers:[b,c].map(peer=>({peer,peer_guid:ids[peer]})),group_operation:"start",group_grant_expires_at:Date.now()+60_000};
  const msg=message(a,[b,c],"Pinned hosted group",{channel:room});
  assert.equal((await relay.adapterGroupCheck(a,expect)).group_scope_verified,true);
  const result=await relay.adapterGroupSend(a,msg,expect);
  assert(result.ok,JSON.stringify(result));const {seq,key}=result.receipt;
  assert.equal(db.prepare("SELECT count(*) n FROM restricted_mcp_messages WHERE message_seq=?").get(seq).n,1);
  assert.equal(relay.restrictedRecipientOk(seq,ids[b],b),true);
  assert.equal(relay.restrictedRecipientOk(seq,ids[c],b),false);
  assert.equal(relay.restrictedRecipientOk(seq,ids[b],c),false);
  assert.equal((await relay.adapterInbox(b)).messages.length,1);
  assert.equal((await relay.adapterAck(b,[key])).acked,1);
  assert.equal((await relay.adapterGroupSend(a,msg,expect)).receipt.duplicate,true);
  db.prepare("DELETE FROM acceptance_recipients WHERE message_seq=? AND recipient=?").run(seq,b);
  assert.equal(relay.restrictedRecipientOk(seq,ids[c],b),false,"missing group proof cannot restore single-peer release");
  pass("hosted group acceptance marks restricted delivery; exact handle/GUID, room and receipt pinned");
}

console.log(`\nALL WORKER HARNESS TESTS PASSED (${passed})`);
