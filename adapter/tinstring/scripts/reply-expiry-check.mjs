// Reply grant expiry crossing integration: real relay + resource
// Worker in Miniflare, with a fault-injection proxy that can delay
// the adapter lookup or the relay send past GRANT_EXPIRES_AT.
//
// A reply that begins inside the grant but crosses expiry while the
// lookup is in flight must deny grant_expired with zero delivery and
// zero quota consumed. A reply that crosses expiry after the ledger
// reservation is marked attempted (send delayed) must also deliver
// nothing; its reservation is retained, never released, so after the
// owner renews the grant the identical retry resumes it and counts
// the daily cap once. A legitimate pre-expiry reply still succeeds.
import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { Miniflare, convertV4MiniflareOptions } from "miniflare";
import { relayWorker } from "./relay-fixture.mjs";
import { ulid } from "../grant.mjs";

const issuer = "https://auth.localhost";
const resource = "https://mcp.localhost/mcp";
const owner = "synthetic-owner";
const dot = "owner/dot", lodra = "owner/lodra";
const persist = mkdtempSync(join(tmpdir(), "tinstring-reply-expiry-"));
const authorityScript = `import {WorkerEntrypoint} from "cloudflare:workers";
export class Authority extends WorkerEntrypoint { async validateToken(resource,token){
 if(token!=="test-token")return null;return {props:{ownerSubject:"${owner}"},audience:resource,scope:["tinstring:read"],expiresAt:Math.floor(Date.now()/1000)+3600,userId:"${owner}",clientId:"reply-expiry-check"};}}
export default{fetch:()=>new Response(null,{status:404})};`;
const proxyScript = `import {WorkerEntrypoint} from "cloudflare:workers";
let lookupDelayMs = 0, sendDelayMs = 0;
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
export class RelayProxy extends WorkerEntrypoint {
 ping(p,e){return this.env.REAL_RELAY.ping(p,e)} inbox(p,e){return this.env.REAL_RELAY.inbox(p,e)} ack(p,d,e){return this.env.REAL_RELAY.ack(p,d,e)}
 async lookup(p,k,e){ if (lookupDelayMs) await sleep(lookupDelayMs);
   return this.env.REAL_RELAY.lookup(p,k,e); }
 async send(p,m,e){ if (sendDelayMs) await sleep(sendDelayMs);
   return this.env.REAL_RELAY.send(p,m,e); }}
export default{async fetch(req,env){const u=new URL(req.url);
 if(u.pathname==="/delay"){ lookupDelayMs=Number(u.searchParams.get("lookup")??0);
   sendDelayMs=Number(u.searchParams.get("send")??0);
   return new Response("delay set"); }
 if(u.pathname==="/inbox")return Response.json(await env.REAL_RELAY.inbox(u.searchParams.get("participant")));
 return new Response(null,{status:404})}};`;
function opts(expiresAt) {
  return convertV4MiniflareOptions({
    resourcePersistencePath: persist,
    workers: [relayWorker(),
      { name: "authority", modules: true, script: authorityScript,
        compatibilityDate: "2026-12-20",
        compatibilityFlags: ["nodejs_compat"] },
      { name: "proxy", modules: true, script: proxyScript,
        compatibilityDate: "2026-12-20",
        compatibilityFlags: ["nodejs_compat"],
        serviceBindings: { REAL_RELAY: { name: "relay",
          entrypoint: "RelayAdapter" } } },
      { name: "resource", modules: true,
        scriptPath: ".wrangler-bundle/worker.js",
        compatibilityDate: "2026-12-20",
        compatibilityFlags: ["nodejs_compat"],
        bindings: { OAUTH_ISSUER: issuer, MCP_RESOURCE: resource,
          OWNER_SUBJECT: owner, FIXTURE_REVISION: "reply-expiry-check",
          PARTICIPANT_HANDLE: dot, GRANT_ROOM: "agents-room",
          GRANT_COUNTERPARTY: lodra, GRANT_TYPES: "message",
          GRANT_EXPIRES_AT: expiresAt,
          GRANT_MAX_REPLIES_PER_DAY: "10", REPLIES_ENABLED: "true" },
        serviceBindings: {
          OAUTH_AUTHORITY: { name: "authority", entrypoint: "Authority" },
          RELAY: { name: "proxy", entrypoint: "RelayProxy" } },
        kvNamespaces: ["AUDIT_KV"],
        durableObjects: { REPLY_LEDGER: { className: "ReplyLedger",
          useSQLite: true } } },
    ] });
}
const farFuture = "2999-01-01T00:00:00Z";
const mf = new Miniflare(opts(farFuture));
let rpc = 0;
async function reply(replyTo, body) {
  const mcp = await mf.getWorker("resource");
  const r = await mcp.fetch(resource, { method: "POST",
    headers: { "content-type": "application/json",
      authorization: "Bearer test-token",
      accept: "application/json, text/event-stream" },
    body: JSON.stringify({ jsonrpc: "2.0", id: ++rpc,
      method: "tools/call",
      params: { name: "tinstring_reply",
        arguments: { reply_to: replyTo, body } } }) });
  assert.equal(r.status, 200, await r.clone().text());
  const text = await r.text();
  const lines = text.split("\n").filter((l) => l.startsWith("data:"))
    .map((l) => l.slice(5).trim());
  const value = JSON.parse(lines.length ? lines.at(-1) : text);
  return { isError: value.result?.isError === true,
           value: JSON.parse(value.result.content[0].text) };
}
async function setDelay(lookup, send) {
  const proxy = await mf.getWorker("proxy");
  const r = await proxy.fetch(
    `https://proxy.localhost/delay?lookup=${lookup}&send=${send}`);
  assert.equal(r.status, 200);
}
async function inboxBodies() {
  const proxy = await mf.getWorker("proxy");
  const r = await (await proxy.fetch(
    "https://proxy.localhost/inbox?participant=" + lodra)).json();
  assert(r.ok);
  return r.messages.map((m) => m.message.body);
}
async function ledgerCountToday() {
  const ns = await mf.getDurableObjectNamespace("REPLY_LEDGER", "resource");
  const ledger = ns.get(ns.idFromName(dot));
  return ledger.countToday(Date.now());
}
let roomCreated = false;
async function parent(subject) {
  const relay = await mf.getWorker("relay");
  const res = await relay.fetch("https://relay.localhost/",
    { headers: { Upgrade: "websocket" } });
  assert.equal(res.status, 101);
  const ws = res.webSocket; ws.accept();
  const frames = [], waiters = [];
  ws.addEventListener("message", (e) => {
    const f = JSON.parse(e.data);
    const i = waiters.findIndex((x) => x.kind === f.kind);
    if (i >= 0) { const w = waiters.splice(i, 1)[0];
      clearTimeout(w.timer); w.resolve(f); }
    else frames.push(f);
  });
  const take = (kind) => {
    const i = frames.findIndex((x) => x.kind === kind);
    if (i >= 0) return Promise.resolve(frames.splice(i, 1)[0]);
    return new Promise((resolve, reject) => {
      waiters.push({ kind, resolve,
        timer: setTimeout(() => reject(new Error("waiting for " + kind)),
          5000) });
    });
  };
  const send = (frame) => ws.send(JSON.stringify(frame));
  send({ kind: "auth", handle: lodra, token: "lodra-token" });
  await take("auth_ok");
  if (!roomCreated) {
    send({ kind: "channel_create", channel: "agents-room", members: [dot] });
    await take("channel_ok");
    roomCreated = true;
  }
  const id = ulid();
  send({ kind: "send", message: {
    tinstring: 2, id, channel: "agents-room", thread: id, reply_to: null,
    from: lodra, to: [dot], mentions: [], type: "message",
    created: new Date().toISOString(), subject,
    body: "please reply", requires_human_approval: false } });
  const sent = await take("sent");
  assert.equal(sent.key.id, id);
  ws.close();
  return { from: lodra, id };
}
try {
  // Legitimate pre-expiry reply succeeds and counts once.
  const firstParent = await parent("first parent");
  const first = await reply(firstParent, "pre-expiry reply");
  assert.equal(first.isError, false, JSON.stringify(first));
  assert.equal(first.value.replies_today, 1);
  assert.deepEqual(await inboxBodies(), ["pre-expiry reply"]);
  assert.equal(await ledgerCountToday(), 1);

  // Expiry crosses during the awaited lookup: the call begins valid,
  // the lookup returns after expiry. Nothing may be delivered and no
  // quota may be consumed.
  const lookupParent = await parent("lookup parent");
  await mf.setOptions(opts(new Date(Date.now() + 2500).toISOString()));
  await setDelay(3500, 0);
  const crossed = await reply(lookupParent, "lookup-crossing reply");
  assert.equal(crossed.isError, true, JSON.stringify(crossed));
  assert.equal(crossed.value.error.code, "grant_expired");
  assert.deepEqual(await inboxBodies(), ["pre-expiry reply"],
    "zero new delivery when expiry crosses during lookup");
  assert.equal(await ledgerCountToday(), 1,
    "no quota consumed when expiry crosses during lookup");

  // Owner renews: the identical reply now succeeds, counting once.
  await mf.setOptions(opts(farFuture));
  await setDelay(0, 0);
  const renewed = await reply(lookupParent, "lookup-crossing reply");
  assert.equal(renewed.isError, false, JSON.stringify(renewed));
  assert.equal(renewed.value.replies_today, 2);
  assert.deepEqual(await inboxBodies(),
    ["pre-expiry reply", "lookup-crossing reply"]);

  // Expiry crosses after the reservation is marked attempted, while
  // the relay send is in flight: still zero delivery. The attempted
  // reservation is retained (it counts today), never released.
  const sendParent = await parent("send parent");
  await mf.setOptions(opts(new Date(Date.now() + 2500).toISOString()));
  await setDelay(0, 3500);
  const sendCrossed = await reply(sendParent, "send-crossing reply");
  assert.equal(sendCrossed.isError, true, JSON.stringify(sendCrossed));
  assert.equal(sendCrossed.value.error.code, "grant_expired");
  assert.deepEqual(await inboxBodies(),
    ["pre-expiry reply", "lookup-crossing reply"],
    "zero new delivery when expiry crosses during send");
  assert.equal(await ledgerCountToday(), 3,
    "attempted reservation retained, not released");

  // Renewal resumes the retained reservation byte-identical: one
  // delivery, cap still counted once for this reply.
  await mf.setOptions(opts(farFuture));
  await setDelay(0, 0);
  const resumed = await reply(sendParent, "send-crossing reply");
  assert.equal(resumed.isError, false, JSON.stringify(resumed));
  assert.equal(resumed.value.replies_today, 3);
  assert.deepEqual(await inboxBodies(),
    ["pre-expiry reply", "lookup-crossing reply", "send-crossing reply"]);
  assert.equal(await ledgerCountToday(), 3);
  console.log("PASS reply expiry crossing: lookup and send delays past " +
    "expiry deliver nothing, lookup crossing consumes no quota, " +
    "attempted reservation retained and resumed once after renewal");
} finally {
  await mf.dispose();
  rmSync(persist, { recursive: true, force: true });
}
