// Initiation grant expiry crossing integration: real relay and
// resource Worker in Miniflare, with a fault-injection proxy that
// delays the relay send past the effective initiation expiry.
//
// A start that begins inside the grant but crosses expiry while the
// send is in flight must deny grant_expired with zero delivery. Its
// attempted reservation is retained, never released, so after the
// owner renews the grant the identical request resumes it and the
// daily caps count it once. A legitimate pre-expiry start still
// succeeds, and an identical retry returns the original receipt.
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
const dot = "owner/dot", lodra = "owner/lodra", room = "agents-room";
const G1 = "11111111-1111-4111-8111-111111111111";
const G2 = "22222222-2222-4222-8222-222222222222";
const persist = mkdtempSync(join(tmpdir(), "tinstring-start-expiry-"));
const authorityScript = `import {WorkerEntrypoint} from "cloudflare:workers";
export class Authority extends WorkerEntrypoint { async validateToken(resource,token){
 if(token!=="test-token")return null;return {props:{ownerSubject:"${owner}"},audience:resource,scope:["tinstring:read"],expiresAt:Math.floor(Date.now()/1000)+3600,userId:"${owner}",clientId:"start-expiry-check"};}}
export default{fetch:()=>new Response(null,{status:404})};`;
const proxyScript = `import {WorkerEntrypoint} from "cloudflare:workers";
let sendDelayMs = 0;
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
export class RelayProxy extends WorkerEntrypoint {
 ping(p,e){return this.env.REAL_RELAY.ping(p,e)} inbox(p,e){return this.env.REAL_RELAY.inbox(p,e)} ack(p,d,e){return this.env.REAL_RELAY.ack(p,d,e)} lookup(p,k,e){return this.env.REAL_RELAY.lookup(p,k,e)}
 async send(p,m,e){ if (sendDelayMs) await sleep(sendDelayMs);
   return this.env.REAL_RELAY.send(p,m,e); }}
export default{async fetch(req,env){const u=new URL(req.url);
 if(u.pathname==="/delay"){ sendDelayMs=Number(u.searchParams.get("send")??0);
   return new Response("delay set"); }
 if(u.pathname==="/inbox")return Response.json(await env.REAL_RELAY.inbox(u.searchParams.get("participant")));
 return new Response(null,{status:404})}};`;
let roomEpoch = null;
function opts(startExpiresAt) {
  const relay = relayWorker();
  const entries = JSON.parse(relay.bindings.PARTICIPANTS);
  entries[dot].guid = G1; entries[lodra].guid = G2;
  relay.bindings.PARTICIPANTS = JSON.stringify(entries);
  return convertV4MiniflareOptions({
    resourcePersistencePath: persist,
    workers: [relay,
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
          OWNER_SUBJECT: owner, FIXTURE_REVISION: "start-expiry-check",
          PARTICIPANT_HANDLE: dot, GRANT_PARTICIPANT_GUID: G1,
          GRANT_COUNTERPARTY_GUID: G2, GRANT_ROOM: room,
          GRANT_COUNTERPARTY: lodra, GRANT_TYPES: "message",
          GRANT_EXPIRES_AT: "2999-01-01T00:00:00Z",
          GRANT_MAX_REPLIES_PER_DAY: "10", REPLIES_ENABLED: "true",
          STARTS_ENABLED: "true", GRANT_START_ID: "test-grant-v1",
          GRANT_START_EXPIRES_AT: startExpiresAt,
          GRANT_START_ROOM_EPOCH: roomEpoch ?? "0".repeat(32),
          GRANT_MAX_STARTS_PER_DAY: "10",
          GRANT_START_COOLDOWN_SECONDS: "0" },
        serviceBindings: {
          OAUTH_AUTHORITY: { name: "authority", entrypoint: "Authority" },
          RELAY: { name: "proxy", entrypoint: "RelayProxy" } },
        kvNamespaces: ["AUDIT_KV"],
        durableObjects: { REPLY_LEDGER: { className: "ReplyLedger",
          useSQLite: true } } },
    ] });
}
const farFuture = "2998-01-01T00:00:00Z";
const mf = new Miniflare(opts(farFuture));
let rpc = 0;
async function start(args) {
  const mcp = await mf.getWorker("resource");
  const r = await mcp.fetch(resource, { method: "POST",
    headers: { "content-type": "application/json",
      authorization: "Bearer test-token",
      accept: "application/json, text/event-stream" },
    body: JSON.stringify({ jsonrpc: "2.0", id: ++rpc,
      method: "tools/call",
      params: { name: "tinstring_start", arguments: args } }) });
  assert.equal(r.status, 200, await r.clone().text());
  const text = await r.text();
  const lines = text.split("\n").filter((l) => l.startsWith("data:"))
    .map((l) => l.slice(5).trim());
  const value = JSON.parse(lines.length ? lines.at(-1) : text);
  return { isError: value.result?.isError === true,
           value: JSON.parse(value.result.content[0].text) };
}
async function setDelay(send) {
  const proxy = await mf.getWorker("proxy");
  const r = await proxy.fetch(
    `https://proxy.localhost/delay?send=${send}`);
  assert.equal(r.status, 200);
}
async function inboxBodies() {
  const proxy = await mf.getWorker("proxy");
  const r = await (await proxy.fetch(
    "https://proxy.localhost/inbox?participant=" + lodra)).json();
  assert(r.ok);
  return r.messages.map((m) => m.message.body);
}
async function makeRoom() {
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
  ws.send(JSON.stringify({ kind: "auth", handle: lodra,
                           token: "lodra-token" }));
  await take("auth_ok");
  ws.send(JSON.stringify({ kind: "channel_create", channel: room,
                           members: [dot] }));
  await take("channel_ok");
  ws.send(JSON.stringify({ kind: "channel_list" }));
  const epoch = (await take("channel_list")).channels
    .find((c) => c.channel === room).room_epoch;
  ws.close();
  assert.match(epoch, /^[a-f0-9]{32}$/);
  return epoch;
}
try {
  roomEpoch = await makeRoom();
  await mf.setOptions(opts(farFuture));

  // Legitimate pre-expiry start succeeds and counts once. An
  // identical retry returns the original receipt, one delivery.
  const first = { request_id: ulid(), subject: "first",
                  body: "pre-expiry start" };
  const sent = await start(first);
  assert.equal(sent.isError, false, JSON.stringify(sent));
  assert.equal(sent.value.starts_today, 1);
  const dupe = await start(first);
  assert.equal(dupe.isError, false, JSON.stringify(dupe));
  assert.equal(dupe.value.duplicate, true);
  assert.equal(dupe.value.seq, sent.value.seq);
  assert.deepEqual(await inboxBodies(), ["pre-expiry start"]);

  // Expiry crosses after the reservation is marked attempted, while
  // the relay send is in flight: the call begins inside the grant,
  // the relay insert boundary is past expiry. Nothing may be
  // delivered, and the attempted reservation is retained.
  const crossing = { request_id: ulid(), subject: "crossing",
                     body: "send-crossing start" };
  await mf.setOptions(opts(new Date(Date.now() + 4000).toISOString()));
  await setDelay(6000);
  const crossed = await start(crossing);
  assert.equal(crossed.isError, true, JSON.stringify(crossed));
  assert.equal(crossed.value.error.code, "grant_expired",
    JSON.stringify(crossed));
  assert.equal(crossed.value.error.claim_retained, true);
  assert.deepEqual(await inboxBodies(), ["pre-expiry start"],
    "zero new delivery when expiry crosses during send");

  // Owner renews the same grant: the identical request resumes the
  // retained reservation byte-identical, one delivery, and the
  // daily caps still count it once.
  await mf.setOptions(opts(farFuture));
  await setDelay(0);
  const resumed = await start(crossing);
  assert.equal(resumed.isError, false, JSON.stringify(resumed));
  assert.equal(resumed.value.starts_today, 2);
  assert.equal(resumed.value.replies_today, 2);
  const resumedDupe = await start(crossing);
  assert.equal(resumedDupe.value.duplicate, true);
  assert.equal(resumedDupe.value.seq, resumed.value.seq);
  assert.deepEqual(await inboxBodies(),
    ["pre-expiry start", "send-crossing start"]);
  console.log("PASS start expiry crossing: delayed send past expiry " +
    "delivers nothing, attempted reservation retained and resumed " +
    "once after renewal, duplicate receipt preserved");
} finally {
  await mf.dispose();
  rmSync(persist, { recursive: true, force: true });
}
