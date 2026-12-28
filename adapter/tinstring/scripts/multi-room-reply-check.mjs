// Real local relay + resource Worker, multi-room reply epochs.
// No live OAuth or remote data. Two epoch-pinned reply rooms share
// one grant; a recreated room denies replies to parents from the old
// incarnation, the untouched room keeps working, and lost membership
// denies at the relay insert boundary.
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
const G1 = "11111111-1111-4111-8111-111111111111";
const G2 = "22222222-2222-4222-8222-222222222222";
const persist = mkdtempSync(join(tmpdir(), "tinstring-multi-room-"));
const authorityScript = `import {WorkerEntrypoint} from "cloudflare:workers";
export class Authority extends WorkerEntrypoint { async validateToken(resource,token){
 if(token!=="test-token")return null;return {props:{ownerSubject:"${owner}"},audience:resource,scope:["tinstring:read"],expiresAt:Math.floor(Date.now()/1000)+3600,userId:"${owner}",clientId:"multi-room-check"};}}
export default{fetch:()=>new Response(null,{status:404})};`;
const proxyScript = `import {WorkerEntrypoint} from "cloudflare:workers";
export class RelayProxy extends WorkerEntrypoint {
 ping(p,e){return this.env.REAL_RELAY.ping(p,e)} inbox(p,e){return this.env.REAL_RELAY.inbox(p,e)} ack(p,d,e){return this.env.REAL_RELAY.ack(p,d,e)} lookup(p,k,e){return this.env.REAL_RELAY.lookup(p,k,e)}
 send(p,m,e){return this.env.REAL_RELAY.send(p,m,e)}}
export default{async fetch(req,env){const u=new URL(req.url);
 if(u.pathname==="/inbox")return Response.json(await env.REAL_RELAY.inbox(u.searchParams.get("participant")));
 return new Response(null,{status:404})}};`;
function opts(epochs) {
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
          OWNER_SUBJECT: owner, FIXTURE_REVISION: "multi-room-check",
          PARTICIPANT_HANDLE: dot, GRANT_PARTICIPANT_GUID: G1,
          GRANT_COUNTERPARTY_GUID: G2, GRANT_ROOM: "agents-room",
          // Reordered on purpose: explicit GRANT_ROOM still names
          // the legacy room, list order moves nothing.
          GRANT_ROOMS: "tinstring,agents-room",
          GRANT_ROOM_EPOCHS: epochs,
          GRANT_COUNTERPARTY: lodra, GRANT_TYPES: "message",
          GRANT_EXPIRES_AT: "2999-01-01T00:00:00Z",
          GRANT_MAX_REPLIES_PER_DAY: "10", REPLIES_ENABLED: "true" },
        serviceBindings: {
          OAUTH_AUTHORITY: { name: "authority", entrypoint: "Authority" },
          RELAY: { name: "proxy", entrypoint: "RelayProxy" } },
        kvNamespaces: ["AUDIT_KV"],
        durableObjects: { REPLY_LEDGER: { className: "ReplyLedger",
          useSQLite: true } } },
    ] });
}
const mf = new Miniflare(opts(
  "agents-room:00000000000000000000000000000000," +
  "tinstring:00000000000000000000000000000000"));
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
async function connect(handle, token) {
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
  send({ kind: "auth", handle, token });
  await take("auth_ok");
  return { send, take, close: () => ws.close() };
}
async function makeRoom(channel) {
  const p = await connect(lodra, "lodra-token");
  p.send({ kind: "channel_create", channel, members: [dot] });
  await p.take("channel_ok");
  p.send({ kind: "channel_list" });
  const epoch = (await p.take("channel_list")).channels
    .find((c) => c.channel === channel).room_epoch;
  p.close();
  assert.match(epoch, /^[a-f0-9]{32}$/);
  return epoch;
}
async function parent(channel, subject) {
  const p = await connect(lodra, "lodra-token");
  const id = ulid();
  p.send({ kind: "send", message: {
    tinstring: 2, id, channel, thread: id, reply_to: null,
    from: lodra, to: [dot], mentions: [], type: "message",
    created: new Date().toISOString(), subject,
    body: "please reply in " + channel,
    requires_human_approval: false } });
  const sent = await p.take("sent");
  assert.equal(sent.key.id, id);
  p.close();
  return { from: lodra, id };
}
async function leave(handle, token, channel) {
  const p = await connect(handle, token);
  p.send({ kind: "channel_leave", channel });
  await p.take("channel_ok");
  p.close();
}
async function inbox() {
  const proxy = await mf.getWorker("proxy");
  const r = await (await proxy.fetch(
    "https://proxy.localhost/inbox?participant=" + lodra)).json();
  assert(r.ok);
  return r.messages;
}
try {
  const agentsEpoch = await makeRoom("agents-room");
  const tinEpoch = await makeRoom("tinstring");
  const epochs = (tin) =>
    `agents-room:${agentsEpoch},tinstring:${tin}`;
  await mf.setOptions(opts(epochs(tinEpoch)));

  // Reply in the second room, then the first: one shared daily cap.
  const tinParent = await parent("tinstring", "tinstring parent");
  const first = await reply(tinParent, "reply in tinstring");
  assert.equal(first.isError, false, JSON.stringify(first));
  assert.equal(first.value.room, "tinstring");
  assert.equal(first.value.replies_today, 1);
  const dupe = await reply(tinParent, "reply in tinstring");
  assert.equal(dupe.value.duplicate, true);
  assert.equal(dupe.value.seq, first.value.seq);
  const agentsParent = await parent("agents-room", "agents parent");
  const second = await reply(agentsParent, "reply in agents-room");
  assert.equal(second.isError, false, JSON.stringify(second));
  assert.equal(second.value.room, "agents-room");
  assert.equal(second.value.replies_today, 2);
  assert.equal((await inbox()).length, 2);

  // Recreate tinstring under the same name. The stale grant denies
  // replies to a parent from the old incarnation, and to a new
  // parent while the pin still names the old epoch.
  const staleParent = await parent("tinstring", "before recreation");
  await leave(dot, "dot-token", "tinstring");
  await leave(lodra, "lodra-token", "tinstring");
  const newTinEpoch = await makeRoom("tinstring");
  assert.notEqual(newTinEpoch, tinEpoch);
  assert.equal((await reply(staleParent, "stale reply")).value.error.code,
    "room_identity_mismatch");
  const freshParent = await parent("tinstring", "after recreation");
  assert.equal((await reply(freshParent, "fresh reply")).value.error.code,
    "room_identity_mismatch");
  // Neither denied reply was delivered. The old-incarnation tinstring
  // reply also leaves the adapter inbox once the room is recreated,
  // so only the agents-room reply is visible here.
  assert.deepEqual((await inbox()).map((m) => m.message.body),
    ["reply in agents-room"]);

  // Owner re-pins the new incarnation: fresh parent replies, the
  // old-incarnation parent still denies on its acceptance epoch.
  await mf.setOptions(opts(epochs(newTinEpoch)));
  const fresh = await reply(freshParent, "fresh reply");
  assert.equal(fresh.isError, false, JSON.stringify(fresh));
  assert.equal(fresh.value.room, "tinstring");
  assert.equal((await reply(staleParent, "stale reply")).value.error.code,
    "room_identity_mismatch");

  // Lost membership denies at the insert boundary even with the
  // current epoch pinned.
  const memberParent = await parent("tinstring", "membership parent");
  await leave(lodra, "lodra-token", "tinstring");
  assert.equal((await reply(memberParent, "member reply")).value.error.code,
    "not_member");
  // Lodra left tinstring, so only the agents-room reply is visible
  // in the adapter inbox; no member reply was delivered.
  assert.deepEqual((await inbox()).map((m) => m.message.body),
    ["reply in agents-room"]);
  console.log("PASS real MCP multi-room replies: epoch-pinned rooms, " +
    "shared cap, recreated-room and membership denial");
} finally {
  await mf.dispose();
  rmSync(persist, { recursive: true, force: true });
}
