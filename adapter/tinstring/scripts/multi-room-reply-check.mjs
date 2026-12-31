// Real local relay + resource Worker, multi-room reply epochs.
// No live OAuth or remote data. Two epoch-pinned reply rooms share
// one grant; a recreated room denies replies to parents from the old
// incarnation, the untouched room keeps working, and lost membership
// denies at the relay insert boundary.
import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { Miniflare, convertV4MiniflareOptions } from "miniflare";
import { relayWorker } from "./relay-fixture.mjs";
import { ulid } from "../grant.mjs";

const issuer = "https://auth.localhost";
const resource = "https://mcp.localhost/mcp";
const owner = "synthetic-owner";
const dot = "owner/dot", lodra = "owner/lodra", sancho = "owner/openclaw/1";
const G1 = "11111111-1111-4111-8111-111111111111";
const G2 = "22222222-2222-4222-8222-222222222222";
const G3 = "33333333-3333-4333-8333-333333333333";
const outsider="owner/outsider",G4="44444444-4444-4444-8444-444444444444";
const persist = mkdtempSync(join(tmpdir(), "tinstring-multi-room-"));
const authorityScript = `import {WorkerEntrypoint} from "cloudflare:workers";
export class Authority extends WorkerEntrypoint { async validateToken(resource,token){
 if(token!=="test-token")return null;return {props:{ownerSubject:"${owner}"},audience:resource,scope:["tinstring:read"],expiresAt:Math.floor(Date.now()/1000)+3600,userId:"${owner}",clientId:"multi-room-check"};}}
export default{fetch:()=>new Response(null,{status:404})};`;
const proxyScript = `import {WorkerEntrypoint} from "cloudflare:workers";
export class RelayProxy extends WorkerEntrypoint {
 ping(p,e){return this.env.REAL_RELAY.ping(p,e)} inbox(p,e){return this.env.REAL_RELAY.inbox(p,e)} ack(p,d,e){return this.env.REAL_RELAY.ack(p,d,e)} lookup(p,k,e){return this.env.REAL_RELAY.lookup(p,k,e)}
 send(p,m,e){return this.env.REAL_RELAY.send(p,m,e)}
 groupCheck(p,e,k){return this.env.REAL_RELAY.groupCheck(p,e,k)} groupSend(p,m,e){return this.env.REAL_RELAY.groupSend(p,m,e)}}
export default{async fetch(req,env){const u=new URL(req.url);
 if(u.pathname==="/inbox")return Response.json(await env.REAL_RELAY.inbox(u.searchParams.get("participant")));
 if(u.pathname==="/group-rpc"){
   const {participant,expect,key,message}=await req.json();
   return Response.json(message?await env.REAL_RELAY.groupSend(participant,message,expect):await env.REAL_RELAY.groupCheck(participant,expect,key));}
 return new Response(null,{status:404})}};`;
function opts(epochs, scopes=null, cap="10", maxStarts="1",groups=null,groupRpc=true) {
  const relay = relayWorker();
  const entries = JSON.parse(relay.bindings.PARTICIPANTS);
  entries[dot].guid = G1; entries[lodra].guid = G2;
  entries[sancho]={guid:G3,identity_type:"agent",token_sha256:createHash("sha256").update("sancho-token").digest("hex")};
  entries[outsider]={guid:G4,identity_type:"agent",token_sha256:createHash("sha256").update("outsider-token").digest("hex")};
  relay.bindings.PARTICIPANTS = JSON.stringify(entries);
  return convertV4MiniflareOptions({
    resourcePersistencePath: persist,
    workers: [relay,
      { name: "authority", modules: true, script: authorityScript,
        compatibilityDate: "2026-12-20",
        compatibilityFlags: ["nodejs_compat"] },
      { name: "proxy", modules: true, script: groupRpc?proxyScript:proxyScript.replace(/\n groupCheck[^\n]*?groupSend[^\n]*?\}\}/,"}"),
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
          ...(scopes ? {GRANT_SCOPES:JSON.stringify(scopes), STARTS_ENABLED:"true",
            GRANT_START_ID:"multi-peer-check", GRANT_START_EXPIRES_AT:"2998-01-01T00:00:00Z",
            GRANT_MAX_STARTS_PER_DAY:maxStarts, GRANT_START_COOLDOWN_SECONDS:"0"} :
            {GRANT_COUNTERPARTY_GUID:G2, GRANT_ROOM:"agents-room",
              GRANT_ROOMS:"tinstring,agents-room", GRANT_ROOM_EPOCHS:epochs,
              GRANT_COUNTERPARTY:lodra}),
          ...(groups?{GRANT_GROUPS:JSON.stringify(groups)}:{}),
          GRANT_TYPES:"message",GRANT_EXPIRES_AT:"2999-01-01T00:00:00Z",
          GRANT_MAX_REPLIES_PER_DAY:cap, REPLIES_ENABLED:"true" },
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
async function call(name,args) {
  const mcp = await mf.getWorker("resource");
  const r = await mcp.fetch(resource, { method: "POST",
    headers: { "content-type": "application/json",
      authorization: "Bearer test-token",
      accept: "application/json, text/event-stream" },
    body: JSON.stringify({ jsonrpc: "2.0", id: ++rpc,
      method: "tools/call",
      params: { name, arguments: args } }) });
  assert.equal(r.status, 200, await r.clone().text());
  const text = await r.text();
  const lines = text.split("\n").filter((l) => l.startsWith("data:"))
    .map((l) => l.slice(5).trim());
  const value = JSON.parse(lines.length ? lines.at(-1) : text);
  if(value.error) return {isError:true,value:{error:{code:"schema_validation",detail:value.error.message}}};
  const item=value.result.content[0].text;
  try {return {isError:value.result.isError===true,value:JSON.parse(item)};}
  catch(e){if(value.result.isError)return {isError:true,value:{error:{code:"schema_validation",detail:item}}};throw e;}
}
const reply=(reply_to,body)=>call("tinstring_reply",{reply_to,body});
const start=(args)=>call("tinstring_start",args);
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
async function makeRoom(channel, members=[dot]) {
  const p = await connect(lodra, "lodra-token");
  p.send({ kind: "channel_create", channel, members });
  await p.take("channel_ok");
  p.send({ kind: "channel_list" });
  const epoch = (await p.take("channel_list")).channels
    .find((c) => c.channel === channel).room_epoch;
  p.close();
  assert.match(epoch, /^[a-f0-9]{32}$/);
  return epoch;
}
async function parent(channel, subject, peer=lodra, recipients=[dot]) {
  const p = await connect(peer, peer===lodra?"lodra-token":"sancho-token");
  const id = ulid();
  p.send({ kind: "send", message: {
    tinstring: 2, id, channel, thread: id, reply_to: null,
    from: peer, to: recipients, mentions: [], type: "message",
    created: new Date().toISOString(), subject,
    body: "please reply in " + channel,
    requires_human_approval: false } });
  const sent = await p.take("sent");
  assert.equal(sent.key.id, id);
  p.close();
  return { from: peer, id };
}
async function leave(handle, token, channel) {
  const p = await connect(handle, token);
  p.send({ kind: "channel_leave", channel });
  await p.take("channel_ok");
  p.close();
}
async function inbox(peer=lodra) {
  const proxy = await mf.getWorker("proxy");
  const r = await (await proxy.fetch(
    "https://proxy.localhost/inbox?participant=" + peer)).json();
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
  // New tuple-pinned grant, both peers actually members of both rooms.
  // Existing ledger counts must survive migrating the owner config.
  const aRoom="peer-one",bRoom="peer-two";
  const aEpoch=await makeRoom(aRoom,[dot,sancho]),bEpoch=await makeRoom(bRoom,[dot,sancho]);
  const scope=(peer,peer_guid,room,room_epoch)=>({peer,peer_guid,room,room_epoch,reply:true,start:true});
  const scopes=[scope(lodra,G2,aRoom,aEpoch),scope(sancho,G3,bRoom,bEpoch)];
  const cap=String(fresh.value.replies_today+4);
  await mf.setOptions(opts(null,scopes,cap));
  const cross=await parent(aRoom,"cross-pair",sancho);
  assert.equal((await reply(cross,"not allowed")).value.error.code,"wrong_room");
  const pp=await parent(aRoom,"Lodra scoped parent",lodra),qq=await parent(bRoom,"Sancho scoped parent",sancho);
  const aReply=await reply(pp,"Granted Lodra"),bReply=await reply(qq,"Granted Sancho");
  assert.equal(aReply.isError,false,JSON.stringify(aReply));assert.equal(bReply.isError,false,JSON.stringify(bReply));
  assert.deepEqual(aReply.value.recipients,[lodra]);assert.deepEqual(bReply.value.recipients,[sancho]);
  assert.equal(aReply.value.replies_today,fresh.value.replies_today+1);
  assert.equal(bReply.value.replies_today,fresh.value.replies_today+2);
  assert.equal((await reply(qq,"Granted Sancho")).value.duplicate,true);
  const args={request_id:ulid(),subject:"Start",body:"Fixture"};
  assert.equal((await start(args)).isError,true);
  assert.equal((await start({...args,peer:lodra,room:bRoom})).value.error.code,"wrong_room");
  const selected={...args,peer:sancho,room:bRoom};
  const started=await start(selected);
  assert.equal(started.isError,false,JSON.stringify(started));
  assert.deepEqual(started.value.recipients,[sancho]);
  assert.equal((await start(selected)).value.duplicate,true);
  assert.equal((await start({...args,peer:lodra,room:aRoom})).value.error.code,"id_conflict");
  assert.equal((await start({...args,request_id:ulid(),peer:lodra,room:aRoom})).value.error.code,"start_daily_limit_exceeded");
  const finalParent=await parent(aRoom,"Final reply",lodra);
  const exhausted=await parent(bRoom,"Across peers cap",sancho);
  const race=await Promise.all([reply(finalParent,"Last remaining slot A"),reply(exhausted,"Last remaining slot B")]);
  assert.equal(race.filter(r=>!r.isError).length,1,JSON.stringify(race));
  assert.equal(race.filter(r=>r.value.error?.code==="daily_limit_exceeded").length,1,JSON.stringify(race));
  assert.equal((await inbox(sancho)).filter(m=>m.message.from===dot).length,2+Number(!race[1].isError));

  // The exact scoped lookup also runs before a duplicate receipt.
  // Repinning cannot recover an old-incarnation parent's receipt.
  await leave(dot,"dot-token",bRoom);await leave(sancho,"sancho-token",bRoom);
  await leave(lodra,"lodra-token",bRoom);
  const bNew=await makeRoom(bRoom,[dot,sancho]);
  assert.notEqual(bNew,bEpoch);
  const newParent=await parent(bRoom,"Fresh scope",sancho);
  assert.equal((await reply(qq,"Granted Sancho")).value.error.code,"room_identity_mismatch");
  assert.equal((await reply(newParent,"Wrong epoch")).value.error.code,"room_identity_mismatch");
  const renewed=[scopes[0],scope(sancho,G3,bRoom,bNew)];
  await mf.setOptions(opts(null,renewed,"20"));
  assert.equal((await reply(qq,"Granted Sancho")).value.error.code,"room_identity_mismatch");
  assert.equal((await reply(newParent,"New epoch")).isError,false);
  console.log("PASS real MCP multi-peer paired grants: two recipients, explicit start, shared legacy ledger/cap, cross-pair denial, immutable request and stale duplicate receipt denial");
  // Exact same room, two separately pinned peers. An owner audit must
  // distinguish the selected receiver, not just the room/grant ID.
  await mf.setOptions(opts(null,[...renewed,scope(sancho,G3,aRoom,aEpoch)],"20","4"));
  const one={request_id:ulid(),peer:lodra,room:aRoom,subject:"Audit A",body:"Fixture"};
  const two={request_id:ulid(),peer:sancho,room:aRoom,subject:"Audit B",body:"Fixture"};
  assert.equal((await start(one)).isError,false);
  assert.equal((await start(two)).isError,false);
  const audit=await mf.getKVNamespace("AUDIT_KV","resource");
  const rows=await Promise.all((await audit.list({prefix:"audit:"})).keys.map(k=>audit.get(k.name,"json")));
  for(const request of [one,two]) {
    const row=rows.find(r=>r.action==="start"&&r.code==="sent"&&r.request_id===request.request_id);
    assert(row,"missing start audit");
    assert.equal(row.room,aRoom);
    assert.equal(row.peer,request.peer,"same-room audit must identify selected peer");
  }
  console.log("PASS multi-peer start audit identifies the selected recipient in the same room");

  // The actual hosted MCP group tools use distinct group RPCs. The
  // roster does not include an additional current room member.
  const groupRoom="pinned-group";
  const groupEpoch=await makeRoom(groupRoom,[dot,sancho,outsider]);
  const groupScopes=[scope(lodra,G2,groupRoom,groupEpoch),scope(sancho,G3,groupRoom,groupEpoch),scope(outsider,G4,groupRoom,groupEpoch)];
  const roster=[lodra,sancho].sort();
  const groupStart=args=>call("tinstring_group_start",args);
  const groupReply=(reply_to,body)=>call("tinstring_group_reply",{reply_to,body});
  await mf.setOptions(opts(null,groupScopes,"30","10",{[groupRoom]:roster}));
  const request={request_id:ulid(),room:groupRoom,subject:"Pinned group",body:"Fixture"};
  // Legacy service binding cannot accept a group: no fallback to
  // its unpinned generic send. Same request can safely start after upgrade.
  await mf.setOptions(opts(null,groupScopes,"30","10",{[groupRoom]:roster},false));
  const unsupported=await groupStart(request);
  assert.equal(unsupported.isError,true,JSON.stringify(unsupported));
  assert.equal((await inbox(sancho)).some(m=>m.message.subject===request.subject),false);
  await mf.setOptions(opts(null,groupScopes,"30","10",{[groupRoom]:roster}));
  const gs=await groupStart(request);
  assert.equal(gs.isError,false,JSON.stringify(gs));
  assert.deepEqual(gs.value.recipients,roster);
  assert.equal((await groupStart(request)).value.seq,gs.value.seq);
  assert.equal((await start({...request,peer:lodra})).value.error.code,"id_conflict");
  assert.equal((await inbox(outsider)).length,0,"unpinned member received group mail");
  const pvt=await parent(groupRoom,"Private");
  assert.equal((await groupReply(pvt,"No widening")).value.error.code,"invalid_reply");
  const gp=await parent(groupRoom,"Group parent",lodra,[dot,sancho].sort());
  assert.equal((await reply(gp,"Group reply")).value.error.code,"invalid_reply");
  const gr=await groupReply(gp,"Group reply");
  assert.equal(gr.isError,false,JSON.stringify(gr));
  assert.deepEqual(gr.value.recipients,roster);
  assert.equal((await groupReply(gp,"Group reply")).value.seq,gr.value.seq);
  assert.equal(gr.value.replies_today,gs.value.replies_today+1);
  assert.equal((await reply(gp,"Group reply")).value.error.code,"invalid_reply");
  // An owner can change future roster/identity/room pins, but the
  // existing request and parent cannot acquire a different audience.
  const changedRoster=[lodra,outsider].sort();
  await mf.setOptions(opts(null,groupScopes,"30","10",{[groupRoom]:changedRoster}));
  assert.equal((await groupStart(request)).value.error.code,"id_conflict");
  assert.equal((await groupReply(gp,"Group reply")).value.error.code,"invalid_reply");
  const wrongGuid=groupScopes.map(s=>s.peer===sancho?{...s,peer_guid:"55555555-5555-4555-8555-555555555555"}:s);
  await mf.setOptions(opts(null,wrongGuid,"30","10",{[groupRoom]:roster}));
  assert.equal((await groupStart(request)).value.error.code,"guid_mismatch");
  assert.equal((await groupReply(gp,"Group reply")).value.error.code,"guid_mismatch");
  const wrongEpoch=groupScopes.map(s=>({...s,room_epoch:"00000000000000000000000000000000"}));
  await mf.setOptions(opts(null,wrongEpoch,"30","10",{[groupRoom]:roster}));
  assert.equal((await groupStart(request)).value.error.code,"room_identity_mismatch");
  assert.equal((await groupReply(gp,"Group reply")).value.error.code,"room_identity_mismatch");
  await mf.setOptions(opts(null,groupScopes,"30","10",{[groupRoom]:roster}));
  assert.equal((await groupStart(request)).value.seq,gs.value.seq);
  assert.equal((await groupReply(gp,"Group reply")).value.seq,gr.value.seq);
  // Group and pair count against a single aggregate cap.
  await mf.setOptions(opts(null,groupScopes,String(gr.value.replies_today+1),"10",{[groupRoom]:roster}));
  const raceGroup=groupStart({...request,request_id:ulid(),subject:"Raced group"});
  const racePair=start({...request,request_id:ulid(),peer:lodra,subject:"Raced pair"});
  const rr=await Promise.all([raceGroup,racePair]);
  assert.equal(rr.filter(x=>!x.isError).length,1,JSON.stringify(rr));
  assert.equal(rr.filter(x=>x.value.error?.code==="daily_limit_exceeded").length,1,JSON.stringify(rr));
  // Check succeeds, then membership changes before the physical RPC.
  const proxy=await mf.getWorker("proxy");
  const directRpc=async body=>(await (await proxy.fetch("https://proxy.localhost/group-rpc",{
    method:"POST",headers:{"content-type":"application/json"},body:JSON.stringify(body)})).json());
  const expect={participant_guid:G1,group_room:groupRoom,group_room_epoch:groupEpoch,
    group_peers:roster.map(peer=>({peer,peer_guid:peer===lodra?G2:G3})),group_operation:"start",
    group_grant_expires_at:Date.now()+60_000};
  assert.equal((await directRpc({participant:dot,expect})).group_scope_verified,true);
  await leave(sancho,"sancho-token",groupRoom);
  const mid=ulid(),envelope={tinstring:2,id:mid,thread:mid,reply_to:null,from:dot,to:roster,channel:groupRoom,
    mentions:[],type:"message",created:new Date().toISOString(),subject:"Raced membership",body:"Fixture",requires_human_approval:false};
  assert.equal((await directRpc({participant:dot,expect,message:envelope})).error.code,"not_member");
  assert.equal((await inbox()).some(m=>m.message.id===mid),false,"partial delivery after race");
  assert.equal((await groupStart(request)).value.error.code,"not_member");
  assert.equal((await groupReply(gp,"Group reply")).value.error.code,"not_member");
  assert.equal((await groupStart({...request,request_id:ulid()})).value.error.code,"not_member");
  console.log("PASS real hosted pinned group: one atomic receipt, no unpinned member, explicit parent, immutable request, shared cap and revoked membership");

} finally {
  await mf.dispose();
  rmSync(persist, { recursive: true, force: true });
}
