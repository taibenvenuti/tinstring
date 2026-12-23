// Real local relay + resource Worker. No live OAuth or remote data.
import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { Miniflare, convertV4MiniflareOptions } from "miniflare";
import { relayWorker } from "./relay-fixture.mjs";
import { ulid } from "../grant.mjs";

const issuer="https://auth.localhost", resource="https://mcp.localhost/mcp", owner="synthetic-owner";
const dot="owner/dot", lodra="owner/lodra", room="agents-room";
const G1="11111111-1111-4111-8111-111111111111", G2="22222222-2222-4222-8222-222222222222";
const persist=mkdtempSync(join(tmpdir(),"tinstring-start-"));
const baseGrant={OAUTH_ISSUER:issuer,MCP_RESOURCE:resource,OWNER_SUBJECT:owner,FIXTURE_REVISION:"start-check",
  PARTICIPANT_HANDLE:dot,GRANT_PARTICIPANT_GUID:G1,GRANT_COUNTERPARTY_GUID:G2,GRANT_ROOM:room,
  GRANT_COUNTERPARTY:lodra,GRANT_TYPES:"message",GRANT_EXPIRES_AT:"2999-01-01T00:00:00Z",
  GRANT_MAX_REPLIES_PER_DAY:"4",REPLIES_ENABLED:"true"};
const startGrant={STARTS_ENABLED:"true",GRANT_START_ID:"test-grant-v1",GRANT_START_EXPIRES_AT:"2998-01-01T00:00:00Z",
  GRANT_MAX_STARTS_PER_DAY:"2",GRANT_START_COOLDOWN_SECONDS:"60"};
const authorityScript=`import {WorkerEntrypoint} from "cloudflare:workers";
export class Authority extends WorkerEntrypoint { async validateToken(resource,token){
 if(token!=="test-token")return null;return {props:{ownerSubject:"${owner}"},audience:resource,scope:["tinstring:read"],expiresAt:Math.floor(Date.now()/1000)+3600,userId:"${owner}",clientId:"start-check"};}}
export default{fetch:()=>new Response(null,{status:404})};`;
const proxyScript=`import {WorkerEntrypoint} from "cloudflare:workers"; let armed=false;
export class RelayProxy extends WorkerEntrypoint {
 ping(p,e){return this.env.REAL_RELAY.ping(p,e)} inbox(p,e){return this.env.REAL_RELAY.inbox(p,e)} ack(p,d,e){return this.env.REAL_RELAY.ack(p,d,e)} lookup(p,k,e){return this.env.REAL_RELAY.lookup(p,k,e)}
 async send(p,m,e){const r=await this.env.REAL_RELAY.send(p,m,e);if(armed&&r.ok){armed=false;throw new Error("simulated lost start receipt")} return r;}}
export default{async fetch(req,env){const u=new URL(req.url); if(u.pathname==="/arm"){armed=true;return new Response("armed")} if(u.pathname==="/inbox")return Response.json(await env.REAL_RELAY.inbox(u.searchParams.get("participant"))); return new Response(null,{status:404})}};`;
function opts(over={}){
 const relay=relayWorker(), entries=JSON.parse(relay.bindings.PARTICIPANTS);entries[dot].guid=G1;entries[lodra].guid=G2;
 relay.bindings.PARTICIPANTS=JSON.stringify(entries);
 return convertV4MiniflareOptions({resourcePersistencePath:persist,workers:[relay,
  {name:"authority",modules:true,script:authorityScript,compatibilityDate:"2026-12-20",compatibilityFlags:["nodejs_compat"]},
  {name:"proxy",modules:true,script:proxyScript,compatibilityDate:"2026-12-20",compatibilityFlags:["nodejs_compat"],serviceBindings:{REAL_RELAY:{name:"relay",entrypoint:"RelayAdapter"}}},
  {name:"resource",modules:true,scriptPath:".wrangler-bundle/worker.js",compatibilityDate:"2026-12-20",compatibilityFlags:["nodejs_compat"],bindings:{...baseGrant,...over},
   serviceBindings:{OAUTH_AUTHORITY:{name:"authority",entrypoint:"Authority"},RELAY:{name:"proxy",entrypoint:"RelayProxy"}},
   kvNamespaces:["AUDIT_KV"],durableObjects:{REPLY_LEDGER:{className:"ReplyLedger",useSQLite:true}}}
 ]});
}
const mf=new Miniflare(opts());let rpc=0;
async function call(method,params={}){
 const mcp=await mf.getWorker("resource");const r=await mcp.fetch(resource,{method:"POST",headers:{"content-type":"application/json",authorization:"Bearer test-token",accept:"application/json, text/event-stream"},body:JSON.stringify({jsonrpc:"2.0",id:++rpc,method,params})});
 assert.equal(r.status,200,await r.clone().text());const t=await r.text();const lines=t.split("\n").filter(l=>l.startsWith("data:")).map(l=>l.slice(5).trim());return JSON.parse(lines.length?lines.at(-1):t);
}
async function start(args){const r=await call("tools/call",{name:"tinstring_start",arguments:args});const isError=r.error!=null||r.result?.isError===true;let value=r.error;const text=r.result?.content?.[0]?.text;if(text){try{value=JSON.parse(text)}catch(e){if(!isError)throw e;value={error:{code:"schema_validation",detail:text}}}}return {isError,value};}
async function list(){return (await call("tools/list")).result.tools.map(t=>t.name)}
async function connect(handle,token){const relay=await mf.getWorker("relay"),res=await relay.fetch("https://relay.localhost/",{headers:{Upgrade:"websocket"}});assert.equal(res.status,101);const ws=res.webSocket;ws.accept();let frames=[],waiters=[];ws.addEventListener("message",e=>{const f=JSON.parse(e.data);const i=waiters.findIndex(x=>x.kind===f.kind);if(i>=0){const w=waiters.splice(i,1)[0];clearTimeout(w.timer);w.resolve(f)}else frames.push(f)});
 const take=kind=>{const i=frames.findIndex(x=>x.kind===kind);if(i>=0)return Promise.resolve(frames.splice(i,1)[0]);return new Promise((resolve,reject)=>{const waiter={kind,resolve};waiter.timer=setTimeout(()=>reject(new Error("waiting for "+kind)),5000);waiters.push(waiter)})};
 const send=frame=>ws.send(JSON.stringify(frame));send({kind:"auth",handle,token});await take("auth_ok");return {send,take,close:()=>ws.close()};}
async function makeRoom(){const p=await connect(lodra,"lodra-token");p.send({kind:"channel_create",channel:room,members:[dot]});await p.take("channel_ok");p.send({kind:"channel_list"});const epoch=(await p.take("channel_list")).channels.find(c=>c.channel===room).room_epoch;p.close();assert.match(epoch,/^[a-f0-9]{32}$/);return epoch;}
async function inbox(){const proxy=await mf.getWorker("proxy");const r=await (await proxy.fetch("https://proxy.localhost/inbox?participant="+lodra)).json();assert(r.ok);return r.messages;}
const args=(subject,body)=>({request_id:ulid(),subject,body});
try {
 assert.equal((await list()).includes("tinstring_start"),false,"no tool in reply-only deployment");
 const epoch=await makeRoom();
 const grant={...startGrant,GRANT_START_ROOM_EPOCH:epoch};
 await mf.setOptions(opts(grant));
 assert((await list()).includes("tinstring_start"));
 const first=args("review","first request"), [a,parallel]=await Promise.all([start(first),start(first)]);
 assert.equal(a.isError,false,JSON.stringify(a));assert.equal(parallel.isError,false,JSON.stringify(parallel));
 assert.equal(a.value.seq,parallel.value.seq);assert(a.value.duplicate||parallel.value.duplicate);
 assert.equal(a.value.starts_today,1);assert.equal(a.value.thread,a.value.key.id);
 const delivered=(await inbox())[0].message;assert.equal(delivered.thread,a.value.key.id);assert.equal(delivered.reply_to,null);assert.equal(delivered.from,dot);assert.deepEqual(delivered.to,[lodra]);
 const dupe=await start(first);assert.equal(dupe.value.duplicate,true);assert.equal(dupe.value.seq,a.value.seq);assert.equal((await inbox()).length,1);
 assert.equal((await start({...first,body:"changed"})).value.error.code,"id_conflict");
 const second=args("next review","second request");assert.equal((await start(second)).value.error.code,"start_cooldown");
 const invalid=await start({...second,to:["other/agent"]});assert.equal(invalid.isError,true);
 // Isolated fixture varies owner cooldown without changing scope; never a live grant change.
 await mf.setOptions(opts({...grant,GRANT_START_COOLDOWN_SECONDS:"0"}));
 const proxy=await mf.getWorker("proxy");await proxy.fetch("https://proxy.localhost/arm");
 const lost=await start(second);assert.equal(lost.value.error.code,"outcome_unknown");assert.equal((await inbox()).length,2);
 const restored=await start(second);assert.equal(restored.isError,false,JSON.stringify(restored));assert.equal(restored.value.duplicate,true);assert.equal(restored.value.starts_today,2);assert.equal((await inbox()).length,2);
 const third=args("another","third request");assert.equal((await start(third)).value.error.code,"start_daily_limit_exceeded");
 // A revoked grant epoch cannot replay a previously used ID.
 await mf.setOptions(opts({...grant,GRANT_START_ID:"test-grant-v2",GRANT_START_COOLDOWN_SECONDS:"0",GRANT_MAX_STARTS_PER_DAY:"4"}));
 assert.equal((await start({...first})).value.error.code,"id_conflict");
 // Actual same-name room deletion/recreation, while the stale grant is
 // still configured. Pinned old incarnation must be denied at relay send.
 const dw=await connect(dot,"dot-token"),lw=await connect(lodra,"lodra-token");
 dw.send({kind:"channel_leave",channel:room});await dw.take("channel_ok");dw.close();
 lw.send({kind:"channel_leave",channel:room});await lw.take("channel_ok");lw.close();
 const newerEpoch=await makeRoom();assert.notEqual(newerEpoch,epoch);
 const stale=args("stale scope","never delivered");
 assert.equal((await start(stale)).value.error.code,"room_identity_mismatch");
 assert.equal((await inbox()).length,0);
 const renewed={...grant,GRANT_START_ID:"test-grant-v3",GRANT_START_ROOM_EPOCH:newerEpoch,GRANT_START_COOLDOWN_SECONDS:"0",GRANT_MAX_STARTS_PER_DAY:"4"};
 await mf.setOptions(opts(renewed));
 assert.equal((await start(stale)).value.error.code,"id_conflict");
 const fresh=await start(args("after recreation","new legitimate start"));assert.equal(fresh.isError,false,JSON.stringify(fresh));
 assert.equal((await inbox()).length,1);
 const kv=await mf.getKVNamespace("AUDIT_KV","resource");
 const auditRows=await Promise.all((await kv.list({prefix:"audit:"})).keys.map(k=>kv.get(k.name,"json")));
 for(const code of ["sent","start_cooldown","start_daily_limit_exceeded","id_conflict","outcome_unknown","room_identity_mismatch"])
   assert(auditRows.some(r=>r.action==="start"&&r.code===code&&r.grant_id&&r.room_epoch),"missing audit "+code);
 assert(!JSON.stringify(auditRows).includes("new legitimate start"),"no message body stored in audit");
 await mf.setOptions(opts({...grant,GRANT_START_EXPIRES_AT:"2000-01-01T00:00:00Z"}));assert.equal((await start(third)).value.error.code,"grant_expired");
 await mf.setOptions(opts({...grant,STARTS_ENABLED:"false"}));assert.equal((await list()).includes("tinstring_start"),false);
 console.log("PASS real MCP start: hidden default, pinned root, quota/cooldown, immutable ID, lost receipt, epoch/expiry, revocation");
} finally { await mf.dispose();rmSync(persist,{recursive:true,force:true}); }
