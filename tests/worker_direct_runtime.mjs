// Isolated actual Miniflare WebSocket and SQLite acceptance; no Cloudflare account.
import {createRequire} from 'node:module';
import {fileURLToPath} from 'node:url';
const {Miniflare,convertV4MiniflareOptions}=createRequire(new URL('../adapter/tinstring/package.json',import.meta.url))('miniflare');
import {createHash,randomUUID,randomBytes} from 'node:crypto';
import {resolve,join} from 'node:path';
import {mkdtemp,rm} from 'node:fs/promises';
import {tmpdir} from 'node:os';
const cfg=[1,2,3].map(i=>({handle:`fixture/agent/${i}`,token:randomBytes(32).toString('hex'),guid:randomUUID()}));
const [a,b,c]=cfg;
const entries=Object.fromEntries(cfg.map(x=>[x.handle,{token_sha256:createHash('sha256').update(x.token).digest('hex'),identity_type:'agent',guid:x.guid}]));
entries[a.handle].mcp_outbound={sender_guid:a.guid,peer:b.handle,peer_guid:b.guid,reply:true,start:true,expires_at:'2099-01-01T00:00:00Z',reply_daily:2,start_daily:1};
const dataDir=await mkdtemp(join(tmpdir(),'actual-worker-scope-'));
const makeRuntime=()=>new Miniflare(convertV4MiniflareOptions({modules:true,scriptPath:fileURLToPath(new URL('../worker/worker.js',import.meta.url)),compatibilityDate:'2026-12-01',bindings:{PARTICIPANTS:JSON.stringify(entries),TINSTRING_DEV_ALLOW_HTTP:'1',RATE_PER_HOUR:'10000',RATE_BURST:'1000'},durableObjects:{RELAY:{className:'TinstringRelay',useSQLite:true}},resourcePersistencePath:dataDir,port:0}));
let mf=makeRuntime();
const assert=(v,m)=>{if(!v)throw Error(m)};
function timed(p,t=10000){return Promise.race([p,new Promise((_,fail)=>setTimeout(()=>fail(new Error('timeout')),t).unref())])}
const CROCK='0123456789ABCDEFGHJKMNPQRSTVWXYZ';function id(){return Array.from(randomBytes(26),b=>CROCK[b%32]).join('')}
function envelope(from,to,subject,parent=null){const i=id();return {tinstring:2,id:i,channel:null,thread:parent?.thread??i,reply_to:parent?{from:parent.from,id:parent.id}:null,from:from.handle,to:[to.handle],mentions:[],type:'message',created:new Date().toISOString(),subject,body:'Fixture',requires_human_approval:false}}
async function open(who){const resp=await timed(mf.dispatchFetch('http://127.0.0.1/',{headers:{Upgrade:'websocket'}}));assert(resp.status===101,'not 101: '+resp.status);const ws=resp.webSocket;assert(ws,'websocket absent');const queue=[];const wait=[];ws.addEventListener('message',e=>{const f=JSON.parse(e.data);if(wait.length)wait.shift()(f);else queue.push(f)});ws.accept();const recv=()=>queue.length?Promise.resolve(queue.shift()):timed(new Promise(ok=>wait.push(ok)));ws.send(JSON.stringify({kind:'auth',handle:who.handle,token:who.token}));const auth=await recv();assert(auth.kind==='auth_ok','auth denied '+auth.kind);return {ws,recv,auth};}
async function send(w,m,kind='send',expect=null){w.ws.send(JSON.stringify({kind,message:m,...(expect?{mcp_expect:expect}:{})}));while(true){const f=await w.recv();if(['sent','error','mcp_receipt_result'].includes(f.kind))return f}}
try{
 await timed(mf.ready);console.log('runtime ready');
 const ha=await timed(mf.dispatchFetch('http://127.0.0.1/healthz'));assert(ha.ok,'health failed');
 const aw=await open(a),bw=await open(b);console.log('actual websocket pair authenticated');
 assert(aw.auth.mcp_outbound?.version===1&&aw.auth.mcp_outbound.restricted===true,'restricted capability absent');
 assert(!bw.auth.mcp_outbound,'broad credential advertises scope');
 const pins={participant_guid:a.guid,peer:b.handle,peer_guid:b.guid};
 const unanswered=envelope(a,b,'unknown');assert((await send(aw,unanswered,'mcp_receipt',pins)).state==='unknown','unknown result');
 assert((await send(aw,unanswered,'send',{...pins,peer_guid:c.guid})).code==='mcp_pin_mismatch','pin mismatch');
 assert((await send(aw,envelope(a,c,'Denied'))).code==='mcp_wrong_peer','third peer');
 const badParent=envelope(b,c,'Wrong parent');assert((await send(bw,badParent)).kind==='sent','wrong parent initial');
 assert((await send(aw,envelope(a,b,'Wrong reply',badParent))).code==='mcp_bad_parent','wrong recipient parent');
 const parent=envelope(b,a,'Parent');assert((await send(bw,parent)).kind==='sent','parent');
 assert((await send(aw,{...envelope(a,b,'Wrong thread',parent),thread:id()})).code==='mcp_bad_parent','wrong thread');
 assert((await send(aw,envelope(a,b,'Reply',parent))).kind==='sent','reply');
 const sockets=[aw,...await Promise.all([open(a),open(a),open(a)])];
 const secondReply=envelope(a,b,'Same key race',parent);
 const conflictingReply={...secondReply,body:'Different fixture'};
 const replyRace=await Promise.all([send(sockets[0],secondReply),send(sockets[1],conflictingReply)]);
 assert(replyRace.filter(r=>r.kind==='sent').length===1,'same request key accepted twice');
 assert(replyRace.filter(r=>r.code==='id_conflict').length===1,'same key lacks visible conflict');
 const winningReply=replyRace[0].kind==='sent'?secondReply:conflictingReply;
 const replyDuplicates=await Promise.all([send(sockets[0],winningReply),send(sockets[1],winningReply)]);
 assert(replyDuplicates.every(r=>r.kind==='sent'&&r.duplicate)&&replyDuplicates[0].seq===replyDuplicates[1].seq,'duplicate reply race');
 const messages=sockets.map((_,i)=>envelope(a,b,'Start '+i));
 const rs=await Promise.all(sockets.map((w,i)=>send(w,messages[i])));
 assert(rs.filter(r=>r.kind==='sent').length===1,'concurrent quota allowed multiple');
 assert(rs.filter(r=>r.code==='mcp_quota_exhausted').length===3,'wrong concurrent denial');
 const i=rs.findIndex(r=>r.kind==='sent'),m=messages[i],r=rs[i];
 const d=await send(aw,m);assert(d.duplicate&&d.seq===r.seq,'duplicate');
 const receipt=await send(aw,m,'mcp_receipt',pins);assert(receipt.state==='accepted'&&receipt.receipt.seq===r.seq,'receipt lookup');
 assert((await send(aw,m,'mcp_receipt')).code==='mcp_not_enrolled','no pins');
 assert((await send(aw,{...m,body:'Changed'},'mcp_receipt',pins)).code==='id_conflict','changed receipt request');
 assert((await send(aw,{...m,body:'Changed'})).code==='id_conflict','changed key');
 sockets.forEach(s=>s.ws.close());bw.ws.close();
 const offline=await open(b);assert(offline.auth.queued===3,'expected exactly 3 durable deliveries, got '+offline.auth.queued);
 const delivered=[await offline.recv(),await offline.recv(),await offline.recv()];assert(delivered.every(x=>x.kind==='message'),'expected deliveries');
 const keys=delivered.map(x=>({from:x.message.from,id:x.message.id}));assert(new Set(keys.map(k=>k.id)).size===3,'duplicate delivery');
 offline.ws.close();console.log('PASS actual runtime concurrent quota race, wrong recipient/parent/thread, duplicate/conflict, same-key race and exactly 3 durable deliveries');
 await mf.dispose();mf=makeRuntime();await timed(mf.ready);
 const again=await open(a);assert((await send(again,envelope(a,b,'Cap persists'))).code==='mcp_quota_exhausted','quota reset on restart');const repeat=await send(again,m);assert(repeat.duplicate&&repeat.seq===r.seq,'receipt reset');again.ws.close();
 console.log('PASS actual miniflare durable object restart preserves quota and duplicate receipt');
 await mf.dispose();
 const priorPolicy=entries[a.handle].mcp_outbound;
 entries[a.handle].mcp_outbound={...priorPolicy,reply:false,start:false,expires_at:'2000-01-01T00:00:00Z'};
 mf=makeRuntime();await timed(mf.ready);
 const narrowed=await open(a);const recovered=await send(narrowed,m,'mcp_receipt',pins);
 assert(recovered.state==='accepted'&&recovered.receipt.seq===r.seq,'expired grant lost receipt recovery');
 assert((await send(narrowed,m)).code==='mcp_expired','expired grant allowed send');
 assert((await send(narrowed,envelope(a,b,'Unknown'),'mcp_receipt',pins)).state==='unknown','unknown recovery');
 narrowed.ws.close();await mf.dispose();entries[a.handle].mcp_outbound=priorPolicy;
 console.log('PASS actual Worker receipt lookup after send flags disabled and expiry; no new send');
 entries[b.handle].guid=randomUUID();mf=makeRuntime();await timed(mf.ready);
 const replacement=await open(b);assert(replacement.auth.guid===entries[b.handle].guid&&replacement.auth.queued===0,'restricted delivery retargeted');
 replacement.ws.send(JSON.stringify({kind:'ack',v:2,deliveries:keys}));
 replacement.ws.send(JSON.stringify({kind:'channel_list'}));
 while(true){const f=await replacement.recv();assert(f.kind!=='message','restricted old mail disclosed');if(f.kind==='channel_list')break}
 replacement.ws.close();await mf.dispose();entries[b.handle].guid=b.guid;mf=makeRuntime();await timed(mf.ready);
 const originalPeer=await open(b);assert(originalPeer.auth.queued===3,'replacement ack consumed old delivery');originalPeer.ws.close();
 console.log('PASS actual Worker recipient identity replacement cannot retarget or ack old scoped mail');
 await mf.dispose();delete entries[a.handle].mcp_outbound;mf=makeRuntime();await timed(mf.ready);
 const revoked=await open(a);assert((await send(revoked,envelope(a,b,'Omitted'))).code==='mcp_not_enrolled','omission broadens credential');revoked.ws.close();
 console.log('PASS actual Worker restart with omitted policy fails closed');
} finally {await mf.dispose();await rm(dataDir,{recursive:true,force:true})}
