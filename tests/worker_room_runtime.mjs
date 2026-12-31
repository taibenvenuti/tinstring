// Isolated actual Miniflare WebSocket and SQLite acceptance; no Cloudflare account.
import {createRequire} from 'node:module';
import {fileURLToPath} from 'node:url';
const {Miniflare,convertV4MiniflareOptions}=createRequire(new URL('../adapter/tinstring/package.json',import.meta.url))('miniflare');
import {createHash,randomUUID,randomBytes} from 'node:crypto';
import {spawn} from 'node:child_process';
import {resolve,join} from 'node:path';
import {mkdtemp,rm} from 'node:fs/promises';
import {tmpdir} from 'node:os';
const cfg=[1,2,3].map(i=>({handle:`fixture/agent/${i}`,token:randomBytes(32).toString('hex'),guid:randomUUID()}));
const [a,b,c]=cfg;
const entries=Object.fromEntries(cfg.map(x=>[x.handle,{token_sha256:createHash('sha256').update(x.token).digest('hex'),identity_type:'agent',guid:x.guid}]));
const dataDir=await mkdtemp(join(tmpdir(),'actual-worker-scope-'));
const makeRuntime=(persistence=dataDir,overrides={})=>new Miniflare(convertV4MiniflareOptions({modules:true,scriptPath:fileURLToPath(new URL('../worker/worker.js',import.meta.url)),compatibilityDate:'2026-12-01',bindings:{PARTICIPANTS:JSON.stringify(entries),TINSTRING_DEV_ALLOW_HTTP:'1',RATE_PER_HOUR:'10000',RATE_BURST:'1000',...overrides},durableObjects:{RELAY:{className:'TinstringRelay',useSQLite:true}},resourcePersistencePath:persistence,port:0}));
let mf=makeRuntime();
const assert=(v,m)=>{if(!v)throw Error(m)};
function timed(p,t=10000){return Promise.race([p,new Promise((_,fail)=>setTimeout(()=>fail(new Error('timeout')),t).unref())])}
const CROCK='0123456789ABCDEFGHJKMNPQRSTVWXYZ';function id(){return Array.from(randomBytes(26),b=>CROCK[b%32]).join('')}
function envelope(from,to,subject,parent=null){const i=id();return {tinstring:2,id:i,channel:null,thread:parent?.thread??i,reply_to:parent?{from:parent.from,id:parent.id}:null,from:from.handle,to:[to.handle],mentions:[],type:'message',created:new Date().toISOString(),subject,body:'Fixture',requires_human_approval:false}}
async function open(who){const resp=await timed(mf.dispatchFetch('http://127.0.0.1/',{headers:{Upgrade:'websocket'}}));assert(resp.status===101,'not 101: '+resp.status);const ws=resp.webSocket;assert(ws,'websocket absent');const queue=[];const wait=[];ws.addEventListener('message',e=>{const f=JSON.parse(e.data);if(wait.length)wait.shift()(f);else queue.push(f)});ws.accept();const recv=()=>queue.length?Promise.resolve(queue.shift()):timed(new Promise(ok=>wait.push(ok)));ws.send(JSON.stringify({kind:'auth',handle:who.handle,token:who.token}));const auth=await recv();assert(auth.kind==='auth_ok','auth denied '+auth.kind);return {ws,recv,auth};}
async function send(w,m,kind='send',expect=null){w.ws.send(JSON.stringify({kind,message:m,...(expect?{mcp_expect:expect}:{})}));while(true){const f=await w.recv();if(['sent','error','mcp_receipt_result'].includes(f.kind))return f}}

const room='epoch-fixture';
async function roomOp(w,kind,fields={}){
 w.ws.send(JSON.stringify({kind,channel:room,...fields}));
 while(true){const f=await w.recv();if(['channel_ok','channel_list','error'].includes(f.kind))return f;}
}
try{
 await timed(mf.ready);
 let aw=await open(a),bw=await open(b),cw=await open(c);
 assert((await roomOp(cw,'channel_create',{members:[a.handle,b.handle]})).kind==='channel_ok','create');
 const list=(await roomOp(aw,'channel_list')).channels;
 const first=list.find(x=>x.channel===room).room_epoch;
 const old={...envelope(b,a,'Old parent'),channel:room};
 assert((await send(bw,old)).kind==='sent','old accepted');
 while(true){const f=await aw.recv();if(f.kind==='message'&&f.message.id===old.id)break}
 aw.ws.send(JSON.stringify({kind:'ack',v:2,deliveries:[{from:b.handle,id:old.id}]}));
 await roomOp(aw,'channel_list');
 assert((await roomOp(cw,'channel_remove',{handle:a.handle})).kind==='channel_ok','remove A');
 assert((await roomOp(cw,'channel_remove',{handle:b.handle})).kind==='channel_ok','remove B');
 assert((await roomOp(cw,'channel_leave')).kind==='channel_ok','delete');
 assert((await roomOp(cw,'channel_create',{members:[a.handle,b.handle]})).kind==='channel_ok','recreate');
 const second=(await roomOp(aw,'channel_list')).channels.find(x=>x.channel===room).room_epoch;
 assert(first!==second&&first.length===32&&second.length===32,'room epoch failed');
 const reply={...envelope(a,b,'Legacy reply',old),channel:room};
 assert((await send(aw,reply)).kind==='sent','broad legacy reply denied');
 [aw,bw,cw].forEach(w=>w.ws.close());await mf.dispose();
 const grant={sender_guid:a.guid,peer:b.handle,peer_guid:b.guid,reply:true,start:true,expires_at:'2099-01-01T00:00:00Z',reply_daily:2,start_daily:1,room,room_epoch:second};
 entries[a.handle].mcp_outbound=grant;
 mf=makeRuntime();await timed(mf.ready);
 aw=await open(a);bw=await open(b);cw=await open(c);
 assert(aw.auth.mcp_outbound?.version===2&&aw.auth.mcp_outbound.restricted,'room capability marker');
 const p={participant_guid:a.guid,peer:b.handle,peer_guid:b.guid,room,room_epoch:second};
 assert((await send(aw,{...envelope(a,b,'Old parent reply',old),channel:room})).code==='mcp_bad_parent','old parent eligible');
 assert((await send(aw,envelope(a,b,'Restricted direct'))).code==='mcp_scope_denied','room grant allowed direct');
 assert((await send(aw,{...envelope(a,c,'Third peer'),channel:room})).code==='mcp_wrong_peer','third peer accepted');
 const parent={...envelope(b,a,'Current parent'),channel:room};
 assert((await send(bw,parent)).kind==='sent','current parent');
 const scopedReply={...envelope(a,b,'Reply',parent),channel:room};
 assert((await send(aw,scopedReply,'send',p)).kind==='sent','room reply denied');
 const start={...envelope(a,b,'Start room'),channel:room};
 const sent=await send(aw,start,'send',p);
 assert(sent.kind==='sent','room start denied');
 assert((await send(aw,start,'send',p)).duplicate,'duplicate not exact');
 assert((await send(aw,start,'mcp_receipt',p)).receipt.seq===sent.seq,'receipt unavailable');
 assert((await send(aw,{...envelope(a,b,'Quota exhausted'),channel:room},'send',p)).code==='mcp_quota_exhausted','start cap ignored');
 // Ack current message before room destruction; retained proof must not
 // authorize any new same-name room even with matching GUIDs.
 bw.ws.send(JSON.stringify({kind:'ack',v:2,deliveries:[{from:a.handle,id:start.id},{from:a.handle,id:scopedReply.id}]}));
 await roomOp(bw,'channel_list');
 assert((await roomOp(cw,'channel_remove',{handle:a.handle})).kind==='channel_ok','remove A');
 assert((await roomOp(cw,'channel_remove',{handle:b.handle})).kind==='channel_ok','remove B');
 assert((await roomOp(cw,'channel_leave')).kind==='channel_ok','delete again');
 assert((await roomOp(cw,'channel_create',{members:[a.handle,b.handle]})).kind==='channel_ok','recreate again');
 const third=(await roomOp(aw,'channel_list')).channels.find(x=>x.channel===room).room_epoch;
 assert(third!==second,'same epoch after recreation');
 assert((await send(aw,{...envelope(a,b,'Stale grant'),channel:room})).code==='mcp_room_mismatch','old scope accepted');
 assert((await send(aw,start,'mcp_receipt',p)).code==='mcp_room_mismatch','old receipt with stale epoch');
 [aw,bw,cw].forEach(w=>w.ws.close());await mf.dispose();
 entries[a.handle].mcp_outbound={...grant,room_epoch:third};
 mf=makeRuntime();await timed(mf.ready);
 aw=await open(a);bw=await open(b);cw=await open(c);
 const p2={...p,room_epoch:third};
 assert((await send(aw,start,'mcp_receipt',p2)).code==='mcp_room_mismatch','repin recovered old receipt');
 assert((await send(aw,start,'send',p2)).code==='mcp_room_mismatch','repin duplicate old receipt');
 assert((await send(aw,{...envelope(a,b,'Old parent reply after repin',parent),channel:room})).code==='mcp_bad_parent','repin old parent accepted');
 const newParent={...envelope(b,a,'Fresh room parent'),channel:room};
 assert((await send(bw,newParent)).kind==='sent','fresh parent');
 assert((await send(aw,{...envelope(a,b,'Fresh room reply',newParent),channel:room},'send',p2)).kind==='sent','fresh room reply denied');
 assert((await roomOp(cw,'channel_remove',{handle:b.handle})).kind==='channel_ok','remove member');
 assert((await send(aw,{...envelope(a,b,'Removed'),channel:room},'send',p2)).code==='not_member','removed peer accepted');
 [aw,bw,cw].forEach(w=>w.ws.close());
 console.log('PASS actual Worker scoped room start/reply, direct/third-peer denial, exact receipt and cap, recreate/repin denies old receipt and parent, current fresh parent succeeds, member removal denies');
 // Actual Worker + persistent DO, with primary secret kept unchanged.
 await mf.dispose();
 const addData=await mkdtemp(join(tmpdir(),'actual-worker-additive-'));
 try {
   const identity=x=>({token_sha256:createHash('sha256').update(x.token).digest('hex'),
     identity_type:'agent',guid:x.guid});
   const primary=JSON.stringify({[a.handle]:identity(a),[b.handle]:identity(b)});
   const extra=JSON.stringify({[c.handle]:identity(c)});
   const runtime=(additional)=>makeRuntime(addData,{PARTICIPANTS:primary,
     ...(additional===undefined?{}:{PARTICIPANTS_ADDITIONAL:additional})});
   mf=runtime();await timed(mf.ready);
   aw=await open(a);bw=await open(b);
   assert((await roomOp(aw,'channel_create',{members:[b.handle]})).kind==='channel_ok','additive room create');
   const epoch=(await roomOp(aw,'channel_list')).channels.find(x=>x.channel===room).room_epoch;
   const before={...envelope(a,b,'Primary queue'),channel:room};
   assert((await send(aw,before)).kind==='sent','primary queue accepted');
   aw.ws.close();bw.ws.close();await mf.dispose();
   mf=runtime(extra);await timed(mf.ready);
   aw=await open(a);bw=await open(b);cw=await open(c);
   assert((await roomOp(cw,'channel_list')).channels.length===0,'enrollment granted membership');
   assert((await send(cw,envelope(c,a,'Unapproved send'))).code==='mcp_not_enrolled','new credential sent without grant');
   assert((await roomOp(aw,'channel_invite',{handle:c.handle})).kind==='channel_ok','authorized admin invite');
   const queued={...envelope(a,c,'Supplemental queue'),channel:room};
   const receipt=await send(aw,queued);
   assert(receipt.kind==='sent','supplemental queue accepted');
   aw.ws.close();bw.ws.close();cw.ws.close();await mf.dispose();
   // An attempted override denies the whole supplementary map, but
   // neither original room membership nor the pending message is removed.
   mf=runtime(JSON.stringify({[c.handle]:{...identity(c),token_sha256:identity(a).token_sha256}}));
   await timed(mf.ready);aw=await open(a);bw=await open(b);
   const still=(await roomOp(aw,'channel_list')).channels.find(x=>x.channel===room);
   assert(still.room_epoch===epoch&&still.members.length===3,'invalid addition changed room');
   assert((await roomOp(aw,'channel_invite',{handle:c.handle})).code==='unknown_handle','colliding addition enrolled');
   aw.ws.close();bw.ws.close();await mf.dispose();
   mf=runtime(extra);await timed(mf.ready);
   aw=await open(a);bw=await open(b);cw=await open(c);
   while(true){const f=await bw.recv();if(f.kind==='message'&&f.message.id===before.id)break}
   while(true){const f=await cw.recv();if(f.kind==='message'&&f.message.id===queued.id)break}
   cw.ws.send(JSON.stringify({kind:'ack',v:2,deliveries:[{from:a.handle,id:queued.id}]}));
   assert((await roomOp(cw,'channel_list')).channels.find(x=>x.channel===room).room_epoch===epoch,'additional room epoch changed');
   assert((await send(aw,queued)).duplicate,'additional duplicate receipt not preserved');
   aw.ws.close();bw.ws.close();cw.ws.close();
   console.log('PASS actual Worker additive secret: primary identity/queue survives; receive-only, authorized invite, collision denial, restart recovery and duplicate receipt');
 }finally{await mf.dispose();await rm(addData,{recursive:true,force:true})}
 // Version 3 through the actual Worker websocket + persistent SQLite.
 const multiData=await mkdtemp(join(tmpdir(),'actual-worker-multi-peer-'));
 try{
   const primary=Object.fromEntries(cfg.map(x=>[x.handle,{token_sha256:createHash('sha256').update(x.token).digest('hex'),
     identity_type:'agent',guid:x.guid}]));
   const runtime=()=>makeRuntime(multiData,{PARTICIPANTS:JSON.stringify(primary)});
   mf=runtime();await timed(mf.ready);
   aw=await open(a);bw=await open(b);cw=await open(c);
   const one='multi-one',two='multi-two';
   for(const channel of [one,two])
     assert((await roomOp(cw,'channel_create',{channel,members:[a.handle,b.handle]})).kind==='channel_ok','create v3 rooms');
   const snap=(await roomOp(aw,'channel_list')).channels;
   const epoch=channel=>snap.find(x=>x.channel===channel).room_epoch;
   const scope=(peer,channel)=>({peer:peer.handle,peer_guid:peer.guid,room:channel,room_epoch:epoch(channel),reply:true,start:true});
   const sb=scope(b,one),sc=scope(c,two);
   const fixed={sender_guid:a.guid,expires_at:'2099-01-01T00:00:00Z',reply_daily:3,start_daily:2};
   primary[a.handle].mcp_outbound={...fixed,...sb};
   [aw,bw,cw].forEach(w=>w.ws.close());await mf.dispose();
   mf=runtime();await timed(mf.ready);aw=await open(a);bw=await open(b);cw=await open(c);
   const legacy={...envelope(a,b,'Legacy grant start'),channel:one};
   assert((await send(aw,legacy)).kind==='sent','legacy accepted before migration');
   [aw,bw,cw].forEach(w=>w.ws.close());await mf.dispose();
   primary[a.handle].mcp_outbound={...fixed,scopes:[sb,sc],total_daily:3};
   mf=runtime();await timed(mf.ready);aw=await open(a);bw=await open(b);cw=await open(c);
   assert(aw.auth.mcp_outbound?.version===3&&aw.auth.mcp_outbound.restricted,'v3 marker missing');
   assert((await send(aw,{...envelope(a,b,'Cross tuple'),channel:two})).code==='mcp_scope_denied','pair cross product');
   assert((await send(aw,{...envelope(a,c,'Cross tuple'),channel:one})).code==='mcp_scope_denied','other pair cross product');
   const p={...envelope(c,a,'C parent'),channel:two};
   assert((await send(cw,p)).kind==='sent','parent');
   assert((await send(aw,{...envelope(a,c,'C reply',p),channel:two})).kind==='sent','v3 reply');
   const next={...envelope(a,c,'C start'),channel:two};
   const receipt=await send(aw,next);
   assert(receipt.kind==='sent','v3 start');
   assert((await send(aw,{...envelope(a,b,'Exhausted start'),channel:one})).code==='mcp_quota_exhausted','legacy count not carried');
   const bp={...envelope(b,a,'B parent'),channel:one};
   assert((await send(bw,bp)).kind==='sent','B parent');
   assert((await send(aw,{...envelope(a,b,'Aggregate exhausted',bp),channel:one})).code==='mcp_quota_exhausted','shared quota not enforced');
   [aw,bw,cw].forEach(w=>w.ws.close());await mf.dispose();
   mf=runtime();await timed(mf.ready);aw=await open(a);
   const pin={participant_guid:a.guid,peer:c.handle,peer_guid:c.guid,room:two,room_epoch:epoch(two)};
   const dup=await send(aw,next,'mcp_receipt',pin);
   assert(dup.receipt?.seq===receipt.seq&&dup.receipt.duplicate===true,'v3 receipt not durable');
   assert((await send(aw,{...envelope(a,b,'Still exhausted'),channel:one})).code==='mcp_quota_exhausted','restart reset cap');
   aw.ws.close();await mf.dispose();
   primary[a.handle].mcp_outbound={...fixed,start_daily:4,scopes:[sb,sc],total_daily:4};
   mf=runtime();await timed(mf.ready);
   const other=(await open(a));aw=await open(a);
   const raced=await Promise.all([
     send(aw,{...envelope(a,b,'One remaining slot B'),channel:one}),
     send(other,{...envelope(a,c,'One remaining slot C'),channel:two})
   ]);
   assert(raced.filter(r=>r.kind==='sent').length===1&&raced.filter(r=>r.code==='mcp_quota_exhausted').length===1,
     'cross-peer concurrent total cap not atomic');
   aw.ws.close();other.ws.close();
   console.log('PASS actual Worker v3 multi-peer exact pairs, legacy budget carryover, reply/start aggregate, restart receipt and concurrent cross-peer cap');
 }finally{await mf.dispose();await rm(multiData,{recursive:true,force:true})}
 // Version 4 exact group roster, including an independently enrolled room member
 // who must never receive group mail absent an owner pin.
 const groupData=await mkdtemp(join(tmpdir(),'actual-worker-pinned-group-'));
 try {
   const admin={handle:'fixture/agent/admin',token:randomBytes(32).toString('hex'),guid:randomUUID()};
   const primary=Object.fromEntries([...cfg,admin].map(x=>[x.handle,{token_sha256:createHash('sha256').update(x.token).digest('hex'),
     identity_type:'agent',guid:x.guid}]));
   const runtime=()=>makeRuntime(groupData,{PARTICIPANTS:JSON.stringify(primary)});
   mf=runtime();await timed(mf.ready);
   let dw=await open(admin);aw=await open(a);
   assert((await roomOp(dw,'channel_create',{members:[a.handle,b.handle,c.handle]})).kind==='channel_ok','group room create');
   const epoch=(await roomOp(aw,'channel_list')).channels.find(x=>x.channel===room).room_epoch;
   [aw,dw].forEach(w=>w.ws.close());await mf.dispose();
   const group=(owner,peers)=>({sender_guid:owner.guid,expires_at:'2099-01-01T00:00:00Z',reply_daily:2,start_daily:2,total_daily:2,
     scopes:peers.map(p=>({peer:p.handle,peer_guid:p.guid,room,room_epoch:epoch,reply:true,start:true})),
     groups:{[room]:peers.map(p=>p.handle).sort()}});
   primary[a.handle].mcp_outbound=group(a,[b,c]);
   primary[b.handle].mcp_outbound=group(b,[a,c]);
   mf=runtime();await timed(mf.ready);
   [aw,bw,cw,dw]=await Promise.all([a,b,c,admin].map(open));
   const roster=primary[a.handle].mcp_outbound.groups[room];
   const start={...envelope(a,b,'One group message'),channel:room,to:roster};
   const pin={participant_guid:a.guid,room,room_epoch:epoch,peers:[b,c].map(p=>({peer:p.handle,peer_guid:p.guid}))};
   assert(aw.auth.mcp_outbound?.version===4,'group capability marker');
   assert((await send(aw,{...start,to:['all']})).code==='mcp_wrong_peer','dynamic all accepted');
   assert((await send(aw,{...start,to:[...roster,admin.handle].sort()})).code==='mcp_scope_denied','unpinned room member accepted');
   assert((await send(aw,start,'send',{...pin,peers:[pin.peers[0]]})).code==='mcp_pin_mismatch','partial pins accepted');
   const accepted=await send(aw,start,'send',pin);
   assert(accepted.kind==='sent'&&JSON.stringify(accepted.recipients)===JSON.stringify(roster),'atomic group acceptance');
   assert((await send(aw,start,'mcp_receipt',pin)).receipt.seq===accepted.seq,'group receipt');
   assert((await send(aw,{...start,to:[b.handle]})).code==='id_conflict','changed recipient set reused ID');
   [aw,bw,cw,dw].forEach(w=>w.ws.close());await mf.dispose();
   mf=runtime();await timed(mf.ready);
   [aw,bw,cw,dw]=await Promise.all([a,b,c,admin].map(open));
   const replay=await send(aw,start,'mcp_receipt',pin);
   assert(replay.receipt.seq===accepted.seq&&replay.receipt.duplicate===true,'group receipt lost at restart');
   const reply={...envelope(b,a,'Group reply',start),channel:room,to:[a.handle,c.handle].sort()};
   assert((await send(bw,reply)).kind==='sent','group parent reply');
   const privateParent={...envelope(c,a,'Private'),channel:room};
   assert((await send(cw,privateParent)).kind==='sent','private parent');
   assert((await send(aw,{...envelope(a,c,'Widen private',privateParent),channel:room,to:roster})).code==='mcp_bad_parent','private parent widening');
   assert((await roomOp(dw,'channel_remove',{handle:c.handle})).kind==='channel_ok','remove one group member');
   const next={...envelope(a,b,'Partial prohibited'),channel:room,to:roster};
   assert((await send(aw,next)).code==='not_member','partial send after removed member');
   assert((await send(aw,start,'mcp_receipt',pin)).code==='not_member','stale group receipt accepted');
   assert((await send(aw,{...envelope(a,b,'One slot after denied group'),channel:room})).kind==='sent','denied group charged quota');
   assert((await send(aw,{...envelope(a,b,'Quota exhausted'),channel:room})).code==='mcp_quota_exhausted','group and pair quota not shared');
   [aw,bw,cw,dw].forEach(w=>w.ws.close());
   console.log('PASS actual Worker pinned group one receipt, explicit roster, shared cap, parent provenance and no partial delivery');
 }finally{await mf.dispose();await rm(groupData,{recursive:true,force:true})}
 // Independent fresh fixture for actual SDK stdio transport, not reused
 // room data or credentials. The environment selects the configured test Python.
 if (process.env.TINSTRING_TEST_PYTHON) {
   await mf.dispose();
   const sdkData=await mkdtemp(join(tmpdir(),'actual-worker-room-sdk-'));
   try {
     for (const x of cfg) {
       x.token=randomBytes(32).toString('hex');x.guid=randomUUID();
       entries[x.handle]={token_sha256:createHash('sha256').update(x.token).digest('hex'),identity_type:'agent',guid:x.guid};
     }
     mf=makeRuntime(sdkData);await timed(mf.ready);
     cw=await open(c);
     assert((await roomOp(cw,'channel_create',{members:[a.handle,b.handle]})).kind==='channel_ok','sdk create');
     aw=await open(a);const sdkEpoch=aw.auth.snapshot.channels.find(x=>x.channel===room).room_epoch;
     aw.ws.close();cw.ws.close();await mf.dispose();
     function scope(x,y,reply,start) {
       return {sender_guid:x.guid,peer:y.handle,peer_guid:y.guid,reply,start,
          expires_at:'2099-01-01T00:00:00Z',reply_daily:1,start_daily:1,room,room_epoch:sdkEpoch};
     }
     entries[a.handle].mcp_outbound=scope(a,b,false,true);
     entries[b.handle].mcp_outbound=scope(b,a,true,false);
     mf=makeRuntime(sdkData);
     const url=await timed(mf.ready);
     const relay_url=url.toString().replace(/^http/,'ws');
     function local(x,y,reply,start){return {handle:x.handle,token:x.token,expected_guid:x.guid,relay_url,
       outbound:{peer:y.handle,peer_guid:y.guid,reply,start,room,room_epoch:sdkEpoch}}}
     const child=spawn(process.env.TINSTRING_TEST_PYTHON,[fileURLToPath(new URL('./test_local_mcp_worker_room.py',import.meta.url))],
         {stdio:['pipe','inherit','inherit']});
     child.stdin.end(JSON.stringify([local(a,b,false,true),local(b,a,true,false)]));
     const code=await new Promise((ok,fail)=>{
       // Several explicit transport closes may use the SDK's default
       // WebSocket close deadline; keep the entire fixture bounded.
       const timer=setTimeout(()=>{child.kill();fail(Error('SDK child timeout'))},120000);
       child.on('error',e=>{clearTimeout(timer);fail(e)});
       child.on('exit',c=>{clearTimeout(timer);ok(c)});
     });
     assert(code===0,'SDK child failed');
   }finally{await mf.dispose();await rm(sdkData,{recursive:true,force:true})}
 }
}finally{await mf.dispose();await rm(dataDir,{recursive:true,force:true})}
