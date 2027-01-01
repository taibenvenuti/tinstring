// Real local workerd SQL cursor counters; no deployed resources or credentials.
import assert from 'node:assert/strict';
import { createRequire } from 'node:module';
import { fileURLToPath } from 'node:url';
import { createHash, randomUUID } from 'node:crypto';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
const { Miniflare, convertV4MiniflareOptions } = createRequire(new URL('../adapter/tinstring/package.json', import.meta.url))('miniflare');
const participants = Object.fromEntries([1, 2, 3].map(i => [`fixture/agent/${i}`, {
  token_sha256: createHash('sha256').update('synthetic' + i).digest('hex'), identity_type: 'agent', guid: randomUUID(),
}]));
// Test-only entrypoint: seed synthetic rows and observe the actual adapterInbox
// path. The wrapper only records the real SQL cursor counters, and is never deployed.
const fixture = `
import { TinstringRelay } from '../worker/worker.js';
const a='fixture/agent/1', b='fixture/agent/2', c='fixture/agent/3', day=86400000;
function counted(raw,counters) {
  return {exec(sql,...params){
    const cursor=raw.exec(sql,...params);
    const result={reads:cursor.rowsRead,writes:cursor.rowsWritten}; counters.push(result);
    return {toArray(){const rows=cursor.toArray();result.reads=cursor.rowsRead;result.writes=cursor.rowsWritten;return rows;}};
  }};
}
function readCount(counters){return counters.reduce((sum,c)=>sum+c.reads,0);}
export class Probe extends TinstringRelay {
  initSchema() {
    const raw=this.sql, counters=[];
    this.sql=counted(raw,counters);
    try {super.initSchema();} finally {this.sql=raw;this.schemaReads=readCount(counters);}
  }
  coldStats() {
    const legacy=this.sql.exec('SELECT received_at,typeof(received_at) AS receive_type,sender_guid,sender_guid_verified FROM messages WHERE seq=5999').toArray()[0];
    const ack=this.sql.exec('SELECT acked_at,typeof(acked_at) AS ack_type FROM deliveries WHERE message_seq=5999').toArray()[0];
    return {reads:this.schemaReads,legacy,ack};
  }
  legacy() {
    const received=new Date(Date.now()-day).toISOString(),acked=new Date(Date.now()-day/2).toISOString();
    this.sql.exec('INSERT INTO messages(seq,id,sender,payload,received_at) VALUES(5999,?,?,?,?)','legacy',a,'{}',received);
    this.sql.exec('INSERT INTO deliveries VALUES(5999,?,?)',b,acked);
    return {received:Date.parse(received),acked:Date.parse(acked),guid:this.participants().get(a).guid};
  }
  insert(seq, received, deliveries) {
    this.sql.exec('INSERT INTO messages(seq,id,sender,payload,received_at,sender_guid,sender_guid_verified) VALUES(?,?,?,?,?,?,1)', seq, 'fixture-'+seq,a,'{}',received,this.participants().get(a).guid);
    for (const [recipient,acked] of deliveries) this.sql.exec('INSERT INTO deliveries VALUES(?,?,?)',seq,recipient,acked);
  }
  async measuredInbox() {
    const raw=this.ctx.storage.sql, counters=[];
    this.sql=counted(raw,counters);
    try {
      const result=await this.adapterInbox(b);
      return {ok:result.ok,ids:result.messages?.map(m=>m.seq),reads:readCount(counters),writes:counters.reduce((sum,c)=>sum+c.writes,0)};
    } finally { this.sql=raw; }
  }
  async scale(n) {
    const now=Date.now();
    const prior=this.sql.exec('SELECT COUNT(*) AS n FROM messages WHERE seq>=2').toArray()[0].n;
    if (!prior) this.insert(1,now,[[b,null]]);
    for(let i=prior+2;i<=n+1;i++) this.insert(i,now-60000,[[b,now-30000],[c,now-30000]]);
    return this.measuredInbox();
  }
  async expiry() {
    const now=Date.now(), old=now-31*day, fresh=now-29*day;
    this.insert(6001,old,[]);                         // no deliveries, old acceptance
    this.insert(6002,old,[[b,old],[c,old]]);          // final ack old
    this.insert(6003,old,[[b,old],[c,fresh]]);        // final ack recent
    this.insert(6004,fresh,[[b,old]]);               // legacy ack predates acceptance
    this.insert(6005,old,[[b,null]]);                 // pending TTL expired
    this.insert(6006,fresh,[[b,null],[c,old]]);       // pending delivery survives
    this.insert(6007,fresh,[['fixture/agent/9',null]]); // deprovisioned, body retained
    const result=await this.measuredInbox();
    const state=this.sql.exec('SELECT seq,payload IS NULL AS pruned FROM messages WHERE seq>=6001 AND seq<=6007 ORDER BY seq').toArray();
    const deliveries=this.sql.exec('SELECT message_seq AS seq,recipient FROM deliveries WHERE message_seq>=6001 AND message_seq<=6007 ORDER BY message_seq,recipient').toArray();
    return {result,state,deliveries};
  }
  async batch() {
    const old=Date.now()-31*day;
    for(let i=7001;i<=7502;i++) this.insert(i,old,[]);
    await this.measuredInbox();
    const first=this.sql.exec('SELECT COUNT(*) AS n,MAX(seq) AS last FROM messages WHERE seq>=7001 AND payload IS NULL').toArray()[0];
    await this.measuredInbox();
    const second=this.sql.exec('SELECT COUNT(*) AS n,MAX(seq) AS last FROM messages WHERE seq>=7001 AND payload IS NULL').toArray()[0];
    return {first,second};
  }
}
export default {async fetch(request,env){
  const url=new URL(request.url), stub=env.RELAY.get(env.RELAY.idFromName('read-budget-test'));
  if(url.pathname==='/legacy')return Response.json(await stub.legacy());
  if(url.pathname==='/cold')return Response.json(await stub.coldStats());
  if(url.pathname==='/expiry')return Response.json(await stub.expiry());
  if(url.pathname==='/batch')return Response.json(await stub.batch());
  return Response.json(await stub.scale(Number(url.searchParams.get('n'))));
}};
`;
const root=fileURLToPath(new URL('../',import.meta.url));
const dataDir=await mkdtemp(join(tmpdir(),'tinstring-read-budget-'));
const makeRuntime=()=>new Miniflare(convertV4MiniflareOptions({
  modulesRoot:root, modules:[
    {type:'ESModule',path:fileURLToPath(new URL('./worker_read_budget_fixture.mjs',import.meta.url)),contents:fixture},
    {type:'ESModule',path:fileURLToPath(new URL('../worker/worker.js',import.meta.url))},
  ],compatibilityDate:'2026-12-01',bindings:{PARTICIPANTS:JSON.stringify(participants)},
  durableObjects:{RELAY:{className:'Probe',useSQLite:true}},resourcePersistencePath:dataDir,port:0,
}));
let mf=makeRuntime();
async function request(path) {
  const r=await mf.dispatchFetch('http://127.0.0.1'+path);
  assert.equal(r.status,200); return r.json();
}
try {
  await mf.ready;
  const results=[];
  for(const n of [100,750,5000]) {
    const r=await request('/?n='+n);
    assert.equal(r.ok,true); assert.deepEqual(r.ids,[1]); assert.equal(r.writes,0);
    assert.ok(Number.isInteger(r.reads)&&r.reads>0&&r.reads<100,`idle inbox at ${n} retained messages read ${r.reads} rows`);
    results.push(r.reads);
  }
  assert.ok(Math.max(...results)-Math.min(...results)<=10,'recent acknowledged history increases idle inbox reads');
  console.log('PASS actual runtime idle inbox row reads at 100/750/5000 acknowledged messages:',results.join('/'));
  const legacy=await request('/legacy');
  await mf.dispose(); mf=makeRuntime(); await mf.ready;
  const cold=await request('/cold');
  assert.ok(Number.isInteger(cold.reads)&&cold.reads>0&&cold.reads<1000,`cold schema init scans history: ${cold.reads} rows`);
  assert.deepEqual(cold.legacy,{received_at:legacy.received,receive_type:'integer',sender_guid:legacy.guid,sender_guid_verified:0});
  assert.deepEqual(cold.ack,{acked_at:legacy.acked,ack_type:'integer'});
  console.log('PASS actual runtime cold schema row reads with 5000 retained messages and legacy normalization:',cold.reads);
  const expiry=await request('/expiry');
  assert.equal(expiry.result.ok,true); assert.deepEqual(expiry.result.ids,[1,6006]);
  assert.deepEqual(expiry.state.map(x=>+x.pruned),[1,1,0,1,1,0,0]);
  assert.deepEqual(expiry.deliveries,[{seq:6003,recipient:'fixture/agent/2'},{seq:6003,recipient:'fixture/agent/3'},{seq:6006,recipient:'fixture/agent/2'},{seq:6006,recipient:'fixture/agent/3'}]);
  console.log('PASS actual runtime retention, final ack, pending expiry, deprovision and legacy ack ordering');
  const batch=await request('/batch');
  assert.deepEqual(batch.first,{n:500,last:7500}); assert.deepEqual(batch.second,{n:502,last:7502});
  console.log('PASS actual runtime shared oldest-first 500-row prune batch');
} finally { await mf.dispose(); await rm(dataDir,{recursive:true,force:true}); }
