import assert from "node:assert/strict";
import { test } from "node:test";
import { DatabaseSync } from "node:sqlite";
import { OAuthKV, initOAuthState, tokenHash, sealReceipt, openReceipt, importLegacyClients } from "./oauth-state.mjs";

function harness(t) {
  const db=new DatabaseSync(":memory:");
  t.after(()=>db.close());
  let fault=null;
  const storage={
    sql:{exec(query,...params) {
      if(fault?.(query,params)) throw new Error("synthetic transaction failure");
      if(/^\s*SELECT/i.test(query)) return {toArray:()=>db.prepare(query).all(...params)};
      db.prepare(query).run(...params);
      return {toArray:()=>[]};
    }},
    transactionSync(fn) {
      db.exec("BEGIN IMMEDIATE");
      try { const result=fn(); db.exec("COMMIT"); return result; }
      catch(error) { db.exec("ROLLBACK"); throw error; }
    },
  };
  initOAuthState(storage);
  return {storage,failWhen(fn){fault=fn;}};
}
const secretA="fixture:grant:"+"Q".repeat(43);
const secretB="fixture:grant:"+"W".repeat(43);
const grantKey="grant:fixture:grant";

test("staged OAuth writes and metadata are isolated until committed",async t=>{
  const {storage}=harness(t);
  const a=new OAuthKV(storage);
  await a.put("client:1",JSON.stringify({active:true}),{metadata:{owner:"synthetic"}});
  assert.equal(await new OAuthKV(storage).get("client:1"),null);
  assert.deepEqual(await a.get("client:1","json"),{active:true});
  a.commit();
  const b=new OAuthKV(storage);
  assert.deepEqual(await b.get("client:1",{type:"json"}),{active:true});
  assert.deepEqual((await b.list({prefix:"client:"})).keys[0].metadata,{owner:"synthetic"});
  await b.delete("client:1");
  assert.equal(await b.get("client:1"),null);
  assert.ok(await new OAuthKV(storage).get("client:1"));
  b.commit();
  assert.equal(await new OAuthKV(storage).get("client:1"),null);
});

test("receipt persistence is encrypted and authenticated to input and metadata",async t=>{
  const {storage}=harness(t);
  const input=await tokenHash(secretA), successor=await tokenHash(secretB);
  const data={refresh_token:secretB,access_token:"synthetic-access-secret",scope:"tinstring:read"};
  const r=await sealReceipt(secretA,{input,grant_key:grantKey,successor,expires:Math.floor(Date.now()/1000)+120},data);
  assert.ok(!JSON.stringify(r).includes(secretA)&&!JSON.stringify(r).includes(secretB)&&!JSON.stringify(r).includes(data.access_token));
  new OAuthKV(storage).commit(r);
  const stored=new OAuthKV(storage).receipt(input);
  const recovered=await openReceipt(secretA,stored);
  assert.ok(recovered.refresh_token===secretB&&recovered.access_token===data.access_token);
  await assert.rejects(openReceipt(secretB,stored));
  await assert.rejects(openReceipt(secretA,{...stored,grant_key:"grant:other:grant"}));
});

test("failure inserting receipt rolls back both grant and access record",async t=>{
  const {storage,failWhen}=harness(t);
  const input=await tokenHash(secretA), successor=await tokenHash(secretB);
  const old=new OAuthKV(storage);
  await old.put(grantKey,JSON.stringify({refreshTokenId:input}));
  old.commit();
  const pending=new OAuthKV(storage);
  await pending.put(grantKey,JSON.stringify({refreshTokenId:successor}));
  await pending.put("token:fixture:grant:access","synthetic");
  const receipt=await sealReceipt(secretA,{input,grant_key:grantKey,successor,expires:Math.floor(Date.now()/1000)+120},{refresh_token:secretB});
  failWhen(query=>query.includes("INSERT OR REPLACE INTO oauth_receipts"));
  assert.throws(()=>pending.commit(receipt),/synthetic transaction failure/);
  const view=new OAuthKV(storage);
  assert.equal((await view.get(grantKey,"json")).refreshTokenId,input);
  assert.equal(await view.get("token:fixture:grant:access"),null);
  assert.equal(view.receipt(input),null);
  failWhen(null);
  pending.commit(receipt);
  const after=new OAuthKV(storage);
  assert.equal((await after.get(grantKey,"json")).refreshTokenId,successor);
  assert.equal(await after.get("token:fixture:grant:access"),"synthetic");
  assert.ok(after.receipt(input));
});

test("TTL expires data and receipts; pagination tolerates deletions",async t=>{
  const {storage}=harness(t);
  let millis=Date.now();
  t.mock.method(Date,"now",()=>millis);
  const a=new OAuthKV(storage);
  for(const name of ["token:a","token:b","token:c"]) await a.put(name,"synthetic",{expirationTtl:120});
  const input=await tokenHash(secretA), successor=await tokenHash(secretB);
  a.commit(await sealReceipt(secretA,{input,grant_key:grantKey,successor,expires:Math.floor(millis/1000)+120},{refresh_token:secretB}));
  const b=new OAuthKV(storage);
  const page=await b.list({prefix:"token:",limit:1});
  assert.deepEqual(page.keys.map(x=>x.name),["token:a"]);
  assert.equal(page.list_complete,false);
  await b.delete("token:a");
  b.commit();
  assert.deepEqual((await b.list({prefix:"token:",limit:2,cursor:page.cursor})).keys.map(x=>x.name),["token:b","token:c"]);
  millis+=121000;
  const expired=new OAuthKV(storage);
  assert.equal(await expired.get("token:b"),null);
  assert.equal(expired.receipt(input),null);
  expired.commit();
  assert.deepEqual((await expired.list({prefix:"token:"})).keys,[]);
});

test("legacy import copies only validated client registrations once without extending TTL",async t=>{
  const {storage}=harness(t);
  const ts=Math.floor(Date.now()/1000);
  const record={clientId:"synthetic1234567",redirectUris:["https://chatgpt.com/connector_platform_oauth_redirect"],
    grantTypes:["authorization_code","refresh_token"],responseTypes:["code"],registrationDate:ts-100,
    registrationExpiresAt:ts+1000,tokenEndpointAuthMethod:"client_secret_basic",clientSecret:"a".repeat(64),clientName:"Synthetic"};
  let calls=0;
  const legacy={async list({prefix}){assert.equal(prefix,"client:");return {list_complete:true,keys:[{name:"client:"+record.clientId,expiration:ts+900}]}},
    async get(k){calls++;assert.equal(k,"client:"+record.clientId);return JSON.stringify(record);}};
  const permits=m=>m.redirect_uris.every(x=>x.startsWith("https://chatgpt.com/"));
  await importLegacyClients(storage,legacy,true,permits);
  const result=await new OAuthKV(storage).get("client:"+record.clientId,"json");
  assert.ok(result.clientSecret===record.clientSecret);
  assert.equal(result.registrationExpiresAt,ts+900);
  assert.equal(await new OAuthKV(storage).get("grant:old:example"),null);
  const clear=new OAuthKV(storage);
  await clear.delete("client:"+record.clientId);clear.commit();
  await importLegacyClients(storage,legacy,true,permits);
  assert.equal(calls,1,"legacy source must never be reused after marker");
  assert.equal(await new OAuthKV(storage).get("client:"+record.clientId),null,"deleted client cannot resurrect");
});

test("legacy import fails atomically on invalid client record",async t=>{
  const {storage}=harness(t);
  const ts=Math.floor(Date.now()/1000);
  const good={clientId:"valid",redirectUris:["https://chatgpt.com/connector_platform_oauth_redirect"],
    grantTypes:["authorization_code"],registrationDate:ts,tokenEndpointAuthMethod:"none"};
  const legacy={async list(){return {list_complete:true,keys:[{name:"client:valid"},{name:"client:invalid"}]}},
    async get(k){return JSON.stringify(k==="client:valid"?good:{...good,clientId:"unrelated"});}};
  await assert.rejects(importLegacyClients(storage,legacy,true,()=>true),/Unsupported legacy client registration/);
  assert.equal(await new OAuthKV(storage).get("client:valid"),null);
  assert.equal(await new OAuthKV(storage).get("migration:legacy-clients-v1"),null);
});
