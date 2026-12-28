import assert from "node:assert/strict";
import { test } from "node:test";
import { parseGrantConfig, ulid } from "./grant.mjs";
import { parseStartGrant, evaluateStart, startClaimMaterial, buildStartEnvelope } from "./start-grant.mjs";

const NOW = Date.parse("2026-12-20T22:00:00Z");
const ENV = { PARTICIPANT_HANDLE: "owner/dot", REPLIES_ENABLED: "true",
  GRANT_TYPES: "message", GRANT_ROOM: "agents-room", GRANT_COUNTERPARTY: "owner/lodra",
  GRANT_EXPIRES_AT: "2027-01-01T00:00:00Z", GRANT_MAX_REPLIES_PER_DAY: "10",
  GRANT_PARTICIPANT_GUID: "11111111-1111-4111-8111-111111111111",
  GRANT_COUNTERPARTY_GUID: "22222222-2222-4222-8222-222222222222",
  STARTS_ENABLED:"true", GRANT_START_EXPIRES_AT:"2026-12-27T00:00:00Z",
  GRANT_MAX_STARTS_PER_DAY:"4", GRANT_START_COOLDOWN_SECONDS:"600",
  GRANT_START_ID:"grant-epoch-1", GRANT_START_ROOM_EPOCH:"0123456789abcdef0123456789abcdef" };
const { config }=parseStartGrant(ENV);
const args={request_id:ulid(NOW),subject:"review",body:"Review requested"};
const attempt=(over={})=>evaluateStart({config,now:NOW,args,...over});

test("explicit start opt-in does not mutate or widen the reply grant",()=>{
  const old=parseGrantConfig(ENV);
  for(const flag of [undefined,"false","yes"]){
    const env={...ENV,STARTS_ENABLED:flag};
    assert.deepEqual(parseGrantConfig(env),old);
    assert.equal(parseStartGrant(env).error.code,"starts_disabled");
  }
  assert.equal(config.maxStartsPerDay,4);assert.equal(config.cooldownSeconds,600);
  assert.equal(attempt().allow,true);
});
test("invalid scopes, pins, expiry and pacing refuse start",()=>{
  for(const over of [{REPLIES_ENABLED:"false"},{GRANT_PARTICIPANT_GUID:""},
    {GRANT_COUNTERPARTY_GUID:""},{GRANT_ROOM:""},{GRANT_TYPES:"task"},
    {GRANT_START_EXPIRES_AT:"2027-02-01T00:00:00Z"},
    {GRANT_MAX_STARTS_PER_DAY:""},{GRANT_START_COOLDOWN_SECONDS:"-1"},
    {GRANT_START_ID:""},{GRANT_START_ROOM_EPOCH:""}]){
    assert.equal(parseStartGrant({...ENV,...over}).error.code,"start_grant_not_configured");
  }
  assert.equal(attempt({now:config.startExpiresAt}).code,"grant_expired");
});
test("agent cannot select recipient, scope, task type or approval flag",()=>{
  for(const extra of [{to:["elsewhere/person"]},{channel:"other"},{from:"other"},
    {type:"task"},{mentions:["all"]},{requires_human_approval:true},{reply_to:null}]){
    assert.equal(attempt({args:{...args,...extra}}).code,"invalid_start");
  }
  assert.equal(attempt({args:{...args,request_id:"random"}}).code,"invalid_request_id");
  assert.equal(attempt({args:{...args,request_id:ulid(NOW-86400000)}}).code,"invalid_request_id");
  assert.equal(attempt({args:{...args,body:" "}}).code,"invalid_body");
});
test("same initiator request id, changed text or scope means different fingerprint",()=>{
  const a=startClaimMaterial(config,args);
  for(const b of [startClaimMaterial(config,{...args,body:"changed"}),
    startClaimMaterial(config,{...args,subject:"changed"}),
    startClaimMaterial({...config,room:"changed"},args),
    startClaimMaterial({...config,grantEpoch:"new-grant"},args),
    startClaimMaterial({...config,roomEpoch:"11111111111111111111111111111111"},args)]){
    assert.equal(b.key,a.key);assert.notEqual(b.fingerprint,a.fingerprint);
  }
  const id=ulid(NOW),created=new Date(NOW).toISOString();
  const envelope=buildStartEnvelope({config,args,outgoingId:id,envelopeCreated:created});
  assert.equal(envelope.id,id);assert.equal(envelope.thread,id);assert.equal(envelope.reply_to,null);
  assert.deepEqual(envelope.to,["owner/lodra"]);assert.equal(envelope.channel,"agents-room");
  assert.equal(envelope.type,"message");assert.deepEqual(envelope.mentions,[]);
  assert.deepEqual(envelope,buildStartEnvelope({config,args,outgoingId:id,envelopeCreated:created}));
});
test("multi-room replies do not widen single-room initiation",()=>{
  const multi={...ENV,GRANT_ROOMS:"agents-room, tinstring, axiolint"};
  assert.equal(parseStartGrant(multi).config.room,"agents-room");
  const noRoom={...multi}; delete noRoom.GRANT_ROOM;
  assert.equal(parseStartGrant(noRoom).error.code,"start_grant_not_configured");
});
