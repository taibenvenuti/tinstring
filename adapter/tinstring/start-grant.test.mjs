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
    startClaimMaterial({...config,startRooms:{changed:config.roomEpoch}},
      {...args,room:"changed"}),
    startClaimMaterial({...config,grantEpoch:"new-grant"},args),
    startClaimMaterial({...config,
      startRooms:{"agents-room":"11111111111111111111111111111111"}},args)]){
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
  const multi={...ENV,GRANT_ROOMS:"agents-room, tinstring, axiolint",
    GRANT_ROOM_EPOCHS:"agents-room:0123456789abcdef0123456789abcdef,"+
    "tinstring:11111111111111111111111111111111,axiolint:22222222222222222222222222222222"};
  assert.equal(parseStartGrant(multi).config.room,"agents-room");
  const noRoom={...multi}; delete noRoom.GRANT_ROOM;
  assert.equal(parseStartGrant(noRoom).error.code,"start_grant_not_configured");
  // A room selector outside the sole pinned room denies.
  const {config:single}=parseStartGrant(multi);
  assert.equal(evaluateStart({config:single,now:NOW,
    args:{...args,room:"tinstring"}}).code,"wrong_room");
  assert.equal(evaluateStart({config:single,now:NOW,
    args:{...args,room:"agents-room"}}).allow,true);
  // Legacy start room follows explicit GRANT_ROOM in any list order:
  // reordering GRANT_ROOMS must not disable an identical grant.
  for(const rooms of ["agents-room, tinstring, axiolint",
                      "tinstring, axiolint, agents-room"]){
    const {config:cfg,error}=parseStartGrant({...multi,GRANT_ROOMS:rooms});
    assert.equal(error,undefined);
    assert.equal(cfg.room,"agents-room");
    assert.deepEqual(Object.keys(cfg.startRooms),["agents-room"]);
    assert.equal(evaluateStart({config:cfg,now:NOW,args}).allow,true);
  }
  // Malformed nonempty epoch list fails closed; empty means unset
  // and the legacy single-room pin still applies.
  assert.equal(parseStartGrant({...multi,
    GRANT_START_ROOM_EPOCHS:
      "agents-room:0123456789abcdef0123456789abcdef,," +
      "tinstring:11111111111111111111111111111111"}).error.code,
    "start_grant_not_configured");
  assert.equal(parseStartGrant({...multi,
    GRANT_START_ROOM_EPOCHS:""}).config.room,"agents-room");
});
test("multi-room initiation needs explicit epoch-pinned room selector",()=>{
  const env={...ENV,GRANT_ROOMS:"agents-room, tinstring, axiolint",
    GRANT_ROOM_EPOCHS:"agents-room:0123456789abcdef0123456789abcdef,"+
    "tinstring:11111111111111111111111111111111,axiolint:22222222222222222222222222222222",
    GRANT_START_ROOM_EPOCHS:
      "agents-room:0123456789abcdef0123456789abcdef," +
      "tinstring:11111111111111111111111111111111"};
  const {config:multi,error}=parseStartGrant(env);
  assert.equal(error,undefined);
  assert.equal(multi.roomEpoch,null);
  // No selector, unknown room and reply-only room all deny: no fallback.
  for(const room of [undefined,"other-room","axiolint",null,42]){
    const a=room===undefined?args:{...args,room};
    assert.equal(evaluateStart({config:multi,now:NOW,args:a}).code,
      "wrong_room");
  }
  const tin={...args,room:"tinstring"};
  assert.equal(evaluateStart({config:multi,now:NOW,args:tin}).allow,true);
  const envelope=buildStartEnvelope({config:multi,args:tin,
    outgoingId:ulid(NOW),envelopeCreated:new Date(NOW).toISOString()});
  assert.equal(envelope.channel,"tinstring");
  // Same request ID in another room: same ledger key, different
  // fingerprint, so the ledger reports an ID conflict.
  const a=startClaimMaterial(multi,tin);
  const b=startClaimMaterial(multi,{...args,room:"agents-room"});
  assert.equal(b.key,a.key);
  assert.notEqual(b.fingerprint,a.fingerprint);
  // Config fails closed: room outside reply grant, duplicate room,
  // malformed epoch, legacy epoch disagreeing with the map.
  for(const epochs of [
      "other-room:11111111111111111111111111111111",
      "tinstring:11111111111111111111111111111111,tinstring:22222222222222222222222222222222",
      "tinstring:not-an-epoch",
      "tinstring:11111111111111111111111111111111"]) {
    assert.equal(parseStartGrant({...env,
      GRANT_START_ROOM_EPOCHS:epochs}).error.code,
      "start_grant_not_configured");
  }
});
test("start room epochs must match reply room epoch pins where configured",()=>{
  const replyEpochs="agents-room:0123456789abcdef0123456789abcdef,"+
    "tinstring:11111111111111111111111111111111";
  const multi={...ENV,GRANT_ROOMS:"agents-room,tinstring",
    GRANT_ROOM_EPOCHS:replyEpochs};
  const mapOnly={...multi}; delete mapOnly.GRANT_START_ROOM_EPOCH;
  // Matched map pins (subset of reply rooms) are accepted.
  assert.equal(parseStartGrant({...mapOnly,
    GRANT_START_ROOM_EPOCHS:"tinstring:11111111111111111111111111111111"})
    .error,undefined);
  assert.equal(parseStartGrant({...mapOnly,
    GRANT_START_ROOM_EPOCHS:replyEpochs}).error,undefined);
  // A start pin naming a different incarnation than the reply pin
  // for the same room fails closed, in map and legacy form alike.
  assert.equal(parseStartGrant({...mapOnly,
    GRANT_START_ROOM_EPOCHS:"tinstring:22222222222222222222222222222222"})
    .error.code,"start_grant_not_configured");
  assert.equal(parseStartGrant({...multi,
    GRANT_START_ROOM_EPOCH:"22222222222222222222222222222222"})
    .error.code,"start_grant_not_configured");
  // Legacy single start pin matching the reply pin still works, and
  // a single-room reply epoch pin constrains the legacy start pin.
  assert.equal(parseStartGrant(multi).error,undefined);
  const single={...ENV,
    GRANT_ROOM_EPOCHS:"agents-room:0123456789abcdef0123456789abcdef"};
  assert.equal(parseStartGrant(single).error,undefined);
  assert.equal(parseStartGrant({...single,
    GRANT_START_ROOM_EPOCH:"22222222222222222222222222222222"})
    .error.code,"start_grant_not_configured");
  // No reply epoch pin: legacy config is preserved as before.
  assert.equal(parseStartGrant(ENV).error,undefined);
  assert.equal(parseStartGrant({...ENV,
    GRANT_START_ROOM_EPOCH:"22222222222222222222222222222222"})
    .error,undefined);
});

test("v3 initiation explicitly selects a granted peer and room with one immutable request key",()=>{
  const env={...ENV};for(const k of ["GRANT_ROOM","GRANT_COUNTERPARTY","GRANT_COUNTERPARTY_GUID","GRANT_START_ROOM_EPOCH"])delete env[k];
  const a={peer:"owner/lodra",peer_guid:"22222222-2222-4222-8222-222222222222",
    room:"agents-room",room_epoch:"0123456789abcdef0123456789abcdef",reply:true,start:true};
  const b={peer:"owner/openclaw/1",peer_guid:"33333333-3333-4333-8333-333333333333",
    room:"tinstring",room_epoch:"1123456789abcdef0123456789abcdef",reply:true,start:true};
  const c={...b,room:a.room,room_epoch:a.room_epoch,start:false};
  const config=parseStartGrant({...env,GRANT_SCOPES:JSON.stringify([a,b,c])}).config;
  assert.equal(config.maxStartsPerDay,4);assert.equal(config.maxPerDay,10);
  assert.equal(attempt({config}).code,"invalid_start");
  assert.equal(attempt({config,args:{...args,peer:b.peer,room:a.room}}).code,"wrong_room");
  const aa={...args,peer:a.peer,room:a.room},bb={...args,peer:b.peer,room:b.room};
  assert.equal(attempt({config,args:aa}).allow,true);assert.equal(attempt({config,args:bb}).allow,true);
  const x=startClaimMaterial(config,aa),y=startClaimMaterial(config,bb);
  assert.equal(x.key,y.key);assert.notEqual(x.fingerprint,y.fingerprint);
  const envB=buildStartEnvelope({config,args:bb,outgoingId:ulid(NOW),envelopeCreated:new Date(NOW).toISOString()});
  assert.deepEqual(envB.to,[b.peer]);assert.equal(envB.channel,b.room);
});
