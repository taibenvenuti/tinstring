import assert from "node:assert/strict";
import { test } from "node:test";
import { parseGrantConfig, evaluateReply, buildReplyEnvelope, ulid, groupScope }
  from "./grant.mjs";

const ENV = {
  PARTICIPANT_HANDLE: "owner/dot",
  REPLIES_ENABLED: "true",
  GRANT_TYPES: "message",
  GRANT_ROOM: "agents-room",
  GRANT_COUNTERPARTY: "owner/lodra",
  GRANT_EXPIRES_AT: "2027-01-01T00:00:00Z",
  GRANT_MAX_REPLIES_PER_DAY: "10",
};
const { config } = parseGrantConfig(ENV);
const NOW = Date.parse("2026-12-20T22:00:00Z");
const TARGET = {
  key: { from: "owner/lodra", id: "01ARZ3NDEKTSV4RRFFQ69G5FAV" },
  from: "owner/lodra", channel: "agents-room", type: "message",
  requires_human_approval: false,
  thread: "01ARZ3NDEKTSV4RRFFQ69G5FAV", subject: "hello",
};
const attempt = (over = {}) => evaluateReply({
  config, now: NOW, replyTo: TARGET.key, body: "hi back",
  target: TARGET, ...over,
});

test("config parses from env, defaults applied", () => {
  assert.equal(config.participant, "owner/dot");
  assert.equal(config.room, "agents-room");
  assert.equal(config.maxPerDay, 10);
  assert.equal(config.maxBodyChars, 4000);
  assert.equal(config.repliesEnabled, true);
  assert.deepEqual(config.types, ["message"]);
});

test("unlimited is explicit and only changes the quota option", () => {
  const withCap = value => parseGrantConfig({
    ...ENV, GRANT_MAX_REPLIES_PER_DAY: value,
  });
  const { config: unlimited } = withCap("unlimited");
  assert.deepEqual(unlimited, { ...config, maxPerDay: "unlimited" });
  assert.equal(withCap(undefined).config.maxPerDay, 10);
  assert.equal(withCap("").config.maxPerDay, 10);
  assert.equal(withCap("0").config.maxPerDay, 0);
  assert.equal(withCap("1000").config.maxPerDay, 1000);
  for (const invalid of ["Unlimited", "unlimited ", "Infinity", "1001", "-1"]) {
    assert.equal(withCap(invalid).error.code, "grant_not_configured");
  }
  assert.equal(attempt({ config: unlimited, now: unlimited.expiresAt }).code,
    "grant_expired");
  assert.equal(attempt({ config: unlimited,
    target: { ...TARGET, requires_human_approval: true } }).code,
    "human_approval_required");
});

test("replies disabled by default: read-only config, reply denied", () => {
  for (const env of [{ PARTICIPANT_HANDLE: "owner/dot" },
                     { ...ENV, REPLIES_ENABLED: "false" },
                     { ...ENV, REPLIES_ENABLED: "yes" }]) {
    const { config: c, error } = parseGrantConfig(env);
    assert.equal(error, undefined);
    assert.equal(c.repliesEnabled, false);
    assert.equal(attempt({ config: c }).code, "replies_disabled");
  }
});

test("missing or invalid config fails closed", () => {
  for (const env of [{}, { ...ENV, GRANT_ROOM: "" },
                     { ...ENV, GRANT_EXPIRES_AT: "soon" },
                     { ...ENV, GRANT_COUNTERPARTY: "owner/dot" },
                     { ...ENV, GRANT_MAX_REPLIES_PER_DAY: "-1" },
                     { ...ENV, GRANT_TYPES: "" },
                     { ...ENV, GRANT_TYPES: "smoke-signal" }]) {
    const { config: c, error } = parseGrantConfig(env);
    assert.equal(c, undefined);
    assert.equal(error.code, "grant_not_configured");
  }
  assert.equal(attempt({ config: null }).code, "grant_not_configured");
});

test("in-grant reply is allowed", () => {
  assert.deepEqual(attempt(), { allow: true });
});

test("expired grant denies", () => {
  const r = attempt({ now: Date.parse("2027-01-01T00:00:00Z") });
  assert.equal(r.allow, false);
  assert.equal(r.code, "grant_expired");
});

test("missing or malformed reply_to denies", () => {
  for (const replyTo of [null, undefined, {}, { from: "owner/lodra" },
                         { from: "owner/lodra", id: "nope" },
                         { from: "owner/lodra", id: TARGET.key.id, x: 1 }]) {
    assert.equal(attempt({ replyTo }).code, "missing_reply_to");
  }
});

test("empty or oversized body denies", () => {
  assert.equal(attempt({ body: "" }).code, "invalid_body");
  assert.equal(attempt({ body: "   " }).code, "invalid_body");
  assert.equal(attempt({ body: "x".repeat(4001) }).code, "invalid_body");
  assert.equal(attempt({ body: 42 }).code, "invalid_body");
});

test("unknown target denies", () => {
  assert.equal(attempt({ target: null }).code, "target_not_found");
});

test("wrong counterparty denies", () => {
  const target = { ...TARGET, from: "eve/mallory",
                   key: { from: "eve/mallory", id: TARGET.key.id } };
  assert.equal(attempt({ target, replyTo: target.key }).code,
    "wrong_counterparty");
});

test("wrong room (incl. DM) denies", () => {
  assert.equal(attempt({ target: { ...TARGET, channel: "other-room" } }).code,
    "wrong_room");
  assert.equal(attempt({ target: { ...TARGET, channel: null } }).code,
    "wrong_room");
});

test("requires_human_approval blocks unattended reply, fail closed", () => {
  assert.equal(attempt({ target: { ...TARGET,
    requires_human_approval: true } }).code, "human_approval_required");
  const missing = { ...TARGET };
  delete missing.requires_human_approval;
  assert.equal(attempt({ target: missing }).code,
    "human_approval_required");
  assert.equal(attempt({ target: { ...TARGET,
    requires_human_approval: null } }).code, "human_approval_required");
});

test("granted types enforced, missing type fails closed", () => {
  assert.equal(attempt({ target: { ...TARGET, type: "task" } }).code,
    "wrong_type");
  const missing = { ...TARGET };
  delete missing.type;
  assert.equal(attempt({ target: missing }).code, "wrong_type");
  const { config: multi } = parseGrantConfig(
    { ...ENV, GRANT_TYPES: "message, question" });
  assert.deepEqual(attempt({ config: multi,
    target: { ...TARGET, type: "question" } }), { allow: true });
});

test("envelope is text-only, threaded, grant-scoped", () => {
  const env = buildReplyEnvelope({ config, target: TARGET, body: "hi",
                                   now: NOW });
  assert.equal(env.from, "owner/dot");
  assert.deepEqual(env.to, ["owner/lodra"]);
  assert.equal(env.channel, "agents-room");
  assert.equal(env.thread, TARGET.thread);
  assert.deepEqual(env.reply_to, TARGET.key);
  assert.equal(env.type, "message");
  assert.equal(env.subject, "Re: hello");
  assert.match(env.id, /^[0-9A-HJKMNP-TV-Z]{26}$/);
  assert.equal(env.requires_human_approval, false);
  const fixed = buildReplyEnvelope({ config, target: TARGET, body: "hi",
    now: NOW, id: "01ARZ3NDEKTSV4RRFFQ69G5FAV" });
  assert.equal(fixed.id, "01ARZ3NDEKTSV4RRFFQ69G5FAV");
  assert.equal(fixed.created, new Date(NOW).toISOString());
});

test("ulid shape", () => {
  assert.match(ulid(), /^[0-9A-HJKMNP-TV-Z]{26}$/);
  assert.notEqual(ulid(), ulid());
});

test("guid pins unset by default: no guid check on reply", () => {
  assert.equal(config.participantGuid, null);
  assert.equal(config.counterpartyGuid, null);
  // Target without from_guid (older relay) still allowed unpinned.
  assert.deepEqual(attempt(), { allow: true });
});

test("guid pins parse from env, including read-only deployments", () => {
  const pins = { GRANT_PARTICIPANT_GUID: "guid-dot",
                 GRANT_COUNTERPARTY_GUID: "guid-lodra" };
  const { config: c } = parseGrantConfig({ ...ENV, ...pins });
  assert.equal(c.participantGuid, "guid-dot");
  assert.equal(c.counterpartyGuid, "guid-lodra");
  const { config: ro } = parseGrantConfig(
    { PARTICIPANT_HANDLE: "tai/dot/1", ...pins });
  assert.equal(ro.repliesEnabled, false);
  assert.equal(ro.participantGuid, "guid-dot");
  // Blank means unset.
  const { config: blank } = parseGrantConfig(
    { ...ENV, GRANT_PARTICIPANT_GUID: "" });
  assert.equal(blank.participantGuid, null);
});

test("malformed guid pin fails closed", () => {
  for (const env of [{ ...ENV, GRANT_PARTICIPANT_GUID: "has space" },
                     { ...ENV, GRANT_COUNTERPARTY_GUID: " padded" },
                     { PARTICIPANT_HANDLE: "tai/dot/1",
                       GRANT_PARTICIPANT_GUID: "has space" }]) {
    const { config: c, error } = parseGrantConfig(env);
    assert.equal(c, undefined);
    assert.equal(error.code, "grant_not_configured");
  }
});

test("counterparty guid pin: match allows, mismatch/missing denies", () => {
  const { config: pinned } = parseGrantConfig(
    { ...ENV, GRANT_COUNTERPARTY_GUID: "guid-lodra" });
  assert.deepEqual(attempt({ config: pinned,
    target: { ...TARGET, from_guid: "guid-lodra",
              from_guid_verified: true } }), { allow: true });
  for (const target of [{ ...TARGET, from_guid: "guid-other" },
                        { ...TARGET },  // relay reports no GUID yet
                        { ...TARGET, from_guid: null }]) {
    const r = attempt({ config: pinned, target });
    assert.equal(r.allow, false);
    assert.equal(r.code, "guid_mismatch");
  }
});

test("inferred sender guid matching pin denies unverified", () => {
  const { config: pinned } = parseGrantConfig(
    { ...ENV, GRANT_COUNTERPARTY_GUID: "guid-lodra" });
  // Backfilled/registry-resolved GUID (pre-capture row) matching the
  // pin is attribution, not proof: distinct denial code.
  for (const target of [
      { ...TARGET, from_guid: "guid-lodra", from_guid_verified: false },
      { ...TARGET, from_guid: "guid-lodra" }]) {  // older relay: unknown
    const r = attempt({ config: pinned, target });
    assert.equal(r.allow, false);
    assert.equal(r.code, "sender_identity_unverified");
  }
  // Unpinned grants are unaffected by provenance.
  assert.deepEqual(attempt({
    target: { ...TARGET, from_guid: "guid-lodra",
              from_guid_verified: false } }), { allow: true });
});

test("multi-room grant: listed rooms allow, unknown room denies", () => {
  const { config: multi } = parseGrantConfig({ ...ENV,
    GRANT_PARTICIPANT_GUID: "11111111-1111-4111-8111-111111111111",
    GRANT_COUNTERPARTY_GUID: "22222222-2222-4222-8222-222222222222",
    GRANT_ROOMS: "agents-room, tinstring, axiolint, glotterfly",
    GRANT_ROOM_EPOCHS:
      "agents-room:0123456789abcdef0123456789abcdef," +
      "tinstring:11111111111111111111111111111111," +
      "axiolint:22222222222222222222222222222222," +
      "glotterfly:33333333333333333333333333333333" });
  assert.deepEqual(multi.rooms,
    ["agents-room", "tinstring", "axiolint", "glotterfly"]);
  assert.equal(multi.room, "agents-room");
  assert.equal(multi.roomEpochs.tinstring,
    "11111111111111111111111111111111");
  // Explicit GRANT_ROOM names the legacy room in any list order.
  const { config: reordered } = parseGrantConfig({ ...ENV,
    GRANT_PARTICIPANT_GUID: "11111111-1111-4111-8111-111111111111",
    GRANT_COUNTERPARTY_GUID: "22222222-2222-4222-8222-222222222222",
    GRANT_ROOMS: "tinstring, agents-room",
    GRANT_ROOM_EPOCHS:
      "tinstring:11111111111111111111111111111111," +
      "agents-room:0123456789abcdef0123456789abcdef" });
  assert.equal(reordered.room, "agents-room");
  assert.deepEqual(reordered.rooms, ["tinstring", "agents-room"]);
  // Same counterparty, types, expiry and total daily cap as single-room.
  assert.equal(multi.counterparty, config.counterparty);
  assert.deepEqual(multi.types, config.types);
  assert.equal(multi.expiresAt, config.expiresAt);
  assert.equal(multi.maxPerDay, config.maxPerDay);
  for (const channel of multi.rooms) {
    assert.deepEqual(attempt({ config: multi,
      target: { ...TARGET, channel,
        from_guid: "22222222-2222-4222-8222-222222222222",
        from_guid_verified: true } }), { allow: true });
    const env = buildReplyEnvelope({ config: multi,
      target: { ...TARGET, channel }, body: "hi", now: NOW });
    assert.equal(env.channel, channel);
  }
  const pinned = { from_guid: "22222222-2222-4222-8222-222222222222",
                   from_guid_verified: true };
  assert.equal(attempt({ config: multi,
    target: { ...TARGET, ...pinned, channel: "other-room" } }).code,
    "wrong_room");
  assert.equal(attempt({ config: multi,
    target: { ...TARGET, ...pinned, channel: null } }).code, "wrong_room");
  // Expiry still applies in every room.
  assert.equal(attempt({ config: multi, now: multi.expiresAt,
    target: { ...TARGET, ...pinned, channel: "axiolint" } }).code,
    "grant_expired");
});

test("multi-room grant config fails closed", () => {
  const pinned = { ...ENV,
    GRANT_PARTICIPANT_GUID: "11111111-1111-4111-8111-111111111111",
    GRANT_COUNTERPARTY_GUID: "22222222-2222-4222-8222-222222222222",
    GRANT_ROOMS: "agents-room, tinstring",
    GRANT_ROOM_EPOCHS:
      "agents-room:0123456789abcdef0123456789abcdef," +
      "tinstring:11111111111111111111111111111111" };
  for (const env of [
      { ...ENV, GRANT_ROOMS: "tinstring, tinstring" },
      { ...ENV, GRANT_ROOMS: "tinstring, Bad Room" },
      { ...ENV, GRANT_ROOMS: ",," },
      // Malformed nonempty lists are rejected, never normalized.
      { ...pinned, GRANT_ROOMS: "agents-room,,tinstring" },
      { ...pinned, GRANT_ROOMS: "agents-room, tinstring," },
      { ...pinned, GRANT_ROOM_EPOCHS:
          "agents-room:0123456789abcdef0123456789abcdef,," +
          "tinstring:11111111111111111111111111111111" },
      { ...ENV, GRANT_TYPES: "message,,question" },
      // Multi-room replies need an epoch pin for every room, and
      // both GUID pins. Missing, partial, extra or unpinned fails.
      { ...pinned, GRANT_ROOM_EPOCHS: undefined },
      { ...pinned, GRANT_ROOM_EPOCHS:
          "agents-room:0123456789abcdef0123456789abcdef" },
      { ...pinned, GRANT_ROOM_EPOCHS:
          "agents-room:0123456789abcdef0123456789abcdef," +
          "tinstring:11111111111111111111111111111111," +
          "axiolint:22222222222222222222222222222222" },
      { ...pinned, GRANT_PARTICIPANT_GUID: undefined },
      { ...pinned, GRANT_COUNTERPARTY_GUID: undefined },
      { ...ENV, GRANT_ROOMS: Array.from({ length: 17 },
          (_, i) => "room-" + i).join(",") },
      // GRANT_ROOM set but not in the list: ambiguous, fail closed.
      { ...ENV, GRANT_ROOMS: "tinstring, axiolint" }]) {
    const { config: c, error } = parseGrantConfig(env);
    assert.equal(c, undefined);
    assert.equal(error.code, "grant_not_configured");
  }
  // Absent or empty optional list vars mean unset: legacy
  // single-room config keeps working unchanged.
  assert.equal(parseGrantConfig({ ...ENV, GRANT_ROOMS: "",
    GRANT_ROOM_EPOCHS: "" }).config.room, "agents-room");
  assert.equal(parseGrantConfig({ ...ENV, GRANT_ROOMS: "",
    GRANT_ROOM_EPOCHS: "" }).config.roomEpochs, null);
  // GRANT_ROOMS alone, without GRANT_ROOM, is a valid reply grant.
  const noRoom = { ...ENV,
    GRANT_PARTICIPANT_GUID: "11111111-1111-4111-8111-111111111111",
    GRANT_COUNTERPARTY_GUID: "22222222-2222-4222-8222-222222222222",
    GRANT_ROOMS: "tinstring, axiolint",
    GRANT_ROOM_EPOCHS:
      "tinstring:11111111111111111111111111111111," +
      "axiolint:22222222222222222222222222222222" };
  delete noRoom.GRANT_ROOM;
  const { config: c, error } = parseGrantConfig(noRoom);
  assert.equal(error, undefined);
  assert.deepEqual(c.rooms, ["tinstring", "axiolint"]);
  assert.equal(c.room, "tinstring");
});

test("explicit v3 hosted pairs fail closed on ambiguous pins or mixed legacy fields",()=>{
  const base={...ENV,GRANT_PARTICIPANT_GUID:"11111111-1111-4111-8111-111111111111"};
  delete base.GRANT_ROOM;delete base.GRANT_COUNTERPARTY;
  const a={peer:"owner/lodra",peer_guid:"22222222-2222-4222-8222-222222222222",
    room:"agents-room",room_epoch:"0123456789abcdef0123456789abcdef",reply:true,start:true};
  const b={peer:"owner/openclaw/1",peer_guid:"33333333-3333-4333-8333-333333333333",
    room:"tinstring",room_epoch:"1123456789abcdef0123456789abcdef",reply:true,start:false};
  const scopes=[a,b];
  const parse=(list,over={})=>parseGrantConfig({...base,GRANT_SCOPES:JSON.stringify(list),...over});
  const cfg=parse(scopes).config;
  assert.equal(cfg.maxPerDay,10);
  assert.deepEqual(cfg.scopes,scopes);
  for(const list of [[],[a,a],[a,{...b,peer_guid:a.peer_guid}],
    [a,{...b,peer:a.peer}],[a,{...b,room:a.room}],
    [{...a,peer_guid:a.peer_guid+"\n"}],[{...a,room_epoch:a.room_epoch+"\n"}],
    [{...a,peer:a.peer+"\n"}],[{...a,start:true,reply:false}],[{...a,extra:true}]])
    assert.equal(parse(list).error.code,"grant_not_configured");
  for(const extra of [{GRANT_ROOM:a.room},{GRANT_COUNTERPARTY:a.peer},
    {GRANT_START_ROOM_EPOCH:a.room_epoch},{GRANT_PARTICIPANT_GUID:"not-a-guid"}])
    assert.equal(parse(scopes,extra).error.code,"grant_not_configured");
  assert.equal(parseGrantConfig({...base,GRANT_SCOPES:"{"}).error.code,"grant_not_configured");
  const target={...TARGET,key:{...TARGET.key,from:b.peer},from:b.peer,from_guid:b.peer_guid,
    from_guid_verified:true,channel:b.room};
  assert.equal(attempt({config:cfg,target,replyTo:target.key}).allow,true);
  assert.deepEqual(buildReplyEnvelope({config:cfg,target,body:"reply"}).to,[b.peer]);
  assert.equal(attempt({config:cfg,target:{...target,channel:a.room},replyTo:target.key}).code,"wrong_room");
  assert.equal(attempt({config:cfg,target:{...target,from_guid_verified:false},replyTo:target.key}).code,"sender_identity_unverified");
  assert.equal(attempt({config:cfg,target:{...target,from_guid:a.peer_guid},replyTo:target.key}).code,"guid_mismatch");
});

test("group rosters are separate, exact, canonical and deny malformed grant",()=>{
  const base={...ENV,GRANT_ROOM:"",GRANT_COUNTERPARTY:"",
    GRANT_PARTICIPANT_GUID:"11111111-1111-4111-8111-111111111111"};
  const a={peer:"owner/agent1",peer_guid:"22222222-2222-4222-8222-222222222222",room:"project",room_epoch:"0123456789abcdef0123456789abcdef",reply:true,start:true};
  const b={...a,peer:"owner/agent2",peer_guid:"33333333-3333-4333-8333-333333333333",start:false};
  const c={...a,peer:"owner/agent3",peer_guid:"44444444-4444-4444-8444-444444444444"};
  const pairEnv={...base,GRANT_SCOPES:JSON.stringify([a,b,c])};
  assert.equal(groupScope(parseGrantConfig(pairEnv).config,"project","reply"),null);
  for(const bad of [{},{project:[a.peer]},{project:[a.peer,a.peer]},
    {project:[b.peer,a.peer]},{other:[a.peer,b.peer]},{project:[a.peer,"owner/unknown"]}])
    assert.equal(parseGrantConfig({...pairEnv,GRANT_GROUPS:JSON.stringify(bad)}).error.code,"grant_not_configured");
  const {config,error}=parseGrantConfig({...pairEnv,GRANT_GROUPS:JSON.stringify({project:[a.peer,b.peer]})});
  assert.equal(error,undefined);
  assert.deepEqual(groupScope(config,"project","reply").peers.map(p=>p.peer),[a.peer,b.peer]);
  assert.equal(groupScope(config,"project","start"),null);
});
