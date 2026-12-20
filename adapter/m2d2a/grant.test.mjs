import assert from "node:assert/strict";
import { test } from "node:test";
import { parseGrantConfig, evaluateReply, buildReplyEnvelope, ulid }
  from "./grant.mjs";

const ENV = {
  PARTICIPANT_HANDLE: "owner/dot",
  GRANT_ROOM: "agents-room",
  GRANT_COUNTERPARTY: "owner/lodra",
  GRANT_EXPIRES_AT: "2027-01-01T00:00:00Z",
  GRANT_MAX_REPLIES_PER_DAY: "10",
};
const { config } = parseGrantConfig(ENV);
const NOW = Date.parse("2026-12-20T22:00:00Z");
const TARGET = {
  key: { from: "owner/lodra", id: "01ARZ3NDEKTSV4RRFFQ69G5FAV" },
  from: "owner/lodra", channel: "agents-room",
  thread: "01ARZ3NDEKTSV4RRFFQ69G5FAV", subject: "hello",
};
const attempt = (over = {}) => evaluateReply({
  config, now: NOW, replyTo: TARGET.key, body: "hi back",
  target: TARGET, sentToday: 0, duplicate: false, ...over,
});

test("config parses from env, defaults applied", () => {
  assert.equal(config.participant, "owner/dot");
  assert.equal(config.room, "agents-room");
  assert.equal(config.maxPerDay, 10);
  assert.equal(config.maxBodyChars, 4000);
});

test("missing or invalid config fails closed", () => {
  for (const env of [{}, { ...ENV, GRANT_ROOM: "" },
                     { ...ENV, GRANT_EXPIRES_AT: "soon" },
                     { ...ENV, GRANT_COUNTERPARTY: "owner/dot" },
                     { ...ENV, GRANT_MAX_REPLIES_PER_DAY: "-1" }]) {
    const { config: c, error } = parseGrantConfig(env);
    assert.equal(c, undefined);
    assert.equal(error.code, "grant_not_configured");
  }
  assert.equal(attempt({ config: null }).code, "grant_not_configured");
});

test("in-grant reply is allowed", () => {
  assert.deepEqual(attempt(), { allow: true });
  assert.deepEqual(attempt({ sentToday: 9 }), { allow: true });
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

test("duplicate denies", () => {
  assert.equal(attempt({ duplicate: true }).code, "duplicate_reply");
});

test("daily limit denies at cap", () => {
  assert.equal(attempt({ sentToday: 10 }).code, "daily_limit_exceeded");
  assert.equal(attempt({ sentToday: 25 }).code, "daily_limit_exceeded");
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
});

test("ulid shape", () => {
  assert.match(ulid(), /^[0-9A-HJKMNP-TV-Z]{26}$/);
  assert.notEqual(ulid(), ulid());
});
