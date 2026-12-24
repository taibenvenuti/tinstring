import assert from "node:assert/strict";
import { test } from "node:test";
import { DatabaseSync } from "node:sqlite";
import { createHash } from "node:crypto";
import { createLedger, outgoingIdFor } from "./ledger.mjs";

const sha = (t) => createHash("sha256").update(t).digest("hex");
const NOW = Date.parse("2026-12-20T22:00:00Z");
const KEY = { from: "owner/lodra", id: "01ARZ3NDEKTSV4RRFFQ69G5FAV" };

function makeLedger(db = new DatabaseSync(":memory:")) {
  return createLedger({
    exec: (query, ...params) => {
      if (/^\s*(SELECT|PRAGMA)/i.test(query)) {
        return db.prepare(query).all(...params).map((r) => ({ ...r }));
      }
      if (params.length === 0 && query.includes(";")) db.exec(query);
      else db.prepare(query).run(...params);
      return [];
    },
    transaction: (fn) => {
      db.exec("BEGIN IMMEDIATE");
      try {
        const out = fn();
        db.exec("COMMIT");
        return out;
      } catch (e) {
        db.exec("ROLLBACK");
        throw e;
      }
    },
  });
}

const claimArgs = (body, over = {}) => ({
  claimKey: sha(`owner/dot|${KEY.from}|${KEY.id}|${sha(body)}`),
  replyTo: KEY, bodyHash: sha(body), maxPerDay: 10, now: NOW, ...over,
});

test("outgoing id is deterministic and ULID-shaped", () => {
  const key = sha("anything");
  assert.equal(outgoingIdFor(key), outgoingIdFor(key));
  assert.match(outgoingIdFor(key), /^[0-7][0-9A-HJKMNP-TV-Z]{25}$/);
  assert.notEqual(outgoingIdFor(sha("a")), outgoingIdFor(sha("b")));
});

test("claim -> complete -> retry returns stored receipt", () => {
  const ledger = makeLedger();
  const first = ledger.claim(claimArgs("hi"));
  assert.equal(first.state, "claimed");
  assert.equal(first.resumed, false);
  const receipt = { seq: 7, recipients: ["owner/lodra"], queued_for: [] };
  const done = ledger.complete(
    { claimKey: claimArgs("hi").claimKey, receipt, now: NOW + 1 });
  assert.equal(done.state, "sent");
  const retry = ledger.claim(claimArgs("hi", { now: NOW + 5000 }));
  assert.equal(retry.state, "sent");
  assert.equal(retry.duplicate, true);
  assert.deepEqual(retry.receipt, receipt);
  assert.equal(retry.outgoingId, first.outgoingId);
});

test("crash after relay accept: retry resumes same claim and ID", () => {
  const ledger = makeLedger();
  const first = ledger.claim(claimArgs("hi"));
  // Simulated crash: relay accepted, receipt never stored. The retry
  // must resume the identical claim so the re-sent envelope is
  // byte-identical and the relay dedupes on (sender, id).
  const retry = ledger.claim(claimArgs("hi", { now: NOW + 60_000 }));
  assert.equal(retry.state, "claimed");
  assert.equal(retry.resumed, true);
  assert.equal(retry.outgoingId, first.outgoingId);
  assert.equal(retry.envelopeCreated, first.envelopeCreated);
  assert.equal(ledger.countToday(NOW), 1); // cap counted once
});

test("concurrent duplicate claims collapse to one row", () => {
  const ledger = makeLedger();
  // DO RPC calls serialize; simulate interleaved claimants by claiming
  // the same key repeatedly before any completes.
  const results = Array.from({ length: 5 }, () =>
    ledger.claim(claimArgs("same body")));
  assert.equal(new Set(results.map((r) => r.outgoingId)).size, 1);
  assert.equal(results.filter((r) => !r.resumed).length, 1);
  assert.equal(ledger.countToday(NOW), 1);
});

test("daily cap is hard under racing distinct claims", () => {
  const ledger = makeLedger();
  const results = [];
  for (let i = 0; i < 15; i++) {
    results.push(ledger.claim(claimArgs(`body ${i}`,
      { maxPerDay: 10 })));
  }
  assert.equal(results.filter((r) => r.state === "claimed").length, 10);
  assert.equal(results.filter(
    (r) => r.code === "daily_limit_exceeded").length, 5);
  assert.equal(ledger.countToday(NOW), 10);
});

test("unlimited can exceed 1000; restoring a cap counts existing claims", () => {
  const ledger = makeLedger();
  for (let i = 0; i <= 1000; i++) {
    assert.equal(ledger.claim(claimArgs("unlimited " + i, {
      maxPerDay: "unlimited",
    })).state, "claimed");
  }
  assert.equal(ledger.countToday(NOW), 1001);
  assert.equal(ledger.claim(claimArgs("also distinct", {
    maxPerDay: 1000,
  })).code, "daily_limit_exceeded");
  const duplicate = ledger.claim(claimArgs("unlimited 1000", {
    maxPerDay: "unlimited",
  }));
  assert.equal(duplicate.resumed, true);
  assert.equal(duplicate.repliesToday, 1001);
});

test("unlimited resumes the same attempted envelope after UTC midnight", () => {
  const ledger = makeLedger();
  const tomorrow = NOW + 24 * 60 * 60 * 1000;
  const args = claimArgs("late", { maxPerDay: 1 });
  const first = ledger.claim(args);
  ledger.markAttempted({ claimKey: args.claimKey, envelopeHash: sha("envelope"),
    now: NOW });
  ledger.claim(claimArgs("already reserved", { maxPerDay: 1, now: tomorrow }));
  const resumed = ledger.claim({ ...args, maxPerDay: "unlimited", now: tomorrow });
  assert.equal(resumed.attempted, true);
  assert.equal(resumed.outgoingId, first.outgoingId);
  assert.equal(resumed.envelopeCreated, first.envelopeCreated);
  assert.equal(resumed.envelopeHash, sha("envelope"));
  assert.equal(ledger.countToday(NOW), 0);
  assert.equal(ledger.countToday(tomorrow), 2);
});

test("zero and invalid quota inputs fail closed", () => {
  const ledger = makeLedger();
  assert.equal(ledger.claim(claimArgs("zero", { maxPerDay: 0 })).code,
    "daily_limit_exceeded");
  for (const maxPerDay of [undefined, null, Infinity, NaN, 1001, "10", "bad"]) {
    assert.equal(ledger.claim(claimArgs("invalid", { maxPerDay })).code,
      "grant_not_configured");
  }
  assert.equal(ledger.countToday(NOW), 0);
});

test("definitive denial releases the cap slot; sent never releases", () => {
  const ledger = makeLedger();
  ledger.claim(claimArgs("a", { maxPerDay: 1 }));
  assert.equal(ledger.claim(claimArgs("b", { maxPerDay: 1 })).code,
    "daily_limit_exceeded");
  assert.equal(ledger.release(
    { claimKey: claimArgs("a").claimKey }).state, "released");
  assert.equal(ledger.claim(claimArgs("b", { maxPerDay: 1 })).state,
    "claimed");
  ledger.complete({ claimKey: claimArgs("b").claimKey,
                    receipt: { seq: 1 }, now: NOW });
  assert.equal(ledger.release(
    { claimKey: claimArgs("b").claimKey }).state, "sent");
});

test("claim resumed after UTC midnight counts against today", () => {
  const ledger = makeLedger();
  const beforeMidnight = Date.parse("2026-12-20T23:59:00Z");
  const afterMidnight = Date.parse("2026-12-21T00:01:00Z");
  const first = ledger.claim(claimArgs("late",
    { maxPerDay: 2, now: beforeMidnight }));
  assert.equal(first.state, "claimed");
  assert.equal(ledger.countToday(beforeMidnight), 1);
  // One other reply already accepted today; cap is 2.
  ledger.claim(claimArgs("today one",
    { maxPerDay: 2, now: afterMidnight }));
  const resumed = ledger.claim(claimArgs("late",
    { maxPerDay: 2, now: afterMidnight + 1000 }));
  assert.equal(resumed.state, "claimed");
  assert.equal(resumed.resumed, true);
  assert.equal(resumed.outgoingId, first.outgoingId);
  assert.equal(resumed.envelopeCreated, first.envelopeCreated);
  assert.equal(resumed.repliesToday, 2);
  assert.equal(ledger.countToday(afterMidnight), 2);
  assert.equal(ledger.countToday(beforeMidnight), 0); // yesterday freed
  // Today is now full: a further distinct claim is denied.
  assert.equal(ledger.claim(claimArgs("one too many",
    { maxPerDay: 2, now: afterMidnight + 2000 })).code,
    "daily_limit_exceeded");
});

test("stale claim resumed into a full today is denied and expired", () => {
  const ledger = makeLedger();
  const beforeMidnight = Date.parse("2026-12-20T23:59:00Z");
  const afterMidnight = Date.parse("2026-12-21T00:01:00Z");
  ledger.claim(claimArgs("late", { maxPerDay: 1, now: beforeMidnight }));
  ledger.claim(claimArgs("today", { maxPerDay: 1, now: afterMidnight }));
  const resumed = ledger.claim(claimArgs("late",
    { maxPerDay: 1, now: afterMidnight + 1000 }));
  assert.equal(resumed.state, "denied");
  assert.equal(resumed.code, "daily_limit_exceeded");
  assert.equal(resumed.claimExpired, true);
  assert.equal(ledger.countToday(afterMidnight), 1);
  // Expired, not wedged: next day the identical reply claims fresh.
  const nextDay = Date.parse("2026-12-22T00:01:00Z");
  const fresh = ledger.claim(claimArgs("late",
    { maxPerDay: 1, now: nextDay }));
  assert.equal(fresh.state, "claimed");
  assert.equal(fresh.resumed, false);
});

test("same-day resume does not re-check or double-count the cap", () => {
  const ledger = makeLedger();
  ledger.claim(claimArgs("only", { maxPerDay: 1 }));
  const resumed = ledger.claim(claimArgs("only",
    { maxPerDay: 1, now: NOW + 60_000 }));
  assert.equal(resumed.state, "claimed");
  assert.equal(resumed.resumed, true);
  assert.equal(resumed.repliesToday, 1);
  assert.equal(ledger.countToday(NOW), 1);
});

test("stale claims age out; cap resets next UTC day", () => {
  const ledger = makeLedger();
  ledger.claim(claimArgs("old", { maxPerDay: 1 }));
  const tomorrow = NOW + 25 * 3600 * 1000;
  const again = ledger.claim(claimArgs("old",
    { maxPerDay: 1, now: tomorrow }));
  assert.equal(again.state, "claimed");
  assert.equal(again.resumed, false);
});

test("attempted claim resumed into a full today is retained, not expired", () => {
  const ledger = makeLedger();
  const beforeMidnight = Date.parse("2026-12-20T23:59:00Z");
  const cappedDay = Date.parse("2026-12-21T00:01:00Z");
  const uncappedDay = Date.parse("2026-12-22T00:01:00Z");
  const first = ledger.claim(claimArgs("late",
    { maxPerDay: 1, now: beforeMidnight }));
  assert.equal(first.attempted, false);
  // Relay may have accepted; receipt lost.
  const marked = ledger.markAttempted({
    claimKey: claimArgs("late").claimKey,
    envelopeHash: sha("envelope"), now: beforeMidnight + 1000 });
  assert.equal(marked.attempted, true);
  assert.equal(marked.envelopeHash, sha("envelope"));
  // Capped day: another reply fills today first.
  ledger.claim(claimArgs("today", { maxPerDay: 1, now: cappedDay }));
  const denied = ledger.claim(claimArgs("late",
    { maxPerDay: 1, now: cappedDay + 1000 }));
  assert.equal(denied.state, "denied");
  assert.equal(denied.code, "daily_limit_exceeded");
  assert.equal(denied.claimRetained, true);
  assert.equal(denied.claimExpired, undefined);
  assert.equal(denied.outgoingId, first.outgoingId);
  assert.equal(denied.envelopeCreated, first.envelopeCreated);
  assert.equal(ledger.countToday(cappedDay), 1); // filler only
  // Later uncapped day: resumes byte-identical, counts that day once.
  const resumed = ledger.claim(claimArgs("late",
    { maxPerDay: 1, now: uncappedDay }));
  assert.equal(resumed.state, "claimed");
  assert.equal(resumed.resumed, true);
  assert.equal(resumed.outgoingId, first.outgoingId);
  assert.equal(resumed.envelopeCreated, first.envelopeCreated);
  assert.equal(resumed.attempted, true);
  assert.equal(resumed.envelopeHash, sha("envelope"));
  assert.equal(resumed.repliesToday, 1);
  assert.equal(ledger.countToday(uncappedDay), 1);
  assert.equal(ledger.countToday(beforeMidnight), 0);
  // Completing stores the original receipt; retry returns it.
  ledger.complete({ claimKey: claimArgs("late").claimKey,
                    receipt: { seq: 3, duplicate: true },
                    now: uncappedDay + 1000 });
  const retry = ledger.claim(claimArgs("late",
    { maxPerDay: 1, now: uncappedDay + 2000 }));
  assert.equal(retry.state, "sent");
  assert.equal(retry.receipt.seq, 3);
  assert.equal(ledger.countToday(uncappedDay), 1); // counted once
});

test("attempted claims never age out; markAttempted is idempotent", () => {
  const ledger = makeLedger();
  const first = ledger.claim(claimArgs("old", { maxPerDay: 1 }));
  ledger.markAttempted({ claimKey: claimArgs("old").claimKey,
                         envelopeHash: sha("env1"), now: NOW + 1 });
  const again = ledger.markAttempted({
    claimKey: claimArgs("old").claimKey,
    envelopeHash: sha("env2"), now: NOW + 2 });
  assert.equal(again.envelopeHash, sha("env1")); // first hash wins
  assert.equal(again.attemptedAt, NOW + 1);
  const muchLater = NOW + 30 * 24 * 3600 * 1000;
  const resumed = ledger.claim(claimArgs("old",
    { maxPerDay: 1, now: muchLater }));
  assert.equal(resumed.state, "claimed");
  assert.equal(resumed.resumed, true);
  assert.equal(resumed.outgoingId, first.outgoingId);
  assert.equal(resumed.envelopeCreated, first.envelopeCreated);
});

// A ledger DB as the pre-attempt-tracking code left it: old schema,
// one pending claim (possibly already sent, receipt lost), one
// completed row. Returns the db and the pending claim's args.
function legacyDb({ withColumns = false } = {}) {
  const db = new DatabaseSync(":memory:");
  db.exec(`CREATE TABLE replies (
    claim_key TEXT PRIMARY KEY, outgoing_id TEXT NOT NULL,
    state TEXT NOT NULL, day TEXT NOT NULL, reply_to TEXT NOT NULL,
    body_hash TEXT NOT NULL, envelope_created TEXT NOT NULL,
    receipt TEXT, created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL
    ${withColumns ? ", attempted_at INTEGER, envelope_hash TEXT" : ""})`);
  const pending = claimArgs("legacy", { maxPerDay: 1 });
  const done = claimArgs("done", { maxPerDay: 1 });
  const insert = db.prepare(`INSERT INTO replies (claim_key,
      outgoing_id, state, day, reply_to, body_hash, envelope_created,
      receipt, created_at, updated_at)
    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`);
  insert.run(pending.claimKey, outgoingIdFor(pending.claimKey),
    "claimed", "2026-12-20", JSON.stringify(KEY), pending.bodyHash,
    new Date(NOW).toISOString(), null, NOW, NOW);
  insert.run(done.claimKey, outgoingIdFor(done.claimKey),
    "sent", "2026-12-20", JSON.stringify(KEY), done.bodyHash,
    new Date(NOW).toISOString(), JSON.stringify({ seq: 1 }), NOW, NOW);
  return { db, pending, done };
}

test("pre-attempt-tracking schema migrates in place", () => {
  const { db } = legacyDb();
  const ledger = makeLedger(db);
  const claimed = ledger.claim(claimArgs("hi"));
  assert.equal(claimed.state, "claimed");
  assert.equal(claimed.attempted, false);
  const marked = ledger.markAttempted({
    claimKey: claimArgs("hi").claimKey,
    envelopeHash: sha("env"), now: NOW });
  assert.equal(marked.attempted, true);
});

test("migration backfills legacy pending claims as possibly sent", () => {
  for (const withColumns of [false, true]) {
    // withColumns: interim code added the columns without
    // backfilling; still no schema_version stamp, same treatment.
    const { db, pending, done } = legacyDb({ withColumns });
    const ledger = makeLedger(db);
    assert.equal(db.prepare(
      "SELECT value FROM ledger_meta WHERE key = 'schema_version'")
      .get().value, "2");
    // Pending legacy claim: attempted, at its creation time, no hash.
    const cappedDay = Date.parse("2026-12-21T00:01:00Z");
    const uncappedDay = Date.parse("2026-12-22T00:01:00Z");
    ledger.claim(claimArgs("filler",
      { maxPerDay: 1, now: cappedDay }));
    const denied = ledger.claim({ ...pending, now: cappedDay + 1000 });
    assert.equal(denied.state, "denied");
    assert.equal(denied.claimRetained, true,
      "legacy claim retained, not expired");
    assert.equal(denied.claimExpired, undefined);
    assert.equal(denied.attempted, true);
    assert.equal(denied.attemptedAt, NOW);
    assert.equal(denied.envelopeHash, null);
    assert.equal(denied.outgoingId, outgoingIdFor(pending.claimKey));
    // Completed legacy row untouched by the backfill.
    const doneRow = db.prepare(
      "SELECT attempted_at FROM replies WHERE claim_key = ?")
      .get(done.claimKey);
    assert.equal(doneRow.attempted_at, null);
    // Uncapped resume is byte-identical; markAttempted fills the
    // hash without overwriting the legacy attempted_at.
    const resumed = ledger.claim({ ...pending, now: uncappedDay });
    assert.equal(resumed.state, "claimed");
    assert.equal(resumed.resumed, true);
    assert.equal(resumed.envelopeCreated,
      new Date(NOW).toISOString());
    const marked = ledger.markAttempted({
      claimKey: pending.claimKey, envelopeHash: sha("env"),
      now: uncappedDay + 1000 });
    assert.equal(marked.attemptedAt, NOW);
    assert.equal(marked.envelopeHash, sha("env"));
    // Legacy claims never age out either.
    const muchLater = NOW + 30 * 24 * 3600 * 1000;
    const stillThere = ledger.claim({ ...pending, now: muchLater });
    assert.equal(stillThere.state, "claimed");
    assert.equal(stillThere.resumed, true);
  }
});

test("migration runs once: post-migration claims are not backfilled", () => {
  const { db, pending } = legacyDb();
  let ledger = makeLedger(db); // migration runs here
  // A claim created after the migration, never attempted.
  const fresh = ledger.claim(claimArgs("fresh",
    { maxPerDay: 10, now: NOW + 1000 }));
  assert.equal(fresh.attempted, false);
  // Restart: createLedger again on the same DB. The fresh claim must
  // stay never-attempted (gate is schema version, not NULL values),
  // and the legacy claim keeps its backfilled attempted_at.
  ledger = makeLedger(db);
  const cappedDay = Date.parse("2026-12-21T00:01:00Z");
  ledger.claim(claimArgs("filler", { maxPerDay: 1, now: cappedDay }));
  const freshDenied = ledger.claim(claimArgs("fresh",
    { maxPerDay: 1, now: cappedDay + 1000 }));
  assert.equal(freshDenied.state, "denied");
  assert.equal(freshDenied.claimExpired, true,
    "never-attempted post-migration claim still expires");
  const legacyDenied = ledger.claim(
    { ...pending, now: cappedDay + 2000 });
  assert.equal(legacyDenied.claimRetained, true);
  assert.equal(legacyDenied.attemptedAt, NOW);
});


const startArgs = (name, over={}) => ({claimKey:sha("start|"+name),
  fingerprintHash:sha("fingerprint|"+name), grantId:"epoch-1", roomEpoch:"0123456789abcdef0123456789abcdef",
  maxPerDay:4,maxStartsPerDay:2,cooldownSeconds:60,now:NOW,...over});

test("start and reply share the transactional daily cap; start-only pacing is distinct",()=>{
  const ledger=makeLedger();
  assert.equal(ledger.claim(claimArgs("ordinary",{maxPerDay:4})).state,"claimed");
  const a=ledger.claimStart(startArgs("first"));
  assert.equal(a.state,"claimed"); assert.equal(a.repliesToday,2);assert.equal(a.startsToday,1);
  const blocked=ledger.claimStart(startArgs("second",{now:NOW+1000}));
  assert.equal(blocked.code,"start_cooldown");assert.equal(blocked.retryAfter,59);
  const b=ledger.claimStart(startArgs("second",{now:NOW+61000}));assert.equal(b.state,"claimed");
  assert.equal(ledger.claimStart(startArgs("third",{now:NOW+122000})).code,"start_daily_limit_exceeded");
  assert.equal(ledger.claim(claimArgs("ordinary2",{maxPerDay:4})).state,"claimed");
  assert.equal(ledger.claimStart(startArgs("third",{now:NOW+122000})).code,"daily_limit_exceeded");
  assert.equal(ledger.countToday(NOW),4);
});
test("start ID binds fingerprint and grant epoch across retries and definitive refusal",()=>{
  const ledger=makeLedger();const a=ledger.claimStart(startArgs("first"));
  for(const over of [{fingerprintHash:sha("changed")},{grantId:"revoked-new"},{roomEpoch:"11111111111111111111111111111111"}])
    assert.equal(ledger.claimStart(startArgs("first",over)).code,"id_conflict");
  ledger.release({claimKey:startArgs("first").claimKey,now:NOW+1});
  assert.equal(ledger.countToday(NOW),0);
  assert.equal(ledger.claimStart(startArgs("first",{fingerprintHash:sha("changed")})).code,"id_conflict");
  const retry=ledger.claimStart(startArgs("first",{now:NOW+2}));
  assert.equal(retry.outgoingId,a.outgoingId);assert.equal(retry.envelopeCreated,a.envelopeCreated);
  assert.equal(ledger.markAttempted({claimKey:startArgs("first").claimKey,envelopeHash:sha("env"),now:NOW+3}).previouslyAttempted,false);
  assert.equal(ledger.markAttempted({claimKey:startArgs("first").claimKey,envelopeHash:sha("env"),now:NOW+4}).previouslyAttempted,true);
  const resumed=ledger.claimStart(startArgs("first",{now:NOW+4}));assert.equal(resumed.attempted,true);
  const receipt={seq:13};ledger.complete({claimKey:startArgs("first").claimKey,receipt,now:NOW+5});
  const duplicate=ledger.claimStart(startArgs("first",{now:NOW+6}));assert.equal(duplicate.duplicate,true);
  assert.deepEqual(duplicate.receipt,receipt);assert.equal(ledger.countToday(NOW),1);
});
test("start midnight retry preserves attempted reservation under cap denial",()=>{
  const ledger=makeLedger(), tomorrow=NOW+86400000;
  const a=ledger.claimStart(startArgs("first"));
  ledger.markAttempted({claimKey:startArgs("first").claimKey,envelopeHash:sha("env"),now:NOW+1});
  assert.equal(ledger.claimStart(startArgs("other",{now:tomorrow,maxStartsPerDay:1})).state,"claimed");
  const denied=ledger.claimStart(startArgs("first",{now:tomorrow,maxStartsPerDay:1}));
  assert.equal(denied.code,"start_daily_limit_exceeded");assert.equal(denied.claimRetained,true);
  const next=ledger.claimStart(startArgs("first",{now:tomorrow+86400000,maxStartsPerDay:1}));
  assert.equal(next.state,"claimed");assert.equal(next.outgoingId,a.outgoingId);assert.equal(next.envelopeCreated,a.envelopeCreated);
});

test("start refusal cannot release a concurrent attempted reservation",()=>{
  const ledger=makeLedger(), args=startArgs("race",{maxStartsPerDay:1});
  const claim=ledger.claimStart(args);
  const mark={claimKey:args.claimKey,envelopeHash:sha("env"),now:NOW+1};
  ledger.markAttempted(mark);
  ledger.markAttempted(mark);
  const rejected=ledger.release({claimKey:args.claimKey,now:NOW+2});
  assert.equal(rejected.claimRetained,true);
  assert.equal(ledger.countToday(NOW),1);
  assert.equal(ledger.claimStart(startArgs("other",{maxStartsPerDay:1,now:NOW+3})).code,"start_daily_limit_exceeded");
  ledger.complete({claimKey:args.claimKey,receipt:{seq:42},now:NOW+3});
  assert.equal(ledger.claimStart(args).outgoingId,claim.outgoingId);
  assert.equal(ledger.countToday(NOW),1);
});
test("start refusal before a competing mark prevents an unreserved write",()=>{
  const ledger=makeLedger(), args=startArgs("race");
  ledger.claimStart(args);
  const mark={claimKey:args.claimKey,envelopeHash:sha("env"),now:NOW+1};
  ledger.markAttempted(mark);
  assert.equal(ledger.release({claimKey:args.claimKey,now:NOW+2}).state,"released");
  assert.equal(ledger.markAttempted(mark).state,"released");
  assert.equal(ledger.countToday(NOW),0);
});

test("released start retries establish a new cooldown anchor without changing the envelope",()=>{
  const ledger=makeLedger(), first=startArgs("retry-anchor");
  const original=ledger.claimStart(first);
  assert.equal(original.state,"claimed");
  assert.equal(ledger.release({claimKey:first.claimKey,now:NOW+1000}).state,"released");
  assert.equal(ledger.countToday(NOW),0);
  const retry=ledger.claimStart(startArgs("retry-anchor",{now:NOW+10000}));
  assert.equal(retry.state,"claimed");
  assert.equal(retry.outgoingId,original.outgoingId);
  assert.equal(retry.envelopeCreated,original.envelopeCreated);
  assert.equal(retry.startsToday,1);
  const atOldBoundary=ledger.claimStart(startArgs("later",{now:NOW+60000}));
  assert.equal(atOldBoundary.code,"start_cooldown");
  assert.equal(atOldBoundary.retryAfter,10);
  const resumed=ledger.claimStart(startArgs("retry-anchor",{now:NOW+65000}));
  assert.equal(resumed.outgoingId,original.outgoingId);
  assert.equal(resumed.envelopeCreated,original.envelopeCreated);
  const afterRetryBoundary=ledger.claimStart(startArgs("later",{now:NOW+70000}));
  assert.equal(afterRetryBoundary.state,"claimed");
  assert.equal(afterRetryBoundary.startsToday,2);
});
