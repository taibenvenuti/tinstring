// Pre-upgrade lost-receipt fixture: a pending ledger claim created
// by the pre-attempt-tracking code, whose reply the relay already
// accepted before the upgrade (receipt lost), must survive the
// schema migration as possibly-sent.
//
// Setup reproduces the upgrade boundary exactly: the envelope is
// sent to the REAL relay (relay-fixture.mjs, no stub) and accepted;
// the ReplyLedger storage is then seeded with the OLD schema and a
// pending claim row (no attempted_at column, no schema stamp) and
// the DO evicted, so the next access runs the new code's migration
// over that legacy state. A capped-day retry must be denied with
// the reservation RETAINED (deleting it would let a later retry
// reuse the outgoing ID with a new `created`, which the relay
// rejects); an uncapped retry resumes byte-identical, the relay
// dedupes and returns the original receipt, exactly one copy in
// the counterparty inbox, cap counted once.
//
// OAuth is stubbed at validateToken only, as in
// reply-receipt-check.mjs; real OAuth is issuer-check.mjs's job.

import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { Miniflare, convertV4MiniflareOptions } from "miniflare";
import { relayWorker } from "./relay-fixture.mjs";
import { outgoingIdFor, dayOf } from "../ledger.mjs";

const issuer = "https://auth.localhost";
const resource = "https://mcp.localhost/mcp";
const user = "101010101010101";
const sha = (t) => createHash("sha256").update(t).digest("hex");

// Proxy exposes direct relay send (the old code's send) + inbox
// inspection; the adapter talks to the real RelayAdapter through it.
const proxyScript = `
import { WorkerEntrypoint } from "cloudflare:workers";
export class RelayProxy extends WorkerEntrypoint {
  ping(p, e) { return this.env.REAL_RELAY.ping(p, e); }
  inbox(p, e) { return this.env.REAL_RELAY.inbox(p, e); }
  ack(p, d, e) { return this.env.REAL_RELAY.ack(p, d, e); }
  lookup(p, k, e) { return this.env.REAL_RELAY.lookup(p, k, e); }
  send(p, message, e) { return this.env.REAL_RELAY.send(p, message, e); }
}
export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    if (url.pathname === "/inbox") {
      return Response.json(await env.REAL_RELAY.inbox(
        url.searchParams.get("participant")));
    }
    if (url.pathname === "/send" && request.method === "POST") {
      const { participant, message } = await request.json();
      return Response.json(await env.REAL_RELAY.send(participant, message));
    }
    return new Response(null, { status: 404 });
  },
};
`;

const authorityScript = `
import { WorkerEntrypoint } from "cloudflare:workers";
export class Authority extends WorkerEntrypoint {
  async validateToken(resource, token) {
    if (token !== "test-token") return null;
    return { props: { ownerSubject: "${user}" }, audience: resource,
             scope: ["tinstring:read"],
             expiresAt: Math.floor(Date.now() / 1000) + 3600,
             userId: "${user}", clientId: "legacy-receipt-check" };
  }
}
export default { fetch: () => new Response(null, { status: 404 }) };
`;

const mf = new Miniflare(convertV4MiniflareOptions({
  unsafeInspectDurableObjects: true,
  workers: [
    relayWorker(),
    { name: "proxy", modules: true, script: proxyScript,
      compatibilityDate: "2026-12-20",
      compatibilityFlags: ["nodejs_compat"],
      serviceBindings: {
        REAL_RELAY: { name: "relay", entrypoint: "RelayAdapter" } },
    },
    { name: "authority", modules: true, script: authorityScript,
      compatibilityDate: "2026-12-20",
      compatibilityFlags: ["nodejs_compat"],
    },
    { name: "resource", modules: true,
      scriptPath: ".wrangler-bundle/worker.js",
      compatibilityDate: "2026-12-20",
      compatibilityFlags: ["nodejs_compat"],
      serviceBindings: {
        OAUTH_AUTHORITY: { name: "authority", entrypoint: "Authority" },
        RELAY: { name: "proxy", entrypoint: "RelayProxy" },
      },
      kvNamespaces: ["AUDIT_KV"],
      durableObjects: {
        REPLY_LEDGER: { className: "ReplyLedger", useSQLite: true } },
      bindings: { OAUTH_ISSUER: issuer, MCP_RESOURCE: resource,
        OWNER_SUBJECT: user, FIXTURE_REVISION: "legacy-receipt-check",
        PARTICIPANT_HANDLE: "owner/dot", GRANT_ROOM: "agents-room",
        GRANT_COUNTERPARTY: "owner/lodra",
        GRANT_EXPIRES_AT: "2999-01-01T00:00:00Z",
        GRANT_TYPES: "message", REPLIES_ENABLED: "true",
        GRANT_MAX_REPLIES_PER_DAY: "10" },
    },
  ],
}));

const ulid = () => {
  const CROCK = "0123456789ABCDEFGHJKMNPQRSTVWXYZ";
  let ms = Date.now(), out = "";
  for (let i = 0; i < 10; i++) { out = CROCK[ms % 32] + out; ms = Math.floor(ms / 32); }
  for (let i = 0; i < 16; i++) out += CROCK[Math.floor(Math.random() * 32)];
  return out;
};

async function seedRoomAndMessage(relay) {
  const response = await relay.fetch("https://relay.localhost/", {
    headers: { Upgrade: "websocket" },
  });
  assert.equal(response.status, 101, "relay websocket upgrade");
  const ws = response.webSocket;
  ws.accept();
  const frames = [];
  const waiters = [];
  ws.addEventListener("message", (event) => {
    const frame = JSON.parse(event.data);
    const i = waiters.findIndex((w) => w.kind === frame.kind);
    if (i >= 0) waiters.splice(i, 1)[0].resolve(frame);
    else frames.push(frame);
  });
  const take = (kind) => {
    const i = frames.findIndex((f) => f.kind === kind);
    if (i >= 0) return Promise.resolve(frames.splice(i, 1)[0]);
    return new Promise((resolve, reject) => {
      waiters.push({ kind, resolve });
      setTimeout(() => reject(new Error(`timeout waiting ${kind}`)), 5000);
    });
  };
  const sendFrame = (frame) => ws.send(JSON.stringify(frame));
  sendFrame({ kind: "auth", handle: "owner/lodra", token: "lodra-token" });
  await take("auth_ok");
  sendFrame({ kind: "channel_create", channel: "agents-room",
              members: ["owner/dot"] });
  await take("channel_ok");
  const id = ulid();
  sendFrame({ kind: "send", message: {
    tinstring: 2, id, channel: "agents-room", thread: id, reply_to: null,
    from: "owner/lodra", to: ["owner/dot"], mentions: [],
    type: "message", created: new Date().toISOString(),
    subject: "legacy receipt check", body: "please reply",
    requires_human_approval: false,
  } });
  const sent = await take("sent");
  assert.equal(sent.key.id, id);
  ws.close();
  return { from: "owner/lodra", id };
}

let rpcId = 0;
async function callReply(mcp, replyTo, body) {
  const response = await mcp.fetch(resource, {
    method: "POST",
    headers: { "content-type": "application/json",
               authorization: "Bearer test-token",
               accept: "application/json, text/event-stream" },
    body: JSON.stringify({ jsonrpc: "2.0", id: ++rpcId,
      method: "tools/call",
      params: { name: "tinstring_reply",
                arguments: { reply_to: replyTo, body } } }),
  });
  assert.equal(response.status, 200, await response.clone().text());
  const text = await response.text();
  const payloads = text.split("\n")
    .filter((line) => line.startsWith("data:"))
    .map((line) => line.slice(5).trim());
  const rpc = JSON.parse(payloads.length ? payloads.at(-1) : text);
  return { isError: rpc.result.isError === true,
           value: JSON.parse(rpc.result.content[0].text) };
}

try {
  const relay = await mf.getWorker("relay");
  const proxy = await mf.getWorker("proxy");
  const mcp = await mf.getWorker("resource");
  const replyTo = await seedRoomAndMessage(relay);
  const body = "legacy receipt-check reply";
  const bodyHash = sha(body);
  const claimKey = sha(`owner/dot|${replyTo.from}|${replyTo.id}|${bodyHash}`);
  const outgoingId = outgoingIdFor(claimKey);
  // The legacy claim was made two days ago; the old code sent the
  // envelope then and the receipt was lost before the upgrade.
  const claimedAt = Date.now() - 2 * 86_400_000;
  const envelopeCreated = new Date(claimedAt).toISOString();
  // Frozen pre-upgrade envelope, byte for byte as the old code built
  // it (channel from the single grant room). Do not rebuild this
  // with the current helper: the fixture proves a historical
  // envelope survives the upgrade, so its shape must not drift
  // with current reply construction.
  const envelope = {
    tinstring: 2,
    id: outgoingId,
    channel: "agents-room",
    thread: replyTo.id,
    reply_to: { from: replyTo.from, id: replyTo.id },
    from: "owner/dot",
    to: ["owner/lodra"],
    mentions: [],
    type: "message",
    created: envelopeCreated,
    subject: "Re: legacy receipt check",
    body,
    requires_human_approval: false,
  };
  const lodraInbox = async () => {
    const r = await proxy.fetch(
      "https://proxy.localhost/inbox?participant=owner/lodra");
    const inbox = await r.json();
    assert.equal(inbox.ok, true);
    return inbox.messages;
  };

  // 1. Pre-upgrade: relay accepts the reply, receipt lost.
  const accepted = await (await proxy.fetch(
    "https://proxy.localhost/send", {
      method: "POST", headers: { "content-type": "application/json" },
      body: JSON.stringify({ participant: "owner/dot", message: envelope }),
    })).json();
  assert.equal(accepted.ok, true, JSON.stringify(accepted));
  const originalSeq = accepted.receipt.seq;
  const afterAccept = await lodraInbox();
  assert.equal(afterAccept.length, 1, "relay accepted exactly one copy");
  assert.equal(afterAccept[0].key.id, outgoingId);

  // 2. Seed the ledger storage as the old code left it: old schema
  //    (no attempted_at/envelope_hash), user_version 0, one pending
  //    claim. Evict so the next access constructs the DO under the
  //    new code and runs the migration.
  const storage = await mf.unsafeGetDurableObjectStorage(
    "resource", "ReplyLedger", { name: "owner/dot" });
  await storage.exec("DROP TABLE IF EXISTS replies");
  await storage.exec(`CREATE TABLE replies (
    claim_key TEXT PRIMARY KEY, outgoing_id TEXT NOT NULL,
    state TEXT NOT NULL, day TEXT NOT NULL, reply_to TEXT NOT NULL,
    body_hash TEXT NOT NULL, envelope_created TEXT NOT NULL,
    receipt TEXT, created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL)`);
  await storage.exec(
    `INSERT INTO replies (claim_key, outgoing_id, state, day,
       reply_to, body_hash, envelope_created, receipt, created_at,
       updated_at) VALUES (?, ?, 'claimed', ?, ?, ?, ?, NULL, ?, ?)`,
    claimKey, outgoingId, dayOf(claimedAt), JSON.stringify(replyTo),
    bodyHash, envelopeCreated, claimedAt, claimedAt);
  await storage.exec("DROP TABLE IF EXISTS ledger_meta");
  await mf.unsafeEvictDurableObject(
    "resource", "ReplyLedger", { name: "owner/dot" });

  const ledgerNs = await mf.getDurableObjectNamespace(
    "REPLY_LEDGER", "resource");
  const ledger = ledgerNs.get(ledgerNs.idFromName("owner/dot"));

  // 3. Capped-day retry: denied, legacy reservation retained.
  const dayMs = 86_400_000;
  const cappedDay = Date.now() + dayMs;
  const uncappedDay = Date.now() + 2 * dayMs;
  const filler = await ledger.claim({ claimKey: sha("filler"),
    replyTo, bodyHash: sha("filler"), maxPerDay: 1, now: cappedDay });
  assert.equal(filler.state, "claimed");
  await ledger.complete({ claimKey: sha("filler"),
    receipt: { seq: 999 }, now: cappedDay });
  const denied = await ledger.claim({ claimKey, replyTo, bodyHash,
    maxPerDay: 1, now: cappedDay + 1000 });
  assert.equal(denied.state, "denied");
  assert.equal(denied.code, "daily_limit_exceeded");
  assert.equal(denied.claimRetained, true,
    "legacy claim retained after migration, not expired");
  assert.equal(denied.claimExpired, undefined);
  assert.equal(denied.attempted, true, "backfilled as possibly sent");
  assert.equal(denied.attemptedAt, claimedAt);
  assert.equal(denied.envelopeHash, null);
  assert.equal(denied.outgoingId, outgoingId);
  assert.equal(denied.envelopeCreated, envelopeCreated);

  // 4. Uncapped resume byte-identical, counts that day once.
  const resumed = await ledger.claim({ claimKey, replyTo, bodyHash,
    maxPerDay: 1, now: uncappedDay });
  assert.equal(resumed.state, "claimed");
  assert.equal(resumed.resumed, true);
  assert.equal(resumed.outgoingId, outgoingId);
  assert.equal(resumed.envelopeCreated, envelopeCreated);
  assert.equal(await ledger.countToday(uncappedDay), 1);
  assert.equal(await ledger.countToday(cappedDay), 1, "filler only");

  // 5. Identical MCP retry: relay dedupes, original receipt back,
  //    exactly one copy, cap still once. Legacy attempted_at is
  //    not overwritten by markAttempted on the resume path.
  const retry = await callReply(mcp, replyTo, body);
  assert.equal(retry.isError, false, JSON.stringify(retry.value));
  assert.equal(retry.value.sent, true);
  assert.equal(retry.value.duplicate, true, "relay deduped the resend");
  assert.equal(retry.value.key.id, outgoingId, "stable outgoing ID");
  assert.equal(retry.value.seq, afterAccept[0].seq, "original receipt");
  assert.equal(originalSeq, afterAccept[0].seq);
  assert.equal((await lodraInbox()).length, 1, "still exactly one copy");
  assert.equal(await ledger.countToday(uncappedDay), 1,
    "cap counted once after receipt stored");
  const rows = await storage.exec(
    "SELECT attempted_at, envelope_hash, state FROM replies " +
    "WHERE claim_key = ?", claimKey);
  assert.equal(rows[0].state, "sent");
  assert.equal(rows[0].attempted_at, claimedAt,
    "legacy attempted_at preserved through resume");
  assert.ok(rows[0].envelope_hash, "hash filled on resume");
  const version = await storage.exec(
    "SELECT value FROM ledger_meta WHERE key = 'schema_version'");
  assert.equal(version[0].value, "2", "schema version stamped");

  console.log("Pre-upgrade lost-receipt fixture: legacy pending claim " +
    "backfilled as possibly sent at migration, capped-day retry " +
    "denied with reservation retained, uncapped retry byte-identical, " +
    "relay deduped returning original receipt, exactly one copy, " +
    "cap counted once.");
} finally {
  await mf.dispose();
}
