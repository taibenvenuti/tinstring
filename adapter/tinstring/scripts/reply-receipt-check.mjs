// Lost-receipt integration test: real relay acceptance, receipt lost
// before the ledger completes, identical retry.
//
// Unlike ledger.test.mjs (ledger state only), this runs the bundled
// adapter Worker in Miniflare against the REAL relay worker.js
// (relay-fixture.mjs, no stub) and drives tinstring_reply end to end. A
// fault-injection proxy sits on the RELAY service binding: on the
// first send it forwards to the real RelayAdapter, waits for the
// relay to accept, then throws instead of returning the receipt —
// the crash-after-accept window. The adapter must report
// outcome_unknown (never "failed closed"), and an identical retry
// must resume the same claim, re-send the byte-identical envelope,
// dedupe at the relay on (sender, id), and store the receipt. A
// third identical call returns the stored receipt. Throughout, the
// counterparty inbox holds exactly one copy and the daily cap is
// counted once.
//
// Between the loss and the retry, the ledger is also driven (via its
// DO RPC, explicit `now`) through Dot's capped-day edge case: the
// attempted claim resumed on a later UTC day whose cap is already
// full must be denied with the reservation RETAINED (never deleted —
// deleting it would let a later retry reuse the outgoing ID with a
// new `created`, which the relay would reject), and an uncapped
// later day resumes it byte-identical, counting that day once.
//
// OAuth itself is covered by issuer-check.mjs against the real
// authority Worker; here OAUTH_AUTHORITY is a minimal validateToken
// entrypoint so this test stays about the reply path.

import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { Miniflare, convertV4MiniflareOptions } from "miniflare";
import { relayWorker } from "./relay-fixture.mjs";

const issuer = "https://auth.localhost";
const resource = "https://mcp.localhost/mcp";
const user = "101010101010101";
const loopMode = process.argv.includes("--loop");
const dailyLimit = loopMode ? 3 : process.argv.includes("--unlimited") ? "unlimited" : 10;

// Fault-injection proxy + seeding/inspection endpoints. Module-level
// flag: Miniflare runs this worker in one isolate for the test.
const proxyScript = `
import { WorkerEntrypoint } from "cloudflare:workers";
let dropNextReceipt = false;
export class RelayProxy extends WorkerEntrypoint {
  ping(p, e) { return this.env.REAL_RELAY.ping(p, e); }
  inbox(p, e) { return this.env.REAL_RELAY.inbox(p, e); }
  ack(p, d, e) { return this.env.REAL_RELAY.ack(p, d, e); }
  lookup(p, k, e) { return this.env.REAL_RELAY.lookup(p, k, e); }
  async send(p, message, e) {
    const result = await this.env.REAL_RELAY.send(p, message, e);
    if (dropNextReceipt && result.ok) {
      dropNextReceipt = false;
      // Relay accepted; receipt never reaches the adapter.
      throw new Error("simulated receipt loss after relay accept");
    }
    return result;
  }
}
export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    if (url.pathname === "/arm") { dropNextReceipt = true; return new Response("armed"); }
    if (url.pathname === "/inbox") {
      return Response.json(await env.REAL_RELAY.inbox(url.searchParams.get("participant")));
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
             userId: "${user}", clientId: "receipt-check" };
  }
}
export default { fetch: () => new Response(null, { status: 404 }) };
`;

const mf = new Miniflare(convertV4MiniflareOptions({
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
        OWNER_SUBJECT: user, FIXTURE_REVISION: "receipt-check",
        PARTICIPANT_HANDLE: "owner/dot", GRANT_ROOM: "agents-room",
        GRANT_COUNTERPARTY: "owner/lodra",
        GRANT_EXPIRES_AT: "2999-01-01T00:00:00Z",
        GRANT_TYPES: "message", REPLIES_ENABLED: "true",
        GRANT_MAX_REPLIES_PER_DAY: String(dailyLimit) },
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

async function openRoom(relay) {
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
  const thread = ulid();
  async function sendMessage(body, subject, previous = null) {
    const id = previous ? ulid() : thread;
    sendFrame({ kind: "send", message: {
      tinstring: 2, id, channel: "agents-room", thread, reply_to: previous,
      from: "owner/lodra", to: ["owner/dot"], mentions: [],
      type: "message", created: new Date().toISOString(), subject, body,
      requires_human_approval: false,
    } });
    const sent = await take("sent");
    assert.equal(sent.key.id, id);
    return { from: "owner/lodra", id };
  }
  return { sendMessage, close: () => ws.close() };
}

async function seedRoomAndMessage(relay) {
  const room = await openRoom(relay);
  try { return await room.sendMessage("please reply", "receipt check"); }
  finally { room.close(); }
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
  // Streamable HTTP may answer as SSE; take the last data: payload.
  const payloads = text.split("\n")
    .filter((line) => line.startsWith("data:"))
    .map((line) => line.slice(5).trim());
  const rpc = JSON.parse(payloads.length ? payloads.at(-1) : text);
  const toolText = rpc.result.content[0].text;
  return { isError: rpc.result.isError === true,
           value: JSON.parse(toolText) };
}

async function checkReceipts() {
  const relay = await mf.getWorker("relay");
  const proxy = await mf.getWorker("proxy");
  const mcp = await mf.getWorker("resource");
  const replyTo = await seedRoomAndMessage(relay);
  const body = "receipt-check reply";
  const lodraInbox = async () => {
    const r = await proxy.fetch(
      "https://proxy.localhost/inbox?participant=owner/lodra");
    const inbox = await r.json();
    assert.equal(inbox.ok, true);
    return inbox.messages;
  };
  assert.equal((await lodraInbox()).length, 0);

  // 1. Relay accepts, receipt is dropped: outcome_unknown, and the
  //    counterparty already holds the one copy.
  await proxy.fetch("https://proxy.localhost/arm");
  const first = await callReply(mcp, replyTo, body);
  assert.equal(first.isError, true);
  assert.equal(first.value.error.code, "outcome_unknown");
  const afterFirst = await lodraInbox();
  assert.equal(afterFirst.length, 1, "relay accepted exactly one copy");
  const outgoingId = afterFirst[0].key.id;
  assert.equal(afterFirst[0].message.body, body);
  assert.deepEqual(afterFirst[0].message.reply_to, replyTo);

  // 2. Capped-day resume of the attempted claim: denied for that
  //    day, reservation retained byte-identical; uncapped later day
  //    resumes it and counts that day once. Driven via ledger RPC
  //    with explicit timestamps (the Worker clock is real time).
  const sha = (t) => createHash("sha256").update(t).digest("hex");
  const claimKey = sha(`owner/dot|${replyTo.from}|${replyTo.id}|${sha(body)}`);
  const ledgerNs = await mf.getDurableObjectNamespace(
    "REPLY_LEDGER", "resource");
  const ledger = ledgerNs.get(ledgerNs.idFromName("owner/dot"));
  const dayMs = 86_400_000;
  const cappedDay = Date.now() + dayMs;
  const uncappedDay = Date.now() + 2 * dayMs;
  // Fill the capped day (cap 1 for this drive) with another reply.
  const filler = await ledger.claim({ claimKey: sha("filler"),
    replyTo, bodyHash: sha("filler"), maxPerDay: 1, now: cappedDay });
  assert.equal(filler.state, "claimed");
  await ledger.complete({ claimKey: sha("filler"),
    receipt: { seq: 999 }, now: cappedDay });
  const denied = await ledger.claim({ claimKey, replyTo,
    bodyHash: sha(body), maxPerDay: 1, now: cappedDay + 1000 });
  assert.equal(denied.state, "denied");
  assert.equal(denied.code, "daily_limit_exceeded");
  assert.equal(denied.claimRetained, true, "attempted claim retained");
  assert.equal(denied.claimExpired, undefined);
  assert.equal(denied.outgoingId, outgoingId);
  assert.equal(denied.attempted, true);
  const envelopeCreated = denied.envelopeCreated;
  const resumed = await ledger.claim({ claimKey, replyTo,
    bodyHash: sha(body), maxPerDay: 1, now: uncappedDay });
  assert.equal(resumed.state, "claimed");
  assert.equal(resumed.resumed, true, "retained, not fresh-claimed");
  assert.equal(resumed.outgoingId, outgoingId);
  assert.equal(resumed.envelopeCreated, envelopeCreated,
    "byte-identical envelope reservation");
  assert.equal(resumed.repliesToday, 1);
  assert.equal(await ledger.countToday(uncappedDay), 1,
    "cap counted once, on resume day");
  assert.equal(await ledger.countToday(cappedDay), 1, "filler only");

  // 3. Identical retry through the MCP tool resumes the claim,
  //    re-sends the identical envelope, relay dedupes and returns
  //    the original receipt, which is stored.
  const retry = await callReply(mcp, replyTo, body);
  assert.equal(retry.isError, false, JSON.stringify(retry.value));
  assert.equal(retry.value.sent, true);
  assert.equal(retry.value.daily_limit, dailyLimit);
  assert.equal(retry.value.duplicate, true, "relay deduped the resend");
  assert.equal(retry.value.key.id, outgoingId, "stable outgoing ID");
  assert.equal(retry.value.seq, afterFirst[0].seq, "original receipt");
  assert.equal((await lodraInbox()).length, 1, "still exactly one copy");
  assert.equal(await ledger.countToday(uncappedDay), 1,
    "cap still counted once after receipt stored");

  // 4. Third identical call returns the stored receipt, sends nothing.
  const third = await callReply(mcp, replyTo, body);
  assert.equal(third.isError, false);
  assert.equal(third.value.sent, true);
  assert.equal(third.value.daily_limit, dailyLimit);
  assert.equal(third.value.duplicate, true);
  assert.equal(third.value.key.id, outgoingId);
  assert.equal(third.value.seq, afterFirst[0].seq);
  assert.equal((await lodraInbox()).length, 1);

  console.log("Lost-receipt integration: relay accepted, receipt dropped " +
    "(outcome_unknown), capped-day resume denied with reservation " +
    "retained, uncapped resume byte-identical, identical retry " +
    "deduped at relay returning original receipt, stored receipt " +
    "returned, exactly one copy, cap counted once.");
}

// A server-confirmed loop refusal is not an uncertain delivery. Compare
// one live websocket peer and the real MCP adapter against the same relay;
// the rejected third pong must not use the third daily reply slot.
async function checkLoop() {
  const relay = await mf.getWorker("relay");
  const proxy = await mf.getWorker("proxy");
  const mcp = await mf.getWorker("resource");
  const room = await openRoom(relay);
  const ledgerNs = await mf.getDurableObjectNamespace("REPLY_LEDGER", "resource");
  const ledger = ledgerNs.get(ledgerNs.idFromName("owner/dot"));
  const lodraInbox = async () => {
    const r = await proxy.fetch("https://proxy.localhost/inbox?participant=owner/lodra");
    const inbox = await r.json();
    assert.equal(inbox.ok, true);
    return inbox.messages;
  };
  try {
    let previous = null, target;
    for (let i = 0; i < 3; i++) {
      target = await room.sendMessage("ping", "loop check", previous);
      const result = await callReply(mcp, target, "pong");
      if (i < 2) {
        assert.equal(result.isError, false, JSON.stringify(result));
        assert.equal(result.value.replies_today, i + 1);
        assert.equal(result.value.daily_limit, 3);
        previous = result.value.key;
      } else {
        assert.equal(result.isError, true);
        assert.equal(result.value.error.code, "loop_detected");
      }
    }
    assert.equal((await lodraInbox()).length, 2, "third pong not delivered");
    assert.equal(await ledger.countToday(Date.now()), 2, "refused claim released");
    const progress = await callReply(mcp, target, "new information instead");
    assert.equal(progress.isError, false, JSON.stringify(progress));
    assert.equal(progress.value.replies_today, 3, "remaining slot usable");
    const retry = await callReply(mcp, target, "new information instead");
    assert.equal(retry.isError, false);
    assert.equal(retry.value.duplicate, true);
    assert.equal(retry.value.seq, progress.value.seq);
    const inbox = await lodraInbox();
    assert.equal(inbox.length, 3);
    assert.equal(inbox.filter(x => x.message.body === "pong").length, 2);
    assert.equal(await ledger.countToday(Date.now()), 3, "no duplicate count");
    console.log("MCP loop integration: explicit loop_detected, no delivery or daily slot used, novel reply and identical retry succeed once.");
  } finally { room.close(); }
}

try {
  if (loopMode) await checkLoop();
  else await checkReceipts();
} finally {
  await mf.dispose();
}
