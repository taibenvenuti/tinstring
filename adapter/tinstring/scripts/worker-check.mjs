import assert from "node:assert/strict";
import { Miniflare, convertV4MiniflareOptions } from "miniflare";
import { relayWorker } from "./relay-fixture.mjs";

const origin = "https://mcp.example.invalid";
const issuer = "https://auth.example.invalid";
const mf = new Miniflare(convertV4MiniflareOptions({
  workers: [
    relayWorker(),
    { ...relayWorker(), name: "relay-dev",
      bindings: { ...relayWorker().bindings, TINSTRING_DEV_ALLOW_HTTP: "1" } },
    { name: "resource", modules: true,
  scriptPath: ".wrangler-bundle/worker.js",
  compatibilityDate: "2026-12-20",
  compatibilityFlags: ["nodejs_compat"],
  bindings: {
    MCP_RESOURCE: origin + "/mcp",
    OAUTH_ISSUER: issuer,
    OWNER_SUBJECT: "synthetic-owner",
    FIXTURE_REVISION: "synthetic-v1",
    PARTICIPANT_HANDLE: "owner/dot",
    GRANT_ROOM: "agents-room",
    GRANT_COUNTERPARTY: "owner/lodra",
    GRANT_EXPIRES_AT: "2999-01-01T00:00:00Z",
    GRANT_TYPES: "message",
    REPLIES_ENABLED: "false",
  },
  durableObjects: { REPLY_LEDGER: { className: "ReplyLedger", useSQLite: true } },
  kvNamespaces: ["AUDIT_KV"],
  // This test must never authenticate a caller. No remote issuer is contacted.
  serviceBindings: {
    OAUTH_AUTHORITY: () => new Response(null, { status: 503 }),
    RELAY: { name: "relay", entrypoint: "RelayAdapter" },
  },
    },
  ],
}));

try {
  const relay = await mf.getWorker("relay");
  for (const endpoint of ["http://relay.example.invalid/",
                          "http://relay.example.invalid/owner-monitor/v1/messages",
                          "http://127.0.0.1:8787/healthz"]) {
    const blocked = await relay.fetch(endpoint, {
      headers: { Upgrade: "websocket", "X-Forwarded-Proto": "https",
                 Authorization: "Bearer synthetic-test-credential" },
    });
    assert.equal(blocked.status, 403, endpoint);
    assert.ok(!blocked.webSocket);
    assert.equal(blocked.headers.get("cache-control"), "no-store");
  }
  assert.equal((await relay.fetch("https://relay.example.invalid/healthz")).status, 200);
  const localRelay = await mf.getWorker("relay-dev");
  assert.equal((await localRelay.fetch("http://127.0.0.1:8787/healthz")).status, 200);
  assert.equal((await localRelay.fetch("http://relay.example.invalid/healthz")).status, 403);
  const localUpgrade = await localRelay.fetch("http://127.0.0.1:8787/", {
    headers: { Upgrade: "websocket" },
  });
  assert.equal(localUpgrade.status, 101);
  localUpgrade.webSocket.accept();
  localUpgrade.webSocket.close(1000, "test complete");
  console.log("Public relay requires HTTPS before upgrade/monitor; explicit loopback development works.");

  const resource = await mf.getWorker("resource");
  for (const endpoint of ["http://mcp.example.invalid/mcp",
                          "https://other.example.invalid/mcp"]) {
    const blocked = await resource.fetch(endpoint, {
      method: "POST",
      headers: { "content-type": "application/json",
                 Authorization: "Bearer synthetic-test-credential",
                 "X-Forwarded-Proto": "https" },
      body: JSON.stringify({ jsonrpc: "2.0", id: 1, method: "tools/list" }),
    });
    assert.equal(blocked.status, 404, endpoint);
  }
  assert.equal((await resource.fetch("http://mcp.example.invalid/.well-known/oauth-protected-resource/mcp")).status, 404);
  assert.equal((await resource.fetch("https://other.example.invalid/.well-known/oauth-protected-resource/mcp")).status, 404);
  console.log("MCP rejects HTTP and alternate origin before token validation.");

  const challenge = await resource.fetch(origin + "/mcp", {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ jsonrpc: "2.0", id: 1, method: "tools/list" }),
  });
  assert.equal(challenge.status, 401);
  assert.match(challenge.headers.get("www-authenticate"), /resource_metadata/);
  const metadata = await resource.fetch(origin + "/.well-known/oauth-protected-resource/mcp");
  assert.equal(metadata.status, 200);
  const payload = await metadata.json();
  assert.equal(payload.resource, origin + "/mcp");
  assert.deepEqual(payload.authorization_servers, [issuer]);
  console.log("Bundled Worker denied unauthenticated tool discovery and advertised expected OAuth metadata.");
} finally {
  await mf.dispose();
}
