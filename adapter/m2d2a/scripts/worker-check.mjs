import assert from "node:assert/strict";
import { Miniflare, convertV4MiniflareOptions } from "miniflare";

const origin = "https://mcp.example.invalid";
const issuer = "https://auth.example.invalid";
const mf = new Miniflare(convertV4MiniflareOptions({
  workers: [
    { name: "relay", modules: true, compatibilityDate: "2026-12-20",
      compatibilityFlags: ["nodejs_compat"],
      script: `
        import { WorkerEntrypoint } from "cloudflare:workers";
        export class RelayAdapter extends WorkerEntrypoint {
          async ping(participant) { return { ok: true, participant }; }
          async inbox(participant) {
            return { ok: true, participant, messages: [] };
          }
        }
        export default { async fetch() { return new Response(null, {status: 404}); } };
      ` },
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
  },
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
  const resource = await mf.getWorker("resource");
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
