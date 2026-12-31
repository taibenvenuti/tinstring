// Actual bundled MCP discovery/initialization, isolated synthetic OAuth token.
import assert from "node:assert/strict";
import { Miniflare, convertV4MiniflareOptions } from "miniflare";
import { TWOLT_INSTRUCTIONS } from "../twolt.mjs";
import { relayWorker } from "./relay-fixture.mjs";

const resource = "https://mcp.example.invalid/mcp";
const issuer = "https://auth.example.invalid";
const user = "synthetic-owner";
const authority = `
import { WorkerEntrypoint } from "cloudflare:workers";
export class Authority extends WorkerEntrypoint {
  async validateToken(resource, token) {
    if (token !== "test-token") return null;
    return { props: { ownerSubject: "${user}" }, audience: resource,
      scope: ["tinstring:read"], expiresAt: Math.floor(Date.now()/1000)+3600,
      userId: "${user}", clientId: "twolt-check" };
  }
}
export default { fetch: () => new Response(null, {status:404}) };
`;
const cases = [["default", undefined], ["disabled", "false"],
  ["enabled", "true"], ["invalid", "TRUE"]];
const mf = new Miniflare(convertV4MiniflareOptions({workers: [
  relayWorker(),
  {name:"authority", modules:true, script:authority,
    compatibilityDate:"2026-12-20", compatibilityFlags:["nodejs_compat"]},
  ...cases.map(([name, value]) => ({name, modules:true,
    scriptPath:".wrangler-bundle/worker.js", compatibilityDate:"2026-12-20",
    compatibilityFlags:["nodejs_compat"],
    serviceBindings:{OAUTH_AUTHORITY:{name:"authority",entrypoint:"Authority"},
      RELAY:{name:"relay",entrypoint:"RelayAdapter"}},
    kvNamespaces:["AUDIT_KV"],
    durableObjects:{REPLY_LEDGER:{className:"ReplyLedger",useSQLite:true}},
    bindings:{MCP_RESOURCE:resource,OAUTH_ISSUER:issuer,OWNER_SUBJECT:user,
      FIXTURE_REVISION:"twolt-check",PARTICIPANT_HANDLE:"owner/dot",
      GRANT_ROOM:"agents-room",GRANT_COUNTERPARTY:"owner/lodra",
      GRANT_EXPIRES_AT:"2999-01-01T00:00:00Z",GRANT_TYPES:"message",
      REPLIES_ENABLED:"false",...(value === undefined ? {} : {TINSTRING_TWOLT:value})}
  }))
]}));

async function rpc(worker, method, params, token=true) {
  return worker.fetch(resource, {method:"POST", headers:{
    "content-type":"application/json",accept:"application/json, text/event-stream",
    ...(params?._meta ? {"MCP-Protocol-Version": "2026-07-28", "Mcp-Method":method} : {}),
    ...(token ? {authorization:"Bearer test-token"} : {})},
    body:JSON.stringify({jsonrpc:"2.0",id:1,method,...(params ? {params} : {})})});
}
async function result(response) {
  const raw = await response.text();
  assert.equal(response.status, 200, raw);
  const data = response.headers.get("content-type")?.includes("text/event-stream")
    ? raw.split("\n").find(line => line.startsWith("data:"))?.slice(5)
    : raw;
  const payload = JSON.parse(data);
  assert.ok(payload.result && !payload.error, raw);
  return payload.result;
}
try {
  let baseline;
  for (const [name, value] of cases) {
    const worker = await mf.getWorker(name);
    const expected = value === "true" ? TWOLT_INSTRUCTIONS : undefined;
    const params = {protocolVersion:"2025-11-25", capabilities:{},
      clientInfo:{name:"twolt-fixture",version:"1.0.0"}};
    const unauth = await rpc(worker,"initialize",params,false);
    assert.equal(unauth.status,401);
    assert.equal((await result(await rpc(worker,"initialize",params))).instructions,expected);
    const modern = {_meta:{"io.modelcontextprotocol/protocolVersion":"2026-07-28",
      "io.modelcontextprotocol/clientCapabilities":{},
      "io.modelcontextprotocol/clientInfo":params.clientInfo}};
    assert.equal((await rpc(worker,"server/discover",modern,false)).status,401);
    assert.equal((await result(await rpc(worker,"server/discover",modern))).instructions,expected);
    const listed = await result(await rpc(worker,"tools/list",{}));
    if (!baseline) baseline = listed.tools;
    assert.deepEqual(listed.tools,baseline,"TWOLT must not change tools or grants");
  }
  console.log("PASS hosted MCP TWOLT exact opt-in on initialize and discover, unchanged tools and authorization");
} finally {
  await mf.dispose();
}
