import assert from "node:assert/strict";
import { Miniflare, convertV4MiniflareOptions } from "miniflare";
import { SignJWT, exportJWK, generateKeyPair } from "jose";
import { createHash } from "node:crypto";
import { relayWorker } from "./relay-fixture.mjs";

const issuer = "https://auth.localhost";
const resource = "https://mcp.localhost/mcp";
const callback = "https://chatgpt.com/connector_platform_oauth_redirect";
const googleCallback = issuer + "/oauth/google/callback";
const user = "101010101010101";
const bootstrap = process.argv.includes("--bootstrap") || process.env.BOOTSTRAP === "1";
const email = "owner-fixture@gmail.com";
const googleClient = "fake-validation.apps.googleusercontent.com";
const {privateKey, publicKey} = await generateKeyPair("RS256", {extractable:true});
const jwk = { ...await exportJWK(publicKey), kid:"synthetic-signing", alg:"RS256", use:"sig" };
let googleTxn, googleTokenRequests = 0;

// The only external provider in this test is intercepted by the test harness.
// Neither Worker ships with mock transport, signing keys, or a token minting test route.
async function fakeGoogle(outbound) {
  const request = outbound;
  const target = new URL(request.url);
  if (target.href === "https://www.googleapis.com/oauth2/v3/certs") {
    return Response.json({keys:[jwk]});
  }
  if (target.href === "https://oauth2.googleapis.com/token" && googleTxn) {
    googleTokenRequests++;
    const form = await request.formData();
    assert.equal(form.get("client_id"), googleClient);
    assert.equal(form.get("redirect_uri"), googleCallback);
    assert.equal(form.get("code"), "google-test-code");
    assert.equal(createHash("sha256").update(String(form.get("code_verifier"))).digest("base64url"), googleTxn.get("code_challenge"));
    return Response.json({ id_token: await new SignJWT({
      nonce: googleTxn.get("nonce"), email, email_verified:true, azp:googleClient,
    }).setProtectedHeader({ alg:"RS256", kid:jwk.kid }).setIssuer("https://accounts.google.com")
      .setAudience(googleClient).setSubject(user).setIssuedAt().setExpirationTime("2m").sign(privateKey) });
  }
  return new Response(null,{status:502});
}

const flags=["nodejs_compat"];
const mf = new Miniflare(convertV4MiniflareOptions({
  workers:[
    relayWorker(),
    { name:"authority", modules:true, scriptPath:".wrangler-auth-bundle/authority.js",
      compatibilityDate:"2026-12-20", compatibilityFlags:flags,
      kvNamespaces:["OAUTH_KV"], outboundService:fakeGoogle,
      bindings:{
        OAUTH_ISSUER:issuer, MCP_RESOURCE:resource, GOOGLE_CLIENT_ID:googleClient,
        GOOGLE_CLIENT_SECRET:"synthetic-test-secret", GOOGLE_OWNER_EMAIL:email, OWNER_SUBJECT:bootstrap ? "" : user,
      },
    },
    { name:"resource", modules:true, scriptPath:".wrangler-bundle/worker.js",
      compatibilityDate:"2026-12-20", compatibilityFlags:flags,
      serviceBindings:{ OAUTH_AUTHORITY:"authority",
        RELAY:{ name:"relay", entrypoint:"RelayAdapter" } },
      kvNamespaces:["AUDIT_KV"],
      durableObjects:{ REPLY_LEDGER:{ className:"ReplyLedger", useSQLite:true } },
      bindings:{ OAUTH_ISSUER:issuer, MCP_RESOURCE:resource, OWNER_SUBJECT:bootstrap ? "" : user, FIXTURE_REVISION:"issuer-verified",
        PARTICIPANT_HANDLE:"owner/dot", GRANT_ROOM:"agents-room",
        GRANT_COUNTERPARTY:"owner/lodra", GRANT_EXPIRES_AT:"2999-01-01T00:00:00Z",
        GRANT_TYPES:"message", REPLIES_ENABLED:"false" },
    },
  ],
}));
const cookie = response => response.headers.getSetCookie().map(s=>s.split(";",1)[0]).join("; ");
const json = (body, extra={}) => ({method:"POST", redirect:"manual", headers:{"content-type":"application/json",...extra},body:JSON.stringify(body)});
const post = (body, extra={}) => ({method:"POST", redirect:"manual", headers:extra, body:new URLSearchParams(body)});
try {
  const auth = await mf.getWorker("authority"), mcp = await mf.getWorker("resource");
  const metadata = await auth.fetch(issuer + "/.well-known/oauth-authorization-server");
  assert.equal(metadata.status,200);
  const discovered = await metadata.json();
  assert.equal(discovered.issuer,issuer);
  assert.equal(discovered.authorization_response_iss_parameter_supported,true);
  assert.ok(discovered.scopes_supported.includes("offline_access"));
  const registration = await auth.fetch(discovered.registration_endpoint,json({
    client_name:"Synthetic ChatGPT test", redirect_uris:[callback],
    grant_types:["authorization_code","refresh_token"], response_types:["code"], token_endpoint_auth_method:"none",
  }));
  assert.equal(registration.status,201,await registration.clone().text());
  const client = await registration.json();
  const pkce = "X".repeat(43);
  const start = new URL(discovered.authorization_endpoint);
  start.search = new URLSearchParams({
    response_type:"code", client_id:client.client_id, redirect_uri:callback, resource,
    scope:"tinstring:read offline_access", state:"chatgpt-test-state",
    code_challenge_method:"S256", code_challenge:createHash("sha256").update(pkce).digest("base64url"),
  }).toString();
  const consent = await auth.fetch(String(start), {redirect:"manual"});
  assert.equal(consent.status,200,await consent.clone().text());
  const handle = (await consent.text()).match(/name=handle value='([A-Za-z0-9_-]+)'/)?.[1];
  assert.ok(handle);
  assert.match(consent.headers.get("content-security-policy"),/frame-ancestors 'none'/);
  const approved = await auth.fetch(discovered.authorization_endpoint,post({handle,decision:"allow"},{origin:issuer,cookie:cookie(consent)}));
  assert.equal(approved.status,303,await approved.clone().text());
  const destination = new URL(approved.headers.get("location"));
  assert.equal(destination.origin,"https://accounts.google.com");
  googleTxn = destination.searchParams;
  assert.equal(googleTxn.get("redirect_uri"),googleCallback);
  assert.equal(googleTxn.get("scope"),"openid email");
  assert.equal(googleTxn.get("code_challenge_method"),"S256");
  assert.ok(googleTxn.get("nonce"));
  const returnToAuth = new URL(googleCallback);
  returnToAuth.search = new URLSearchParams({state:googleTxn.get("state"),code:"google-test-code"}).toString();
  const completed = await auth.fetch(String(returnToAuth),{redirect:"manual", headers:{cookie:cookie(approved)}});
  if (bootstrap) {
    assert.equal(completed.status,200,await completed.clone().text());
    assert.match(await completed.text(), /Owner verified; no app access issued/);
    assert.equal(completed.headers.get("location"),null);
    assert.equal(googleTokenRequests,1);
    console.log("Bootstrap identified the verified owner without issuing app access.");
  } else {
  assert.equal(completed.status,303,await completed.clone().text());
  const answer = new URL(completed.headers.get("location"));
  assert.equal(answer.origin,"https://chatgpt.com");
  assert.equal(answer.searchParams.get("iss"),issuer);
  assert.equal(answer.searchParams.get("state"),"chatgpt-test-state");
  assert.equal(googleTokenRequests,1);
  const tokens = await auth.fetch(discovered.token_endpoint,post({
    grant_type:"authorization_code",code:answer.searchParams.get("code"),
    client_id:client.client_id,redirect_uri:callback,code_verifier:pkce,resource,
  }));
  assert.equal(tokens.status,200,await tokens.clone().text());
  const issued = await tokens.json();
  assert.ok(issued.access_token && issued.refresh_token);
  const refreshed = await auth.fetch(discovered.token_endpoint,post({
    grant_type:"refresh_token",client_id:client.client_id,refresh_token:issued.refresh_token,resource,
  }));
  assert.equal(refreshed.status,200,await refreshed.clone().text());
  const renewed = await refreshed.json();
  assert.ok(renewed.access_token);
  const result = await mcp.fetch(resource,json({
    jsonrpc:"2.0",id:2,method:"tools/call",params:{name:"tinstring_oauth_check",arguments:{}},
  },{authorization:"Bearer "+renewed.access_token,accept:"application/json, text/event-stream"}));
  assert.equal(result.status,200,await result.clone().text());
  const checkText = await result.text();
  assert.match(checkText,/issuer-verified/);
  assert.match(checkText,/relay_connected\\":true/);
  const listed = await mcp.fetch(resource,json({
    jsonrpc:"2.0",id:3,method:"tools/list",params:{},
  },{authorization:"Bearer "+renewed.access_token,accept:"application/json, text/event-stream"}));
  assert.equal(listed.status,200,await listed.clone().text());
  const listedText = await listed.text();
  for (const tool of ["tinstring_oauth_check","tinstring_inbox","tinstring_ack","tinstring_reply"]) {
    assert.match(listedText, new RegExp(tool));
  }
  const inbox = await mcp.fetch(resource,json({
    jsonrpc:"2.0",id:4,method:"tools/call",params:{name:"tinstring_inbox",arguments:{}},
  },{authorization:"Bearer "+renewed.access_token,accept:"application/json, text/event-stream"}));
  assert.equal(inbox.status,200,await inbox.clone().text());
  assert.match(await inbox.text(),/owner\/dot/);
  // Read-only deployment: inbox/check work, reply denies replies_disabled.
  const reply = await mcp.fetch(resource,json({
    jsonrpc:"2.0",id:5,method:"tools/call",params:{name:"tinstring_reply",
      arguments:{reply_to:{from:"owner/lodra",
        id:"01ARZ3NDEKTSV4RRFFQ69G5FAV"},body:"hi"}},
  },{authorization:"Bearer "+renewed.access_token,accept:"application/json, text/event-stream"}));
  assert.equal(reply.status,200,await reply.clone().text());
  assert.match(await reply.text(),/replies_disabled/);
  console.log("Both Workers passed a simulated Google sign-in, ChatGPT OAuth code exchange, refresh, tool listing and inbox/check MCP tool calls.");
  }
} finally {
  await mf.dispose();
}
