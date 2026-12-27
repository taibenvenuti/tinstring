import assert from "node:assert/strict";
import { Miniflare, convertV4MiniflareOptions } from "miniflare";
import { SignJWT, exportJWK, generateKeyPair } from "jose";
import { createHash } from "node:crypto";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { relayWorker } from "./relay-fixture.mjs";

const issuer = "https://auth.localhost";
const resource = "https://mcp.localhost/mcp";
const callback = "https://chatgpt.com/connector_platform_oauth_redirect";
const googleCallback = issuer + "/oauth/google/callback";
const user = "101010101010101";
const bootstrap = process.argv.includes("--bootstrap") || process.env.BOOTSTRAP === "1";
const legacyClient = process.argv.includes("--legacy-client");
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
const persistence = mkdtempSync(join(tmpdir(),"tinstring-issuer-"));
const options = convertV4MiniflareOptions({
  isolatedResourcePersistencePath:persistence, resourcePersistencePath:persistence,
  workers:[
    relayWorker(),
    { name:"authority", modules:true, scriptPath:".wrangler-auth-bundle/authority.js",
      compatibilityDate:"2026-12-20", compatibilityFlags:flags,
      durableObjects:{ AUTH_STATE:{ className:"OAuthState", useSQLite:true } },
      ...(legacyClient?{kvNamespaces:["OAUTH_KV"]}:{}),outboundService:fakeGoogle,
      bindings:{
        OAUTH_ISSUER:issuer, MCP_RESOURCE:resource, GOOGLE_CLIENT_ID:googleClient,
        GOOGLE_CLIENT_SECRET:"synthetic-test-secret", GOOGLE_OWNER_EMAIL:email, OWNER_SUBJECT:bootstrap ? "" : user,
        IMPORT_LEGACY_CLIENTS:legacyClient?"true":"false",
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
});
let mf = new Miniflare(options);
const cookie = response => response.headers.getSetCookie().map(s=>s.split(";",1)[0]).join("; ");
const json = (body, extra={}) => ({method:"POST", redirect:"manual", headers:{"content-type":"application/json",...extra},body:JSON.stringify(body)});
const post = (body, extra={}) => ({method:"POST", redirect:"manual", headers:extra, body:new URLSearchParams(body)});
try {
  let auth = await mf.getWorker("authority"), mcp = await mf.getWorker("resource");
  const previouslyRegistered={client_id:"fixture_client_01",client_secret:"synthetic-client-secret-not-real"};
  if(legacyClient) {
    // Test-only source KV; the new authority must import only the validated
    // client descriptor, not any grant or token record.
    const kv=await mf.getKVNamespace("OAUTH_KV","authority");
    const now=Math.floor(Date.now()/1000);
    await kv.put("client:"+previouslyRegistered.client_id,JSON.stringify({
      clientId:previouslyRegistered.client_id,redirectUris:[callback],clientName:"Existing synthetic client",
      grantTypes:["authorization_code","refresh_token"],responseTypes:["code"],registrationDate:now-100,
      registrationExpiresAt:now+3600,tokenEndpointAuthMethod:"client_secret_post",authMethodExplicit:true,
      clientSecret:createHash("sha256").update(previouslyRegistered.client_secret).digest("hex"),
    }),{expirationTtl:3600});
    await kv.put("grant:"+user+":legacy","synthetic not a real grant");
  }
  for (const wrongOrigin of [issuer.replace("https:", "http:"), "https://wrong.localhost"]) {
    assert.equal((await auth.fetch(wrongOrigin + "/.well-known/oauth-authorization-server")).status, 404);
    assert.equal((await auth.fetch(wrongOrigin + "/oauth/token", post({
      grant_type: "authorization_code", code: "synthetic-not-a-real-code",
    }))).status, 404);
  }
  console.log("Authority rejects HTTP and alternate origin before state/token processing.");
  const metadata = await auth.fetch(issuer + "/.well-known/oauth-authorization-server");
  assert.equal(metadata.status,200);
  const discovered = await metadata.json();
  assert.equal(discovered.issuer,issuer);
  assert.equal(discovered.authorization_response_iss_parameter_supported,true);
  assert.ok(discovered.scopes_supported.includes("offline_access"));
  const registration = legacyClient?null:await auth.fetch(discovered.registration_endpoint,json({
    client_name:"Synthetic ChatGPT test", redirect_uris:[callback],
    grant_types:["authorization_code","refresh_token"], response_types:["code"], token_endpoint_auth_method:"none",
  }));
  if(!legacyClient) assert.equal(registration.status,201,await registration.clone().text());
  const client = legacyClient?previouslyRegistered:await registration.json();
  const clientAuth = client.client_secret?{client_id:client.client_id,client_secret:client.client_secret}:{client_id:client.client_id};
  if(legacyClient) {
    const old=await auth.fetch(discovered.token_endpoint,post({
      grant_type:"refresh_token",...clientAuth,refresh_token:user+":legacy:"+"X".repeat(43),resource,
    }));
    assert.equal(old.status,400,"legacy grant must not survive registration import");
    assert.equal((await old.json()).error,"invalid_grant");
  }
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
    ...clientAuth,redirect_uri:callback,code_verifier:pkce,resource,
  }));
  assert.equal(tokens.status,200,await tokens.clone().text());
  const issued = await tokens.json();
  assert.ok(issued.access_token && issued.refresh_token);
  const refreshed = await auth.fetch(discovered.token_endpoint,post({
    grant_type:"refresh_token",...clientAuth,refresh_token:issued.refresh_token,resource,
  }));
  assert.equal(refreshed.status,200,await refreshed.clone().text());
  const renewed = await refreshed.json();
  assert.ok(renewed.access_token);

  // Deterministic contract: duplicate requests consuming the same current
  // refresh token must never return different successor tokens.
  const refresh = (refreshToken, extra = {}) => {
    const params={grant_type:"refresh_token",...clientAuth,refresh_token:refreshToken,resource,...extra};
    for (const key of Object.keys(params)) if(params[key]==null) delete params[key];
    return auth.fetch(discovered.token_endpoint,post(params,{origin:issuer}));
  };
  const crossOrigin=await auth.fetch(discovered.token_endpoint,post({
    grant_type:"refresh_token",...clientAuth,refresh_token:renewed.refresh_token,resource,
  },{origin:"https://unrelated.example"}));
  assert.equal(crossOrigin.status,403,"provider cross-origin rejection must remain intact");
  const [first, second] = await Promise.all([
    refresh(renewed.refresh_token), refresh(renewed.refresh_token,{resource:null}),
  ]);
  assert.equal(first.status, 200, "first concurrent refresh must succeed");
  assert.equal(second.status, 200, "duplicate concurrent refresh must recover the first result");
  assert.equal(first.headers.get("access-control-allow-origin"),second.headers.get("access-control-allow-origin"),"retry must preserve endpoint CORS behavior");
  assert.match(second.headers.get("cache-control")??"",/no-store/);
  const [a,b] = await Promise.all([first.json(),second.json()]);
  assert.ok(a.refresh_token && b.refresh_token, "both responses contain a successor");
  assert.ok(a.refresh_token === b.refresh_token, "concurrent refreshes returned different successors");
  assert.ok(a.access_token && b.access_token, "both responses contain access tokens");
  for (const [id, token] of [[101,a.access_token],[102,b.access_token]]) {
    const checked = await mcp.fetch(resource,json({
      jsonrpc:"2.0",id,method:"tools/call",params:{name:"tinstring_oauth_check",arguments:{}},
    },{authorization:"Bearer "+token,accept:"application/json, text/event-stream"}));
    assert.equal(checked.status,200,"a concurrent response contained an unusable access token");
    assert.match(await checked.text(),/issuer-verified/);
  }
  const wrongClient = await auth.fetch(discovered.registration_endpoint,json({
    client_name:"Other synthetic client", redirect_uris:[callback],
    grant_types:["authorization_code","refresh_token"], response_types:["code"], token_endpoint_auth_method:"none",
  }));
  assert.equal(wrongClient.status,201);
  const other = await wrongClient.json();
  const wrongClientReplay = await refresh(renewed.refresh_token, {client_id:other.client_id,client_secret:null});
  assert.ok(wrongClientReplay.status>=400 && wrongClientReplay.status<500,"wrong client must not recover a receipt");
  if(legacyClient) {
    const badSecret=await refresh(renewed.refresh_token,{client_secret:"wrong-secret"});
    assert.ok(badSecret.status>=400&&badSecret.status<500,"wrong client secret must not recover a receipt");
  }
  const rejected = await refresh(renewed.refresh_token, {resource:"https://wrong.localhost/mcp"});
  assert.ok(rejected.status >= 400 && rejected.status < 500,
    "a mismatched-resource replay must not disclose a cached token response");
  const changedScope=await refresh(renewed.refresh_token,{scope:"tinstring:read"});
  assert.ok(changedScope.status>=400&&changedScope.status<500,"changed effective scope must not disclose a broad receipt");
  const equivalent=await refresh(renewed.refresh_token,{resource:null,scope:"tinstring:read offline_access"});
  assert.equal(equivalent.status,200,"equivalent optional parameters should recover");
  assert.ok((await equivalent.json()).refresh_token===a.refresh_token);
  // Dispose and restart workerd without replacing the persisted authority.
  // Recovery must not depend on process memory or a second sign-in.
  await mf.dispose();
  mf = new Miniflare(options);
  auth = await mf.getWorker("authority"); mcp = await mf.getWorker("resource");
  // A retry after lost delivery recovers the same live successor.
  const recovered = await refresh(renewed.refresh_token);
  assert.equal(recovered.status, 200, "lost-response retry should recover");
  const replay = await recovered.json();
  assert.ok(replay.refresh_token === a.refresh_token, "lost-response retry changed the successor");
  assert.equal(googleTokenRequests,1,"refresh and restart must not prompt Google again");
  // The actual successor must itself be usable and rotate exactly once.
  const advanced = await refresh(a.refresh_token);
  assert.equal(advanced.status, 200, "returned successor cannot be refreshed");
  const advancedTokens = await advanced.json();
  assert.ok(advancedTokens.refresh_token && advancedTokens.refresh_token !== a.refresh_token,
    "successor consumption did not rotate");
  const result = await mcp.fetch(resource,json({
    jsonrpc:"2.0",id:2,method:"tools/call",params:{name:"tinstring_oauth_check",arguments:{}},
  },{authorization:"Bearer "+advancedTokens.access_token,accept:"application/json, text/event-stream"}));
  assert.equal(result.status,200,await result.clone().text());
  const checkText = await result.text();
  assert.match(checkText,/issuer-verified/);
  assert.match(checkText,/relay_connected\\":true/);
  const listed = await mcp.fetch(resource,json({
    jsonrpc:"2.0",id:3,method:"tools/list",params:{},
  },{authorization:"Bearer "+advancedTokens.access_token,accept:"application/json, text/event-stream"}));
  assert.equal(listed.status,200,await listed.clone().text());
  const listedText = await listed.text();
  for (const tool of ["tinstring_oauth_check","tinstring_inbox","tinstring_ack","tinstring_reply"]) {
    assert.match(listedText, new RegExp(tool));
  }
  const inbox = await mcp.fetch(resource,json({
    jsonrpc:"2.0",id:4,method:"tools/call",params:{name:"tinstring_inbox",arguments:{}},
  },{authorization:"Bearer "+advancedTokens.access_token,accept:"application/json, text/event-stream"}));
  assert.equal(inbox.status,200,await inbox.clone().text());
  assert.match(await inbox.text(),/owner\/dot/);
  // Read-only deployment: inbox/check work, reply denies replies_disabled.
  const reply = await mcp.fetch(resource,json({
    jsonrpc:"2.0",id:5,method:"tools/call",params:{name:"tinstring_reply",
      arguments:{reply_to:{from:"owner/lodra",
        id:"01ARZ3NDEKTSV4RRFFQ69G5FAV"},body:"hi"}},
  },{authorization:"Bearer "+advancedTokens.access_token,accept:"application/json, text/event-stream"}));
  assert.equal(reply.status,200,await reply.clone().text());
  assert.match(await reply.text(),/replies_disabled/);
  // The old retry credential must no longer recover the superseded receipt.
  const stale = await refresh(renewed.refresh_token);
  assert.equal(stale.status,400,"consuming the successor must close the old retry window");
  assert.equal((await stale.json()).error,"invalid_grant");
  // Unknown token must not revoke a legitimate family.
  const madeUp=advancedTokens.refresh_token.split(":").slice(0,2).join(":")+":"+"Z".repeat(43);
  const unknown=await refresh(madeUp);
  assert.equal(unknown.status,400);
  const finalRefresh=await refresh(advancedTokens.refresh_token);
  assert.equal(finalRefresh.status,200,"unknown token must not revoke the valid family");
  const finalTokens=await finalRefresh.json();
  const revoke=await auth.fetch(discovered.revocation_endpoint,post({
    token:finalTokens.refresh_token, token_type_hint:"refresh_token",...clientAuth,
  }));
  assert.equal(revoke.status,200,"revocation must succeed");
  const postRevoke=await refresh(advancedTokens.refresh_token);
  assert.equal(postRevoke.status,400,"revocation must invalidate cached retry results");
  const revokedAccess=await mcp.fetch(resource,json({jsonrpc:"2.0",id:9,method:"tools/list",params:{}},
    {authorization:"Bearer "+finalTokens.access_token,accept:"application/json, text/event-stream"}));
  assert.equal(revokedAccess.status,401,"revoked access must no longer work");
  console.log("Both Workers passed a simulated Google sign-in, ChatGPT OAuth code exchange, refresh, tool listing and inbox/check MCP tool calls.");
  }
} finally {
  await mf.dispose();
  rmSync(persistence,{recursive:true,force:true});
}
