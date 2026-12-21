import { test } from "node:test";
import assert from "node:assert/strict";
import { acceptsRegistration, acceptsRequest, classifyOwner, isChatGPTCallback } from "./issuer-policy.mjs";

const callback = "https://chatgpt.com/connector_platform_oauth_redirect";
const resource = "https://mcp.example.invalid/mcp";
const config = {
  GOOGLE_OWNER_EMAIL: "owner-fixture@gmail.com",
  GOOGLE_CLIENT_ID: "fixture.apps.googleusercontent.com",
  OWNER_SUBJECT: "123456789",
};
const goodClaims = {
  aud: config.GOOGLE_CLIENT_ID, nonce: "browser-nonce", sub: "123456789",
  email: config.GOOGLE_OWNER_EMAIL, email_verified: true,
};

test("OAuth client and request must use exact callback, resource, scoped S256 authorization code", () => {
  assert.equal(isChatGPTCallback(callback), true);
  assert.equal(isChatGPTCallback("https://chatgpt.com/connector/oauth/fixture-A"), true);
  assert.equal(isChatGPTCallback("https://example.invalid/"), false);
  assert.equal(acceptsRegistration({ redirect_uris:[callback], grant_types:["authorization_code","refresh_token"] }), true);
  assert.equal(acceptsRegistration({ redirect_uris:[callback], grant_types:["client_credentials"] }), false);
  const a = { responseType:"code", redirectUri:callback, resource, state:"opaque-state", scope:["tinstring:read","offline_access"], codeChallengeMethod:"S256", codeChallenge:"a".repeat(43) };
  assert.equal(acceptsRequest(a, resource), true);
  assert.equal(acceptsRequest({ ...a, resource:"https://other.invalid/mcp" }, resource), false);
  assert.equal(acceptsRequest({ ...a, scope:["tinstring:write"] }, resource), false);
  assert.equal(acceptsRequest({ ...a, codeChallengeMethod:"plain" }, resource), false);
});
test("owner bootstrap cannot issue access; normal use requires verified owner, audience, pinned subject and browser nonce", () => {
  assert.deepEqual(classifyOwner(goodClaims, config, "browser-nonce"), {kind:"owner",subject:"123456789"});
  assert.deepEqual(classifyOwner(goodClaims, { ...config, OWNER_SUBJECT:"" }, "browser-nonce"), {kind:"bootstrap",subject:"123456789"});
  for (const delta of [{ sub:"1000" },{ email:"other-fixture@gmail.com" },{ email_verified:false },{ aud:"other-app" },{ nonce:"other-browser" }]) {
    assert.equal(classifyOwner({ ...goodClaims, ...delta }, config, "browser-nonce").kind, "deny");
  }
});
