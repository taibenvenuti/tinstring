import { env as configs, WorkerEntrypoint } from "cloudflare:workers";
import { OAuthAuthorizationServer, OAuthError, authorizationErrorRedirect } from "@cloudflare/workers-oauth-provider";
import { createRemoteJWKSet, jwtVerify } from "jose";
import { READ_SCOPE, ownerAllowed } from "./policy.mjs";
import { OFFLINE_SCOPE, GOOGLE_RETURN, GOOGLE_ISSUERS, acceptsRegistration, acceptsRequest, allowedScopes, classifyOwner } from "./issuer-policy.mjs";

const authorization = new OAuthAuthorizationServer({
  issuer: configs.OAUTH_ISSUER,
  resources: [configs.MCP_RESOURCE],
  defaultResource: configs.MCP_RESOURCE,
  clientRegistrationEndpoint: configs.OAUTH_ISSUER + "/oauth/register",
  scopesSupported: [READ_SCOPE, OFFLINE_SCOPE],
  clientRegistrationTTL: 7776000, // 90 days, library default
  accessTokenTTL: 600,
  // 30-day refresh lifetime with a sliding 30-day idle window: a client
  // that polls regularly never needs interactive re-sign-in, one idle
  // for 30 days does.
  refreshTokenTTL: 2592000,
  refreshTokenIdleTTL: 2592000,
  clientRegistrationCallback({ clientMetadata }) {
    if (!acceptsRegistration(clientMetadata)) return { description: "Only the documented ChatGPT callbacks are supported." };
  },
  tokenExchangeCallback({ resource, requestedScope, props, env }) {
    if (resource !== env.MCP_RESOURCE || !allowedScopes(requestedScope) || !ownerAllowed(env.OWNER_SUBJECT, props)) {
      throw new OAuthError("invalid_grant", { description: "The authorization is not active." });
    }
  },
});

const googleJwks = createRemoteJWKSet(new URL("https://www.googleapis.com/oauth2/v3/certs"), { timeoutDuration: 5000 });
const headersFor = source => {
  const headers = new Headers(source);
  headers.set("cache-control", "no-store");
  headers.set("referrer-policy", "same-origin");
  headers.set("x-frame-options", "DENY");
  headers.set("x-content-type-options", "nosniff");
  headers.set("content-security-policy", "default-src 'none'; frame-ancestors 'none'; form-action 'self' https://accounts.google.com https://chatgpt.com; base-uri 'none'");
  return headers;
};
const escape = item => String(item ?? "").replace(/[&<>"']/g, c => "&#" + c.charCodeAt(0) + ";");
function html(body, status = 200, source) {
  const headers = headersFor(source);
  headers.set("content-type", "text/html; charset=utf-8");
  return new Response("<!doctype html><meta charset=utf-8><title>Tinstring OAuth</title>" + body, { status, headers });
}
function redirect(location, source) {
  const headers = headersFor(source);
  headers.set("location", location);
  return new Response(null, { status: 303, headers });
}
const googleReady = env => Boolean(env.GOOGLE_CLIENT_ID?.endsWith(".apps.googleusercontent.com") &&
  env.GOOGLE_CLIENT_SECRET && /^[^\s@]+@gmail\.com$/i.test(env.GOOGLE_OWNER_EMAIL?.trim() ?? ""));
function base64url(bytes) {
  return btoa(String.fromCharCode(...bytes)).replace(/=/g, "").replace(/\+/g, "-").replace(/\//g, "_");
}
const random = () => base64url(crypto.getRandomValues(new Uint8Array(32)));
const googleCallback = env => env.OAUTH_ISSUER + GOOGLE_RETURN;

async function interactive(request, env) {
  const url = new URL(request.url);
  const api = authorization.getOAuthApi(env);
  if (!googleReady(env)) return html("<h1>Google sign-in is not configured.</h1>", 503);

  if (url.pathname === "/authorize" && request.method === "GET") {
    const original = await api.parseAuthRequest(request);
    if (!acceptsRequest(original, env.MCP_RESOURCE)) return html("<h1>Unsupported authorization request.</h1>", 400);
    const description = await api.describeConsent(original);
    const pending = await api.beginConsent(original);
    return html(
      "<h1>Allow access to your agent inbox?</h1><p>App: " + escape(description.clientName) +
      ". Redirect host: " + escape(description.redirectHost) + ".</p>" +
      (description.clientDomain ? "<p>Client metadata: " + escape(description.clientDomain) + ".</p>" :
        "<p>The client supplied its own display name. Continue only if you started from ChatGPT.</p>") +
      "<p>This app can read relay messages addressed to " +
      escape(env.PARTICIPANT_HANDLE ?? "your agent") +
      ", acknowledge them, and send text replies inside the standing " +
      "grant configured on the server (fixed room and counterparty, " +
      "expiry and daily cap). It cannot send anything else.</p>" +
      "<p>Requested permissions: " + escape(original.scope.join(", ")) + ".</p>" +
      "<form method=post action=/authorize><input type=hidden name=handle value='" + escape(pending.handle) +
      "'><button name=decision value=allow>Continue to Google</button> <button name=decision value=deny>Cancel</button></form>",
      200, pending.headers);
  }
  if (url.pathname === "/authorize" && request.method === "POST") {
    if (request.headers.get("origin") !== url.origin) return html("<h1>Invalid consent origin.</h1>", 403);
    if (!(request.headers.get("content-type") ?? "").startsWith("application/x-www-form-urlencoded")) {
      return html("<h1>Unsupported consent form.</h1>", 415);
    }
    const form = await request.formData();
    const handle = form.get("handle");
    if (typeof handle !== "string" || !handle || handle.length > 300) return html("<h1>Invalid consent form.</h1>", 400);
    if (form.get("decision") === "deny") {
      const denied = await api.denyConsent(request, handle);
      return new Response(null, { status: 303, headers: headersFor(denied.headers) });
    }
    if (form.get("decision") !== "allow") return html("<h1>Invalid consent decision.</h1>", 400);
    const approved = await api.approveConsent(request, handle);
    if (!acceptsRequest(approved.request, env.MCP_RESOURCE)) return html("<h1>Unsupported authorization request.</h1>", 400);
    const verifier = random(), nonce = random();
    const digest = new Uint8Array(await crypto.subtle.digest("SHA-256", new TextEncoder().encode(verifier)));
    const hop = await api.beginUpstream(approved.request, { data: { verifier, nonce }, headers: approved.headers });
    const target = new URL("https://accounts.google.com/o/oauth2/v2/auth");
    target.search = new URLSearchParams({
      client_id: env.GOOGLE_CLIENT_ID, redirect_uri: googleCallback(env),
      response_type: "code", scope: "openid email", state: hop.state, nonce,
      code_challenge_method: "S256", code_challenge: base64url(digest),
      access_type: "online",
    }).toString();
    return redirect(target.href, hop.headers);
  }
  if (url.pathname === GOOGLE_RETURN && request.method === "GET") {
    const result = await api.finishUpstream(request);
    if (!acceptsRequest(result.request, env.MCP_RESOURCE)) return html("<h1>Unsupported authorization request.</h1>", 400, result.headers);
    if (url.searchParams.has("error")) return redirect(authorizationErrorRedirect(result.request, "access_denied"), result.headers);
    const code = url.searchParams.get("code");
    if (!code || code.length > 2000) return html("<h1>Google did not return a sign-in code.</h1>", 400, result.headers);
    const response = await fetch("https://oauth2.googleapis.com/token", {
      method: "POST", redirect: "manual", signal: AbortSignal.timeout(8000),
      body: new URLSearchParams({
        grant_type: "authorization_code", code, client_id: env.GOOGLE_CLIENT_ID,
        client_secret: env.GOOGLE_CLIENT_SECRET, redirect_uri: googleCallback(env),
        code_verifier: result.data.verifier,
      }),
    });
    if (!response.ok) return html("<h1>Google sign-in could not be completed.</h1>", 502, result.headers);
    const token = (await response.json()).id_token;
    if (typeof token !== "string") return html("<h1>Google returned no identity token.</h1>", 502, result.headers);
    const verified = await jwtVerify(token, googleJwks, {
      issuer: GOOGLE_ISSUERS, audience: env.GOOGLE_CLIENT_ID, algorithms: ["RS256"],
      requiredClaims: ["sub", "iat", "exp", "nonce"], maxTokenAge: "5m", clockTolerance: "15s",
    });
    const owner = classifyOwner(verified.payload, env, result.data.nonce);
    if (owner.kind === "deny") return redirect(authorizationErrorRedirect(result.request, "access_denied"), result.headers);
    if (owner.kind === "bootstrap") {
      return html("<h1>Owner verified; no app access issued</h1><p>Copy this Google account ID into OWNER_SUBJECT on both Workers, then start sign-in again.</p><pre>" +
        escape(owner.subject) + "</pre>", 200, result.headers);
    }
    const issued = await api.completeAuthorization({
      request: result.request,
      userId: owner.subject,
      scope: result.request.scope,
      metadata: {},
      props: { ownerSubject: owner.subject },
    });
    return redirect(issued.redirectTo, result.headers);
  }
  return new Response(null, { status: 404, headers: headersFor() });
}

export default class Authority extends WorkerEntrypoint {
  async fetch(request) {
    const url = new URL(request.url);
    if (url.origin !== this.env.OAUTH_ISSUER) return new Response(null, { status: 404, headers: headersFor() });
    if (url.pathname === "/authorize" || url.pathname === GOOGLE_RETURN) {
      try { return await interactive(request, this.env); }
      catch { return html("<h1>Sign-in couldn’t be completed.</h1><p>Go back to ChatGPT and start sign-in again.</p>", 400); }
    }
    return authorization.fetch(request, this.env, this.ctx);
  }
  async validateToken(resource, token) {
    if (!this.env.OWNER_SUBJECT || resource !== this.env.MCP_RESOURCE) return null;
    const value = await authorization.validateToken(resource, token, this.env);
    return value && ownerAllowed(this.env.OWNER_SUBJECT, value.props) && value.userId === this.env.OWNER_SUBJECT ? value : null;
  }
}
