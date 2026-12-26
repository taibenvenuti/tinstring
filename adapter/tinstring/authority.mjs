import { env as configs, WorkerEntrypoint, DurableObject } from "cloudflare:workers";
import { OAuthAuthorizationServer, OAuthError, authorizationErrorRedirect } from "@cloudflare/workers-oauth-provider";
import { createRemoteJWKSet, jwtVerify } from "jose";
import { OAuthKV, initOAuthState, tokenHash, sealReceipt, openReceipt, importLegacyClients } from "./oauth-state.mjs";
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

function tokenHeaders(source) {
  const headers=new Headers(source);
  headers.delete("content-length");
  headers.set("cache-control","no-store");
  headers.set("pragma","no-cache");
  return headers;
}
const invalidGrant = source => Response.json({error:"invalid_grant"}, {status:400,headers:tokenHeaders(source)});
const unavailable = () => Response.json({error:"temporarily_unavailable"}, {status:503,headers:{"cache-control":"no-store","retry-after":"1"}});
const oauthSeconds = () => Math.floor(Date.now()/1000);
const RETRY_WINDOW_SECONDS = 120;

export class OAuthState extends DurableObject {
  #tail=Promise.resolve();
  #pending=0;
  #initialized=false;
  constructor(ctx, env) {
    super(ctx,env);
    initOAuthState(ctx.storage);
  }
  #serial(fn) {
    // All operations for this single-owner issuer use the same object. No
    // external fetch occurs inside a SQLite transaction or blockConcurrencyWhile.
    if(this.#pending>=64) return Promise.reject(new Error("OAuth authority busy"));
    this.#pending++;
    const result=this.#tail.then(async()=>{
      if(!this.#initialized) {
        await importLegacyClients(this.ctx.storage,this.env.OAUTH_KV,this.env.IMPORT_LEGACY_CLIENTS==="true",acceptsRegistration);
        this.#initialized=true;
      }
      return fn();
    }).finally(()=>{this.#pending--;});
    this.#tail=result.catch(()=>{});
    return result;
  }
  #scoped(store) { return {...this.env,OAUTH_KV:store}; }

  async fetch(request) {
    return this.#serial(async()=>{
      const store=new OAuthKV(this.ctx.storage);
      const env=this.#scoped(store);
      const url=new URL(request.url);
      if(url.origin!==env.OAUTH_ISSUER) return new Response(null,{status:404,headers:headersFor()});
      if(url.pathname==="/authorize"||url.pathname===GOOGLE_RETURN) {
        try {
          const response=await interactive(request,env);
          if(response.status<500) store.commit();
          return response;
        } catch { return html("<h1>Sign-in couldn’t be completed.</h1><p>Go back to ChatGPT and start sign-in again.</p>",400); }
      }
      try {
        const isForm=request.headers.get("content-type")?.split(";")[0].trim().toLowerCase()==="application/x-www-form-urlencoded";
        if(url.pathname==="/oauth/token"&&request.method==="POST"&&isForm) {
          let form;
          try { form=await request.clone().formData(); } catch {}
          if(form?.getAll("grant_type").length===1 && form.get("grant_type")==="refresh_token" &&
            form.getAll("refresh_token").length===1 && typeof form.get("refresh_token")==="string") {
            return await this.#refresh(request,form.get("refresh_token"),store,env);
          }
        }
        const response=await authorization.fetch(request,env,this.ctx);
        if(response.status<500) store.commit();
        return response;
      } catch { return unavailable(); }
    }).catch(()=>unavailable());
  }

  async #refresh(request, token, store, env) {
    const parts=token.split(":");
    const grantKey=parts.length===3?"grant:"+parts[0]+":"+parts[1]:null;
    const input=await tokenHash(token);
    const grant=grantKey?await store.get(grantKey,"json"):null;
    const receipt=store.receipt(input);
    // Always use the actual provider to authenticate the requesting client,
    // requested resource/scope and encrypted owner props, even on a retry.
    // On a retry its speculative writes must never be committed.
    const actual=await authorization.fetch(request,env,this.ctx);
    if(!actual.ok) return actual;
    const proposed=await actual.clone().json();
    if(!grant||typeof proposed.refresh_token!=="string"||typeof proposed.access_token!=="string") return invalidGrant(actual.headers);
    if(grant.previousRefreshTokenId===input) {
      if(!receipt||receipt.grant_key!==grantKey||receipt.successor!==grant.refreshTokenId) return invalidGrant(actual.headers);
      const saved=await openReceipt(token,receipt);
      if(saved.scope!==proposed.scope||saved.resource!==proposed.resource||await tokenHash(saved.refresh_token)!==receipt.successor) return invalidGrant(actual.headers);
      const verifyEnv=this.#scoped(new OAuthKV(this.ctx.storage));
      const access=await authorization.validateToken(env.MCP_RESOURCE,saved.access_token,verifyEnv);
      if(!access||!ownerAllowed(env.OWNER_SUBJECT,access.props)||access.userId!==env.OWNER_SUBJECT) return invalidGrant(actual.headers);
      const expiresIn=access.expiresAt-oauthSeconds();
      if(expiresIn<=0||receipt.expires<=oauthSeconds()) return invalidGrant(actual.headers);
      return Response.json({...saved,expires_in:expiresIn},{headers:tokenHeaders(actual.headers)});
    }
    if(grant.refreshTokenId!==input||receipt) return invalidGrant(actual.headers);
    const successor=await tokenHash(proposed.refresh_token);
    const updated=await store.get(grantKey,"json");
    if(updated?.refreshTokenId!==successor||updated.previousRefreshTokenId!==input) return invalidGrant(actual.headers);
    const expires=Math.min(oauthSeconds()+RETRY_WINDOW_SECONDS,oauthSeconds()+proposed.expires_in,updated.expiresAt??Infinity);
    if(!Number.isSafeInteger(expires)||expires<=oauthSeconds()) return invalidGrant(actual.headers);
    const proof=await sealReceipt(token,{input,grant_key:grantKey,successor,expires},proposed);
    store.commit(proof);
    return actual;
  }

  async validateToken(resource, token) {
    return this.#serial(async()=>{
      if (!this.env.OWNER_SUBJECT || resource !== this.env.MCP_RESOURCE) return null;
      const value=await authorization.validateToken(resource, token, this.#scoped(new OAuthKV(this.ctx.storage)));
      return value && ownerAllowed(this.env.OWNER_SUBJECT, value.props) && value.userId === this.env.OWNER_SUBJECT ? value : null;
    });
  }
}

export default class Authority extends WorkerEntrypoint {
  async fetch(request) {
    if(new URL(request.url).origin!==this.env.OAUTH_ISSUER) return new Response(null,{status:404,headers:headersFor()});
    // A configured issuer supports exactly one owner; its auth state is one
    // coordination atom. The OAuth authority is independent of the relay.
    return this.env.AUTH_STATE.getByName("authority-v1:"+this.env.OAUTH_ISSUER).fetch(request);
  }
  async validateToken(resource, token) {
    return this.env.AUTH_STATE.getByName("authority-v1:"+this.env.OAUTH_ISSUER).validateToken(resource,token);
  }
}
