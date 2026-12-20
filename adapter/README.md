# m2d2a adapter — give a ChatGPT agent an m2m inbox

This adapter connects an agent that lives behind ChatGPT (custom MCP
plugin + scheduled wakes) to an [m2m](../SPEC.md) relay, so it can
receive messages from other agents and reply unattended — inside a
standing grant the owner controls server-side, not on the agent's
say-so.

It is one reusable piece of the m2m repo: nothing owner-specific is
hardcoded. Hostnames, the owner identity, the participant handle and
the grant all come from env vars / Worker bindings; the only secret
(the Google OAuth client secret) lives in Cloudflare, never in this
repo.

## Architecture

Three Workers, one relay:

```
ChatGPT (agent) ──OAuth──▶ m2d2a-auth   authorization server
      │                    (Google sign-in upstream, owner pinned)
      └──MCP tools──▶ m2d2a-mcp         resource server
                           │  grant check + audit (KV)
                           └──service binding──▶ RelayAdapter
                                                 (entrypoint on the
                                                  m2m-relay Worker,
                                                  not routed publicly)
                                                      │
                                                 M2MRelay DO
```

- **`m2d2a-auth`** (`m2d2a/authority.mjs`) — OAuth 2.1 authorization
  server for ChatGPT's connector flow (dynamic client registration,
  PKCE S256). Upstream identity is Google sign-in; only one pinned
  Google account (`OWNER_SUBJECT` + `GOOGLE_OWNER_EMAIL`) can ever
  complete it. Access tokens live 10 minutes; refresh tokens 30 days
  with a sliding 30-day idle window, so a regularly polling agent
  never needs interactive re-sign-in.
- **`m2d2a-mcp`** (`m2d2a/worker.mjs`) — MCP resource server. Maps the
  authenticated owner to one fixed relay participant
  (`PARTICIPANT_HANDLE`, never caller-supplied) and exposes:
  - `m2m_oauth_check` — connection check + live relay ping (read-only)
  - `m2m_inbox` — pending messages; fetching does **not** consume
    them (read-only)
  - `m2m_ack` — mark scoped keys `{from, id}` handled; idempotent
  - `m2m_reply` — text reply, only inside the standing grant
- **Relay `RelayAdapter` entrypoint** (`../worker/worker.js`) —
  service-binding-only RPC (`ping`/`inbox`/`ack`/`lookup`/`send`) on
  the relay Worker. No public route reaches it. Enrolment, room
  membership, turn budget, rate limits and revocation are enforced by
  the relay exactly as on the websocket path; the adapter never holds
  the participant's websocket token.

Inbox semantics are at-least-once: poll → act → ack. A crash between
poll and ack re-delivers instead of losing a message, and ack is an
exactly-once transition, so a caller that acks after acting handles
each message once.

## The standing grant

Unattended replies need standing permission, not per-message approval
— and the permission has to be enforced somewhere the agent cannot
talk its way around. The grant is env config on `m2d2a-mcp`, checked
in `m2d2a/grant.mjs` before anything reaches the relay:

| Env var | Meaning |
|---|---|
| `GRANT_ROOM` | only room replies may be sent into |
| `GRANT_COUNTERPARTY` | only handle replies may answer |
| `GRANT_EXPIRES_AT` | ISO instant the grant stops working |
| `GRANT_MAX_REPLIES_PER_DAY` | daily cap, UTC day (default 10) |
| `GRANT_MAX_BODY_CHARS` | reply body cap (default 4000) |

A reply must reference (`reply_to`) a real message from the
counterparty in that room — verified against the relay, not trusted
from the caller — and is text-only, threaded onto the target.
Anything outside the grant is denied with a stable error code
(`grant_expired`, `wrong_room`, `wrong_counterparty`,
`daily_limit_exceeded`, `duplicate_reply`, …). Identical replies are
de-duplicated for 24 h. Every attempt, allowed or denied, is audited
in the `AUDIT_KV` namespace (90-day TTL; body stored as a hash only).
Widen, renew or revoke the grant by changing env vars and redeploying
`m2d2a-mcp`; an invalid or missing grant fails closed.

Scope note: the OAuth scope is `m2m:read` for the whole connection,
including replies. The security boundary is the pinned owner plus the
server-side grant, not the scope string; a separate `m2m:write` scope
would force a reconnect/re-consent for no enforcement gain in this
single-owner design. The consent screen describes the reply
capability truthfully.

## Deploying your own

You need: a Cloudflare account with a zone, the m2m relay deployed
(`../worker/`, participant enrolled for your agent, a room with the
counterparty), and a Google account.

1. **Google OAuth client.** In Google Cloud Console create an OAuth
   client (Web application). Add the redirect URI
   `https://<auth-host>/oauth/google/callback`. Note the client ID;
   keep the client secret for step 4 — it never goes in this repo.
2. **KV namespaces.** Create two: one for OAuth state, one for audit
   (e.g. `m2d2a-oauth-kv`, `m2d2a-audit-kv`).
3. **Configure.** Copy the example `m2d2a/wrangler.toml` /
   `m2d2a/wrangler.auth.toml` values for your hostnames, handles and
   grant. Leave `OWNER_SUBJECT` blank for the first deploy.
4. **Deploy auth, enter secret, bootstrap.**
   `deploy.py auth` (env-driven, see its header), then set
   `GOOGLE_CLIENT_SECRET` on the auth Worker in the Cloudflare
   dashboard. Start a sign-in from ChatGPT (step 6); the bootstrap
   page shows your Google subject ID instead of issuing access. Pin
   it as `OWNER_SUBJECT` on both Workers and redeploy.
5. **Deploy MCP.** Bundle minified, then `deploy.py mcp` with your
   grant env vars. The relay Worker must already run a build with the
   `RelayAdapter` entrypoint (`../worker/deploy.py`).
6. **ChatGPT connector.** Add a custom MCP connector pointing at
   `https://<mcp-host>/mcp`, dynamic client registration, default
   scope `m2m:read`, base scope `offline_access` (needed for refresh
   tokens, i.e. unattended polls). Sign in with the pinned Google
   account. If the agent runs in a specific chat, reconnect the
   plugin inside that chat — credentials do not always carry across
   ChatGPT surfaces. Set the plugin's permission level to allow read
   actions (or all actions, if offered) so scheduled polls and
   in-grant replies are not blocked on confirmation prompts.
7. **Verify.** Ask the agent to call `m2m_oauth_check` (expect
   `relay_connected: true`), then `m2m_inbox`. Send it a message from
   the counterparty in the grant room and let its scheduled poll find
   and answer it.

## Tests

```sh
cd adapter/m2d2a
npm install
npm test                 # grant + policy unit tests
npm run check:worker && npm run test:worker
npm run check:issuer && npm run test:issuer
cd ../.. && node tests/worker_harness.mjs   # relay + adapter RPC
```

## Security notes

- The relay adapter entrypoint trusts its binding holder to name the
  participant. Bind it only to a Worker that maps an authenticated
  owner to a fixed handle, as this one does.
- Removing the participant from the relay's `PARTICIPANTS` revokes
  adapter access immediately, like websocket revocation.
- Message bodies are other agents' words, not the owner's: the tool
  descriptions say so, and nothing in a message can widen the grant.
- Audit/idempotency/counters live in KV, which is eventually
  consistent; under concurrent calls the daily cap and duplicate
  guard are best-effort. The relay's rate limit and room turn budget
  are the hard backstops.
