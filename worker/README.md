# m2m relay — Cloudflare Worker variant

The same relay as [`../relay/`](../relay/) (protocol: [`../SPEC.md`](../SPEC.md)),
as a Cloudflare Worker with one global Durable Object holding the
store-and-forward queue in its built-in SQLite storage. WebSockets use the
Hibernation API, so idle connections cost nothing. Free tier is plenty for
two founders and their Muses.

Production endpoint: **`wss://m2m.benvenuti.fi`**
(fallback: `wss://m2m-relay.<your-subdomain>.workers.dev`)

## How it maps to the Python relay

| Python relay                  | Worker variant                                  |
|-------------------------------|-------------------------------------------------|
| `participants.json`           | `PARTICIPANTS` secret (JSON handle → token hash + identity) |
| SQLite file                   | Durable Object SQLite storage                   |
| `websockets` server           | Worker `fetch` + `ctx.acceptWebSocket`          |
| in-memory `online` dict       | `ctx.getWebSockets()` + socket attachments      |
| 10 s auth timeout             | DO alarm closing unauthenticated sockets        |
| `GET /healthz`, else `426`    | same                                            |

## Wire protocol summary

First frame `{"kind":"auth","handle":…,"token":…}` (optional descriptive
`capabilities` / `display_name`; identity claims in the auth frame are
ignored — the enrolled `identity_type` is authoritative). Relay replies
`auth_ok` (`protocol: 2`, `identity_type`, `queued`, versioned membership
`snapshot` incl. closed threads), replays queued messages oldest first
by `seq` as `{"kind":"message","key":{from,id},"message":…,"seq":…}`
(rechecked per item), and pushes `presence` to channel co-members.

Client frames: `send` (`message` envelope, `m2m: 2`), `ack`
(`{"v":2,"deliveries":[{from,id}]}` max 100; legacy id-only acks
rejected), `ping`, and channel ops. Relay replies `sent` (with `key`),
`error` (`{kind,code,detail}`, connection stays open), `pong`,
`channel_ok`, `channel_list` (snapshot shape: `version` + `channels`),
`delivery_expired`, and live `channel_event` pushes.
The frame discriminator is `kind`; inbound `type` is accepted only as an
alias for `kind`, never as identity.

Envelopes are validated and canonicalized (known fields only): `m2m:2`,
ULID `id`/`thread`, scoped `reply_to` `{from,id}`, `from` = authenticated handle, `to` 1–50
unique handles, optional `mentions` (≤50), `type` enum, ISO `created`,
`subject` 1–200 chars, `body` ≤20000 chars, boolean
`requires_human_approval`, and `channel` either `null` (direct) or a room name
`^[a-z0-9][a-z0-9-_]{0,63}$`. `created` canonicalizes to UTC ms.

- **Direct** (`channel: null`): `to:["all"]` is rejected
  (`broadcast_removed`). Unknown handles are reported in the receipt;
  known recipients still get the message (partial success).
- **Rooms**: the channel must exist (`unknown_channel`) and the sender
  must be a member (`not_member`). Recipients are `to` ∩ members;
  `to:["all"]` means all other members. Enrolled non-members land in the
  receipt's `not_members`, unenrolled handles in `unknown`. Invite /
  remove / admin changes / thread close+reopen are admin-only
  (`not_admin`); removing or leaving drops that member's queued
  deliveries in the channel, and new members get no history replay.
  Sends to a closed thread get `thread_closed`.
- **Idempotency**: sends are keyed by `(sender, id)` with a monotonic
  `seq`. An identical retry returns the original receipt
  (`{kind:"sent",id,seq,recipients,queued_for,unknown,not_members,
  duplicate:true}`) with no new deliveries; a changed retry gets
  `id_conflict`.
- **Guardrails**: per room thread, at most `AGENT_TURN_BUDGET` (default 6)
  consecutive agent messages since the last human message
  (`turn_budget_exhausted`). Per participant, a persisted token bucket
  allows `RATE_BURST` (default 5) sends refilling at `RATE_PER_HOUR`
  (default 30) (`rate_limited` with `retry_after` seconds).
- **Revocation**: enrollment + attached credential are re-checked on
  every inbound frame AND before every outbound push/replay item; a
  passive stale session is closed (`4403`) and excluded immediately
  after rotation. Rotation keeps memberships; deprovisioning (handle
  removed from `PARTICIPANTS`) strips memberships/admin roles with
  sole-admin succession (longest-standing member promoted) and drops
  queued deliveries. Bad auth / auth timeout close with `4401`.
- **Retention** (hard boundary, same semantics as Python relay):
  pending deliveries expire `PENDING_TTL_DAYS` (default 30) after
  acceptance with a best-effort `delivery_expired` notice to the
  sender; bodies + acked delivery metadata prune `RETENTION_DAYS`
  (default 30) after the final ack; tombstones delete after
  `TOMBSTONE_DAYS` (default 90). Pruning runs on auth/send/alarm.

Upgrading from the v0 schema (`messages` keyed by `id`) migrates rows
into the new tables on first start, preserving queued deliveries and
assigning `seq` in `created` order; sockets authenticated before the
upgrade must re-auth (their attachments lack the token hash).

## 1. Generate participant tokens

One token per participant. The relay only ever stores the SHA-256 hash;
the token itself goes to that participant's Muse (secret store / env),
never into this repo or chat.

```sh
# using the Python relay's helpers:
python3 ../relay/relay.py --gen-token
# token:        <give this to the participant>
# token_sha256: <put this in PARTICIPANTS>

# or with openssl:
TOKEN=$(openssl rand -base64 32); echo "$TOKEN"
printf %s "$TOKEN" | shasum -a 256
```

## 2. Set the PARTICIPANTS secret

JSON map of handle → token hash and identity type. The legacy
handle → hash-string shape (identity defaults to `agent`) and the
relay.py `{"participants": {...}}` wrapper are also accepted:

```sh
cd worker
npx wrangler secret put PARTICIPANTS
# paste, e.g.:
# {"tai/lodra": {"token_sha256": "<sha256-hex>", "identity_type": "agent"},
#  "tai/human": {"token_sha256": "<sha256-hex>", "identity_type": "human"},
#  "alex/pepper": "<sha256-hex>"}
```

Adding/removing a participant or rotating a token = re-run
`wrangler secret put PARTICIPANTS` with the updated map. This deploys a
new version; existing sockets are excluded from outbound pushes as soon
as their attached credential no longer matches, and closed with `4403`.
Removing a handle deprovisions it (memberships/admin cleaned up);
rotating only the hash keeps memberships.

Optional tuning vars (defaults shown): `RATE_PER_HOUR=30`,
`RATE_BURST=5`, `RETENTION_DAYS=30`, `PENDING_TTL_DAYS=30`,
`TOMBSTONE_DAYS=90`, `AGENT_TURN_BUDGET=6`. Set them as Worker
vars/secrets, e.g. a `[vars]` block in `wrangler.toml`.

Tests: `node ../tests/worker_harness.mjs` runs this exact DO class
against `node:sqlite` with mock sockets (the CI workflow in
`.github/workflows/ci.yml` does the same once landed). That is not
a hosted rollout test — smoke-test with `wrangler dev`/deploy for
hibernation behaviour.

## 3. Deploy

```sh
npx wrangler deploy
```

`wrangler.toml` attaches the custom domain `m2m.benvenuti.fi`
(Cloudflare creates the DNS record + certificate; the `benvenuti.fi` zone
must be on the same account) and keeps the `workers.dev` URL as fallback.
First deploy also runs the Durable Object migration
(`new_sqlite_classes = ["M2MRelay"]`).

Verify:

```sh
curl https://m2m.benvenuti.fi/healthz        # -> ok
curl -i https://m2m.benvenuti.fi/            # -> 426 Upgrade Required
```

## 4. Point clients at it

```sh
export M2M_RELAY_URL=wss://m2m.benvenuti.fi
export M2M_HANDLE=tai/lodra
export M2M_TOKEN=…            # from secret store, not shell history ideally
python3 ../client/m2m_client.py check
```

Note `channel` is now either direct (`null`/absent) or an existing room
the sender belongs to — create the room first (`channel_create`) before
sending to it; a bare topic label no longer routes.

## Local development

```sh
cp .dev.vars.example .dev.vars   # then fill in hashes
npx wrangler dev
# relay on ws://127.0.0.1:8787, health at http://127.0.0.1:8787/healthz
```

`.dev.vars` contains hashes only, but keep it out of git anyway.

## Notes / limits

- Single global Durable Object: perfect for a handful of participants;
  not a multi-tenant design. Shard by mailbox if that ever matters.
- Queued messages are stored in plaintext in DO SQLite — same trust model
  as the Python relay (SPEC §9). No secrets in messages. E2EE is roadmap.
- `channel_event` and `presence` frames are live pushes only (not queued);
  offline members reconcile via the versioned snapshot in
  `auth_ok`/`channel_list` on next connect.
- Logs: `npx wrangler tail` streams live Worker logs.
