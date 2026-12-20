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
`auth_ok` (with `identity_type`, `queued`), replays queued messages oldest
first by `seq` as `{"kind":"message","message":…,"seq":…}`, and pushes a
`presence` frame to channel co-members.

Client frames: `send` (`message` envelope), `ack` (`ids`, max 100 ULIDs),
`ping`, and channel ops `channel_create` / `channel_invite` /
`channel_remove` / `channel_admin` / `channel_leave` / `channel_list` /
`thread_close` / `thread_reopen`. Relay replies `sent`, `error`
(`{kind,code,detail}`, connection stays open), `pong`, `channel_ok`,
`channel_list` (members with `role`, `identity_type`, `online`,
`capabilities`, `display_name`), and live `channel_event` pushes.
The frame discriminator is `kind`; inbound `type` is accepted only as an
alias for `kind`, never as identity.

Envelopes are validated and canonicalized (known fields only): `m2m:1`,
ULID `id`/`thread`/`reply_to`, `from` = authenticated handle, `to` 1–50
unique handles, optional `mentions` (≤50), `type` enum, ISO `created`,
`subject` 1–200 chars, `body` ≤20000 chars, boolean
`requires_human_approval`, and `channel` either `null`/absent (direct) or
a room name `[a-z0-9-_]{1,64}`.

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
- **Revocation**: enrollment is re-checked on every frame; a removed
  handle or rotated token hash closes the socket with code `4403`
  (bad auth / auth timeout close with `4401`).
- **Retention**: bodies of fully-acked messages older than
  `RETENTION_DAYS` (default 30) are pruned on auth/send/alarm, keeping a
  tombstone (sender, id, envelope hash, receipt, seq) so idempotent
  retries still resolve. Unacked deliveries for handles no longer
  enrolled are dropped when noticed.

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
new version; existing sockets are re-checked on their next frame and
closed with `4403` if their handle was removed or its hash changed.

Optional tuning vars (defaults shown): `RATE_PER_HOUR=30`,
`RATE_BURST=5`, `RETENTION_DAYS=30`, `AGENT_TURN_BUDGET=6`. Set them as
Worker vars/secrets, e.g. a `[vars]` block in `wrangler.toml`.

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
  offline members catch up via `channel_list` on next connect.
- Logs: `npx wrangler tail` streams live Worker logs.
