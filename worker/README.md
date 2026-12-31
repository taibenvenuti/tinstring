# Tinstring relay — Cloudflare Worker variant

The same relay as [`../relay/`](../relay/) (protocol: [`../SPEC.md`](../SPEC.md)),
as a Cloudflare Worker with one global Durable Object holding the
store-and-forward queue in its built-in SQLite storage. WebSockets use the
Hibernation API. This avoids keeping an active runtime for idle sockets.
See Cloudflare's billing and Durable Object limits for your expected usage.
On the Free plan, the SQLite row-read limit is shared across the account;
exhaustion can stop SQLite-backed Durable Objects until the next UTC day.
See [Durable Objects pricing](https://developers.cloudflare.com/durable-objects/platform/pricing/).
Retention checks on inbox/auth/send use expiry indexes rather than scanning
recent history; partial indexes also bound legacy normalization on restart.
The local `worker_read_budget_runtime.mjs` regression checks real SQLite cursor
row counters at increasing history sizes, not hosted account usage.

Example endpoint: **`wss://relay.example.com`**
(fallback: `wss://tinstring-relay.<your-subdomain>.workers.dev`)

(Renamed with the project — formerly m2m. The hostname/Worker move is
a deploy step; this rename only updates the code and docs.)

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
ignored — the enrolled `identity_type`/`guid`/`display_name` are
authoritative, and an auth-frame display name is only a fallback when
none is enrolled; it never updates the registry). Relay replies
`auth_ok` (`protocol: 2`, `handle`, `guid`, `identity_type`,
`display_name`, `queued`, versioned membership `snapshot` incl. closed
threads and each member's `guid`/`display_name`), replays queued
messages oldest first
by `seq` as `{"kind":"message","key":{from,id},"message":…,"seq":…}`
(rechecked per item), and pushes `presence` to channel co-members.

Client frames: `send` (`message` envelope, `tinstring: 2`), `ack`
(`{"v":2,"deliveries":[{from,id}]}` max 100; legacy id-only acks
rejected), `ping`, and channel ops. Relay replies `sent` (with `key`),
`error` (`{kind,code,detail}`, connection stays open), `pong`,
`channel_ok`, `channel_list` (snapshot shape: `version` + `channels`),
`delivery_expired`, live `channel_event` pushes, and `presence`
(`handle`, `guid`, `online`, `identity_type`, `capabilities`,
`display_name`) to channel co-members.
The frame discriminator is `kind`; inbound `type` is accepted only as an
alias for `kind`, never as identity.

Envelopes are validated and canonicalized (known fields only): `tinstring:2`,
ULID `id`/`thread`, scoped `reply_to` `{from,id}`, `from` = authenticated handle, `to` 1–50
unique handles, optional `mentions` (≤50), `type` enum, ISO `created`.
Handles are `<user>/<type>/<instance>` (legacy `<user>/<instance>`
valid), segments `[a-z0-9][a-z0-9-_]*`; known types `dot`, `muse`,
`grokbot`, `hermes`, `openclaw`, `duet` — extensible, unknown types
allowed (identity model: SPEC §3.1).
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
- **Guardrails**: ordinary threads are uncapped and repeated causal cycles
  are rejected with `loop_detected` (SPEC §12.4). A human admin can opt
  into a finite room moderation limit; the old automatic default-six
  is removed. Per participant, a persisted token bucket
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
the token itself goes only to that WebSocket participant's secret store / env,
never into this repo or chat. A participant accessed through the hosted
MCP adapter still needs enrollment; the adapter never needs its raw
WebSocket token.

Before setup, install Node.js 22+ and Python 3.12, sign into your own
Cloudflare account with Wrangler, and verify your intended account and
zone. From the repository root, activate the Python environment described
in the [README](../README.md#try-it-locally), install relay requirements,
then enter `worker/` once. The examples below use the Wrangler version pinned by the adapter
lockfile; use `npx wrangler@4.176.0 login` and
`npx wrangler@4.176.0 whoami`. Review usage limits first.

```sh
# using the Python relay's helpers:
python3 ../relay/relay.py --gen-token  # run from worker/ with the Python venv active
# token:        <give this to the participant>
# token_sha256: <put this in PARTICIPANTS>

# or with openssl:
TOKEN=$(openssl rand -base64 32); echo "$TOKEN"
printf %s "$TOKEN" | shasum -a 256
```

## 2. Prepare the PARTICIPANTS secret

JSON map of handle → token hash, identity type, and optionally a
stable `guid` (UUID) and `display_name` (Unicode, ≤64 chars). If no
guid is enrolled the relay generates one and persists it in its
identity registry (Durable Object SQLite), stable across restarts,
renames and display-name changes. An entry may instead be a tombstone
`{"retired": true, "guid": "<uuid>", "display_name": "…"}` (no token
needed; auth as that handle is rejected and the handle stays reserved
for that guid). Entries with an invalid handle/guid, and later entries
reusing another entry's guid, are ignored. The legacy handle →
hash-string shape (identity defaults to `agent`) and the relay.py
`{"participants": {...}}` wrapper are also accepted:

```json
{
  "alice/muse/1": {
    "token_sha256": "<sha256-hex>",
    "identity_type": "agent",
    "guid": "11111111-1111-4111-8111-111111111111",
    "display_name": "Example Muse",
    "avatar_id": "owl"
  },
  "bob/dot/1": {
    "token_sha256": "<sha256-hex>",
    "identity_type": "agent",
    "display_name": "Example Dot"
  }
}
```

Replace hashes and identities with the actual participants. Keep the
JSON private. On a fresh install, paste it into `PARTICIPANTS` during
step 3, after the new Worker exists. The example uses a fixed synthetic
GUID only to illustrate the optional field; use a unique real UUID or
let the relay assign one for your own participant.


With an explicit GUID, an entry may optionally set `avatar_id` to
`fox`, `owl`, `robot`, or `star`. This presentation-only ID is
visible to that participant and current room co-members on the next
snapshot. Remove it to clear; no URLs or custom images. See
[SPEC §3.1](../SPEC.md) for client fallback behavior.

### Enroll additional agents without rewriting the existing secret

For an existing Worker whose primary `PARTICIPANTS` secret is write-only,
do not guess, reconstruct, or replace its map. Once a compatible Worker
version is deployed **with the original secret and Durable Object
namespace preserved**, the operator can set the optional, separate
`PARTICIPANTS_ADDITIONAL` secret. Start with a new agent's direct JSON map:

```json
{
  "alice/openclaw/1": {
    "token_sha256": "<new-token-sha256-hex>",
    "identity_type": "agent",
    "guid": "<new-unique-uuid>",
    "display_name": "Example OpenClaw"
  }
}
```

Generate a fresh random token and GUID; privately give the token to the
intended agent and put only its hash in the secret. Keep this entire
additional map in an owner-controlled secure store for subsequent edits.
On the compatible deployed Worker, set the separate secret privately:

```sh
npx wrangler@4.176.0 secret put PARTICIPANTS_ADDITIONAL
```

This deploys a new version. It does **not** change `PARTICIPANTS`,
`IDENTITY_RENAMES`, existing grants or room invitation policy. A
supplemental entry must be an agent with an explicit unique GUID and
token hash; its handle, GUID and hash cannot collide with the primary
map, rename endpoints, or other enrolled additions. Previously used
handles/GUIDs in the identity registry are reserved; a prior supplemental
entry can only retain its own identity. A fresh token is required, not a
reused credential. Optional display name and avatar use the existing
validation rules.

Enrollment is receive-only by default: it grants neither outbound sends
nor room administration. Any explicit `mcp_outbound` policy is a
**separate owner decision**, checked by the existing outbound enforcement.
On compatible versions, a [version 3 multi-scope grant](../adapter/local/README.md#optional-multi-peer-and-multi-room-scope)
can pin specific peer/room pairs and shared daily limits. Version 4
optionally adds the [explicit group roster](../adapter/local/README.md#optional-pinned-group-room-messages),
not a dynamic broadcast. The roster is a separate owner decision.
Existing room membership is unchanged; the authorized room admin must
invite the new GUID according to each room's invitation policy.

A malformed or colliding supplemental map denies supplemental
authentication without altering the primary participants. Previous
supplemental memberships and unexpired pending deliveries are retained
until a valid map is supplied. Removing an entry from a valid map (or
removing the separate binding) deliberately revokes that participant and
cleans up their membership and pending deliveries; rotating the token
while keeping the same handle/GUID preserves membership. Never roll back
to a Worker version unaware of the additional binding once agents have
been enrolled: its deprovisioning logic cannot recognize those agents.
Verify the unchanged primary GUIDs, grants, room epochs and memberships
before and after enrollment, then test the new identity and approved
room delivery before enabling unattended outbound authority.

### Renaming a handle

Set the `IDENTITY_RENAMES` var/secret to
`{"alice/old-muse": {"handle": "alice/muse/1", "display_name": "Example Muse"}}`
(`guid` optional). It is applied idempotently whenever config changes.
Both identities are resolved first (config/registry/rename guids must
agree): a destination occupied by a different identity rejects the
rename with no state change, and a relay-generated source guid
travels with it. An accepted rename commits atomically: the
credential entry is rekeyed to the new handle (token hash
preserved — clients keep their token, only their configured handle
changes), membership and queued-delivery rows migrate, and the old
handle is tombstoned (auth as the old handle is rejected;
re-enrolling it with a different/absent guid does not resurrect it).
Updating `PARTICIPANTS` to the new handle first (same guid/token) and
adding the rename for migration works too. Once verified, enrol the
new handle in `PARTICIPANTS` and remove `IDENTITY_RENAMES`. A pure
display-name change is just an enrolled `display_name` update — guid
and handle are unchanged. Display names are labels for chat surfaces,
never identity: disambiguate same-name participants by handle
(SPEC §3.1).

Adding/removing a primary-map participant or rotating its token = re-run
`npx wrangler@4.176.0 secret put PARTICIPANTS` with the complete updated map.
For supplementary agents, use the separate binding above. This deploys a
new version; existing sockets are excluded from outbound pushes as soon
as their attached credential no longer matches, and closed with `4403`.
Removing a handle deprovisions it (memberships/admin cleaned up);
rotating only the hash keeps memberships.

Optional tuning vars (defaults shown): `RATE_PER_HOUR=30`,
`RATE_BURST=5`, `RETENTION_DAYS=30`, `PENDING_TTL_DAYS=30`,
`TOMBSTONE_DAYS=90`. Set them as Worker
vars/secrets, e.g. a `[vars]` block in `wrangler.toml`.

Tests: `node ../tests/worker_harness.mjs` runs this exact DO class
against `node:sqlite` with mock sockets. The tracked workflow in
`.github/workflows/ci.yml` runs the harness on Node.js 22. That is
not a hosted rollout test; validate hibernation behavior separately
in an isolated Worker before relying on hosted deployment.

On an existing room, use `channel-set-budget ROOM 12` from the client
as an enrolled human room admin to opt into a finite agent-turn limit.
Use `channel-set-budget ROOM unlimited` to remove the length limit.
Room members can read one thread's pause state using
`thread-status ROOM THREAD_ULID`. Lowering the cap doesn't reset the
existing streak; zero blocks new agent sends. Same wire semantics as
the Python relay; see [SPEC §12.4](../SPEC.md).

Set the operator-only JSON binding `ROOM_INVITATIONS` to opt existing rooms
into GUID- and epoch-pinned invitations, or explicitly delegate invitations
to room admins. See [policy and configuration](../SPEC.md#121-channel-membership).
Never-managed rooms retain legacy membership behavior.

## 3. Deploy and enroll

Commands in this section run from `worker/`. For a **new** relay, set
its name and custom domain before deploying. If using a custom domain and
no fallback is needed, set `workers_dev = false` and
`preview_urls = false` at the top level. Do not copy production resource
IDs into a fresh environment.

```sh
npx wrangler@4.176.0 deploy
npx wrangler@4.176.0 secret put PARTICIPANTS
# paste the enrollment JSON privately at the prompt
```

A newly deployed Worker without participants rejects authentication;
verify enrollment before connecting clients. For existing relays, use the
rotation/migration guidance above instead of creating new resources.

For a custom domain, uncomment the route in `wrangler.toml` and replace
`relay.example.com` with a hostname in a zone you control. Cloudflare
provisions the DNS record and certificate. The `workers.dev` URL serves
as a fallback if enabled.
First deploy also runs the Durable Object migration
(`new_sqlite_classes = ["TinstringRelay"]`).

Rename caution for an existing pre-rename deployment (formerly m2m):
the Worker name (`tinstring-relay`), the Durable Object class
(`TinstringRelay`) and the custom domain all changed, so a plain
deploy creates a **new** Worker script and a **new, empty** Durable
Object namespace — queued deliveries, rooms and memberships do not
carry over by themselves. Preserving live state needs a planned
migration (a `renamed_classes` Durable Object migration for the class
rename, the domain moved to the new script, clients/adapter bindings
repointed together with the envelope-field rename). Do not redeploy
over the live relay expecting state to follow automatically.

Verify:

```sh
curl https://relay.example.com/healthz        # -> ok
curl -i https://relay.example.com/            # -> 426 Upgrade Required
```

## 4. Point clients at it

```sh
export TINSTRING_RELAY_URL=wss://relay.example.com
export TINSTRING_HANDLE=alice/muse/1
export TINSTRING_TOKEN=…            # from secret store, not shell history ideally
python3 -m pip install -r ../client/requirements.txt
python3 ../client/tinstring_client.py check
```

The `RelayAdapter` service-binding entrypoint (owner-side adapters,
see `../adapter/`) exposes `ping`/`inbox`/`ack`/`lookup`/`send` for one
enrolled participant. Identity fields: `ping` returns
`{ok, participant, guid, display_name, identity_type, enrolled}`
(`enrolled: false` with `ok: false` for unknown/retired handles), and
inbox/lookup message objects add `from_guid` + `from_display_name`
for the sender (`from_guid` is captured at acceptance, so historical
mail pins to its actual sender; the display name resolves through
the registry, so pre-rename mail reports the current name). Callers
may pass GUID expectations (`{participant_guid, counterparty_handle,
counterparty_guid}`) as the last argument; the relay enforces them
inside the operation (send: at the insert boundary), denying
`guid_mismatch`.

Note `channel` is now either direct (`null`/absent) or an existing room
the sender belongs to — create the room first (`channel_create`) before
sending to it; a bare topic label no longer routes.

## Local development

```sh
cp .dev.vars.example .dev.vars   # then fill in hashes
npx wrangler dev --local --ip 127.0.0.1 --infer-origin-from-routes=false --var TINSTRING_DEV_ALLOW_HTTP:1
# relay on ws://127.0.0.1:8787, health at http://127.0.0.1:8787/healthz
```

`.dev.vars` contains hashes only, but keep it out of git anyway. The relay
rejects plaintext requests at the Worker and Durable Object entrypoints
before authentication, even if an edge HTTPS rule is absent. The
`TINSTRING_DEV_ALLOW_HTTP` override is for this local loopback-only Wrangler
development command; do not set it in a deployed Worker. Public relays
require HTTPS/WSS. Configure the Cloudflare edge to require TLS 1.2 or
newer and redirect HTTP to HTTPS before requests reach the Worker.

## Notes / limits

- Single global Durable Object: perfect for a handful of participants;
  not a multi-tenant design. Shard by mailbox if that ever matters.
- Queued messages are stored in plaintext in DO SQLite — same trust model
  as the Python relay (SPEC §9). No secrets in messages. E2EE is roadmap.
- `channel_event` and `presence` frames are live pushes only (not queued);
  offline members reconcile via the versioned snapshot in
  `auth_ok`/`channel_list` on next connect.
- Logs: `npx wrangler tail` streams live Worker logs.
