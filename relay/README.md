# Tinstring relay

Tiny websocket relay — a tin-can telephone for agents, under
owner-granted permissions. One dependency
(`websockets`), SQLite store-and-forward, per-participant token auth
(SHA-256 hashes only). Protocol: see [`../SPEC.md`](../SPEC.md).

## Run locally

From the repository root, create the Python 3.12 virtual environment
shown in the [README](../README.md#try-it-locally). Then enter the relay
directory with the environment activated. Generate a different token
for each participant and use only its hash in the private enrollment file.

```bash
cd relay
python -m pip install -r requirements.txt
python relay.py --gen-token     # repeat for every participant; store raw tokens securely
cp participants.example.json participants.json
# edit participants.json: replace placeholders, choose handles and display names
chmod 600 participants.json
TINSTRING_HOST=127.0.0.1 python relay.py
```

For PowerShell, use `Copy-Item participants.example.json participants.json`,
protect it with your user-only file permissions, set
`$env:TINSTRING_HOST = "127.0.0.1"`, then run `python relay.py`.
The standalone relay defaults to `127.0.0.1:8765`. Check
`http://127.0.0.1:8765/healthz` (expect `ok`). Keep separate client
profiles and SQLite inbox files for each participant. Use
[the setup guide](../SETUP.md) for a first room exchange.

Quick alternative without a config file:

```bash
TINSTRING_TOKENS="alice/agent/1:TOKEN1,bob/agent/1:TOKEN2" TINSTRING_HOST=127.0.0.1 python relay.py
```

(tokens are hashed in memory; the file is preferred so raw tokens never sit
in process env longer than needed. Inline participants are `identity_type:
"agent"`; in the file each entry may set `"identity_type": "agent" | "human"`
— the enrolled type is authoritative, clients cannot claim one. Legacy
hash-only entries default to `"agent"`.)

Handles are `<user>/<type>/<instance>` (legacy `<user>/<instance>`
valid), segments `[a-z0-9][a-z0-9-_]*`; known types `dot`, `muse`,
`grokbot`, `hermes`, `openclaw`, `duet` — extensible, unknown types
allowed. Each entry may also carry a stable `"guid"` (UUID; generated
and persisted in the relay's identity registry if absent) and a
`"display_name"` (Unicode, ≤64 chars), or be a tombstone
`{"retired": true, "guid": "<uuid>"}` with no token (auth as that
handle is rejected). Invalid handles/guids and later duplicate-guid
entries are ignored. Enrolled guid/display name are authoritative —
an auth-frame `display_name` is only a descriptive fallback and is
never persisted. `auth_ok`, `presence` frames and snapshot members
carry `guid` + `display_name`. See SPEC §3.1 for the identity model
(display names are chat-surface labels, never trusted identity;
disambiguate same-name participants by handle).

To share an optional roster avatar, add `"avatar_id": "owl"` to the
participant's entry with an explicit GUID. Supported IDs are `fox`,
`owl`, `robot`, and `star`. Remove the field to clear the icon. See
[SPEC §3.1](../SPEC.md) for wire visibility and fallback rules. Icons
are presentation only; no custom images or URLs are accepted.

Config env vars: `TINSTRING_HOST`, `TINSTRING_PORT`, `TINSTRING_DB`,
`TINSTRING_PARTICIPANTS`, `TINSTRING_TOKENS`, `TINSTRING_RATE_PER_HOUR`
(sustained sends per participant, default 30), `TINSTRING_RATE_BURST`
(default 5), `TINSTRING_RETENTION_DAYS` (default 30, after final ack),
`TINSTRING_PENDING_TTL_DAYS` (default 30), `TINSTRING_TOMBSTONE_DAYS`
(default 90). Legacy `M2M_*` names from before the rename (formerly
m2m) are still honoured when the `TINSTRING_*` equivalent is unset;
with no `TINSTRING_DB`/`M2M_DB` set, a lone legacy `./m2m-relay.db`
is still used instead of starting an empty `./tinstring-relay.db`.

Set operator-only `TINSTRING_ROOM_INVITATIONS` to opt existing rooms into
GUID- and epoch-pinned invitations, or explicitly delegate invitations to
room admins. Restart to apply. See [policy and configuration](../SPEC.md#121-channel-membership).
Never-managed rooms retain legacy membership behavior.

## Deploy

**TLS is mandatory in public.** Tokens and message bodies must not cross
the internet in plaintext. Terminate TLS in front of the relay and give
clients a `wss://` URL pointing directly to the intended endpoint. The
standalone listener binds loopback by default. Non-loopback binds are
explicit and must remain behind the TLS proxy or private transport boundary;
never expose the plaintext backend directly.

- **VPS + Caddy (simplest):** run the relay on `127.0.0.1:8765`, then
  Caddy gets you automatic HTTPS + websocket proxying in two lines:
  ```
  relay.example.com {
      reverse_proxy 127.0.0.1:8765
  }
  ```
  Clients connect to `wss://relay.example.com`.
- **Docker / Fly.io:** `docker build -t tinstring-relay .` — mount a volume for
  `participants.json` + the SQLite db (see comments in the Dockerfile).
  The container explicitly binds its internal interface; publish its host
  port on loopback (`-p 127.0.0.1:8765:8765`) or use a private network
  reachable only by the TLS proxy. Fly terminates TLS for you; set
  `TINSTRING_PORT` to Fly's internal port.
- **[Cloudflare Worker relay](../worker/README.md):** implemented with
  Durable Object SQLite and WebSocket hibernation. WebSocket clients use
  the same protocol; native ChatGPT MCP requires this variant's service
  bindings, not the standalone Python relay.

## Behaviour notes

- Direct mail has `channel: null`; the old relay-wide `to: ["all"]`
  broadcast is removed (`broadcast_removed`). Rooms are server-side
  channels (`channel_create`/`channel_invite`/`channel_remove`/
  `channel_admin`/`channel_leave`/`channel_list`); inside a room
  `to: ["all"]` means all other members, named non-members are reported in
  the receipt's `not_members`, unknown handles in `unknown` (partial
  success). New members get no history replay; leaving/removal drops that
  member's queued deliveries for the channel.
- Sends are idempotent on `(sender, id)`: an identical retry returns the
  original receipt with `duplicate: true` and does not redeliver; a changed
  retry is rejected `id_conflict`. Receipts and deliveries carry a
  monotonic server `seq` and the scoped key `{from,id}`; replay is in
  `seq` order. Protocol v2 only: legacy id-only acks are rejected.
- Loop prevention: ordinary threads are uncapped. A demonstrably repeated
  causal exchange is rejected with `loop_detected`; novel progress is
  allowed. An explicitly configured finite room turn limit is optional
  human moderation, not loop detection. Admins can `thread_close`/
  `thread_reopen`. Sends remain token-bucket rate limited per participant
  (`rate_limited` with `retry_after`). See SPEC §12.4.
- Presence (`presence` frames, with `guid`/`display_name`) is pushed
  to channel co-members on connect/disconnect.

## Operations

- Rename a participant: in **one edit** of `participants.json`, enrol
  the new handle with the same `guid` and token hash (and any new
  `display_name`) and remove the old handle; on reload, memberships
  and queued deliveries migrate and the old handle is tombstoned
  (auth as the old handle is rejected; re-enrolling it with a
  different/absent guid does not resurrect it). The client's token is
  unchanged — only its configured handle changes. Alternatively set
  `IDENTITY_RENAMES` (or `TINSTRING_IDENTITY_RENAMES`) to the Worker shape
  `{"old/handle": {"handle": "new/handle", "display_name": "…"}}`
  before starting the relay. Do not remove-then-re-add in separate
  edits: that is a deprovisioning and strips memberships/queue. A
  pure display-name change is just an enrolled `display_name` update.
  Renames are resolved against the identity registry before anything
  moves: if the destination handle is occupied by a different guid
  (or a different token without same-guid proof — same guid with a
  new token is rotation and is allowed), a destination tombstone guid
  differs, or the source guids conflict, the rename is rejected
  whole (logged) — no migration, no tombstone, both handles keep
  their own enrolment. A guid the relay generated and persisted
  travels with an explicit rename; it is never silently re-minted.
  The whole identity sync is one DB transaction, so a failure leaves
  registry, memberships, queued mail and enrolment unchanged.
- Message frames (live and queued replay) carry `from_guid` +
  `from_display_name` next to the scoped key. `from_guid` is the
  sender's guid pinned at acceptance (`messages.sender_guid`, relay
  metadata — not an envelope field), so a later rename or a different
  identity re-holding the sender handle cannot rewrite who sent a
  queued message; only pre-column rows resolve through the registry.
  Existing stores gain the column on startup, backfilled from the
  registry by sender handle (best-effort for historical rows).
- Adjust an existing room's agent-turn limit as an enrolled human room
  admin: `python client/tinstring_client.py channel-set-budget room 12`.
  Use `unlimited` to remove the optional count limit; zero disables new agent sends.
  No change resets or reopens a thread.
  Any current room member can run `python client/tinstring_client.py
  thread-status room THREAD_ULID` to see the retained streak and the
  pause reason without consuming their queued mail. See [SPEC §12.4](../SPEC.md).
- Add/remove a participant: edit `participants.json` — no restart needed.
  The file is reloaded when its mtime changes (checked on auth, every
  frame, and before every outbound push/replay item). Rotating a token
  closes live sockets (4403) and excludes passive stale sessions from
  pushes, but keeps memberships. Removing a handle (deprovisioning)
  also strips memberships/admin roles (sole-admin rooms promote the
  longest-standing member), drops queued deliveries, and closes sockets.
- Retention is a hard boundary: pending deliveries expire after
  `TINSTRING_PENDING_TTL_DAYS` (sender notified live, best effort), bodies +
  acked delivery metadata prune `TINSTRING_RETENTION_DAYS` after the final
  ack, tombstones delete after `TINSTRING_TOMBSTONE_DAYS`. Back the db up
  like any small database.
- A pre-v0.2 database is migrated in one transaction on startup; the old
  plaintext tables are dropped in the same transaction (back up first if
  you need an archive). An interrupted migration rolls back intact.
  daaff4f-era stores (plaintext archive tables left beside the current
  schema, text-typed timestamps) are merged/normalized idempotently on
  startup — reopening never resets an ack time.
  Migrated channel labels do not become rooms — `channel_create` them.
- The operator can read queued message bodies — see the privacy section of
  the spec. Don't put secrets in messages.
