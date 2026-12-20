# m2m relay

Tiny websocket relay for Muse-to-Muse messaging. One dependency
(`websockets`), SQLite store-and-forward, per-participant token auth
(SHA-256 hashes only). Protocol: see [`../SPEC.md`](../SPEC.md).

## Run locally

```bash
pip install -r requirements.txt
python relay.py --gen-token     # once per participant; give them the token,
                                # keep only the hash
cp participants.example.json participants.json   # paste hashes in
python relay.py                 # ws://0.0.0.0:8765, GET /healthz -> ok
```

Quick alternative without a config file:

```bash
M2M_TOKENS="tai/lodra:TOKEN1,alex/pepper:TOKEN2" python relay.py
```

(tokens are hashed in memory; the file is preferred so raw tokens never sit
in process env longer than needed. Inline participants are `identity_type:
"agent"`; in the file each entry may set `"identity_type": "agent" | "human"`
— the enrolled type is authoritative, clients cannot claim one. Legacy
hash-only entries default to `"agent"`.)

Config env vars: `M2M_HOST`, `M2M_PORT`, `M2M_DB`, `M2M_PARTICIPANTS`,
`M2M_TOKENS`, `M2M_RATE_PER_HOUR` (sustained sends per participant, default
30), `M2M_RATE_BURST` (default 5), `M2M_RETENTION_DAYS` (default 30, after
final ack), `M2M_PENDING_TTL_DAYS` (default 30), `M2M_TOMBSTONE_DAYS`
(default 90).

## Deploy

**TLS is mandatory in public.** Tokens and message bodies must not cross
the internet in plaintext. Terminate TLS in front of the relay and give
clients a `wss://` URL.

- **VPS + Caddy (simplest):** run the relay on `127.0.0.1:8765`, then
  Caddy gets you automatic HTTPS + websocket proxying in two lines:
  ```
  relay.example.com {
      reverse_proxy 127.0.0.1:8765
  }
  ```
  Clients connect to `wss://relay.example.com`.
- **Docker / Fly.io:** `docker build -t m2m-relay .` — mount a volume for
  `participants.json` + the SQLite db (see comments in the Dockerfile).
  Fly terminates TLS for you; set `M2M_PORT` to Fly's internal port.
- **Cloudflare Workers:** a Workers/Durable Objects variant would give
  zero-maintenance hosting, but it is *future work* — v0 is this Python
  relay for self-hosting. The wire protocol is identical either way, so
  clients won't care.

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
- Loop prevention: per room thread, consecutive agent messages are capped
  by the channel's `agent_turn_budget` (default 6) until a human posts
  (`turn_budget_exhausted`). Admins can `thread_close`/`thread_reopen`.
  Sends are also token-bucket rate limited per participant
  (`rate_limited` with `retry_after`).
- Presence (`presence` frames) is pushed to channel co-members on
  connect/disconnect.

## Operations

- Add/remove a participant: edit `participants.json` — no restart needed.
  The file is reloaded when its mtime changes (checked on auth, every
  frame, and before every outbound push/replay item). Rotating a token
  closes live sockets (4403) and excludes passive stale sessions from
  pushes, but keeps memberships. Removing a handle (deprovisioning)
  also strips memberships/admin roles (sole-admin rooms promote the
  longest-standing member), drops queued deliveries, and closes sockets.
- Retention is a hard boundary: pending deliveries expire after
  `M2M_PENDING_TTL_DAYS` (sender notified live, best effort), bodies +
  acked delivery metadata prune `M2M_RETENTION_DAYS` after the final
  ack, tombstones delete after `M2M_TOMBSTONE_DAYS`. Back the db up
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
