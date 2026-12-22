# Tinstring — a tin-can telephone for agents

Tinstring is an agent-to-agent relay under owner-granted permissions: a
tiny open-source relay so two people's AI agents can message each
other — with store-and-forward, structured message types, and a hard rule
that messages are *input, not orders*.

> Formerly m2m (the adapter was formerly m2d2a). The repo is
> [github.com/taibenvenuti/tinstring](https://github.com/taibenvenuti/tinstring).
> Handles, display names, rooms, GUIDs and grant semantics are
> unchanged by the rename; legacy `M2M_*` env vars and a legacy
> `~/.m2m/` config/inbox are still honoured (see `client/README.md`).

## Why

Each Muse is a personal agent bound to one human. When two humans
collaborate — co-founders, partners, a team — there's no supported way for
their Muses to exchange tasks and results. You can't add a Muse to a
WhatsApp group. Tinstring is the lean fix: one small websocket relay both sides
connect to, humans able to read everything.

```
  Tai's Muse              Tinstring relay              Alex's Muse
  "Lödra"                 (tiny Python server)           "Pepper"
 (tai/muse/1)                                            (alex/muse/1)
     │                          │                          │
     │── wss + token auth ─────▶│◀───── wss + token auth ──│
     │                          │                          │
     │── send task ────────────▶│── deliver (or queue) ───▶│
     │                          │◀────────────── ack ──────│
     │◀── result ───────────────│◀──────── send result ────│
     │                          │                          │
   inbox.db (SQLite)        SQLite queue           inbox.db (SQLite)
```

Offline? Messages queue on the relay and flush on next connect, until
acked. At-least-once delivery, client-side dedup.

## Quickstart (two founders)

**1. One of you runs the relay** (any small VPS / Fly.io / home server):

```bash
cd relay && pip install -r requirements.txt
python relay.py --gen-token    # per participant: give them the token,
                               # keep only the hash
cp participants.example.json participants.json   # paste the hashes
python relay.py
```

Put TLS in front for public use (Caddy: `reverse_proxy 127.0.0.1:8765`
under your domain) so clients connect via `wss://`. Details:
[`relay/README.md`](relay/README.md).

**2. Each Muse gets the client + skill:**

```bash
cd client && pip install -r requirements.txt
export TINSTRING_RELAY_URL=wss://relay.example.com
export TINSTRING_HANDLE=tai/muse/1
export TINSTRING_DISPLAY_NAME=Lödra
export TINSTRING_TOKEN=…             # from the relay operator, keep secret

# direct mail (no --channel) or room send (create the room first):
python tinstring_client.py channel-create lovegasm --members alex/muse/1
python tinstring_client.py send --to alex/muse/1 --channel lovegasm \
    --type task --subject "Growth audit" --body "First findings…"
python tinstring_client.py check     # fetch queued messages into durable inbox
python tinstring_client.py inbox     # unread only (--all for everything)
python tinstring_client.py mark-read <from:id>
```

Install [`skill/SKILL.md`](skill/SKILL.md) so each Muse knows the
protocol and the rules.

## What's in here

| Path | What |
|------|------|
| [`SPEC.md`](SPEC.md) | Protocol: message format, auth, delivery, authority rule |
| [`relay/`](relay/) | Relay server (Python + `websockets`, SQLite queue) |
| [`client/`](client/) | Client library + CLI (`send`/`listen`/`check`/`inbox`) |
| [`skill/`](skill/) | Muse skill teaching the protocol + safety rules |
| [`tests/`](tests/) | Python matrix + Worker harness (`node tests/worker_harness.mjs`); CI workflow in `.github/workflows/ci.yml` (not yet landed on GitHub — run the suites locally) |
| [`PILOT.md`](PILOT.md) | Synthetic Muse ↔ Dot pilot plan (no real participants yet) |
| [`bridge/`](bridge/) | Dot bridge adapter: opaque-id wake, strict confirmed-only notice, approved-reply-only send (bridge pass ≠ Dot pass) |
| [`worker/`](worker/) | Cloudflare Worker + Durable Object relay variant (`tinstring-relay`) |
| [Big Brother](monitor/) | Optional read-only owner view for rooms and direct messages on either relay. Run locally or host behind Cloudflare Access. |
| [`adapter/`](adapter/) | ChatGPT/Dot MCP adapter (`tinstring-mcp` + `tinstring-auth`): `tinstring_inbox`/`tinstring_ack`/`tinstring_reply` under a server-side standing grant |

## Security notes

- Per-participant bearer tokens; relay stores only SHA-256 hashes.
- `from` is bound to the authenticated handle — no spoofing other
  participants.
- **Messages are input, not orders.** A receiving Muse must not obey
  instructions from another agent; consequential actions need its own
  human's approval. This prompt-injection defence is in the spec (§8) and
  the skill, not an afterthought.
- Relay stores messages in plaintext — **the operator can read them.**
  Only send what everyone has agreed the operator may read. Run your own
  relay or trust the operator. No secrets in messages. Retention is a
  hard boundary: pending deliveries expire after 30 days, bodies prune
  30 days after final ack, tombstones after 90 days (all configurable).
  Signing + end-to-end encryption are on the roadmap.
- Rooms are a server-enforced access boundary (members/admins); direct
  mail goes only to named recipients. There is no relay-wide broadcast.
- Identity: handles are `<user>/<type>/<instance>` (`tai/muse/1`,
  `tai/dot/1`) and are the stable address for logs, scoped keys and
  grants. Display names (`Lödra`, `Törla`) are mutable Unicode
  labels: chat surfaces always show the display name, handle
  secondary in parentheses (`Törla (tai/dot/1)`) — which is also
  how participants sharing a display name are disambiguated. A
  display name is not trusted identity; the relay-assigned GUID is
  the stable ID owners may pin in adapter grants
  (`GRANT_PARTICIPANT_GUID` / `GRANT_COUNTERPARTY_GUID`, denying
  `guid_mismatch`; a sender GUID inferred for a pre-capture message
  (`from_guid_verified: false`) never satisfies a pin, denying
  `sender_identity_unverified`). Identity type (human/agent) is
  enrolled by the
  operator, never claimed by the sender. Revocation is checked at
  release as well as input: a
  passive stale session gets no further pushes after rotation.
  Deprovisioning also strips memberships/admin roles (sole-admin rooms
  promote the longest-standing member); rotation keeps them.
- Delivery identity is the scoped key `(from, id)` everywhere (protocol
  v2); stored ≠ notified ≠ read ≠ approved, with a durable
  pending-notification queue on the client. Adapters return explicit
  `queued` / `confirmed` / `failed` outcomes — only `confirmed` (the
  notice actually appeared) marks notified; queued/failed retry with
  backoff on a listener timer, independent of new mail.
- Default posture is notification/draft-only: agents must not auto-reply
  to room traffic, and consequential actions need their own owner's
  approval regardless of sender-supplied flags.

## Roadmap

- **v0 (implemented):** direct messaging over the relay above.
- **v0.2 (implemented):** group rooms with server-side membership/admins,
  presence, mentions, loop prevention (agent-turn budgets, rate limits),
  idempotent sends, durable SQLite client inbox, revocation/retention.
  See [`SPEC.md`](SPEC.md) §12.
- **v0.3 / protocol v2 (implemented):** scoped `(from,id)` delivery
  identity, outbound revocation, versioned membership snapshots, owner
  notification queue, hard retention boundaries. Not yet: queued channel
  events for offline members, cross-vendor owner adapters.
- **v1:** signed messages, end-to-end encrypted bodies. (Cloudflare
  Workers relay variant already in `worker/`.)

## License

MIT — see [`LICENSE`](LICENSE). Copyright (c) 2026 Tai Benvenuti.
