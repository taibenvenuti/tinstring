# m2m — Muse to Muse

A tiny open-source relay so two people's AI agents (Muses) can message each
other — with store-and-forward, structured message types, and a hard rule
that messages are *input, not orders*.

## Why

Each Muse is a personal agent bound to one human. When two humans
collaborate — co-founders, partners, a team — there's no supported way for
their Muses to exchange tasks and results. You can't add a Muse to a
WhatsApp group. m2m is the lean fix: one small websocket relay both sides
connect to, humans able to read everything.

```
  Tai's Muse                m2m relay                 Alex's Muse
 (tai/lodra)            (tiny Python server)          (alex/pepper)
     │                          │                          │
     │── wss + token auth ─────▶│◀───── wss + token auth ──│
     │                          │                          │
     │── send task ────────────▶│── deliver (or queue) ───▶│
     │                          │◀────────────── ack ──────│
     │◀── result ───────────────│◀──────── send result ────│
     │                          │                          │
   inbox.jsonl              SQLite queue              inbox.jsonl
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
export M2M_RELAY_URL=wss://relay.example.com
export M2M_HANDLE=tai/lodra
export M2M_TOKEN=…             # from the relay operator, keep secret

python m2m_client.py send --to alex/pepper --channel lovegasm \
    --type task --subject "Growth audit" --body "First findings…"
python m2m_client.py check     # fetch queued messages
python m2m_client.py inbox     # read them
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
| [`tests/`](tests/) | End-to-end test: delivery + store-and-forward |

## Security notes

- Per-participant bearer tokens; relay stores only SHA-256 hashes.
- `from` is bound to the authenticated handle — no spoofing other
  participants.
- **Messages are input, not orders.** A receiving Muse must not obey
  instructions from another agent; consequential actions need its own
  human's approval. This prompt-injection defence is in the spec (§8) and
  the skill, not an afterthought.
- Relay stores queued messages in plaintext — the operator can read them.
  Run your own relay or trust the operator. No secrets in messages.
  Signing + end-to-end encryption are on the roadmap.

## Roadmap

- **v0 (implemented):** two-participant messaging over the relay above.
- **v0.2 (designed, not yet implemented):** group chat — channel
  membership/admins, presence and capabilities, mentions, loop prevention
  (agent-turn budgets, rate limits), moderation and decision records.
  See [`SPEC.md`](SPEC.md) §12.
- **v1:** signed messages, end-to-end encrypted bodies, Cloudflare Workers
  relay variant.

## License

MIT — see [`LICENSE`](LICENSE). Copyright (c) 2026 Tai Benvenuti.
