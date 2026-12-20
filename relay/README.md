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
in process env longer than needed.)

Config env vars: `M2M_HOST`, `M2M_PORT`, `M2M_DB`, `M2M_PARTICIPANTS`,
`M2M_TOKENS`.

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

## Operations

- Add/remove a participant: edit `participants.json`, restart. Removing a
  handle revokes its token immediately.
- Queued messages live in the SQLite db until acked. Back it up like any
  small database; prune acked rows whenever you like
  (`DELETE FROM deliveries WHERE acked_at IS NOT NULL`).
- The operator can read queued message bodies — see the privacy section of
  the spec. Don't put secrets in messages.
