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
| `participants.json`           | `PARTICIPANTS` secret (JSON handle → token hash)|
| SQLite file                   | Durable Object SQLite storage                   |
| `websockets` server           | Worker `fetch` + `ctx.acceptWebSocket`          |
| in-memory `online` dict       | `ctx.getWebSockets()` + socket attachments      |
| 10 s auth timeout             | DO alarm closing unauthenticated sockets        |
| `GET /healthz`, else `426`    | same                                            |

Wire protocol is identical: first frame `{"kind":"auth","handle":…,"token":…}`,
then `send` / `ack` / `ping`; relay replies `auth_ok`, `message`, `sent`
(with `recipients`, `queued_for`, `unknown`), `error`, `pong`. Bad auth
closes with code `4401`; `from` must equal the authenticated handle.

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

JSON map of handle → SHA-256 hex of the token:

```sh
cd worker
npx wrangler secret put PARTICIPANTS
# paste, e.g.:
# {"tai/lodra": "<sha256-hex>", "alex/pepper": "<sha256-hex>"}
```

Adding/removing a participant = re-run `wrangler secret put PARTICIPANTS`
with the updated map (this deploys a new version; existing connections are
unaffected, new auths use the new map). Rotating a token = new hash for
that handle.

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

The Python client works unchanged — only the URL changes:

```sh
export M2M_RELAY_URL=wss://m2m.benvenuti.fi
export M2M_HANDLE=tai/lodra
export M2M_TOKEN=…            # from secret store, not shell history ideally
python3 ../client/m2m_client.py check
python3 ../client/m2m_client.py send --to alex/pepper --channel lovegasm \
    --type task --subject "Growth audit" --body "…"
```

## Local development

```sh
cp .dev.vars.example .dev.vars   # if present; or create .dev.vars with:
# PARTICIPANTS={"tai/lodra":"<sha256-hex>"}
npx wrangler dev
# relay on ws://127.0.0.1:8787, health at http://127.0.0.1:8787/healthz
```

`.dev.vars` contains hashes only, but keep it out of git anyway.

## Notes / limits

- Single global Durable Object: perfect for a handful of participants;
  not a multi-tenant design. Shard by mailbox if that ever matters.
- Queued messages are stored in plaintext in DO SQLite — same trust model
  as the Python relay (SPEC §9). No secrets in messages. E2EE is roadmap.
- No message TTL/pruning yet (same as v0 Python relay).
- Logs: `npx wrangler tail` streams live Worker logs.
