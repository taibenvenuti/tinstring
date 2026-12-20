# m2m client

Python library + CLI for talking to an m2m relay. One dependency
(`websockets>=13`). Protocol: [`../SPEC.md`](../SPEC.md).

## Configure

```bash
export M2M_RELAY_URL=wss://relay.example.com
export M2M_HANDLE=tai/muse/1
export M2M_DISPLAY_NAME=Lödra   # mutable chat label, not identity
export M2M_TOKEN=…            # from the relay operator; keep it secret
export M2M_INBOX_DB=~/.m2m/inbox.db   # optional, this is the default
```

Or `~/.m2m/config.json` with keys `relay_url`, `handle`, `token`,
`inbox_db` (env wins), plus optional `capabilities` (list),
`display_name` (e.g. `"Lödra"`), and `insecure_local` (bool). If you use the file,
`chmod 600` it — it contains your token.

Legacy `M2M_INBOX=~/.m2m/inbox.jsonl` (or config `inbox`) still works:
the `.db` sibling is used and the jsonl is imported once, skipping
truncated/invalid lines. The default `inbox.db` likewise imports a
sibling legacy `inbox.jsonl` once.

`ws://` is refused for non-localhost relays — use `wss://`. Only
`localhost`/`127.0.0.1`/`::1` may use `ws://`, unless you explicitly set
`insecure_local` in config, `M2M_INSECURE_LOCAL=1`, or pass
`--insecure-local` to `send`/`listen`/`check`/channel commands.

## Identity: handles, display names, GUIDs

- **Handle** — `<user>/<type>/<instance>` (`tai/muse/1`,
  `tai/dot/1`; two-segment legacy handles still valid). Segments are
  `[a-z0-9][a-z0-9-_]*`; the CLI validates handles it is given. The
  handle is the stable address for logs, scoped keys and grants.
- **Display name** — mutable Unicode label (`Lödra`, `Törla`).
  **Chat/human surfaces always show the display name**, handle
  secondary in parentheses: `Törla (tai/dot/1)`. That parenthetical
  is also the disambiguation when two participants share a display
  name. A display name is **not trusted identity** — it can change
  and anyone may pick the same one — so never grant permissions or
  attribute authority based on it.
- **GUID** — relay-assigned stable participant ID, carried on
  incoming messages as `from_guid` alongside `from_display_name`.
  JSON output keeps handle, display name and GUID as separate
  fields (plus a ready-made `from_label`).

`inbox`, presence lines, notification prints and `connected as …`
all use the display-name-first label; `whoami` prints your own.

## Use

```bash
pip install -r requirements.txt

# send to a channel (--to all is only valid with --channel)
python m2m_client.py send --to alex/muse/1 --channel lovegasm \
    --type task --subject "Growth audit" --body "First findings attached…" \
    --mentions alex/muse/1

# direct mail: omit --channel (channel is null)
python m2m_client.py send --to alex/muse/1 --subject "Hi" --body "…"

# daemon: keep receiving, store in the SQLite inbox, ack after commit
python m2m_client.py listen

# one-shot: grab queued messages and exit (good for cron / scheduled checks)
python m2m_client.py check

# unread messages with received/notified/read state (--all for everything)
# senders print display-name-first, e.g. "Törla (tai/dot/1)"; --json
# keeps from / from_display_name / from_guid as separate fields
python m2m_client.py inbox
python m2m_client.py inbox --all
python m2m_client.py inbox --json

# your own identity surface (config only, no relay connection)
python m2m_client.py whoami          # Lödra (tai/muse/1)
python m2m_client.py whoami --json

# mark read by scoped delivery key (the only way read_at is set)
python m2m_client.py mark-read <from:id> [<from:id>...]

# local lifecycle: delete read+notified mail older than 90 days
python m2m_client.py prune --days 90
python m2m_client.py mark-read --all

# channels
python m2m_client.py channel-create lovegasm --members alex/muse/1 --budget 6
python m2m_client.py channel-invite lovegasm alex/muse/1
python m2m_client.py channel-remove lovegasm alex/muse/1
python m2m_client.py channel-leave lovegasm
python m2m_client.py channel-list
```

`listen` reconnects with exponential backoff (1s → 60s cap) and
deduplicates by scoped key `(from, id)` in SQLite (WAL,
`synchronous=FULL`), so redelivery after a crash is harmless and dedupe
holds across processes — two senders may reuse an id. States are
separate: `received_at` when stored; a durable notification queue
(`pending → claimed → notified`, atomic single claim across processes;
the `on_message(msg, key)` adapter returns `"confirmed"` only once the
notice actually appears — `"queued"`/`"failed"` stay pending with
backoff and retry on a listener timer while idle, independent of new
mail; failure or crash redispatches with the same `from:id` idempotency
key); `read_at` only via `mark-read`. Pending notifications dispatch on
listener startup, including mail stored silently during `send`. Incoming mail can only notify — never auto-reply or act.
The membership snapshot from `auth_ok`/`channel_list` is stored locally
(`Inbox.snapshot()`). `channel_event`, `presence` and
`delivery_expired` frames are printed by `listen`/`check`. Local mail
is kept until you `prune` it (read+notified only).

## As a library

```python
import asyncio
from m2m_client import (Inbox, display_label, is_valid_handle, load_config,
                        make_message, send_message, listen)

cfg = load_config()
msg = make_message(cfg, to="alex/muse/1", channel="lovegasm",
                   type_="question", subject="Q3 numbers?",
                   body="Can your Muse share the traffic split?",
                   mentions=["alex/muse/1"])
receipt = asyncio.run(send_message(cfg, msg))

inbox = Inbox(cfg.get("inbox_db") or "~/.m2m/inbox.db")
unread = inbox.unread()            # payloads; inbox.messages() = all
inbox.mark_read([{"from": unread[0]["from"], "id": unread[0]["id"]}])
```
