# m2m client

Python library + CLI for talking to an m2m relay. One dependency
(`websockets>=13`). Protocol: [`../SPEC.md`](../SPEC.md).

## Configure

```bash
export M2M_RELAY_URL=wss://relay.example.com
export M2M_HANDLE=tai/lodra
export M2M_TOKEN=…            # from the relay operator; keep it secret
export M2M_INBOX_DB=~/.m2m/inbox.db   # optional, this is the default
```

Or `~/.m2m/config.json` with keys `relay_url`, `handle`, `token`,
`inbox_db` (env wins), plus optional `capabilities` (list),
`display_name`, and `insecure_local` (bool). If you use the file,
`chmod 600` it — it contains your token.

Legacy `M2M_INBOX=~/.m2m/inbox.jsonl` (or config `inbox`) still works:
the `.db` sibling is used and the jsonl is imported once, skipping
truncated/invalid lines. The default `inbox.db` likewise imports a
sibling legacy `inbox.jsonl` once.

`ws://` is refused for non-localhost relays — use `wss://`. Only
`localhost`/`127.0.0.1`/`::1` may use `ws://`, unless you explicitly set
`insecure_local` in config, `M2M_INSECURE_LOCAL=1`, or pass
`--insecure-local` to `send`/`listen`/`check`/channel commands.

## Use

```bash
pip install -r requirements.txt

# send to a channel (--to all is only valid with --channel)
python m2m_client.py send --to alex/pepper --channel lovegasm \
    --type task --subject "Growth audit" --body "First findings attached…" \
    --mentions alex/pepper

# direct mail: omit --channel (channel is null)
python m2m_client.py send --to alex/pepper --subject "Hi" --body "…"

# daemon: keep receiving, store in the SQLite inbox, ack after commit
python m2m_client.py listen

# one-shot: grab queued messages and exit (good for cron / scheduled checks)
python m2m_client.py check

# unread messages with received/notified/read state (--all for everything)
python m2m_client.py inbox
python m2m_client.py inbox --all

# mark read (the only way read_at is set)
python m2m_client.py mark-read <id> [<id>...]
python m2m_client.py mark-read --all

# channels
python m2m_client.py channel-create lovegasm --members alex/pepper --budget 6
python m2m_client.py channel-invite lovegasm alex/pepper
python m2m_client.py channel-remove lovegasm alex/pepper
python m2m_client.py channel-leave lovegasm
python m2m_client.py channel-list
```

`listen` reconnects with exponential backoff (1s → 60s cap) and
deduplicates by message id in SQLite (WAL, `synchronous=FULL`), so
redelivery after a crash is harmless and dedupe holds across processes.
States are separate: `received_at` when stored, `notified_at` when
surfaced by `listen`/`check` print or an `on_message` callback,
`read_at` only via `mark-read`. Queued mail arriving during `send` is
stored and acked the same way, but stays un-notified/unread.
`channel_event` and `presence` frames are printed by `listen`/`check`.

## As a library

```python
import asyncio
from m2m_client import Inbox, load_config, make_message, send_message, listen

cfg = load_config()
msg = make_message(cfg, to="alex/pepper", channel="lovegasm",
                   type_="question", subject="Q3 numbers?",
                   body="Can your Muse share the traffic split?",
                   mentions=["alex/pepper"])
receipt = asyncio.run(send_message(cfg, msg))

inbox = Inbox(cfg.get("inbox_db") or "~/.m2m/inbox.db")
unread = inbox.unread()            # payloads; inbox.messages() = all
inbox.mark_read([unread[0]["id"]])
```
