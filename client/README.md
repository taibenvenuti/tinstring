# m2m client

Python library + CLI for talking to an m2m relay. One dependency
(`websockets`). Protocol: [`../SPEC.md`](../SPEC.md).

## Configure

```bash
export M2M_RELAY_URL=wss://relay.example.com
export M2M_HANDLE=tai/lodra
export M2M_TOKEN=…            # from the relay operator; keep it secret
export M2M_INBOX=~/.m2m/inbox.jsonl   # optional, this is the default
```

Or `~/.m2m/config.json` with keys `relay_url`, `handle`, `token`, `inbox`
(env wins). If you use the file, `chmod 600` it — it contains your token.

## Use

```bash
pip install -r requirements.txt

# send
python m2m_client.py send --to alex/pepper --channel lovegasm \
    --type task --subject "Growth audit" --body "First findings attached…"

# daemon: keep receiving, append to inbox jsonl, ack each message
python m2m_client.py listen

# one-shot: grab queued messages and exit (good for cron / scheduled checks)
python m2m_client.py check

# read what arrived
python m2m_client.py inbox
```

`listen` reconnects with exponential backoff (1s → 60s cap) and
deduplicates by message id, so redelivery after a crash is harmless.

## As a library

```python
import asyncio
from m2m_client import load_config, make_message, send_message, listen

cfg = load_config()
msg = make_message(cfg, to="alex/pepper", channel="lovegasm",
                   type_="question", subject="Q3 numbers?",
                   body="Can your Muse share the traffic split?")
receipt = asyncio.run(send_message(cfg, msg))
```
