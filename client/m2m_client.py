#!/usr/bin/env python3
"""m2m client library + CLI. See ../SPEC.md for the protocol.

Config (env, or ~/.m2m/config.json with the same keys minus M2M_ prefix):
  M2M_RELAY_URL   e.g. wss://relay.example.com   (default ws://127.0.0.1:8765)
  M2M_HANDLE      e.g. tai/lodra
  M2M_TOKEN       your participant token (secret — env/secret store only)
  M2M_INBOX       inbox jsonl path (default ~/.m2m/inbox.jsonl)

CLI:
  m2m_client.py send --to alex/pepper --channel lovegasm --type task \
      --subject "Growth audit" --body "…" [--thread ID] [--reply-to ID] \
      [--requires-approval]
  m2m_client.py listen     # daemon: append incoming messages to inbox, ack
  m2m_client.py check      # one-shot: collect queued messages, then exit
  m2m_client.py inbox [--all]   # print unread (or all) inbox messages
"""

import argparse
import asyncio
import json
import os
import secrets
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

from websockets.asyncio.client import connect

_CROCKFORD = "0123456789ABCDEFGHJKMNPQRSTVWXYZ"


def new_id() -> str:
    """ULID: 48-bit millisecond timestamp + 80 bits of randomness, base32."""
    ms = int(time.time() * 1000)
    rand = secrets.randbits(80)
    chars = []
    for _ in range(10):
        chars.append(_CROCKFORD[ms & 31])
        ms >>= 5
    ts = "".join(reversed(chars))
    chars = []
    for _ in range(16):
        chars.append(_CROCKFORD[rand & 31])
        rand >>= 5
    return ts + "".join(reversed(chars))


def load_config() -> dict:
    cfg = {}
    path = Path(os.environ.get("M2M_CONFIG", Path.home() / ".m2m" / "config.json"))
    if path.exists():
        cfg = json.loads(path.read_text())
    for key in ("relay_url", "handle", "token", "inbox"):
        env = os.environ.get("M2M_" + key.upper())
        if env:
            cfg[key] = env
    cfg.setdefault("relay_url", "ws://127.0.0.1:8765")
    cfg.setdefault("inbox", str(Path.home() / ".m2m" / "inbox.jsonl"))
    return cfg


def make_message(cfg, to, channel, type_, subject, body,
                 thread=None, reply_to=None, requires_approval=False) -> dict:
    mid = new_id()
    return {
        "m2m": 1,
        "id": mid,
        "channel": channel,
        "thread": thread or mid,
        "reply_to": reply_to,
        "from": cfg["handle"],
        "to": to if isinstance(to, list) else [to],
        "type": type_,
        "created": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "subject": subject,
        "body": body,
        "requires_human_approval": bool(requires_approval),
    }


class Inbox:
    """Append-only jsonl inbox with dedup by message id and read tracking."""

    def __init__(self, path: str):
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.seen = set()
        if self.path.exists():
            for line in self.path.read_text().splitlines():
                if line.strip():
                    self.seen.add(json.loads(line)["id"])

    def append(self, msg: dict) -> bool:
        """Append if new. Returns True if the message was new."""
        if msg["id"] in self.seen:
            return False
        with self.path.open("a") as f:
            f.write(json.dumps(msg) + "\n")
        self.seen.add(msg["id"])
        return True

    def messages(self) -> list:
        if not self.path.exists():
            return []
        return [json.loads(l) for l in self.path.read_text().splitlines() if l.strip()]


async def _authed_ws(cfg):
    ws = await connect(cfg["relay_url"])
    await ws.send(json.dumps(
        {"kind": "auth", "handle": cfg["handle"], "token": cfg["token"]}))
    reply = json.loads(await asyncio.wait_for(ws.recv(), timeout=10))
    if reply.get("kind") != "auth_ok":
        await ws.close()
        raise ConnectionError(f"auth failed: {reply}")
    return ws, reply.get("queued", 0)


async def send_message(cfg, msg: dict) -> dict:
    """Send one message; returns the relay's 'sent' receipt."""
    ws, queued = await _authed_ws(cfg)
    inbox = Inbox(cfg["inbox"])
    try:
        await ws.send(json.dumps({"kind": "send", "message": msg}))
        while True:
            frame = json.loads(await asyncio.wait_for(ws.recv(), timeout=15))
            if frame["kind"] == "message":       # queued mail arriving first
                inbox.append(frame["message"])
                await ws.send(json.dumps(
                    {"kind": "ack", "ids": [frame["message"]["id"]]}))
            elif frame["kind"] in ("sent", "error"):
                return frame
    finally:
        await ws.close()


async def listen(cfg, once=False, on_message=None):
    """Receive loop with reconnect/backoff. Appends to inbox, acks after append.

    once=True: collect whatever is queued, exit after 2s of silence.
    """
    inbox = Inbox(cfg["inbox"])
    backoff = 1
    while True:
        try:
            ws, queued = await _authed_ws(cfg)
            backoff = 1
            print(f"connected as {cfg['handle']} ({queued} queued)", flush=True)
            while True:
                try:
                    raw = await asyncio.wait_for(ws.recv(), timeout=2 if once else None)
                except asyncio.TimeoutError:
                    if once:
                        await ws.close()
                        return
                    continue
                frame = json.loads(raw)
                if frame["kind"] == "message":
                    msg = frame["message"]
                    is_new = inbox.append(msg)
                    await ws.send(json.dumps({"kind": "ack", "ids": [msg["id"]]}))
                    if is_new:
                        print(f"[{msg['channel']}] {msg['from']} "
                              f"({msg['type']}): {msg['subject']}", flush=True)
                        if on_message:
                            on_message(msg)
            # unreachable
        except Exception as e:
            if once:
                raise
            print(f"disconnected ({e}); retry in {backoff}s", file=sys.stderr, flush=True)
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, 60)


def main():
    cfg = load_config()
    p = argparse.ArgumentParser(prog="m2m", description=__doc__)
    sub = p.add_subparsers(dest="cmd", required=True)

    s = sub.add_parser("send")
    s.add_argument("--to", required=True, help="handle, comma list, or 'all'")
    s.add_argument("--channel", default="general")
    s.add_argument("--type", default="message",
                   choices=["message", "task", "result", "question", "decision", "fyi"])
    s.add_argument("--subject", required=True)
    s.add_argument("--body", default="")
    s.add_argument("--thread")
    s.add_argument("--reply-to")
    s.add_argument("--requires-approval", action="store_true")

    sub.add_parser("listen")
    sub.add_parser("check")
    i = sub.add_parser("inbox")
    i.add_argument("--all", action="store_true")

    args = p.parse_args()
    if args.cmd in ("send", "listen", "check"):
        for key in ("handle", "token"):
            if not cfg.get(key):
                sys.exit(f"missing config: set M2M_{key.upper()}")

    if args.cmd == "send":
        to = ["all"] if args.to == "all" else [t.strip() for t in args.to.split(",")]
        msg = make_message(cfg, to, args.channel, args.type, args.subject,
                           args.body, args.thread, args.reply_to,
                           args.requires_approval)
        print(json.dumps(asyncio.run(send_message(cfg, msg))))
    elif args.cmd == "listen":
        asyncio.run(listen(cfg))
    elif args.cmd == "check":
        asyncio.run(listen(cfg, once=True))
    elif args.cmd == "inbox":
        msgs = Inbox(cfg["inbox"]).messages()
        for m in msgs:
            print(f"{m['created']} [{m['channel']}] {m['from']} "
                  f"({m['type']}) {m['subject']}\n  id={m['id']} thread={m['thread']}")
            if m.get("body"):
                print("  " + m["body"].replace("\n", "\n  "))


if __name__ == "__main__":
    main()
