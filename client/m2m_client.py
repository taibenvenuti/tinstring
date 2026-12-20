#!/usr/bin/env python3
"""m2m client library + CLI. See ../SPEC.md for the protocol.

Config (env, or ~/.m2m/config.json with the same keys minus M2M_ prefix):
  M2M_RELAY_URL      e.g. wss://relay.example.com (default ws://127.0.0.1:8765)
  M2M_HANDLE         e.g. tai/lodra
  M2M_TOKEN          your participant token (secret — env/secret store only)
  M2M_INBOX_DB       SQLite inbox path (default ~/.m2m/inbox.db)
  M2M_INBOX          legacy inbox path; a .jsonl path derives a .db sibling
                     and the jsonl is imported once (bad lines skipped)
  M2M_INSECURE_LOCAL 1 to allow ws:// to a non-localhost relay (not advised)
  config-only: capabilities (list), display_name, insecure_local (bool)

ws:// is refused for non-localhost relays unless insecure_local is set;
use wss://. Message states are tracked separately in the inbox:
received_at (stored), notified_at (surfaced by listen/check/on_message),
read_at (only via `mark-read`). The relay is acked only after the SQLite
commit, and dedupe by message id holds across processes and restarts.

CLI:
  m2m_client.py send --to alex/pepper [--channel lovegasm] --type task \
      --subject "Growth audit" --body "…" [--thread ID] [--reply-to ID] \
      [--mentions a/b,c/d] [--requires-approval] [--insecure-local]
      (no --channel = direct mail; --to all requires --channel)
  m2m_client.py listen     # daemon: store incoming messages, ack after commit
  m2m_client.py check      # one-shot: collect queued messages, then exit
  m2m_client.py inbox [--all]          # unread (or all), with state
  m2m_client.py mark-read <id>... | mark-read --all
  m2m_client.py channel-create <name> [--members a/b,c/d] [--budget N]
  m2m_client.py channel-invite <channel> <handle>
  m2m_client.py channel-remove <channel> <handle>
  m2m_client.py channel-leave <channel>
  m2m_client.py channel-list
"""

import argparse
import asyncio
import json
import os
import secrets
import sqlite3
import sys
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlparse

from websockets.asyncio.client import connect

_CROCKFORD = "0123456789ABCDEFGHJKMNPQRSTVWXYZ"
_LOCAL_HOSTS = {"localhost", "127.0.0.1", "::1"}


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


def _now() -> str:
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def _truthy(value) -> bool:
    if isinstance(value, str):
        return value.strip().lower() in ("1", "true", "yes", "on")
    return bool(value)


def load_config() -> dict:
    cfg = {}
    path = Path(os.environ.get("M2M_CONFIG", Path.home() / ".m2m" / "config.json"))
    if path.exists():
        cfg = json.loads(path.read_text())
    for key in ("relay_url", "handle", "token", "inbox", "inbox_db", "display_name"):
        env = os.environ.get("M2M_" + key.upper())
        if env:
            cfg[key] = env
    if os.environ.get("M2M_CAPABILITIES"):
        cfg["capabilities"] = [c.strip() for c in
                               os.environ["M2M_CAPABILITIES"].split(",") if c.strip()]
    if "M2M_INSECURE_LOCAL" in os.environ:
        cfg["insecure_local"] = _truthy(os.environ["M2M_INSECURE_LOCAL"])
    cfg.setdefault("relay_url", "ws://127.0.0.1:8765")
    if not cfg.get("inbox_db") and not cfg.get("inbox"):
        cfg["inbox_db"] = str(Path.home() / ".m2m" / "inbox.db")
    return cfg


def inbox_path(cfg) -> str:
    """Configured inbox path: inbox_db wins, legacy inbox next, else default."""
    return (cfg.get("inbox_db") or cfg.get("inbox")
            or str(Path.home() / ".m2m" / "inbox.db"))


def validate_relay_url(url, insecure_local=False) -> str:
    """wss:// always ok; ws:// only for localhost unless insecure_local."""
    parsed = urlparse(url or "")
    if parsed.scheme == "wss" and parsed.hostname:
        return url
    if parsed.scheme == "ws" and parsed.hostname:
        if parsed.hostname in _LOCAL_HOSTS or _truthy(insecure_local) \
                or _truthy(os.environ.get("M2M_INSECURE_LOCAL")):
            return url
        raise ValueError(
            f"refusing plaintext ws:// relay for non-local host "
            f"{parsed.hostname!r}: use wss://, or set insecure_local / "
            f"M2M_INSECURE_LOCAL=1 / --insecure-local if you really mean it")
    raise ValueError(f"invalid relay_url {url!r}: expected ws:// or wss:// URL")


def make_message(cfg, to, channel=None, type_="message", subject="", body="",
                 thread=None, reply_to=None, requires_approval=False,
                 mentions=None) -> dict:
    """channel=None is direct mail. mentions defaults to []."""
    mid = new_id()
    if isinstance(mentions, str):
        mentions = [mentions]
    return {
        "m2m": 1,
        "id": mid,
        "channel": channel,
        "thread": thread or mid,
        "reply_to": reply_to,
        "from": cfg["handle"],
        "to": to if isinstance(to, list) else [to],
        "mentions": list(mentions or []),
        "type": type_,
        "created": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "subject": subject,
        "body": body,
        "requires_human_approval": bool(requires_approval),
    }


class Inbox:
    """Durable SQLite inbox, deduped by message id across processes.

    Accepts a .db path, or a legacy .jsonl path (derives the .db sibling
    and imports the jsonl once, skipping truncated/invalid lines). A .db
    path with a .jsonl sibling imports that sibling once too, so the
    default ~/.m2m/inbox.db picks up a legacy ~/.m2m/inbox.jsonl.
    WAL + synchronous=FULL; append() commits before returning, so callers
    ack the relay only after the message is durable.
    """

    def __init__(self, path: str):
        path = Path(path).expanduser()
        if path.suffix == ".jsonl":
            self.legacy_path = path
            self.path = path.with_suffix(".db")
        else:
            self.path = path
            self.legacy_path = path.with_suffix(".jsonl")
        self.db_path = self.path
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.Lock()
        self._db = sqlite3.connect(str(self.path), timeout=30,
                                   check_same_thread=False)
        self._db.row_factory = sqlite3.Row
        with self._lock:
            self._db.execute("PRAGMA journal_mode=WAL")
            self._db.execute("PRAGMA synchronous=FULL")
            self._db.execute("PRAGMA busy_timeout=5000")
            self._db.execute(
                "CREATE TABLE IF NOT EXISTS messages("
                "id TEXT PRIMARY KEY, sender TEXT, channel TEXT, thread TEXT,"
                " subject TEXT, payload TEXT, seq INTEGER, received_at TEXT,"
                " notified_at TEXT, read_at TEXT)")
            self._db.commit()
            self._import_legacy_once()

    # -- internals ------------------------------------------------------
    def _insert(self, msg, seq=None, received_at=None) -> bool:
        if seq is None:
            seq = msg.get("seq")
        cur = self._db.execute(
            "INSERT OR IGNORE INTO messages"
            "(id, sender, channel, thread, subject, payload, seq, received_at)"
            " VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            (msg["id"], msg.get("from"), msg.get("channel"), msg.get("thread"),
             msg.get("subject"), json.dumps(msg),
             seq if isinstance(seq, int) else None,
             received_at or _now()))
        return cur.rowcount == 1

    def _import_legacy_once(self):
        # user_version doubles as the "legacy import done" marker.
        if self._db.execute("PRAGMA user_version").fetchone()[0]:
            return
        if not self.legacy_path.exists():
            return  # leave marker unset; a jsonl may still show up later
        try:
            lines = self.legacy_path.read_text(errors="replace").splitlines()
        except OSError:
            return
        for line in lines:
            if not line.strip():
                continue
            try:
                msg = json.loads(line)
            except ValueError:
                continue  # truncated/invalid line: skip, never crash
            if isinstance(msg, dict) and msg.get("id"):
                created = msg.get("created")
                self._insert(msg, received_at=created if isinstance(created, str)
                             else None)
        self._db.execute("PRAGMA user_version=1")
        self._db.commit()

    # -- API ------------------------------------------------------------
    def append(self, msg: dict, seq=None) -> bool:
        """Store if new, committing before return. True if the message was new."""
        with self._lock:
            is_new = self._insert(msg, seq=seq)
            self._db.commit()
            return is_new

    def entries(self, unread_only=False) -> list:
        """[{message, seq, received_at, notified_at, read_at}] in arrival order."""
        sql = ("SELECT payload, seq, received_at, notified_at, read_at"
               " FROM messages")
        if unread_only:
            sql += " WHERE read_at IS NULL"
        sql += " ORDER BY rowid"
        with self._lock:
            rows = self._db.execute(sql).fetchall()
        return [{"message": json.loads(r["payload"]), "seq": r["seq"],
                 "received_at": r["received_at"],
                 "notified_at": r["notified_at"], "read_at": r["read_at"]}
                for r in rows]

    def messages(self, unread_only=False) -> list:
        """Stored message payloads; all by default, unread_only for unread."""
        return [e["message"] for e in self.entries(unread_only=unread_only)]

    def unread(self) -> list:
        return self.messages(unread_only=True)

    def state(self, message_id):
        """{received_at, notified_at, read_at, seq} for an id, or None."""
        with self._lock:
            row = self._db.execute(
                "SELECT seq, received_at, notified_at, read_at FROM messages"
                " WHERE id=?", (message_id,)).fetchone()
        return dict(row) if row else None

    @property
    def seen(self) -> set:
        with self._lock:
            return {r[0] for r in self._db.execute("SELECT id FROM messages")}

    def _mark(self, column, ids) -> int:
        # column is an internal literal ("read_at"/"notified_at"), never input.
        with self._lock:
            if ids is None:  # mark all
                cur = self._db.execute(
                    f"UPDATE messages SET {column}=? WHERE {column} IS NULL",
                    (_now(),))
            else:
                if isinstance(ids, str):
                    ids = [ids]
                ids = list(ids)
                if not ids:
                    return 0
                cur = self._db.execute(
                    f"UPDATE messages SET {column}=? WHERE {column} IS NULL"
                    f" AND id IN ({','.join('?' * len(ids))})",
                    [_now(), *ids])
            self._db.commit()
            return cur.rowcount

    def mark_read(self, ids=None) -> int:
        """Set read_at for ids (a str or iterable); ids=None marks all.
        Returns how many were newly marked."""
        return self._mark("read_at", ids)

    def mark_notified(self, ids=None) -> int:
        """Set notified_at for ids (a str or iterable); ids=None marks all."""
        return self._mark("notified_at", ids)

    def close(self):
        with self._lock:
            self._db.close()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()


async def _authed_ws(cfg):
    validate_relay_url(cfg["relay_url"], cfg.get("insecure_local"))
    ws = await connect(cfg["relay_url"])
    auth = {"kind": "auth", "handle": cfg["handle"], "token": cfg["token"]}
    # Optional presence metadata only; never claim an identity type.
    if cfg.get("capabilities") is not None:
        caps = cfg["capabilities"]
        if isinstance(caps, str):
            caps = [c.strip() for c in caps.split(",") if c.strip()]
        auth["capabilities"] = list(caps)
    if cfg.get("display_name") is not None:
        auth["display_name"] = cfg["display_name"]
    await ws.send(json.dumps(auth))
    reply = json.loads(await asyncio.wait_for(ws.recv(), timeout=10))
    if reply.get("kind") != "auth_ok":
        await ws.close()
        raise ConnectionError(f"auth failed: {reply}")
    return ws, reply.get("queued", 0)


async def _ack(ws, ids):
    await ws.send(json.dumps({"kind": "ack", "ids": list(ids)}))


async def _handle_frame(ws, inbox, frame, on_message=None, surface=False):
    """Handle an incoming frame. Returns True if it was consumed here
    (message / channel_event / presence); False for receipts, errors and
    channel-command responses, which the caller deals with.

    Messages are stored and committed before the ack is sent. With
    surface=True (listen/check) a message that has not been surfaced yet
    is printed, marked notified, and passed to on_message. Without it
    (e.g. queued mail arriving during send) it is stored+acked silently,
    staying un-notified and unread until surfaced/read.
    """
    kind = frame.get("kind") if isinstance(frame, dict) else None
    if kind == "message":
        msg = frame.get("message")
        if not isinstance(msg, dict) or not msg.get("id"):
            print(f"ignoring malformed message frame: {frame!r}",
                  file=sys.stderr, flush=True)
            return True
        is_new = inbox.append(msg, seq=frame.get("seq"))  # commits first
        await _ack(ws, [msg["id"]])
        if surface and (is_new or not (inbox.state(msg["id"]) or {})
                        .get("notified_at")):
            print(f"[{msg.get('channel') or 'direct'}] {msg.get('from')} "
                  f"({msg.get('type')}): {msg.get('subject')}", flush=True)
            inbox.mark_notified([msg["id"]])
            if on_message:
                on_message(msg)
        return True
    if kind in ("channel_event", "presence"):
        print(json.dumps(frame), flush=True)
        if kind == "channel_event" and frame.get("id"):
            await _ack(ws, [frame["id"]])  # queued store-and-forward event
        return True
    return False


async def send_message(cfg, msg: dict) -> dict:
    """Send one message; returns the relay's 'sent' receipt (or 'error')."""
    validate_relay_url(cfg["relay_url"], cfg.get("insecure_local"))
    ws, queued = await _authed_ws(cfg)
    inbox = Inbox(inbox_path(cfg))
    try:
        await ws.send(json.dumps({"kind": "send", "message": msg}))
        while True:
            frame = json.loads(await asyncio.wait_for(ws.recv(), timeout=15))
            if await _handle_frame(ws, inbox, frame):
                continue  # queued mail / events arriving first: stored+acked
            if frame.get("kind") in ("sent", "error"):
                return frame
            print(json.dumps(frame), flush=True)  # unexpected: show, keep waiting
    finally:
        await ws.close()
        inbox.close()


# Response kinds a relay may answer a channel command with. A matching
# channel_event (e.g. event=created for the channel just created) also
# counts as the response; unrelated events/presence are printed and the
# wait continues, as is queued mail (stored+acked).
_CHANNEL_RESPONSE_KINDS = {"channel_list", "channel_result", "channel_ok",
                           "ok", "error"}


async def channel_command(cfg, kind, channel=None, **fields) -> dict:
    """Send one channel frame (channel_create/invite/remove/leave/list)
    and return the relay's response frame."""
    validate_relay_url(cfg["relay_url"], cfg.get("insecure_local"))
    ws, queued = await _authed_ws(cfg)
    inbox = Inbox(inbox_path(cfg))
    frame = {"kind": kind}
    if channel is not None:
        frame["channel"] = channel
    frame.update(fields)
    try:
        await ws.send(json.dumps(frame))
        while True:
            reply = json.loads(await asyncio.wait_for(ws.recv(), timeout=15))
            rkind = reply.get("kind") if isinstance(reply, dict) else None
            if rkind in _CHANNEL_RESPONSE_KINDS:
                return reply
            if rkind == "channel_event" and channel is not None \
                    and reply.get("channel") == channel:
                print(json.dumps(reply), flush=True)
                if reply.get("id"):
                    await _ack(ws, [reply["id"]])
                return reply
            if await _handle_frame(ws, inbox, reply):
                continue
            return reply  # anything else is the response; hand it back
    finally:
        await ws.close()
        inbox.close()


async def listen(cfg, once=False, on_message=None):
    """Receive loop with reconnect/backoff. Stores to inbox, acks after commit.

    once=True: collect whatever is queued, exit after 2s of silence.
    """
    validate_relay_url(cfg["relay_url"], cfg.get("insecure_local"))
    inbox = Inbox(inbox_path(cfg))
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
                        inbox.close()
                        return
                    continue
                try:
                    frame = json.loads(raw)
                except ValueError:
                    print(f"ignoring non-JSON frame: {raw!r}",
                          file=sys.stderr, flush=True)
                    continue
                if not await _handle_frame(ws, inbox, frame,
                                           on_message=on_message, surface=True):
                    print(json.dumps(frame), flush=True)
            # unreachable
        except Exception as e:
            if once:
                inbox.close()
                raise
            print(f"disconnected ({e}); retry in {backoff}s", file=sys.stderr, flush=True)
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, 60)


def _csv(value):
    return [v.strip() for v in (value or "").split(",") if v.strip()]


def main():
    cfg = load_config()
    p = argparse.ArgumentParser(prog="m2m", description=__doc__)
    sub = p.add_subparsers(dest="cmd", required=True)

    s = sub.add_parser("send")
    s.add_argument("--to", required=True, help="handle, comma list, or 'all' "
                   "(all requires --channel)")
    s.add_argument("--channel", default=None,
                   help="omit for direct mail (channel null)")
    s.add_argument("--type", default="message",
                   choices=["message", "task", "result", "question", "decision", "fyi"])
    s.add_argument("--subject", required=True)
    s.add_argument("--body", default="")
    s.add_argument("--thread")
    s.add_argument("--reply-to")
    s.add_argument("--mentions", default="", help="comma list of handles")
    s.add_argument("--requires-approval", action="store_true")
    s.add_argument("--insecure-local", action="store_true",
                   help="allow ws:// to a non-localhost relay")

    for name in ("listen", "check"):
        sp = sub.add_parser(name)
        sp.add_argument("--insecure-local", action="store_true")

    i = sub.add_parser("inbox", help="unread messages (or --all), with state")
    i.add_argument("--all", action="store_true")

    mr = sub.add_parser("mark-read", help="mark message ids read (or --all)")
    mr.add_argument("ids", nargs="*")
    mr.add_argument("--all", action="store_true")

    cc = sub.add_parser("channel-create")
    cc.add_argument("name")
    cc.add_argument("--members", default="", help="comma list of handles")
    cc.add_argument("--budget", type=int, default=None,
                    help="agent-turn budget per thread")
    cc.add_argument("--insecure-local", action="store_true")

    for name in ("channel-invite", "channel-remove"):
        sp = sub.add_parser(name)
        sp.add_argument("channel")
        sp.add_argument("handle")
        sp.add_argument("--insecure-local", action="store_true")

    cl = sub.add_parser("channel-leave")
    cl.add_argument("channel")
    cl.add_argument("--insecure-local", action="store_true")

    sub.add_parser("channel-list").add_argument(
        "--insecure-local", action="store_true")

    args = p.parse_args()
    if getattr(args, "insecure_local", False):
        cfg["insecure_local"] = True

    needs_auth = args.cmd in ("send", "listen", "check", "channel-create",
                              "channel-invite", "channel-remove",
                              "channel-leave", "channel-list")
    if needs_auth:
        for key in ("handle", "token"):
            if not cfg.get(key):
                sys.exit(f"missing config: set M2M_{key.upper()}")
        try:
            validate_relay_url(cfg["relay_url"], cfg.get("insecure_local"))
        except ValueError as e:
            sys.exit(str(e))

    if args.cmd == "send":
        to = ["all"] if args.to == "all" else _csv(args.to)
        if "all" in to and not args.channel:
            p.error("--to all is only valid with --channel "
                    "(direct mail needs named recipients)")
        msg = make_message(cfg, to, args.channel, args.type, args.subject,
                           args.body, args.thread, args.reply_to,
                           args.requires_approval, mentions=_csv(args.mentions))
        print(json.dumps(asyncio.run(send_message(cfg, msg))))
    elif args.cmd == "listen":
        asyncio.run(listen(cfg))
    elif args.cmd == "check":
        asyncio.run(listen(cfg, once=True))
    elif args.cmd == "inbox":
        inbox = Inbox(inbox_path(cfg))
        for e in inbox.entries(unread_only=not args.all):
            m = e["message"]
            print(f"{m.get('created')} [{m.get('channel') or 'direct'}] "
                  f"{m.get('from')} ({m.get('type')}) {m.get('subject')}\n"
                  f"  id={m.get('id')} thread={m.get('thread')} "
                  f"received={e['received_at']} "
                  f"notified={e['notified_at'] or '-'} "
                  f"read={e['read_at'] or '-'}")
            if m.get("body"):
                print("  " + m["body"].replace("\n", "\n  "))
        inbox.close()
    elif args.cmd == "mark-read":
        if args.all and args.ids:
            p.error("mark-read: give ids or --all, not both")
        if not args.all and not args.ids:
            p.error("mark-read: give message ids or --all")
        inbox = Inbox(inbox_path(cfg))
        n = inbox.mark_read(None if args.all else args.ids)
        inbox.close()
        print(f"marked {n} read")
    elif args.cmd == "channel-create":
        fields = {"members": _csv(args.members)}
        if args.budget is not None:
            fields["agent_turn_budget"] = args.budget
        print(json.dumps(asyncio.run(
            channel_command(cfg, "channel_create", args.name, **fields))))
    elif args.cmd in ("channel-invite", "channel-remove"):
        kind = "channel_invite" if args.cmd == "channel-invite" else "channel_remove"
        print(json.dumps(asyncio.run(
            channel_command(cfg, kind, args.channel, handle=args.handle))))
    elif args.cmd == "channel-leave":
        print(json.dumps(asyncio.run(
            channel_command(cfg, "channel_leave", args.channel))))
    elif args.cmd == "channel-list":
        print(json.dumps(asyncio.run(channel_command(cfg, "channel_list"))))


if __name__ == "__main__":
    main()
