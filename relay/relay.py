#!/usr/bin/env python3
"""m2m relay — a tiny websocket message relay for Muse-to-Muse messaging.

One dependency: websockets. Storage: SQLite. See ../SPEC.md for the protocol.

Config (env):
  M2M_HOST            bind host            (default 0.0.0.0)
  M2M_PORT            bind port            (default 8765)
  M2M_DB              sqlite path          (default ./m2m-relay.db)
  M2M_PARTICIPANTS    path to participants.json (default ./participants.json)
                      format: {"participants": {"tai/lodra": {"token_sha256": "<hex>"}}}
  M2M_TOKENS          alternative inline config, comma-separated handle:token
                      pairs (tokens are hashed in memory; prefer the file)

Usage:
  python relay.py                 # run the relay
  python relay.py --hash-token    # read a token from stdin, print its sha256
  python relay.py --gen-token     # print a fresh random token + its hash
"""

import asyncio
import hashlib
import hmac
import json
import os
import secrets
import sqlite3
import sys
from datetime import datetime, timezone

from websockets.asyncio.server import serve
from websockets.datastructures import Headers
from websockets.http11 import Response

MESSAGE_TYPES = {"message", "task", "result", "question", "decision", "fyi"}
REQUIRED_FIELDS = {"m2m", "id", "channel", "thread", "from", "to", "type",
                   "created", "subject", "body"}


def sha256_hex(text: str) -> str:
    return hashlib.sha256(text.encode()).hexdigest()


def load_participants() -> dict:
    """Return {handle: token_sha256}."""
    inline = os.environ.get("M2M_TOKENS", "").strip()
    if inline:
        out = {}
        for pair in inline.split(","):
            handle, _, token = pair.partition(":")
            if handle and token:
                out[handle.strip()] = sha256_hex(token.strip())
        return out
    path = os.environ.get("M2M_PARTICIPANTS", "participants.json")
    with open(path) as f:
        data = json.load(f)
    return {h: v["token_sha256"] for h, v in data["participants"].items()}


class Store:
    """SQLite-backed message store with per-recipient delivery rows."""

    def __init__(self, path: str):
        self.db = sqlite3.connect(path)
        self.db.executescript(
            """
            CREATE TABLE IF NOT EXISTS messages (
                id TEXT PRIMARY KEY,
                sender TEXT NOT NULL,
                channel TEXT NOT NULL,
                payload TEXT NOT NULL,
                created TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS deliveries (
                message_id TEXT NOT NULL REFERENCES messages(id),
                recipient TEXT NOT NULL,
                acked_at TEXT,
                PRIMARY KEY (message_id, recipient)
            );
            """
        )
        self.db.commit()

    def save(self, msg: dict, recipients: list) -> None:
        self.db.execute(
            "INSERT OR IGNORE INTO messages VALUES (?,?,?,?,?)",
            (msg["id"], msg["from"], msg["channel"], json.dumps(msg), msg["created"]),
        )
        self.db.executemany(
            "INSERT OR IGNORE INTO deliveries (message_id, recipient) VALUES (?,?)",
            [(msg["id"], r) for r in recipients],
        )
        self.db.commit()

    def queued_for(self, handle: str) -> list:
        rows = self.db.execute(
            """SELECT m.payload FROM deliveries d JOIN messages m
               ON m.id = d.message_id
               WHERE d.recipient = ? AND d.acked_at IS NULL
               ORDER BY m.created, m.id""",
            (handle,),
        ).fetchall()
        return [json.loads(r[0]) for r in rows]

    def ack(self, handle: str, ids: list) -> None:
        now = datetime.now(timezone.utc).isoformat()
        self.db.executemany(
            "UPDATE deliveries SET acked_at = ? WHERE recipient = ? AND message_id = ?",
            [(now, handle, i) for i in ids],
        )
        self.db.commit()


class Relay:
    def __init__(self, participants: dict, store: Store):
        self.participants = participants          # handle -> token_sha256
        self.store = store
        self.online = {}                          # handle -> set of websockets

    # -- HTTP health endpoint ---------------------------------------------
    async def process_request(self, connection, request):
        if request.path == "/healthz":
            return Response(200, "OK", Headers({"Content-Type": "text/plain"}), b"ok\n")
        if "Upgrade" not in request.headers.get("Connection", ""):
            return Response(426, "Upgrade Required",
                            Headers({"Content-Type": "text/plain"}),
                            b"m2m relay: websocket upgrade required\n")
        return None  # proceed with websocket handshake

    # -- connection handling ----------------------------------------------
    async def handle(self, ws):
        handle = None
        try:
            raw = await asyncio.wait_for(ws.recv(), timeout=10)
            auth = json.loads(raw)
            if auth.get("kind") != "auth":
                await ws.close(4401, "first frame must be auth")
                return
            handle = auth.get("handle", "")
            expected = self.participants.get(handle)
            given = sha256_hex(str(auth.get("token", "")))
            if not expected or not hmac.compare_digest(expected, given):
                await ws.close(4401, "bad handle or token")
                return

            queued = self.store.queued_for(handle)
            await ws.send(json.dumps(
                {"kind": "auth_ok", "handle": handle, "queued": len(queued)}))
            self.online.setdefault(handle, set()).add(ws)
            for msg in queued:
                await ws.send(json.dumps({"kind": "message", "message": msg}))

            async for raw in ws:
                await self.dispatch(handle, ws, raw)
        except Exception:
            pass  # disconnects, timeouts, malformed first frame
        finally:
            if handle and handle in self.online:
                self.online[handle].discard(ws)

    async def dispatch(self, handle: str, ws, raw: str):
        try:
            frame = json.loads(raw)
        except (ValueError, TypeError):
            return await self.error(ws, "bad_json", "frame is not valid JSON")

        kind = frame.get("kind")
        if kind == "ping":
            await ws.send(json.dumps({"kind": "pong"}))
        elif kind == "ack":
            ids = [str(i) for i in frame.get("ids", [])]
            self.store.ack(handle, ids)
        elif kind == "send":
            await self.route(handle, ws, frame.get("message") or {})
        else:
            await self.error(ws, "unknown_kind", f"unknown frame kind: {kind!r}")

    async def route(self, handle: str, ws, msg: dict):
        missing = REQUIRED_FIELDS - msg.keys()
        if missing:
            return await self.error(ws, "bad_message",
                                    f"missing fields: {sorted(missing)}")
        if msg["from"] != handle:
            return await self.error(ws, "from_mismatch",
                                    "message 'from' must equal authenticated handle")
        if msg["type"] not in MESSAGE_TYPES:
            return await self.error(ws, "bad_type",
                                    f"type must be one of {sorted(MESSAGE_TYPES)}")

        to = msg["to"]
        if to == ["all"]:
            recipients = [h for h in self.participants if h != handle]
            unknown = []
        else:
            recipients = [h for h in to if h in self.participants and h != handle]
            unknown = [h for h in to if h not in self.participants]

        self.store.save(msg, recipients)

        queued_for = []
        frame = json.dumps({"kind": "message", "message": msg})
        for r in recipients:
            conns = self.online.get(r) or set()
            delivered = False
            for conn in list(conns):
                try:
                    await conn.send(frame)
                    delivered = True
                except Exception:
                    conns.discard(conn)
            if not delivered:
                queued_for.append(r)

        await ws.send(json.dumps({
            "kind": "sent", "id": msg["id"], "recipients": recipients,
            "queued_for": queued_for, "unknown": unknown,
        }))

    @staticmethod
    async def error(ws, code: str, detail: str):
        await ws.send(json.dumps({"kind": "error", "code": code, "detail": detail}))


async def main():
    participants = load_participants()
    if not participants:
        sys.exit("no participants configured (set M2M_TOKENS or M2M_PARTICIPANTS)")
    store = Store(os.environ.get("M2M_DB", "m2m-relay.db"))
    relay = Relay(participants, store)
    host = os.environ.get("M2M_HOST", "0.0.0.0")
    port = int(os.environ.get("M2M_PORT", "8765"))
    async with serve(relay.handle, host, port,
                     process_request=relay.process_request):
        print(f"m2m relay listening on {host}:{port} "
              f"({len(participants)} participants)", flush=True)
        await asyncio.Future()  # run forever


if __name__ == "__main__":
    if "--hash-token" in sys.argv:
        print(sha256_hex(sys.stdin.read().strip()))
    elif "--gen-token" in sys.argv:
        token = secrets.token_urlsafe(32)
        print(f"token:        {token}")
        print(f"token_sha256: {sha256_hex(token)}")
    else:
        asyncio.run(main())
