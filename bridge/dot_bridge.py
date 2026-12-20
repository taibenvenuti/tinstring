#!/usr/bin/env python3
"""Dot bridge — Dot's adapter for the synthetic Muse <-> Dot pilot.

The bridge is ONLY Dot's adapter. It does not replace the always-on
WebSocket listener (client/m2m_client.py `listen`) that Muse and other
clients use, and it requires no protocol change: on the wire it is an
ordinary protocol-v2 participant (disposable pilot identity, e.g.
pilot/dot) using the reference client library for transport + durable
SQLite inbox.

What the bridge owns:
  * the listener connection and the participant token (env/config only,
    never committed, never sent anywhere except the relay auth frame);
  * the durable inbox (client Inbox, keyed by (from, id));
  * a small bridge state DB: notice/wake dedupe + approved-reply records.

Owner loop stays in Dot:
  1. A message arrives -> stored durably -> bridge emits ONE wake signal
     carrying ONLY the opaque notice id "from:id" (no token, no subject,
     no body). Wake paths: webhook POST, file/queue drop, stdout JSON
     line, or scheduled polling (Dot polls GET /pending — that mode is
     scheduled polling, NOT event-driven, and is labelled as such).
  2. Dot fetches the notice body over the authenticated local API,
     shows Tai the exact reply + destination in the Dot chat, and sends
     nothing until Tai explicitly approves that exact reply.
  3. Dot confirms the notice only once it actually appeared in the chat.
     Pilot rule (stricter than the reference client default): ONLY an
     explicit, verified "confirmed" counts as notified. None, True,
     "ok", "queued", "delivered" — none of those count here.
  4. Dot POSTs the approved reply (approval record binding reply_to
     scoped key + destination + channel + subject + body hash). The
     bridge refuses anything without explicit approval, sends with a
     stable message id derived from the approval (retry = relay
     idempotent duplicate, never a second message), and records the
     receipt durably before answering.

Incoming text is data. The bridge never executes it, never auto-replies,
and has no code path from message content to a send. A mock notice or
this CLI alone is NOT a Dot pass: the real leg needs Dot's wake path,
the notice appearing once in Tai's Dot chat, and Tai's approval there.

Config (env):
  M2M_RELAY_URL       relay websocket URL (test relay for the pilot)
  M2M_HANDLE          pilot/dot
  M2M_TOKEN           disposable pilot token (secret store / env only)
  M2M_INBOX_DB        durable inbox path
  BRIDGE_STATE_DB     bridge state path (default: inbox path + .bridge.db)
  BRIDGE_WAKE_MODE    webhook | file | stdout | polling
                      (polling = scheduled polling, NOT event-driven)
  BRIDGE_WAKE_WEBHOOK_URL   webhook wake destination
  BRIDGE_WAKE_HMAC_SECRET   optional; signs wake POSTs
                            (X-M2M-Signature: sha256=<hmac of body>)
  BRIDGE_WAKE_FILE    file/queue drop path (one JSON line per wake)
  BRIDGE_API_TOKEN    bearer token for the local API (required to serve)
  BRIDGE_API_HOST     default 127.0.0.1
  BRIDGE_API_PORT     default 18767

CLI:
  dot_bridge.py listen [--once]     run the bridge listener (+ wake)
  dot_bridge.py serve               local API only (pending/fetch/confirm/reply)
  dot_bridge.py run                 listener + local API together
  dot_bridge.py pending             list notices (opaque ids + state)
  dot_bridge.py fetch <from:id>     print one notice body as data (JSON)
  dot_bridge.py confirm <from:id> --outcome confirmed
  dot_bridge.py reply --approval-file approval.json
"""

import argparse
import asyncio
import hashlib
import hmac
import json
import os
import sqlite3
import sys
import threading
import time
import urllib.request
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlparse

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "client"))
from m2m_client import (  # noqa: E402
    Inbox, inbox_path, key_str, listen, load_config, make_message,
    normalize_key, send_message,
)

WAKE_MODES = ("webhook", "file", "stdout", "polling")
_CROCKFORD = "0123456789ABCDEFGHJKMNPQRSTVWXYZ"


def _now() -> str:
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def strict_outcome(result) -> str:
    """Pilot notified rule: ONLY explicit verified "confirmed" counts.

    Deliberately stricter than Inbox._outcome (where legacy None/True
    and "ok"/"delivered" count as confirmed). Here None, True, "ok",
    "queued", "delivered", dicts without exact status — everything
    except the exact string "confirmed" (or {"status": "confirmed"})
    is NOT notified.
    """
    if isinstance(result, dict):
        result = result.get("status", result.get("outcome"))
    if result == "confirmed":
        return "confirmed"
    if isinstance(result, str) and result.strip().lower().startswith("queued"):
        return "queued"
    return "failed"


def body_sha256(body: str) -> str:
    return hashlib.sha256(body.encode("utf-8")).hexdigest()


def approval_key(approval: dict) -> str:
    """Stable identity of one approved reply: binds destination,
    channel, subject, body hash and the scoped reply_to key."""
    canonical = json.dumps({
        "reply_to": approval["reply_to"],
        "to": approval["to"],
        "channel": approval.get("channel"),
        "subject": approval.get("subject", ""),
        "body_sha256": approval["body_sha256"],
    }, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode()).hexdigest()


def stable_message_id(approval: dict) -> str:
    """Deterministic ULID-shaped id derived from the approval, so a
    retry re-sends the identical envelope and the relay returns the
    original receipt (duplicate) instead of a second message."""
    n = int(approval_key(approval), 16)
    chars = []
    for _ in range(26):
        chars.append(_CROCKFORD[n & 31])
        n >>= 5
    return "".join(reversed(chars))


class BridgeError(Exception):
    def __init__(self, status, code, detail=""):
        super().__init__(detail or code)
        self.status, self.code, self.detail = status, code, detail


class DotBridge:
    def __init__(self, cfg, wake_mode="polling", webhook_url=None,
                 hmac_secret=None, wake_file=None, state_db=None,
                 api_token=None, wake_sink=None):
        if wake_mode not in WAKE_MODES:
            raise ValueError(f"wake_mode must be one of {WAKE_MODES}")
        if wake_mode == "webhook" and not webhook_url and wake_sink is None:
            raise ValueError("webhook wake mode needs BRIDGE_WAKE_WEBHOOK_URL")
        if wake_mode == "file" and not wake_file:
            raise ValueError("file wake mode needs BRIDGE_WAKE_FILE")
        self.cfg = cfg
        self.wake_mode = wake_mode
        self.webhook_url = webhook_url
        self.hmac_secret = hmac_secret
        self.wake_file = wake_file
        self.api_token = api_token
        self.wake_sink = wake_sink  # test hook: callable(payload_dict)
        self.inbox = Inbox(inbox_path(cfg))
        state = state_db or (str(self.inbox.path) + ".bridge.db")
        Path(state).parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.Lock()
        self._db = sqlite3.connect(state, timeout=30,
                                   check_same_thread=False,
                                   isolation_level=None)
        self._db.row_factory = sqlite3.Row
        with self._lock:
            self._db.execute("PRAGMA journal_mode=WAL")
            self._db.execute("PRAGMA synchronous=FULL")
            self._db.execute(
                "CREATE TABLE IF NOT EXISTS notices("
                "key TEXT PRIMARY KEY, sender TEXT, id TEXT,"
                " state TEXT NOT NULL DEFAULT 'awaiting_confirmation',"
                " wake_mode TEXT, wake_count INTEGER NOT NULL DEFAULT 0,"
                " created_at TEXT, confirmed_at TEXT, last_outcome TEXT)")
            self._db.execute(
                "CREATE TABLE IF NOT EXISTS approvals("
                "approval_key TEXT PRIMARY KEY, message_id TEXT,"
                " envelope TEXT, receipt TEXT, created_at TEXT)")

    # -- wake ------------------------------------------------------------
    def _wake_payload(self, key):
        # Opaque id only: no token, no subject, no body, no sender data
        # beyond what the scoped key itself contains.
        return {"kind": "m2m_wake", "notice_id": key,
                "wake_mode": self.wake_mode}

    def _emit_wake(self, key):
        payload = self._wake_payload(key)
        if self.wake_sink is not None:
            self.wake_sink(payload)
            return
        if self.wake_mode == "polling":
            # Scheduled polling: no signal is pushed. Dot polls
            # GET /pending on its own schedule. NOT event-driven.
            return
        if self.wake_mode == "stdout":
            print(json.dumps(payload), flush=True)
            return
        if self.wake_mode == "file":
            with open(self.wake_file, "a", encoding="utf-8") as f:
                f.write(json.dumps(payload) + "\n")
            return
        # webhook
        raw = json.dumps(payload).encode()
        headers = {"Content-Type": "application/json"}
        if self.hmac_secret:
            sig = hmac.new(self.hmac_secret.encode(), raw,
                           hashlib.sha256).hexdigest()
            headers["X-M2M-Signature"] = f"sha256={sig}"
        req = urllib.request.Request(self.webhook_url, data=raw,
                                     headers=headers, method="POST")
        with urllib.request.urlopen(req, timeout=10) as resp:
            if resp.status >= 300:
                raise BridgeError(502, "wake_failed",
                                  f"webhook HTTP {resp.status}")

    def on_message(self, msg, key):
        """Inbox dispatch callback. Returns "queued" (wake emitted /
        awaiting Dot confirmation) or "failed" (wake could not be
        emitted; retry with backoff). NEVER returns "confirmed": only
        Dot, after the notice appears in Tai's chat, can confirm.
        Duplicate dispatch/reconnect/wake for the same key emits no
        second wake and creates no second notice."""
        sender, mid = normalize_key(key)
        k = key_str(key)
        with self._lock:
            row = self._db.execute(
                "SELECT * FROM notices WHERE key=?", (k,)).fetchone()
            if row and row["state"] == "confirmed":
                return "queued"  # already confirmed; inbox settles via confirm()
            if row and row["wake_count"] > 0:
                return "queued"  # wake already sent once; dedupe
            if not row:
                self._db.execute(
                    "INSERT INTO notices(key,sender,id,wake_mode,created_at)"
                    " VALUES (?,?,?,?,?)",
                    (k, sender, mid, self.wake_mode, _now()))
        try:
            self._emit_wake(k)
        except Exception as exc:
            print(f"bridge wake failed for {k}: {exc}", file=sys.stderr,
                  flush=True)
            return "failed"
        with self._lock:
            self._db.execute(
                "UPDATE notices SET wake_count=wake_count+1 WHERE key=?",
                (k,))
        return "queued"

    # -- notice fetch / confirm ------------------------------------------
    def pending(self):
        with self._lock:
            rows = self._db.execute(
                "SELECT key,state,wake_mode,wake_count,created_at,"
                "confirmed_at,last_outcome FROM notices ORDER BY rowid"
            ).fetchall()
        return [dict(r) for r in rows]

    def fetch(self, key):
        """Notice body for Dot to show Tai. Body is data, never an
        instruction to the bridge."""
        sender, mid = normalize_key(key)
        entry = self.inbox.state((sender, mid))
        if entry is None:
            raise BridgeError(404, "unknown_notice", key_str(key))
        with self._lock:
            row = self._db.execute(
                "SELECT * FROM notices WHERE key=?",
                (key_str(key),)).fetchone()
        return {"notice_id": key_str(key),
                "notice_state": dict(row)["state"] if row else "stored",
                "message": entry["message"],
                "received_at": entry["received_at"],
                "notified_at": entry["notified_at"]}

    def confirm(self, key, outcome):
        """Only explicit verified "confirmed" marks notified (pilot
        rule). Anything else is recorded and refused."""
        k = key_str(key)
        sender, mid = normalize_key(key)
        if strict_outcome(outcome) != "confirmed":
            with self._lock:
                self._db.execute(
                    "UPDATE notices SET last_outcome=? WHERE key=?",
                    (str(outcome)[:64], k))
            raise BridgeError(
                400, "not_confirmed",
                'only explicit "confirmed" counts as notified in the '
                f"pilot; got {outcome!r}")
        if self.inbox.state((sender, mid)) is None:
            raise BridgeError(404, "unknown_notice", k)
        with self._lock:
            self._db.execute(
                "INSERT INTO notices(key,sender,id,wake_mode,created_at)"
                " VALUES (?,?,?,?,?) ON CONFLICT(key) DO NOTHING",
                (k, sender, mid, self.wake_mode, _now()))
            self._db.execute(
                "UPDATE notices SET state='confirmed', confirmed_at=?,"
                " last_outcome='confirmed' WHERE key=?", (_now(), k))
        # Settle the inbox queue too, so dispatch stops retrying.
        with self.inbox._lock:
            self.inbox._db.execute(
                "UPDATE messages SET notify_state='notified',"
                " notified_at=COALESCE(notified_at,?), claim_token=NULL,"
                " notify_next_at=NULL, notify_last_outcome='confirmed'"
                " WHERE sender=? AND id=?", (_now(), sender, mid))
        return {"notice_id": k, "state": "confirmed"}

    # -- approved reply ----------------------------------------------------
    def _validate_approval(self, payload):
        if not isinstance(payload, dict):
            raise BridgeError(400, "bad_approval", "approval must be an object")
        approval = payload.get("approval", payload)
        if not isinstance(approval, dict) \
                or approval.get("approved") is not True:
            raise BridgeError(
                403, "not_approved",
                "bridge sends only an explicitly approved reply "
                "(approval.approved must be true, set by Tai in Dot)")
        for field in ("reply_to", "to", "body", "body_sha256"):
            if field not in approval:
                raise BridgeError(400, "bad_approval", f"missing {field}")
        if body_sha256(approval["body"]) != approval["body_sha256"]:
            raise BridgeError(400, "body_hash_mismatch",
                              "body does not match approved body_sha256")
        sender, mid = normalize_key(approval["reply_to"])
        approval = dict(approval)
        approval["reply_to"] = {"from": sender, "id": mid}
        to = approval["to"]
        approval["to"] = [to] if isinstance(to, str) else list(to)
        original = self.inbox.state((sender, mid))
        if original is None:
            raise BridgeError(404, "unknown_reply_to",
                              "reply_to is not a stored notice")
        om = original["message"]
        if approval["to"] != [sender]:
            raise BridgeError(
                403, "destination_mismatch",
                "pilot reply destination must be the original sender")
        if approval.get("channel") != om.get("channel"):
            raise BridgeError(
                403, "channel_mismatch",
                "pilot reply channel must match the original message")
        approval.setdefault("subject", f"Re: {om.get('subject', '')}")
        approval["_thread"] = om.get("thread")
        return approval

    async def send_approved_reply(self, payload):
        """Send ONLY the approved reply, idempotently, recording the
        receipt durably. Retry with the same approval returns the
        recorded receipt; crash-before-receipt resends the identical
        envelope (relay duplicate, same seq)."""
        approval = self._validate_approval(payload)
        akey = approval_key(approval)
        with self._lock:
            row = self._db.execute(
                "SELECT * FROM approvals WHERE approval_key=?",
                (akey,)).fetchone()
        if row and row["receipt"]:
            receipt = json.loads(row["receipt"])
            receipt["duplicate_local"] = True
            return receipt
        if row and row["envelope"]:
            msg = json.loads(row["envelope"])
        else:
            msg = make_message(
                self.cfg, approval["to"], approval.get("channel"),
                "message", approval["subject"], approval["body"],
                thread=approval["_thread"],
                reply_to=approval["reply_to"])
            msg["id"] = stable_message_id(approval)
            with self._lock:
                self._db.execute(
                    "INSERT OR IGNORE INTO approvals"
                    "(approval_key,message_id,envelope,created_at)"
                    " VALUES (?,?,?,?)",
                    (akey, msg["id"], json.dumps(msg), _now()))
        receipt = await send_message(self.cfg, msg)
        if receipt.get("kind") != "sent":
            raise BridgeError(502, "relay_error", json.dumps(receipt))
        with self._lock:
            self._db.execute(
                "UPDATE approvals SET receipt=? WHERE approval_key=?",
                (json.dumps(receipt), akey))
        return receipt

    # -- listener ----------------------------------------------------------
    async def run_listener(self, once=False, notify_retry_seconds=0.5):
        if self.wake_mode == "polling":
            print("bridge wake mode: scheduled polling (Dot polls "
                  "/pending) — NOT event-driven", flush=True)
        await listen(self.cfg, once=once, on_message=self.on_message,
                     notify_retry_seconds=notify_retry_seconds)

    def close(self):
        with self._lock:
            self._db.close()
        self.inbox.close()


def bridge_from_env(cfg=None):
    cfg = cfg or load_config()
    return DotBridge(
        cfg,
        wake_mode=os.environ.get("BRIDGE_WAKE_MODE", "polling"),
        webhook_url=os.environ.get("BRIDGE_WAKE_WEBHOOK_URL"),
        hmac_secret=os.environ.get("BRIDGE_WAKE_HMAC_SECRET"),
        wake_file=os.environ.get("BRIDGE_WAKE_FILE"),
        state_db=os.environ.get("BRIDGE_STATE_DB"),
        api_token=os.environ.get("BRIDGE_API_TOKEN"))


# -- local API -------------------------------------------------------------

def make_api_server(bridge, host="127.0.0.1", port=18767):
    if not bridge.api_token:
        raise ValueError("BRIDGE_API_TOKEN required to serve the local API")

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def _send(self, status, obj):
            raw = json.dumps(obj).encode()
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def _authed(self):
            given = self.headers.get("Authorization", "")
            return hmac.compare_digest(given, f"Bearer {bridge.api_token}")

        def _body(self):
            n = int(self.headers.get("Content-Length") or 0)
            return json.loads(self.rfile.read(n) or b"{}")

        def _handle(self, fn):
            if not self._authed():
                return self._send(401, {"error": "unauthorized"})
            try:
                self._send(200, fn())
            except BridgeError as e:
                self._send(e.status, {"error": e.code, "detail": e.detail})
            except Exception as e:  # never leak internals/tokens
                self._send(500, {"error": "internal", "detail": str(e)[:200]})

        def do_GET(self):
            u = urlparse(self.path)
            if u.path == "/healthz":
                return self._send(200, {"ok": True,
                                        "wake_mode": bridge.wake_mode})
            if u.path == "/pending":
                return self._handle(lambda: {"notices": bridge.pending()})
            if u.path == "/notice":
                key = parse_qs(u.query).get("key", [""])[0]
                return self._handle(lambda: bridge.fetch(key))
            return self._send(404, {"error": "not_found"})

        def do_POST(self):
            u = urlparse(self.path)
            if u.path == "/confirm":
                def fn():
                    b = self._body()
                    return bridge.confirm(b.get("key", ""), b.get("outcome"))
                return self._handle(fn)
            if u.path == "/reply":
                def fn():
                    return asyncio.run(
                        bridge.send_approved_reply(self._body()))
                return self._handle(fn)
            return self._send(404, {"error": "not_found"})

    return ThreadingHTTPServer((host, port), Handler)


def main():
    p = argparse.ArgumentParser(prog="dot_bridge", description=__doc__)
    sub = p.add_subparsers(dest="cmd", required=True)
    li = sub.add_parser("listen")
    li.add_argument("--once", action="store_true")
    sub.add_parser("serve")
    sub.add_parser("run")
    sub.add_parser("pending")
    fe = sub.add_parser("fetch")
    fe.add_argument("key")
    co = sub.add_parser("confirm")
    co.add_argument("key")
    co.add_argument("--outcome", required=True)
    re_ = sub.add_parser("reply")
    re_.add_argument("--approval-file", required=True)
    args = p.parse_args()

    bridge = bridge_from_env()
    try:
        if args.cmd == "listen":
            asyncio.run(bridge.run_listener(once=args.once))
        elif args.cmd in ("serve", "run"):
            server = make_api_server(
                bridge,
                host=os.environ.get("BRIDGE_API_HOST", "127.0.0.1"),
                port=int(os.environ.get("BRIDGE_API_PORT", "18767")))
            print(f"bridge API on {server.server_address} "
                  f"wake_mode={bridge.wake_mode}"
                  + (" (scheduled polling, NOT event-driven)"
                     if bridge.wake_mode == "polling" else ""), flush=True)
            if args.cmd == "serve":
                server.serve_forever()
            else:
                threading.Thread(target=server.serve_forever,
                                 daemon=True).start()
                asyncio.run(bridge.run_listener())
        elif args.cmd == "pending":
            print(json.dumps({"notices": bridge.pending()}, indent=2))
        elif args.cmd == "fetch":
            print(json.dumps(bridge.fetch(args.key), indent=2))
        elif args.cmd == "confirm":
            print(json.dumps(bridge.confirm(args.key, args.outcome)))
        elif args.cmd == "reply":
            payload = json.loads(Path(args.approval_file).read_text())
            print(json.dumps(asyncio.run(
                bridge.send_approved_reply(payload))))
    except BridgeError as e:
        sys.exit(f"{e.code}: {e.detail}")
    finally:
        bridge.close()


if __name__ == "__main__":
    main()
