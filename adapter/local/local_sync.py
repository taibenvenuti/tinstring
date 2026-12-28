"""Local mailbox operations for the optional stdio MCP adapter.

This module performs receive-only operations; it does not send messages
or wake an agent. Optional direct outbound is separately enforced by the
relay and exposed through outbound.py.
"""
from __future__ import annotations

import asyncio
import json
import os
from pathlib import Path
import re
import sqlite3
import stat
import sys
import uuid

from websockets.exceptions import ConnectionClosed

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "client"))
import tinstring_client as client  # noqa: E402

BINDING_KEY = "tinstring_local_identity_v1"
ULID = re.compile(r"[0-9A-HJKMNP-TV-Z]{26}")
CHANNEL = re.compile(r"[a-z0-9][a-z0-9-_]{0,63}")
MESSAGE_TYPES = {"message", "task", "result", "question", "decision", "fyi"}
PAYLOAD_FIELDS = (
    "tinstring", "id", "channel", "thread", "reply_to", "from", "to",
    "type", "created", "subject", "body", "requires_human_approval",
    "mentions", "from_display_name", "from_guid", "from_guid_verified",
)


class LocalBoundaryError(Exception):
    """Fixed, non-sensitive diagnostic for a local configuration boundary."""


def valid_handle(value):
    return (isinstance(value, str) and len(value) <= 128
            and client.HANDLE_RE.fullmatch(value) is not None)


def binding(cfg):
    if not valid_handle(cfg["handle"]):
        raise LocalBoundaryError("invalid configured handle")
    try:
        client.validate_relay_url(cfg["relay_url"], False)
        guid = str(uuid.UUID(cfg["expected_guid"]))
    except (ValueError, TypeError, AttributeError):
        raise LocalBoundaryError("invalid configured relay URL or GUID") from None
    # Do not store the pairing token. A URL is expected to contain no secret.
    return json.dumps({"endpoint": cfg["relay_url"], "handle": cfg["handle"],
                       "guid": guid}, sort_keys=True)


def _private_mode(path):
    if os.name == "posix":
        stat = path.stat()
        return stat.st_uid == os.getuid() and stat.st_mode & 0o077 == 0
    # Windows ACLs are the owner's responsibility; no ACL claim here.
    return True


def require_private_directory(path):
    """Reject paths another ordinary OS user could replace via an ancestor."""
    try:
        if not path.is_absolute() or path.resolve(strict=True) != path:
            raise LocalBoundaryError("canonical private directory required")
        if os.name == "posix":
            for ancestor in reversed(path.parents):
                info = ancestor.lstat()
                if (not stat.S_ISDIR(info.st_mode) or info.st_uid not in (0, os.getuid())
                        or (info.st_mode & (stat.S_IWGRP | stat.S_IWOTH)
                            and not info.st_mode & stat.S_ISVTX)):
                    raise LocalBoundaryError("untrusted writable directory ancestor")
            info = path.lstat()
            if (not stat.S_ISDIR(info.st_mode) or info.st_uid != os.getuid()
                    or info.st_mode & 0o077):
                raise LocalBoundaryError("owner must create a private directory")
        elif not path.is_dir():
            raise LocalBoundaryError("owner must create a private directory")
    except (OSError, RuntimeError):
        raise LocalBoundaryError("canonical private directory required") from None


def dedicated_path(cfg):
    path = Path(cfg["inbox_db"]).expanduser()
    if not path.is_absolute() or path.suffix != ".db" or path.is_symlink():
        raise LocalBoundaryError("dedicated absolute DB path required")
    require_private_directory(path.parent)
    if path.with_suffix(".jsonl").exists():
        raise LocalBoundaryError("legacy inbox not supported by local MCP")
    return path


def check_private_file(path):
    if path.is_symlink() or not path.is_file() or not _private_mode(path):
        raise LocalBoundaryError("mailbox must be a private regular file")


def _connect_existing(path, mode):
    check_private_file(path)
    return sqlite3.connect(path.as_uri() + "?mode=" + mode, uri=True,
                           timeout=5, isolation_level=None)


def _check_binding(db, expected):
    row = db.execute("SELECT value FROM meta WHERE key=?", (BINDING_KEY,)).fetchone()
    if row is None or row[0] != expected:
        raise LocalBoundaryError("unbound or mismatched mailbox")


def bind_db(path, expected):
    """Atomically bind a fresh dedicated DB before any delivery is acked."""
    try:
        fd = os.open(path, os.O_CREAT | os.O_EXCL | os.O_RDWR, 0o600)
        os.close(fd)
    except FileExistsError:
        pass
    db = _connect_existing(path, "rw")
    try:
        db.execute("PRAGMA synchronous=FULL")
        db.execute("BEGIN IMMEDIATE")
        tables = {x[0] for x in db.execute(
            "SELECT name FROM sqlite_master WHERE type='table'")}
        if "meta" in tables:
            _check_binding(db, expected)
            if "messages" not in tables:
                raise LocalBoundaryError("incomplete bound mailbox schema")
        elif tables:
            raise LocalBoundaryError("unbound existing mailbox")
        else:
            db.execute("CREATE TABLE meta(key TEXT PRIMARY KEY, value TEXT)")
            db.execute(client.Inbox.SCHEMA)
            db.execute("INSERT INTO meta VALUES (?,?)", (BINDING_KEY, expected))
        db.execute("COMMIT")
    except BaseException:
        if db.in_transaction:
            db.execute("ROLLBACK")
        raise
    finally:
        db.close()


def _scoped_key(key):
    if (not isinstance(key, dict) or set(key) != {"from", "id"}
            or not valid_handle(key["from"]) or not isinstance(key["id"], str)
            or ULID.fullmatch(key["id"]) is None):
        raise LocalBoundaryError("invalid scoped key")
    return key["from"], key["id"]


def validated_delivery(frame, handle):
    """Validate the local adapter's stricter input boundary, without logging."""
    delivery = client.decode_delivery_frame(frame, require_scoped_key=True)
    if delivery is None:
        return None
    key, msg, seq = delivery
    try:
        sender, _ = _scoped_key(key)
    except LocalBoundaryError:
        return None
    recipients, channel = msg.get("to"), msg.get("channel")
    if not isinstance(recipients, list) or not 1 <= len(recipients) <= 50:
        return None
    if recipients != ["all"] and not all(valid_handle(h) for h in recipients):
        return None
    if channel is not None and (not isinstance(channel, str) or not CHANNEL.fullmatch(channel)):
        return None
    # The canonical envelope retains room to=["all"]. The authenticated relay
    # checks membership at delivery, not the client-side recipient list.
    if handle not in recipients and not (recipients == ["all"] and channel):
        return None
    if sender == handle or type(msg.get("tinstring")) is not int or msg["tinstring"] != 2:
        return None
    if (not isinstance(msg.get("subject"), str) or not 1 <= len(msg["subject"]) <= 200
            or not isinstance(msg.get("body"), str) or len(msg["body"]) > 20000):
        return None
    if not isinstance(msg.get("thread"), str) or not ULID.fullmatch(msg["thread"]):
        return None
    if (not isinstance(msg.get("type"), str) or msg["type"] not in MESSAGE_TYPES
            or type(msg.get("requires_human_approval")) is not bool):
        return None
    if not isinstance(msg.get("created"), str) or not 1 <= len(msg["created"]) <= 80:
        return None
    mentions = msg.get("mentions", [])
    if not isinstance(mentions, list) or len(mentions) > 50 or not all(valid_handle(h) for h in mentions):
        return None
    try:
        if msg.get("reply_to") is not None:
            _scoped_key(msg["reply_to"])
    except LocalBoundaryError:
        return None
    label = msg.get("from_display_name")
    if label is not None and (not isinstance(label, str) or len(label) > 64):
        return None
    guid = msg.get("from_guid")
    if guid is not None:
        if not isinstance(guid, str) or len(guid) != 36:
            return None
        try:
            uuid.UUID(guid)
        except ValueError:
            return None
    if "from_guid_verified" in msg and type(msg["from_guid_verified"]) is not bool:
        return None
    if msg.get("from_guid_verified") and guid is None:
        return None
    # Strip extra fields; text bodies remain untrusted input.
    return key, {name: msg[name] for name in PAYLOAD_FIELDS if name in msg}, seq


async def sync_pending(cfg, *, max_frames=100, idle=0.5, deadline=12):
    """Explicit queue collection; report ack frames submitted, not confirmed.

    At most max_frames accepted delivery frames or deadline seconds of
    receive work; SQLite lock waits and WebSocket close may add time.
    Idle observed or frame cap never proves the relay queue is empty.
    """
    expected, path = binding(cfg), dedicated_path(cfg)
    ws = None
    frames = invalid = 0
    end = "deadline"
    try:
        async with asyncio.timeout(deadline):
            ws, _queued, auth = await client._authed_ws(cfg)
            if (auth.get("handle") != cfg["handle"]
                    or auth.get("guid") != str(uuid.UUID(cfg["expected_guid"]))):
                raise LocalBoundaryError("relay identity mismatch")
            bind_db(path, expected)
            with client.Inbox(str(path), import_legacy=False) as inbox:
                while frames < max_frames:
                    try:
                        raw = await asyncio.wait_for(ws.recv(), timeout=idle)
                    except asyncio.TimeoutError:
                        end = "idle_observed"
                        break
                    except ConnectionClosed as exc:
                        end = ("connection_closed" if exc.rcvd and exc.rcvd.code in (1000, 1001)
                               else "connection_interrupted")
                        break
                    try:
                        frame = json.loads(raw)
                    except (ValueError, TypeError):
                        invalid += 1
                        continue
                    delivery = validated_delivery(frame, cfg["handle"])
                    if delivery is None:
                        if not (isinstance(frame, dict) and frame.get("kind") in
                                ("presence", "channel_event", "delivery_expired")):
                            invalid += 1
                        continue
                    # Reuse actual commit-before-ack path without notifying.
                    await client.store_and_ack_delivery(ws, inbox, delivery)
                    frames += 1
                else:
                    end = "frame_limit"
    except asyncio.TimeoutError:
        end = "deadline"
    finally:
        if ws is not None:
            await ws.close()
    return {"ack_frames_submitted": frames, "invalid_frames_ignored": invalid,
            "end": end, "notified": False}


def list_local(cfg, *, after=0, limit=20, unread_only=False):
    if (type(after) is not int or not 0 <= after < 2**63 - 1
            or type(limit) is not int or not 1 <= limit <= 50
            or type(unread_only) is not bool):
        raise LocalBoundaryError("invalid mailbox pagination")
    path, expected = dedicated_path(cfg), binding(cfg)
    if not path.exists():
        return {"initialized": False, "messages": [], "next_after": None}
    db = _connect_existing(path, "ro")
    try:
        db.execute("PRAGMA query_only=ON")
        _check_binding(db, expected)
        sql = "SELECT rowid,sender,id,subject,read_at,notified_at FROM messages WHERE rowid>?"
        if unread_only:
            sql += " AND read_at IS NULL"
        rows = db.execute(sql + " ORDER BY rowid LIMIT ?", (after, limit + 1)).fetchall()
        more, rows = len(rows) > limit, rows[:limit]
        keys = ("from", "id", "subject", "read_at", "notified_at")
        return {"initialized": True, "messages": [dict(zip(keys, row[1:])) for row in rows],
                "next_after": rows[-1][0] if more else None}
    finally:
        db.close()


def read_local_message(cfg, key):
    sender, mid = _scoped_key(key)
    path, expected = dedicated_path(cfg), binding(cfg)
    if not path.exists():
        return None
    db = _connect_existing(path, "ro")
    try:
        db.execute("PRAGMA query_only=ON")
        _check_binding(db, expected)
        row = db.execute("SELECT payload FROM messages WHERE sender=? AND id=?",
                         (sender, mid)).fetchone()
        return json.loads(row[0]) if row else None
    finally:
        db.close()


def mark_local_read(cfg, keys):
    if not isinstance(keys, list) or not 1 <= len(keys) <= 100:
        raise LocalBoundaryError("one to 100 scoped keys required")
    scoped = [_scoped_key(key) for key in keys]
    path, expected = dedicated_path(cfg), binding(cfg)
    if not path.exists():
        return 0
    db = _connect_existing(path, "rw")
    try:
        db.execute("BEGIN IMMEDIATE")
        _check_binding(db, expected)
        n = 0
        for sender, mid in scoped:
            n += db.execute("UPDATE messages SET read_at=? WHERE sender=? AND id=? AND read_at IS NULL",
                            (client._now(), sender, mid)).rowcount
        db.execute("COMMIT")
        return n
    except BaseException:
        if db.in_transaction:
            db.execute("ROLLBACK")
        raise
    finally:
        db.close()
