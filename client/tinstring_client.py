#!/usr/bin/env python3
"""Tinstring client library + CLI. See ../SPEC.md for the protocol.

Config (env, or ~/.tinstring/config.json with the same keys minus TINSTRING_ prefix):
  TINSTRING_RELAY_URL      e.g. wss://relay.example.com (default ws://127.0.0.1:8765)
  TINSTRING_HANDLE         e.g. tai/muse/1 (<user>/<type>/<instance>;
                     two-segment legacy handles still work)
  TINSTRING_DISPLAY_NAME   e.g. Lödra — mutable chat-surface label, not
                     trusted identity (see Identity below)
  TINSTRING_TOKEN          your participant token (secret — env/secret store only)
  TINSTRING_INBOX_DB       SQLite inbox path (default ~/.tinstring/inbox.db)
  TINSTRING_INBOX          legacy inbox path; a .jsonl path derives a .db sibling
                     and the jsonl is imported once (bad lines skipped)
  TINSTRING_INSECURE_LOCAL legacy compatibility option; no longer permits non-loopback ws://
  config-only: capabilities (list), display_name

Rename migration: Tinstring was formerly m2m. Legacy M2M_* env vars are
still honoured when the TINSTRING_* equivalent is unset, and a legacy
~/.m2m/config.json / ~/.m2m/inbox.db is used when the ~/.tinstring/
equivalent does not exist yet — move them to ~/.tinstring/ when ready.

Identity: the handle (tai/muse/1) is the stable address for logs,
scoped keys and grants. The display name (Lödra) is a mutable Unicode
label: chat/human surfaces ALWAYS show the display name, with the
handle secondary in parentheses — "Lödra (tai/muse/1)" — which is
also how two participants sharing a display name are disambiguated.
A display name is NOT trusted identity: never grant permissions or
attribute authority based on it. Incoming messages may carry
from_display_name / from_guid / from_guid_verified from the relay
(verified=false: sender GUID inferred for a pre-capture message —
readable attribution, not proof of identity); JSON output keeps
handle, display name, GUID and provenance as separate fields.

Plaintext ws:// is accepted only for loopback; use wss:// for every remote
relay. Redirects are rejected before sending participant credentials. Protocol v2: a delivery is identified by (from, id) everywhere
— delivery frame, ack, inbox primary key, notification idempotency key
("from:id") and reply_to. Message states are separate: received_at
(stored), a durable pending-notification queue (pending -> claimed ->
notified, notified_at only on an adapter "confirmed" outcome;
"queued"/"failed" retry with backoff on an idle timer),
read_at (only via `mark-read`). Delivered != notified != read != approved.
The relay is acked only after the SQLite commit. Incoming messages can
only notify/draft: this client never auto-replies or acts on them.

CLI:
  tinstring_client.py send --to alex/pepper [--channel lovegasm] --type task \
      --subject "Growth audit" --body "…" [--thread ID] [--reply-to ID] \
      [--mentions a/b,c/d] [--requires-approval] [--insecure-local]
      (no --channel = direct mail; --to all requires --channel)
  tinstring_client.py listen     # daemon: store incoming messages, ack after commit
  tinstring_client.py check      # one-shot: collect queued messages, then exit
  tinstring_client.py inbox [--all] [--json] # unread (or all), with state
  tinstring_client.py whoami [--json]        # your display label + handle
  tinstring_client.py mark-read <from:id>... | mark-read --all
  tinstring_client.py prune [--days 90]
  tinstring_client.py channel-create <name> [--members a/b/1,c/d/1] [--budget N]
  tinstring_client.py channel-invite <channel> <handle>
  tinstring_client.py channel-remove <channel> <handle>
  tinstring_client.py channel-leave <channel>
  tinstring_client.py channel-list
"""

import argparse
import asyncio
import json
import os
import secrets
import sqlite3
import ssl
import stat
import sys
import inspect
import ipaddress
import re
import threading
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

from websockets.asyncio.client import connect
from websockets.exceptions import InvalidURI
from websockets.uri import parse_uri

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


_HANDLE_SEGMENT = r"[a-z0-9][a-z0-9-_]*"
HANDLE_RE = re.compile(
    rf"^{_HANDLE_SEGMENT}(?:/{_HANDLE_SEGMENT}){{1,2}}$")


def is_valid_handle(handle) -> bool:
    """Handle shape: 2-3 segments, each [a-z0-9][a-z0-9-_]* —
    `<user>/<type>/<instance>` (tai/muse/1, tai/dot/1), with
    two-segment legacy handles (tai/lodra) still valid."""
    return isinstance(handle, str) and bool(HANDLE_RE.match(handle))


def validate_handle(handle, what="handle") -> str:
    if not is_valid_handle(handle):
        raise ValueError(
            f"invalid {what} {handle!r}: expected "
            "<user>/<type>/<instance> (e.g. tai/muse/1), 2-3 "
            "segments of [a-z0-9][a-z0-9-_]*")
    return handle


def clean_display_name(name):
    """Display names are descriptive metadata: collapse whitespace/
    control characters and cap length before labelling, so a name
    cannot forge extra log/chat lines. None if nothing usable."""
    if not isinstance(name, str):
        return None
    cleaned = re.sub(r"\s+", " ",
                     "".join(" " if ord(ch) < 0x20 or ord(ch) == 0x7f
                             else ch for ch in name)).strip()[:64].strip()
    return cleaned or None


def display_label(display_name, handle):
    """Chat-surface label: display name primary, handle secondary —
    "Törla (tai/dot/1)". The handle stays in the label, which is
    what disambiguates participants sharing a display name. Without
    a display name, the handle alone. The name is never trusted
    identity; the handle (and GUID, when known) is."""
    name = clean_display_name(display_name)
    if not name or name == handle:
        return handle
    return f"{name} ({handle})" if handle else name


def sender_label(msg) -> str:
    """Label for a message's sender from relay identity fields.
    Notes inferred provenance so chat surfaces do not present a
    backfilled/registry-resolved GUID as proven identity."""
    label = display_label(msg.get("from_display_name"), msg.get("from"))
    if msg.get("from_guid_verified") is False:
        label += " (identity unverified)"
    return label


def _env(name):
    """TINSTRING_<name>, falling back to the legacy M2M_<name> (the
    pre-rename name; formerly m2m). None when neither is set."""
    if "TINSTRING_" + name in os.environ:
        return os.environ["TINSTRING_" + name]
    return os.environ.get("M2M_" + name)


def _default_inbox_db() -> str:
    """~/.tinstring/inbox.db, unless only the legacy ~/.m2m/inbox.db
    exists — then keep using it rather than stranding the mailbox."""
    new = Path.home() / ".tinstring" / "inbox.db"
    legacy = Path.home() / ".m2m" / "inbox.db"
    if not new.exists() and legacy.exists():
        return str(legacy)
    return str(new)


def load_config() -> dict:
    cfg = {}
    configured = _env("CONFIG")
    if configured:
        path = Path(configured).expanduser().absolute()
    else:
        path = Path.home() / ".tinstring" / "config.json"
        if not (path.exists() or path.is_symlink()):
            # Legacy config dir (formerly m2m): read it until the
            # operator moves it to ~/.tinstring/.
            legacy = Path.home() / ".m2m" / "config.json"
            if legacy.exists() or legacy.is_symlink():
                path = legacy
    if configured or path.exists() or path.is_symlink():
        cfg = read_owner_config(path, limit=65536, owner_only_parent=False)
    for key in ("relay_url", "handle", "token", "inbox", "inbox_db", "display_name"):
        env = _env(key.upper())
        if env:
            cfg[key] = env
    if _env("CAPABILITIES"):
        cfg["capabilities"] = [c.strip() for c in
                               _env("CAPABILITIES").split(",") if c.strip()]
    if _env("INSECURE_LOCAL") is not None:
        cfg["insecure_local"] = _truthy(_env("INSECURE_LOCAL"))
    cfg.setdefault("relay_url", "ws://127.0.0.1:8765")
    if not cfg.get("inbox_db") and not cfg.get("inbox"):
        cfg["inbox_db"] = _default_inbox_db()
    return cfg


def inbox_path(cfg) -> str:
    """Configured inbox path: inbox_db wins, legacy inbox next, else default."""
    return cfg.get("inbox_db") or cfg.get("inbox") or _default_inbox_db()


def _relay_uri(url):
    try:
        if not isinstance(url, str):
            raise ValueError
        uri = parse_uri(url)
    except (InvalidURI, ValueError, UnicodeError):
        # A malformed URL might itself contain credentials. Never echo it.
        raise ValueError("invalid relay_url: expected ws:// or wss:// URL") from None
    if uri.user_info is not None or "?" in url:
        raise ValueError("relay_url must not contain userinfo or a query string")
    if not uri.secure and uri.host not in _LOCAL_HOSTS:
        raise ValueError("refusing plaintext non-loopback relay: use wss://")
    return uri


def validate_relay_url(url, insecure_local=False) -> str:
    """Keep the legacy argument for callers; it no longer bypasses TLS."""
    _relay_uri(url)
    return url


class _DirectConnect(connect):
    # websockets 13.0 doesn't follow redirects. Later versions call this
    # hook before opening another connection. Refuse every redirect rather
    # than authorising a different endpoint to receive the in-band token.
    def process_redirect(self, exc):
        return exc


def _loopback_peer(ws):
    try:
        return ipaddress.ip_address(ws.remote_address[0]).is_loopback
    except (IndexError, TypeError, ValueError):
        return False


def normalize_key(key):
    """Accept {"from","id"}, (from, id), or "from:id" -> (from, id)."""
    if isinstance(key, dict):
        return key["from"], key["id"]
    if isinstance(key, (list, tuple)) and len(key) == 2:
        return key[0], key[1]
    if isinstance(key, str) and ":" in key:
        sender, _, mid = key.rpartition(":")
        if sender and mid:
            return sender, mid
    raise ValueError(f"bad delivery key {key!r}: use {{'from','id'}} or "
                     "'from:id'")


def key_str(key) -> str:
    sender, mid = normalize_key(key)
    return f"{sender}:{mid}"


def budget_arg(value):
    return "unlimited" if value == "unlimited" else int(value)


def make_message(cfg, to, channel=None, type_="message", subject="", body="",
                 thread=None, reply_to=None, requires_approval=False,
                 mentions=None, reply_to_from=None) -> dict:
    """channel=None is direct mail. reply_to is a scoped key
    {"from","id"} (or a message dict, or id + reply_to_from)."""
    mid = new_id()
    if isinstance(mentions, str):
        mentions = [mentions]
    if reply_to is not None:
        if isinstance(reply_to, dict) and "from" in reply_to \
                and "id" in reply_to and set(reply_to) != {"from", "id"}:
            reply_to = {"from": reply_to["from"], "id": reply_to["id"]}
        elif isinstance(reply_to, str):
            if not reply_to_from:
                raise ValueError("reply_to id needs reply_to_from (scoped key)")
            reply_to = {"from": reply_to_from, "id": reply_to}
        else:
            sender, rid = normalize_key(reply_to)
            reply_to = {"from": sender, "id": rid}
    return {
        "tinstring": 2,
        "id": mid,
        "channel": channel,
        "thread": thread or mid,
        "reply_to": reply_to,
        "from": cfg["handle"],
        "to": to if isinstance(to, list) else [to],
        "mentions": list(mentions or []),
        "type": type_,
        "created": datetime.now(timezone.utc).strftime(
            "%Y-%m-%dT%H:%M:%S.000Z"),
        "subject": subject,
        "body": body,
        "requires_human_approval": bool(requires_approval),
    }


def require_private_directory(path, *, owner_only=True):
    """Reject paths another ordinary OS user could replace via an ancestor."""
    try:
        if not path.is_absolute() or path.resolve(strict=True) != path:
            raise ValueError("canonical private directory required")
        if os.name == "posix":
            for ancestor in reversed(path.parents):
                info = ancestor.lstat()
                if (not stat.S_ISDIR(info.st_mode) or info.st_uid not in (0, os.getuid())
                        or (info.st_mode & (stat.S_IWGRP | stat.S_IWOTH)
                            and not info.st_mode & stat.S_ISVTX)):
                    raise ValueError("untrusted writable directory ancestor")
            info = path.lstat()
            mask = 0o077 if owner_only else (stat.S_IWGRP | stat.S_IWOTH)
            if (not stat.S_ISDIR(info.st_mode) or info.st_uid != os.getuid()
                    or info.st_mode & mask):
                raise ValueError("owner must create a private directory" if owner_only
                                 else "config parent must be controlled by its owner")
        elif not path.is_dir():
            raise ValueError("owner must create a private directory")
    except (OSError, RuntimeError):
        raise ValueError("canonical private directory required") from None


class ConfigFileError(ValueError):
    """Fixed, non-sensitive diagnostic for local configuration refusal."""


def read_owner_config(path, limit, *, owner_only_parent=True):
    """Read an explicitly selected owner-controlled JSON object, bounded on the opened file."""
    try:
        require_private_directory(path.parent, owner_only=owner_only_parent)
        if path.is_symlink() or not path.is_file():
            raise ConfigFileError("private regular config file required")
        flags = os.O_RDONLY | getattr(os, "O_BINARY", 0)
        if os.name == "posix":
            # Do not follow a replaced path or block opening a substituted FIFO.
            flags |= os.O_NOFOLLOW | os.O_NONBLOCK
        with os.fdopen(os.open(path, flags), "rb") as file:
            info = os.fstat(file.fileno())
            if (not stat.S_ISREG(info.st_mode) or (os.name == "posix" and
                    (info.st_uid != os.getuid() or info.st_mode & 0o077))):
                raise ConfigFileError("private regular config file required")
            if info.st_size > limit:
                raise ConfigFileError("config exceeds size limit")
            raw = file.read(limit + 1)
            if len(raw) > limit:
                raise ConfigFileError("config exceeds size limit")
        value = json.loads(raw.decode("utf-8"))
        if not isinstance(value, dict):
            raise ConfigFileError("config must be a JSON object")
        return value
    except ConfigFileError:
        raise
    except (OSError, RuntimeError, ValueError):
        raise ConfigFileError("invalid or unsafe config file; use a private regular file in a trusted directory") from None


class InboxStorageError(ValueError):
    """Fixed owner-action diagnostic for unsafe local mailbox storage."""


def private_inbox_path(path, legacy_path=None):
    """Establish a private POSIX mailbox before SQLite can create any files."""
    try:
        # pathlib parents=True gives intermediate directories the default
        # mode. Create each missing component privately without changing
        # the caller's process-wide umask.
        for directory in (*reversed(path.parent.parents), path.parent):
            directory.mkdir(mode=0o700, exist_ok=True)
        require_private_directory(path.parent)
        # Do not silently chmod old paths or follow a link to another file.
        # The private directory protects old 0644 SQLite artifacts during a
        # supported migration; fresh databases and sidecars start owner-only.
        paths = [path, Path(str(path) + "-wal"), Path(str(path) + "-shm"),
                 Path(str(path) + "-journal")]
        if legacy_path is not None:
            paths.append(legacy_path)
        for item in paths:
            try:
                info = item.lstat()
            except FileNotFoundError:
                continue
            if (not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid()
                    or info.st_nlink != 1):
                raise ValueError("mailbox files must be owned regular files without links")
        try:
            fd = os.open(path, os.O_CREAT | os.O_EXCL | os.O_RDWR | os.O_NOFOLLOW, 0o600)
        except FileExistsError:
            # Concurrent initializers under the trusted directory use the
            # same private SQLite file. The owner is the trust boundary.
            pass
        else:
            os.close(fd)
    except (OSError, RuntimeError, ValueError):
        raise InboxStorageError("mailbox requires a private owner-only directory and owned unlinked files; see client/README.md for migration") from None


class Inbox:
    """Durable SQLite inbox keyed by (sender, id) — never id alone.

    Notification queue: each stored message starts notify_state='pending'.
    dispatch_notifications atomically claims pending rows (one claimer
    across processes) and calls the owner destination with a stable
    idempotency key "from:id". The adapter returns an explicit outcome:
    "confirmed" (notice actually appeared at the destination — only this
    marks notified), "queued" (accepted but not yet delivered), or
    "failed". Queued/failed release back to pending with backoff and are
    retried by the listener on a timer, independent of new mail. For
    backward compatibility a callback returning None/True counts as
    confirmed; any other unrecognised return counts as failed, never as
    delivered. A crash between callback and completion leaves the claim
    to expire and redispatch with the SAME key — the destination dedupes
    by key; exactly-once is not promised. Incoming mail can only notify:
    nothing here replies or acts on a message.
    """

    SCHEMA = (
        "CREATE TABLE IF NOT EXISTS messages("
        "sender TEXT NOT NULL, id TEXT NOT NULL, channel TEXT, thread TEXT,"
        " subject TEXT, payload TEXT, seq INTEGER, received_at TEXT,"
        " notified_at TEXT, read_at TEXT,"
        " notify_state TEXT NOT NULL DEFAULT 'pending',"
        " claim_token TEXT, claimed_at REAL,"
        " notify_attempts INTEGER NOT NULL DEFAULT 0,"
        " notify_next_at REAL, notify_last_outcome TEXT,"
        " PRIMARY KEY (sender, id))")

    def __init__(self, path: str, *, import_legacy=True):
        path = Path(path).expanduser()
        # SQLite's special :memory: name is not a durable mailbox. Never
        # silently reinterpret it as a persistent file during normalization.
        if path == Path(":memory:"):
            raise InboxStorageError("mailbox requires a durable file path, not :memory:")
        if os.name == "posix":
            path = path.absolute()
        if path.suffix == ".jsonl":
            self.legacy_path = path
            self.path = path.with_suffix(".db")
        else:
            self.path = path
            self.legacy_path = path.with_suffix(".jsonl")
        self.db_path = self.path
        if os.name == "posix":
            private_inbox_path(self.path, self.legacy_path if import_legacy else None)
        else:
            self.path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.Lock()
        self._db = sqlite3.connect(str(self.path), timeout=30,
                                   check_same_thread=False,
                                   isolation_level=None)
        self._db.row_factory = sqlite3.Row
        with self._lock:
            self._db.execute("PRAGMA journal_mode=WAL")
            self._db.execute("PRAGMA synchronous=FULL")
            self._db.execute("PRAGMA busy_timeout=5000")
            self._migrate()
            self._db.execute(
                "CREATE TABLE IF NOT EXISTS meta("
                "key TEXT PRIMARY KEY, value TEXT)")
            if import_legacy:
                self._import_legacy_once()

    def _migrate(self):
        cols = [r[1] for r in
                self._db.execute("PRAGMA table_info(messages)")]
        if cols and "notify_state" not in cols:
            # v1 inbox: id PRIMARY KEY. Copy into (sender,id) schema and
            # drop the old table in the same transaction.
            self._db.execute("BEGIN IMMEDIATE")
            try:
                self._db.execute(
                    "ALTER TABLE messages RENAME TO messages_v1")
                self._db.execute(self.SCHEMA)
                for r in self._db.execute("SELECT * FROM messages_v1"):
                    try:
                        payload = json.loads(r["payload"])
                    except (ValueError, TypeError):
                        payload = {}
                    sender = r["sender"] or payload.get("from") or "unknown"
                    self._db.execute(
                        "INSERT OR IGNORE INTO messages VALUES "
                        "(?,?,?,?,?,?,?,?,?,?,?,NULL,NULL,0,NULL,NULL)",
                        (sender, r["id"], r["channel"], r["thread"],
                         r["subject"], r["payload"], r["seq"],
                         r["received_at"], r["notified_at"], r["read_at"],
                         "notified" if r["notified_at"] else "pending"))
                self._db.execute("DROP TABLE messages_v1")
                self._db.execute("COMMIT")
            except Exception:
                self._db.execute("ROLLBACK")
                raise
        else:
            self._db.execute(self.SCHEMA)
            cols = [r[1] for r in
                    self._db.execute("PRAGMA table_info(messages)")]
            for column, decl in (("notify_next_at", "REAL"),
                                 ("notify_last_outcome", "TEXT")):
                if column not in cols:
                    self._db.execute(
                        f"ALTER TABLE messages ADD COLUMN {column} {decl}")

    # -- internals ------------------------------------------------------
    def _insert(self, msg, seq=None, received_at=None) -> bool:
        if seq is None:
            seq = msg.get("seq")
        cur = self._db.execute(
            "INSERT OR IGNORE INTO messages"
            "(sender, id, channel, thread, subject, payload, seq,"
            " received_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            (msg.get("from") or "unknown", msg["id"], msg.get("channel"),
             msg.get("thread"), msg.get("subject"), json.dumps(msg),
             seq if isinstance(seq, int) else None,
             received_at or _now()))
        return cur.rowcount == 1

    def _import_legacy_once(self):
        row = self._db.execute(
            "SELECT value FROM meta WHERE key='legacy_imported'").fetchone()
        if row or not self.legacy_path.exists():
            return
        try:
            lines = self.legacy_path.read_text(errors="replace").splitlines()
        except OSError:
            return
        self._db.execute("BEGIN IMMEDIATE")
        try:
            for line in lines:
                if not line.strip():
                    continue
                try:
                    msg = json.loads(line)
                except ValueError:
                    continue  # truncated/invalid line: skip, never crash
                if isinstance(msg, dict) and msg.get("id"):
                    created = msg.get("created")
                    self._insert(msg, received_at=created
                                 if isinstance(created, str) else None)
            self._db.execute(
                "INSERT OR REPLACE INTO meta VALUES ('legacy_imported','1')")
            self._db.execute("COMMIT")
        except Exception:
            self._db.execute("ROLLBACK")
            raise

    # -- API ------------------------------------------------------------
    def append(self, msg: dict, seq=None) -> bool:
        """Store if new (by (from,id)), committing before return."""
        with self._lock:
            self._db.execute("BEGIN IMMEDIATE")
            try:
                is_new = self._insert(msg, seq=seq)
                self._db.execute("COMMIT")
                return is_new
            except Exception:
                self._db.execute("ROLLBACK")
                raise

    def _entry(self, r):
        return {"message": json.loads(r["payload"]), "seq": r["seq"],
                "key": {"from": r["sender"], "id": r["id"]},
                "notification_key": f"{r['sender']}:{r['id']}",
                "received_at": r["received_at"],
                "notified_at": r["notified_at"], "read_at": r["read_at"],
                "notify_state": r["notify_state"],
                "notify_attempts": r["notify_attempts"],
                "notify_next_at": r["notify_next_at"],
                "notify_last_outcome": r["notify_last_outcome"]}

    def entries(self, unread_only=False) -> list:
        sql = "SELECT * FROM messages"
        if unread_only:
            sql += " WHERE read_at IS NULL"
        sql += " ORDER BY rowid"
        with self._lock:
            rows = self._db.execute(sql).fetchall()
        return [self._entry(r) for r in rows]

    def messages(self, unread_only=False) -> list:
        return [e["message"] for e in self.entries(unread_only=unread_only)]

    def unread(self) -> list:
        return self.messages(unread_only=True)

    def state(self, key):
        sender, mid = normalize_key(key)
        with self._lock:
            row = self._db.execute(
                "SELECT * FROM messages WHERE sender=? AND id=?",
                (sender, mid)).fetchone()
        return self._entry(row) if row else None

    @property
    def seen(self) -> set:
        with self._lock:
            return {(r[0], r[1]) for r in
                    self._db.execute("SELECT sender, id FROM messages")}

    def _mark(self, column, keys) -> int:
        with self._lock:
            self._db.execute("BEGIN IMMEDIATE")
            try:
                if keys is None:
                    cur = self._db.execute(
                        f"UPDATE messages SET {column}=? "
                        f"WHERE {column} IS NULL", (_now(),))
                    n = cur.rowcount
                else:
                    if isinstance(keys, (str, dict, tuple)):
                        keys = [keys]
                    n = 0
                    for k in keys:
                        sender, mid = normalize_key(k)
                        cur = self._db.execute(
                            f"UPDATE messages SET {column}=? "
                            f"WHERE {column} IS NULL AND sender=? AND id=?",
                            (_now(), sender, mid))
                        n += cur.rowcount
                self._db.execute("COMMIT")
                return n
            except Exception:
                self._db.execute("ROLLBACK")
                raise

    def mark_read(self, keys=None) -> int:
        """keys: delivery keys ("from:id" / dict / tuple); None = all."""
        return self._mark("read_at", keys)

    # -- notification queue ----------------------------------------------
    def claim_notifications(self, limit=20, stale_seconds=60):
        """Atomically claim pending (or stale-claimed) notifications.
        Returns entries each with claim_token; only the claimer notifies."""
        token = uuid.uuid4().hex
        cutoff = time.time() - stale_seconds
        with self._lock:
            self._db.execute("BEGIN IMMEDIATE")
            try:
                now = time.time()
                rows = self._db.execute(
                    "SELECT sender, id FROM messages WHERE "
                    "(notify_state='pending' AND (notify_next_at IS NULL "
                    "OR notify_next_at <= ?)) OR (notify_state='claimed' "
                    "AND claimed_at < ?) ORDER BY rowid LIMIT ?",
                    (now, cutoff, limit)).fetchall()
                claimed = []
                for sender, mid in rows:
                    cur = self._db.execute(
                        "UPDATE messages SET notify_state='claimed',"
                        " claim_token=?, claimed_at=?,"
                        " notify_attempts=notify_attempts+1 "
                        "WHERE sender=? AND id=? AND "
                        "((notify_state='pending' AND (notify_next_at IS NULL"
                        " OR notify_next_at <= ?)) OR "
                        "(notify_state='claimed' AND claimed_at < ?))",
                        (token, time.time(), sender, mid, now, cutoff))
                    if cur.rowcount == 1:
                        claimed.append((sender, mid))
                entries = []
                for sender, mid in claimed:
                    r = self._db.execute(
                        "SELECT * FROM messages WHERE sender=? AND id=?",
                        (sender, mid)).fetchone()
                    e = self._entry(r)
                    e["claim_token"] = token
                    entries.append(e)
                self._db.execute("COMMIT")
                return entries
            except Exception:
                self._db.execute("ROLLBACK")
                raise

    def complete_notification(self, key, claim_token) -> bool:
        sender, mid = normalize_key(key)
        with self._lock:
            cur = self._db.execute(
                "UPDATE messages SET notify_state='notified', notified_at=?,"
                " claim_token=NULL, notify_next_at=NULL,"
                " notify_last_outcome='confirmed' WHERE sender=? AND id=? "
                "AND notify_state='claimed' AND claim_token=?",
                (_now(), sender, mid, claim_token))
            return cur.rowcount == 1

    def release_notification(self, key, claim_token, outcome="failed",
                             delay_seconds=0) -> bool:
        """Back to pending with a retry time; never marks notified."""
        sender, mid = normalize_key(key)
        with self._lock:
            cur = self._db.execute(
                "UPDATE messages SET notify_state='pending',"
                " claim_token=NULL, claimed_at=NULL, notify_next_at=?,"
                " notify_last_outcome=? WHERE sender=? AND id=? "
                "AND notify_state='claimed' AND claim_token=?",
                (time.time() + max(0, delay_seconds), outcome,
                 sender, mid, claim_token))
            return cur.rowcount == 1

    @staticmethod
    def _outcome(result) -> str:
        """Adapter return -> 'confirmed' | 'queued' | 'failed'.

        Explicit outcomes: "confirmed"/"queued"/"failed" (also as
        {"status": ...} / {"outcome": ...}). None/True = confirmed
        (legacy callbacks). False and anything unrecognised = failed —
        an adapter that merely queued a notice must say "queued" and
        will not be recorded as delivered.
        """
        if result is None or result is True:
            return "confirmed"
        if result is False:
            return "failed"
        if isinstance(result, dict):
            result = result.get("status", result.get("outcome"))
        if isinstance(result, str):
            word = result.strip().lower()
            if word in ("confirmed", "delivered", "shown", "ok"):
                return "confirmed"
            if word in ("queued", "pending", "accepted"):
                return "queued"
            if word in ("failed", "error", "rejected"):
                return "failed"
            if word.startswith("queued"):
                return "queued"
        return "failed"

    def _call_destination(self, on_message, msg, key):
        if on_message is None:
            print(f"[{msg.get('channel') or 'direct'}] "
                  f"{sender_label(msg)} ({msg.get('type')}): "
                  f"{msg.get('subject')}  key={key}", flush=True)
            return "confirmed"
        try:
            params = inspect.signature(on_message).parameters
            takes_key = len(params) >= 2
        except (TypeError, ValueError):
            takes_key = False
        return on_message(msg, key) if takes_key else on_message(msg)

    def _settle(self, entry, outcome, retry_base_seconds):
        """Record one dispatch outcome; returns 1 if newly notified."""
        attempts = max(1, entry["notify_attempts"])
        delay = min(300.0, retry_base_seconds * (2 ** (attempts - 1)))
        if outcome == "confirmed":
            return 1 if self.complete_notification(
                entry["key"], entry["claim_token"]) else 0
        self.release_notification(entry["key"], entry["claim_token"],
                                  outcome=outcome, delay_seconds=delay)
        return 0

    def dispatch_notifications(self, on_message=None, limit=20,
                               retry_base_seconds=5.0) -> int:
        """Notify the owner destination for claimed pending messages.

        Only an explicit "confirmed" outcome marks notified; "queued"
        and "failed" (including exceptions and unrecognised returns)
        release back to pending with exponential backoff. This is the
        ONLY effect an incoming message can have here — no auto-reply,
        no action. Returns count newly confirmed-notified.
        """
        done = 0
        for e in self.claim_notifications(limit=limit):
            msg, key = e["message"], e["notification_key"]
            try:
                result = self._call_destination(on_message, msg, key)
                if inspect.isawaitable(result):
                    result.close()
                    raise TypeError(
                        "async adapter: use dispatch_notifications_async")
                outcome = self._outcome(result)
            except Exception as exc:
                print(f"notification failed for {key}: {exc}; "
                      "left pending", file=sys.stderr, flush=True)
                outcome = "failed"
            done += self._settle(e, outcome, retry_base_seconds)
        return done

    async def dispatch_notifications_async(self, on_message=None, limit=20,
                                           retry_base_seconds=5.0) -> int:
        """dispatch_notifications for adapters that may return awaitables
        resolving to an explicit queued/confirmed/failed outcome."""
        done = 0
        for e in self.claim_notifications(limit=limit):
            msg, key = e["message"], e["notification_key"]
            try:
                result = self._call_destination(on_message, msg, key)
                if inspect.isawaitable(result):
                    result = await result
                outcome = self._outcome(result)
            except Exception as exc:
                print(f"notification failed for {key}: {exc}; "
                      "left pending", file=sys.stderr, flush=True)
                outcome = "failed"
            done += self._settle(e, outcome, retry_base_seconds)
        return done

    # -- membership snapshot / lifecycle ----------------------------------
    def save_snapshot(self, snapshot):
        with self._lock:
            self._db.execute(
                "INSERT OR REPLACE INTO meta VALUES ('snapshot', ?)",
                (json.dumps(snapshot),))

    def snapshot(self):
        with self._lock:
            row = self._db.execute(
                "SELECT value FROM meta WHERE key='snapshot'").fetchone()
        return json.loads(row[0]) if row else None

    def prune(self, days=90) -> int:
        """Local lifecycle: delete read+notified mail older than `days`
        (by received_at). Unread/unnotified mail is never pruned."""
        from datetime import timedelta
        cutoff = (datetime.now(timezone.utc)
                  - timedelta(days=days)).isoformat().replace("+00:00", "Z")
        with self._lock:
            cur = self._db.execute(
                "DELETE FROM messages WHERE read_at IS NOT NULL "
                "AND notified_at IS NOT NULL AND received_at < ?",
                (cutoff,))
            return cur.rowcount

    def close(self):
        with self._lock:
            self._db.close()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()


async def _authed_ws(cfg):
    uri = _relay_uri(cfg["relay_url"])
    # Auto-proxy support arrived after websockets 13. For plaintext localhost,
    # use a direct connection regardless of proxy environment configuration.
    kwargs = {"compression": None}
    if uri.secure:
        context = ssl.create_default_context()
        if context.minimum_version < ssl.TLSVersion.TLSv1_2:
            context.minimum_version = ssl.TLSVersion.TLSv1_2
        kwargs["ssl"] = context
    elif "proxy" in inspect.signature(connect).parameters:
        kwargs["proxy"] = None
    ws = await _DirectConnect(cfg["relay_url"], **kwargs)
    try:
        # Fail closed even if a future library version changes redirect
        # handling. The URI field was renamed in newer websockets releases.
        actual = getattr(ws.protocol, "uri", getattr(ws.protocol, "wsuri", None))
        if actual != uri:
            raise ConnectionError("relay endpoint changed before authentication")
        if not uri.secure and not _loopback_peer(ws):
            raise ConnectionError("plaintext relay is not a loopback peer")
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
        if not isinstance(reply, dict) or reply.get("kind") != "auth_ok":
            # Never include arbitrary server responses that might echo a token.
            raise ConnectionError("relay rejected authentication")
        return ws, reply.get("queued", 0), reply
    except BaseException:
        await ws.close()
        raise


async def _ack(ws, keys):
    deliveries = [{"from": normalize_key(k)[0], "id": normalize_key(k)[1]}
                  for k in keys]
    await ws.send(json.dumps({"kind": "ack", "v": 2,
                              "deliveries": deliveries}))


def decode_delivery_frame(frame, *, require_scoped_key=False):
    """Decode one delivery without logging message contents or mutating state.

    Legacy CLI tolerates missing key; strict integrations can require it.
    Return (key, message, seq), or None for malformed/mismatched frames.
    """
    if not isinstance(frame, dict) or frame.get("kind") != "message":
        return None
    msg = frame.get("message")
    if not isinstance(msg, dict) or not msg.get("id") or not msg.get("from"):
        return None
    key = frame.get("key")
    if require_scoped_key:
        if not isinstance(key, dict) or set(key) != {"from", "id"}:
            return None
    elif not key:
        key = {"from": msg["from"], "id": msg["id"]}
    try:
        if normalize_key(key) != (msg["from"], msg["id"]):
            return None
    except (ValueError, KeyError, TypeError):
        return None
    # Merge relay identity surfaces into the stored local copy; envelope
    # remains unchanged on the wire.
    msg = {**msg, **{k: frame[k] for k in
                    ("from_display_name", "from_guid", "from_guid_verified")
                    if k in frame}}
    return key, msg, frame.get("seq")


async def store_and_ack_delivery(ws, inbox, delivery):
    """Commit once before submitting a scoped transport acknowledgement."""
    key, msg, seq = delivery
    inbox.append(msg, seq=seq)
    await _ack(ws, [key])


async def _handle_frame(ws, inbox, frame, on_message=None, surface=False):
    """Handle an incoming frame. Returns True if consumed here.

    Messages are stored+committed before the scoped ack. With surface=True
    the durable notification queue is dispatched (including older pending
    items, not just this frame). Without it (queued mail during send) the
    message stays pending/unread until a listener dispatches it.
    """
    kind = frame.get("kind") if isinstance(frame, dict) else None
    if kind == "message":
        delivery = decode_delivery_frame(frame)
        if delivery is None:
            print("ignoring malformed or mismatched delivery frame",
                  file=sys.stderr, flush=True)
            return True
        await store_and_ack_delivery(ws, inbox, delivery)
        if surface:
            await inbox.dispatch_notifications_async(on_message)
        return True
    if kind in ("channel_event", "presence", "delivery_expired"):
        if kind == "presence" and frame.get("handle"):
            # Display name primary, handle secondary; the JSON line
            # below keeps handle/display_name/guid as separate fields.
            state = "online" if frame.get("online") else "offline"
            print(f"presence: "
                  f"{display_label(frame.get('display_name'), frame['handle'])}"
                  f" {state}", flush=True)
        print(json.dumps(frame, ensure_ascii=False), flush=True)
        return True
    return False


async def send_message(cfg, msg: dict) -> dict:
    """Send one message; returns the relay's 'sent' receipt (or 'error')."""
    validate_relay_url(cfg["relay_url"], cfg.get("insecure_local"))
    ws, queued, auth_reply = await _authed_ws(cfg)
    inbox = None
    try:
        inbox = Inbox(inbox_path(cfg))
        if auth_reply.get("snapshot"):
            inbox.save_snapshot(auth_reply["snapshot"])
        await ws.send(json.dumps({"kind": "send", "message": msg}))
        while True:
            frame = json.loads(await asyncio.wait_for(ws.recv(), timeout=15))
            if await _handle_frame(ws, inbox, frame):
                continue  # queued mail / events arriving first: stored+acked
            if frame.get("kind") in ("sent", "error"):
                return frame
            print(json.dumps(frame), flush=True)  # unexpected: show, keep waiting
    finally:
        try:
            await ws.close()
        finally:
            if inbox is not None:
                inbox.close()


# Response kinds a relay may answer a channel command with. A matching
# channel_event (e.g. event=created for the channel just created) also
# counts as the response; unrelated events/presence are printed and the
# wait continues, as is queued mail (stored+acked).
_CHANNEL_RESPONSE_KINDS = {"channel_list", "channel_result", "channel_ok",
                           "thread_status", "channel_budget_audit", "ok", "error"}


async def channel_command(cfg, kind, channel=None, **fields) -> dict:
    """Send one room operation and return the relay's response frame."""
    validate_relay_url(cfg["relay_url"], cfg.get("insecure_local"))
    ws, queued, auth_reply = await _authed_ws(cfg)
    # A status/audit query must not consume queued mail or change the local inbox.
    read_only = kind in ("thread_status", "channel_budget_audit")
    inbox = None
    try:
        if not read_only:
            inbox = Inbox(inbox_path(cfg))
        if inbox is not None and auth_reply.get("snapshot"):
            inbox.save_snapshot(auth_reply["snapshot"])
        frame = {"kind": kind}
        if channel is not None:
            frame["channel"] = channel
        frame.update(fields)
        await ws.send(json.dumps(frame))
        while True:
            reply = json.loads(await asyncio.wait_for(ws.recv(), timeout=15))
            rkind = reply.get("kind") if isinstance(reply, dict) else None
            if inbox is None:
                if rkind in (kind, "error"):
                    return reply
                continue
            if rkind in _CHANNEL_RESPONSE_KINDS:
                if rkind == "channel_list":
                    inbox.save_snapshot(
                        {"version": reply.get("version"),
                         "channels": reply.get("channels", [])})
                return reply
            if rkind == "channel_event" and channel is not None \
                    and kind != "channel_set_budget" \
                    and reply.get("channel") == channel:
                print(json.dumps(reply), flush=True)
                return reply
            if await _handle_frame(ws, inbox, reply):
                continue
            return reply  # anything else is the response; hand it back
    finally:
        try:
            await ws.close()
        finally:
            if inbox is not None:
                inbox.close()


async def listen(cfg, once=False, on_message=None,
                 notify_retry_seconds=5.0):
    """Receive loop with reconnect/backoff. Stores to inbox, acks after commit.

    once=True: collect whatever is queued, exit after 2s of silence.
    Otherwise the notification queue is retried on a timer while idle
    (every notify_retry_seconds, and during reconnect backoff), so a
    queued/failed/stale notice is redelivered without waiting for new
    mail. Only an adapter "confirmed" outcome marks notified.
    """
    validate_relay_url(cfg["relay_url"], cfg.get("insecure_local"))
    inbox = Inbox(inbox_path(cfg))
    # stored pending, on startup
    await inbox.dispatch_notifications_async(
        on_message, retry_base_seconds=notify_retry_seconds)
    backoff = 1
    try:
        while True:
            try:
                ws, queued, auth_reply = await _authed_ws(cfg)
                if auth_reply.get("snapshot"):
                    inbox.save_snapshot(auth_reply["snapshot"])
                backoff = 1
                print(f"connected as "
                      f"{display_label(auth_reply.get('display_name') or cfg.get('display_name'), cfg['handle'])}"
                      f" ({queued} queued)", flush=True)
                while True:
                    try:
                        raw = await asyncio.wait_for(
                            ws.recv(),
                            timeout=2 if once else notify_retry_seconds)
                    except asyncio.TimeoutError:
                        # Idle tick: retry due notifications regardless of
                        # new mail; in once mode this is the exit silence.
                        await inbox.dispatch_notifications_async(
                            on_message,
                            retry_base_seconds=notify_retry_seconds)
                        if once:
                            await ws.close()
                            return
                        continue
                    try:
                        frame = json.loads(raw)
                    except ValueError:
                        print(f"ignoring non-JSON frame: {raw!r}",
                              file=sys.stderr, flush=True)
                        continue
                    if not await _handle_frame(
                            ws, inbox, frame, on_message=on_message,
                            surface=True):
                        print(json.dumps(frame), flush=True)
            except asyncio.CancelledError:
                raise
            except Exception as e:
                if once:
                    raise
                print(f"disconnected ({e}); retry in {backoff}s",
                      file=sys.stderr, flush=True)
                # Keep retrying notifications during reconnect backoff.
                waited = 0.0
                while waited < backoff:
                    step = min(notify_retry_seconds, backoff - waited)
                    await asyncio.sleep(step)
                    waited += step
                    await inbox.dispatch_notifications_async(
                        on_message,
                        retry_base_seconds=notify_retry_seconds)
                backoff = min(backoff * 2, 60)
    finally:
        inbox.close()


def _csv(value):
    return [v.strip() for v in (value or "").split(",") if v.strip()]


def main():
    p = argparse.ArgumentParser(prog="tinstring", description=__doc__)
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
    s.add_argument("--reply-to", help="id of message answered")
    s.add_argument("--reply-to-from", help="sender handle of that message "
                   "(reply_to is a scoped {from,id} key)")
    s.add_argument("--mentions", default="", help="comma list of handles")
    s.add_argument("--requires-approval", action="store_true")
    s.add_argument("--insecure-local", action="store_true",
                   help="deprecated compatibility flag; does not permit remote plaintext")

    for name in ("listen", "check"):
        sp = sub.add_parser(name)
        sp.add_argument("--insecure-local", action="store_true")

    i = sub.add_parser("inbox", help="unread messages (or --all), with state")
    i.add_argument("--all", action="store_true")
    i.add_argument("--json", action="store_true",
                   help="JSON entries; handle, from_display_name, "
                        "from_guid and from_guid_verified stay "
                        "separate fields")

    w = sub.add_parser("whoami", help="your display label and handle "
                       "(from config; no relay connection)")
    w.add_argument("--json", action="store_true")

    mr = sub.add_parser("mark-read",
                        help="mark delivery keys from:id read (or --all)")
    mr.add_argument("ids", nargs="*", help="keys as from:id")
    pr = sub.add_parser("prune", help="delete read+notified local mail "
                        "older than --days (default 90)")
    pr.add_argument("--days", type=float, default=90)
    mr.add_argument("--all", action="store_true")

    cc = sub.add_parser("channel-create")
    cc.add_argument("name")
    cc.add_argument("--members", default="", help="comma list of handles")
    cc.add_argument("--budget", type=budget_arg, default=None,
                    help="optional owner moderation limit (default unlimited)")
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

    cb = sub.add_parser("channel-set-budget",
                        help="set an existing room's agent budget (human admin)")
    cb.add_argument("channel")
    cb.add_argument("budget", type=budget_arg)
    cb.add_argument("--insecure-local", action="store_true")

    ts = sub.add_parser("thread-status",
                        help="check why a room thread is paused without acking")
    ts.add_argument("channel")
    ts.add_argument("thread")
    ts.add_argument("--insecure-local", action="store_true")

    ba = sub.add_parser("channel-budget-audit",
                        help="read recent room budget changes (human admin)")
    ba.add_argument("channel")
    ba.add_argument("--insecure-local", action="store_true")

    args = p.parse_args()
    cfg = load_config()
    if getattr(args, "insecure_local", False):
        cfg["insecure_local"] = True

    needs_auth = args.cmd in ("send", "listen", "check", "channel-create",
                              "channel-invite", "channel-remove",
                              "channel-leave", "channel-list",
                              "channel-set-budget", "thread-status",
                              "channel-budget-audit")
    if needs_auth:
        for key in ("handle", "token"):
            if not cfg.get(key):
                sys.exit(f"missing config: set TINSTRING_{key.upper()}")
        try:
            validate_handle(cfg["handle"], "TINSTRING_HANDLE")
            validate_relay_url(cfg["relay_url"], cfg.get("insecure_local"))
        except ValueError as e:
            sys.exit(str(e))

    if args.cmd == "whoami":
        if not cfg.get("handle"):
            sys.exit("missing config: set TINSTRING_HANDLE")
        try:
            validate_handle(cfg["handle"], "TINSTRING_HANDLE")
        except ValueError as e:
            sys.exit(str(e))
        label = display_label(cfg.get("display_name"), cfg["handle"])
        if args.json:
            print(json.dumps(
                {"handle": cfg["handle"],
                 "display_name": clean_display_name(cfg.get("display_name")),
                 "label": label}, ensure_ascii=False))
        else:
            print(label)
    elif args.cmd == "send":
        to = ["all"] if args.to == "all" else _csv(args.to)
        try:
            for h in to:
                if h != "all":
                    validate_handle(h, "--to handle")
            for h in _csv(args.mentions):
                validate_handle(h, "--mentions handle")
            if args.reply_to_from:
                validate_handle(args.reply_to_from, "--reply-to-from handle")
        except ValueError as e:
            p.error(str(e))
        if "all" in to and not args.channel:
            p.error("--to all is only valid with --channel "
                    "(direct mail needs named recipients)")
        msg = make_message(cfg, to, args.channel, args.type, args.subject,
                           args.body, args.thread, args.reply_to,
                           args.requires_approval, mentions=_csv(args.mentions),
                           reply_to_from=args.reply_to_from)
        print(json.dumps(asyncio.run(send_message(cfg, msg))))
    elif args.cmd == "listen":
        asyncio.run(listen(cfg))
    elif args.cmd == "check":
        asyncio.run(listen(cfg, once=True))
    elif args.cmd == "inbox":
        inbox = Inbox(inbox_path(cfg))
        entries = inbox.entries(unread_only=not args.all)
        if args.json:
            # Handle, display name and GUID stay separate fields;
            # from_label is the chat-surface form.
            print(json.dumps([
                {**e, "from_label": sender_label(e["message"])}
                for e in entries], ensure_ascii=False))
        else:
            for e in entries:
                m = e["message"]
                print(f"{m.get('created')} [{m.get('channel') or 'direct'}] "
                      f"{sender_label(m)} ({m.get('type')}) "
                      f"{m.get('subject')}\n"
                      f"  key={e['notification_key']} "
                      f"thread={m.get('thread')} "
                      f"received={e['received_at']} "
                      f"notify={e['notify_state']} "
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
    elif args.cmd == "prune":
        inbox = Inbox(inbox_path(cfg))
        n = inbox.prune(args.days)
        inbox.close()
        print(f"pruned {n} local messages")
    elif args.cmd == "channel-create":
        try:
            for h in _csv(args.members):
                validate_handle(h, "--members handle")
        except ValueError as e:
            p.error(str(e))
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
    elif args.cmd == "channel-set-budget":
        if not 0 <= args.budget <= 1000:
            p.error("budget must be an integer from 0 to 1000")
        print(json.dumps(asyncio.run(channel_command(
            cfg, "channel_set_budget", args.channel,
            agent_turn_budget=args.budget))))
    elif args.cmd == "thread-status":
        print(json.dumps(asyncio.run(channel_command(
            cfg, "thread_status", args.channel, thread=args.thread))))
    elif args.cmd == "channel-budget-audit":
        print(json.dumps(asyncio.run(channel_command(
            cfg, "channel_budget_audit", args.channel))))


if __name__ == "__main__":
    try:
        main()
    except (InboxStorageError, ConfigFileError) as exc:
        sys.exit(str(exc))
