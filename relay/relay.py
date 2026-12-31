#!/usr/bin/env python3
"""Tinstring relay — tin-can telephone for agents: a tiny websocket
agent-to-agent relay under owner-granted permissions.

One dependency: websockets. Storage: SQLite. See ../SPEC.md for the protocol.

Config (env; legacy M2M_* names from before the rename — formerly
m2m — are still honoured when the TINSTRING_* equivalent is unset):
  TINSTRING_HOST         bind host            (default 127.0.0.1)
  TINSTRING_PORT         bind port            (default 8765)
  TINSTRING_DB           sqlite path          (default ./tinstring-relay.db;
                         a lone legacy ./m2m-relay.db is still used)
  TINSTRING_PARTICIPANTS path to participants.json (default ./participants.json)
                      format: {"participants": {"tai/muse/lodra": {
                                  "token_sha256": "<hex>",
                                  "identity_type": "agent" | "human",
                                  "guid": "<uuid>",
                                  "display_name": "Lödra"}}}
                      Handles are <user>/<type>/<instance> (legacy
                      <user>/<instance> also valid), segments matching
                      [a-z0-9][a-z0-9-_]*; known types dot, muse,
                      grokbot, hermes, openclaw, duet (extensible —
                      unknown types allowed). Legacy hash-only entries
                      (a bare string, or an object without identity_type)
                      default to identity_type "agent". An entry may be
                      a tombstone {"retired": true, "guid": "<uuid>"}
                      (no token needed; auth as that handle is rejected).
                      Invalid handles/guids and later duplicate-guid
                      entries are ignored. Enrolled guid/display_name
                      are authoritative; an auth-frame display_name is
                      only a descriptive fallback and never updates the
                      identity registry. The file is reloaded when its
                      mtime changes (checked on auth and on every
                      frame): removing a handle or changing its token
                      hash revokes live sockets (close 4403) and, for
                      removals, drops that handle's queued deliveries.
                      Renaming = enrol the new handle with the same
                      guid (and token) and drop the old handle in the
                      same edit: membership/deliveries migrate and the
                      old handle is tombstoned. IDENTITY_RENAMES /
                      TINSTRING_IDENTITY_RENAMES (JSON, same shape as the
                      Worker relay) is also honoured. A rename is
                      resolved against the identity registry before
                      anything moves: if the destination is occupied
                      by a different guid (or a different token without
                      same-guid proof), a tombstone guid differs, or
                      the source guids conflict, the rename is rejected
                      whole — no migration, no tombstone, both handles
                      keep their own enrolment. A persisted (registry)
                      source guid travels to the destination; a new
                      guid is minted only when none is known.
  TINSTRING_TOKENS       alternative inline config, comma-separated handle:token
                      pairs (hashed in memory, identity_type "agent"; prefer
                      the file)
  TINSTRING_RATE_PER_HOUR sustained send rate per participant (default 30)
  TINSTRING_RATE_BURST   token-bucket burst capacity        (default 5)
  TINSTRING_RETENTION_DAYS prune fully-acked bodies this many days after the
                      final ack (default 30)
  TINSTRING_PENDING_TTL_DAYS expire unacked deliveries this many days after
                      acceptance (default 30)
  TINSTRING_TOMBSTONE_DAYS delete idempotency tombstones this many days after
                      acceptance (default 90)

Usage:
  python relay.py                 # run the relay
  python relay.py --hash-token    # read a token from stdin, print its sha256
  python relay.py --gen-token     # print a fresh random token + its hash

Notes:
  * Direct mail has channel=null; the legacy relay-wide broadcast
    (to=["all"] with no channel) is removed. Rooms are server-side channels
    created with channel_create; to=["all"] inside a room means all other
    members.
  * Sends are idempotent on (sender, id): an identical retry returns the
    original receipt with duplicate=true; a changed retry is id_conflict.
  * Protocol v2: a delivery is identified everywhere by (from, id); ack
    frames carry explicit {from, id} keys. Legacy id-only acks are rejected.
  * A pre-v0.2 database (messages keyed by id alone) is migrated in one
    transaction on startup; after a verified copy the old plaintext tables
    are dropped in the same transaction (back up first if you need an
    archive — the relay keeps none). An interrupted migration rolls back
    with the old schema intact. daaff4f-era stores (archive tables left
    beside the current schema, text timestamps) are merged/normalized
    idempotently; reopening never resets an ack time. Migrated channel
    labels do not become rooms; create the channel to send to it again.
  * Revocation is checked at the write boundary: the final
    credential/membership guard runs inside the per-socket send lock,
    immediately before the frame is written.
"""

import asyncio
import hashlib
import hmac
import json
import math
import os
import re
import secrets
import sqlite3
import sys
import time
import uuid
from datetime import datetime, timezone
from urllib.parse import parse_qs, urlsplit

from websockets.asyncio.server import serve
from websockets.datastructures import Headers
from websockets.http11 import Response

MESSAGE_TYPES = {"message", "task", "result", "question", "decision", "fyi"}
IDENTITY_TYPES = {"agent", "human"}
ULID_RE = re.compile(r"^[0-9A-HJKMNP-TV-Z]{26}$")
CHANNEL_RE = re.compile(r"^[a-z0-9][a-z0-9-_]{0,63}$")
ISO_RE = re.compile(
    r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d{1,9})?(Z|[+-]\d{2}:\d{2})$")
MAX_ACK_KEYS = 100
HANDLE_SEGMENT_RE = re.compile(r"^[a-z0-9][a-z0-9-_]*$")
GUID_RE = re.compile(
    r"^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-"
    r"[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$")
# Known handle <type> segments. Documentation/registry only: unknown
# types are allowed so new agent kinds need no relay upgrade.
KNOWN_HANDLE_TYPES = ("dot", "muse", "grokbot", "hermes", "openclaw",
                      "duet")


def valid_handle(value) -> bool:
    """<user>/<type>/<instance>, or legacy <user>/<instance>; each
    segment [a-z0-9][a-z0-9-_]*. "all" is not a handle."""
    if not isinstance(value, str) or len(value) > 128:
        return False
    parts = value.split("/")
    return len(parts) in (2, 3) and all(
        HANDLE_SEGMENT_RE.match(seg) for seg in parts)


def normalize_guid(value):
    if not isinstance(value, str) or not GUID_RE.match(value):
        return None
    guid = value.lower()
    return None if guid == "00000000-0000-0000-0000-000000000000" else guid


def enrolled_display_name(value):
    """Enrolled display name: Unicode, <=64 code points, no controls.
    An invalid enrolled name is dropped (field ignored, entry kept)."""
    if not isinstance(value, str):
        return None
    name = value.strip()
    if not name or len(name) > 64 or any(
            ord(c) < 0x20 or ord(c) == 0x7f for c in name):
        return None
    return name
# Presentation only: no user-supplied paths, URLs, or embedded artwork.
AVATAR_IDS = frozenset({"fox", "owl", "robot", "star"})


MAX_FRAME = 262144          # bytes/chars per frame; body cap is 20000 chars
# Reserved storage value above the wire range. Older relay versions see a
# large finite limit on rollback, rather than a negative cap that blocks
# every send. Current versions never use this value as a length limit.
UNLIMITED_BUDGET = 1001


def parse_budget(value):
    if value == "unlimited":
        return UNLIMITED_BUDGET
    if type(value) in (int, float) and 0 <= value <= 1000 and int(value) == value:
        return int(value)
    raise Reject("bad_message", "agent_turn_budget must be an int 0..1000 or unlimited")

def budget_wire(value):
    return "unlimited" if value == UNLIMITED_BUDGET else value
BUDGET_AUDIT_MS = 30 * 86_400_000
BUDGET_AUDIT_MAX = 64
BUDGET_AUDIT_PAGE = 25


def sha256_hex(text: str) -> str:
    return hashlib.sha256(text.encode()).hexdigest()


def canonical_json(obj) -> str:
    return json.dumps(obj, sort_keys=True, separators=(",", ":"))


def env_get(name, default=None):
    """TINSTRING_<name>, falling back to the legacy M2M_<name> (the
    pre-rename name; formerly m2m) when the new one is unset."""
    if "TINSTRING_" + name in os.environ:
        return os.environ["TINSTRING_" + name]
    return os.environ.get("M2M_" + name, default)


def env_float(name, default):
    # name is the full TINSTRING_* variable; env_get adds the legacy
    # M2M_* fallback.
    suffix = name.removeprefix("TINSTRING_")
    try:
        return float(env_get(suffix, default))
    except (TypeError, ValueError):
        return float(default)


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


# --------------------------------------------------------------------------
# Participants config (reloadable; server-enrolled identity_type is law)
# --------------------------------------------------------------------------

def parse_participants_detailed(data):
    """Return (active, retired) participant dicts, in config order.

    Entries carry token_sha256 (None for tombstones), identity_type,
    guid (normalized or None), display_name and optional avatar_id. Invalid
    handles/guids and later duplicate-guid entries are ignored; other
    malformed entries raise, as before.
    """
    raw = data.get("participants", data) if isinstance(data, dict) else None
    if not isinstance(raw, dict):
        raise ValueError("participants config must be an object")
    active, retired, seen_guids = {}, {}, set()
    for handle, value in raw.items():
        if not valid_handle(handle):
            continue
        is_retired = isinstance(value, dict) and value.get("retired") is True
        guid = None
        if isinstance(value, dict) and value.get("guid") is not None:
            guid = normalize_guid(value.get("guid"))
            if guid is None:
                continue  # malformed guid: entry ignored
        if guid and guid in seen_guids:
            continue  # later duplicate guid ignored
        if isinstance(value, str):                     # legacy hash-only
            token_hash, identity = value, "agent"
        elif isinstance(value, dict):
            token_hash = value.get("token_sha256", "")
            identity = value.get("identity_type", "agent")
        else:
            raise ValueError(f"bad entry for {handle!r}")
        if identity not in IDENTITY_TYPES:
            raise ValueError(f"bad identity_type for {handle!r}: {identity!r}")
        if not is_retired and (not isinstance(token_hash, str)
                               or not token_hash):
            raise ValueError(f"missing token_sha256 for {handle!r}")
        if guid:
            seen_guids.add(guid)
        entry = {
            "token_sha256": None if is_retired
            else token_hash.strip().lower(),
            "identity_type": identity,
            "guid": guid,
            "display_name": enrolled_display_name(value.get("display_name"))
            if isinstance(value, dict) else None,
            "retired": is_retired,
        }
        avatar_id = value.get("avatar_id") if isinstance(value, dict) else None
        if not is_retired and guid and isinstance(avatar_id, str) \
                and avatar_id in AVATAR_IDS:
            entry["avatar_id"] = avatar_id
        if isinstance(value, dict) and "mcp_outbound" in value:
            # Preserve even invalid values: invalid policy is never broad authority.
            entry["mcp_outbound"] = value["mcp_outbound"]
        (retired if is_retired else active)[handle] = entry
    return active, retired


def parse_participants(data) -> dict:
    """Return active {handle: entry} (tombstones excluded)."""
    return parse_participants_detailed(data)[0]


def parse_identity_renames(raw):
    """IDENTITY_RENAMES JSON -> [{from,to,guid,display_name}] in an
    order where chains apply left-to-right. Invalid entries and rename
    cycles are ignored."""
    if not raw:
        return []
    try:
        data = json.loads(raw) if isinstance(raw, str) else raw
    except ValueError:
        return []
    if not isinstance(data, dict):
        return []
    renames = []
    for source, value in data.items():
        if not valid_handle(source) or not isinstance(value, dict) \
                or not valid_handle(value.get("handle")) \
                or value["handle"] == source:
            continue
        guid = None
        if value.get("guid") is not None:
            guid = normalize_guid(value.get("guid"))
            if guid is None:
                continue
        renames.append({"from": source, "to": value["handle"], "guid": guid,
                        "display_name": enrolled_display_name(
                            value.get("display_name"))})
    by_from = {r["from"]: r for r in renames}
    acyclic = []
    for rename in renames:
        seen, cur, cyclic = {rename["from"]}, rename, False
        while cur["to"] in by_from:
            cur = by_from[cur["to"]]
            if cur["from"] in seen:
                cyclic = True
                break
            seen.add(cur["from"])
        if not cyclic:
            acyclic.append(rename)
    ordered, remaining = [], list(acyclic)
    while remaining:
        nxt = next((r for r in remaining
                    if not any(o is not r and o["to"] == r["from"]
                               for o in remaining)), remaining[0])
        ordered.append(nxt)
        remaining.remove(nxt)
    return ordered


def _copy_entries(entries):
    return {handle: dict(entry) for handle, entry in entries.items()}


class Participants:
    """Participants from TINSTRING_TOKENS (fixed) or a JSON file (mtime-reloaded).

    `raw_current` / `raw_retired_entries` hold the parsed config exactly
    as enrolled — IDENTITY_RENAMES is NOT applied here. Renames are
    resolved by Relay.sync_identity() against the identity registry,
    because only the registry can prove whether a rename destination
    is the same identity or a different one occupying the handle.
    `current` / `retired_entries` hold the effective entries after that
    resolution (initially a copy of the raw config, replaced by the
    first sync); auth and routing read the effective entries only.
    """

    def __init__(self):
        self.path = None
        self.stamp = None
        self.reload_failed = False
        self.renames = parse_identity_renames(
            env_get("IDENTITY_RENAMES")
            or os.environ.get("IDENTITY_RENAMES"))
        inline = (env_get("TOKENS") or "").strip()
        if inline:
            self.raw_current, self.raw_retired_entries = {}, {}
            for pair in inline.split(","):
                handle, _, token = pair.partition(":")
                handle = handle.strip()
                if valid_handle(handle) and token.strip():
                    self.raw_current[handle] = {
                        "token_sha256": sha256_hex(token.strip()),
                        "identity_type": "agent", "guid": None,
                        "display_name": None, "retired": False}
        else:
            self.path = env_get("PARTICIPANTS", "participants.json")
            self.raw_current, self.raw_retired_entries = self._read()
            self.stamp = self._stat()
        self.current = _copy_entries(self.raw_current)
        self.retired_entries = _copy_entries(self.raw_retired_entries)
        self.config_nonempty = bool(self.raw_current
                                    or self.raw_retired_entries)

    def _stat(self):
        try:
            st = os.stat(self.path)
            return (st.st_mtime_ns, st.st_size)
        except OSError:
            return None

    def _read(self):
        """Parsed config as enrolled; renames deliberately unapplied."""
        with open(self.path) as f:
            return parse_participants_detailed(json.load(f))

    def reload_if_changed(self):
        """Swap in a changed config file's raw entries; return True.

        Returns None when the file is unchanged, or when the new file
        is broken (the last good config keeps serving, logged, rather
        than locking everyone out). Effective entries are untouched
        here: Relay._reload_sync() resolves renames via sync_identity()
        and only then diffs effective entries for removed/revoked, so
        a rejected rename never looks like a deprovisioning and an
        accepted one never revokes the destination.
        """
        if self.path is None:
            return None
        stamp = self._stat()
        if stamp == self.stamp:
            return None
        self.stamp = stamp
        try:
            new, new_retired = self._read()
        except Exception as exc:  # keep serving with the last good config
            self.reload_failed = True
            print(f"Tinstring relay: participants reload failed, keeping old: {exc}",
                  file=sys.stderr, flush=True)
            return None
        self.reload_failed = False
        self.raw_current, self.raw_retired_entries = new, new_retired
        self.config_nonempty = bool(new or new_retired)
        return True

# --------------------------------------------------------------------------
# Store
# --------------------------------------------------------------------------

SCHEMA = """
CREATE TABLE IF NOT EXISTS messages (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    sender TEXT NOT NULL,
    id TEXT NOT NULL,
    channel TEXT,
    thread TEXT,
    sender_type TEXT NOT NULL DEFAULT 'agent',
    sender_guid TEXT,
    sender_guid_verified INTEGER NOT NULL DEFAULT 0,
    envelope TEXT,
    envelope_hash TEXT NOT NULL,
    receipt TEXT NOT NULL,
    created_at REAL NOT NULL,
    pruned INTEGER NOT NULL DEFAULT 0,
    UNIQUE (sender, id)
);
CREATE TABLE IF NOT EXISTS deliveries (
    seq INTEGER NOT NULL REFERENCES messages(seq),
    recipient TEXT NOT NULL,
    acked_at REAL,
    PRIMARY KEY (seq, recipient)
);
CREATE TABLE IF NOT EXISTS restricted_mcp_identities (guid TEXT PRIMARY KEY);
CREATE TABLE IF NOT EXISTS restricted_mcp_credentials (token_sha256 TEXT PRIMARY KEY);
CREATE TABLE IF NOT EXISTS mcp_daily_acceptance (
    guid TEXT NOT NULL, operation TEXT NOT NULL, utc_day INTEGER NOT NULL,
    accepted INTEGER NOT NULL, PRIMARY KEY (guid, operation, utc_day)
);
CREATE TABLE IF NOT EXISTS restricted_mcp_messages (seq INTEGER PRIMARY KEY REFERENCES messages(seq));
CREATE TABLE IF NOT EXISTS acceptance_recipients (
    seq INTEGER NOT NULL REFERENCES messages(seq),
    recipient TEXT NOT NULL,
    guid TEXT NOT NULL,
    PRIMARY KEY (seq, recipient)
);
CREATE TABLE IF NOT EXISTS acceptance_rooms (
    seq INTEGER PRIMARY KEY REFERENCES messages(seq),
    epoch TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS managed_room_invites (channel TEXT PRIMARY KEY);
CREATE TABLE IF NOT EXISTS channels (
    name TEXT PRIMARY KEY,
    created_by TEXT NOT NULL,
    agent_turn_budget INTEGER NOT NULL DEFAULT 1001,
    created_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS channel_members (
    channel TEXT NOT NULL REFERENCES channels(name),
    handle TEXT NOT NULL,
    role TEXT NOT NULL DEFAULT 'member',
    joined_at TEXT NOT NULL,
    PRIMARY KEY (channel, handle)
);
CREATE TABLE IF NOT EXISTS budget_audit (
    version INTEGER PRIMARY KEY,
    channel TEXT NOT NULL,
    before INTEGER NOT NULL,
    after INTEGER NOT NULL,
    actor TEXT NOT NULL,
    actor_guid TEXT NOT NULL,
    changed_at_ms INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_budget_audit_room ON budget_audit (channel, version);
CREATE INDEX IF NOT EXISTS idx_budget_audit_age ON budget_audit (changed_at_ms);
CREATE TABLE IF NOT EXISTS closed_threads (
    channel TEXT NOT NULL,
    thread TEXT NOT NULL,
    PRIMARY KEY (channel, thread)
);
CREATE TABLE IF NOT EXISTS meta (
    key TEXT PRIMARY KEY,
    value INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS identity_registry (
    handle TEXT PRIMARY KEY,
    guid TEXT NOT NULL,
    display_name TEXT,
    retired INTEGER NOT NULL DEFAULT 0,
    updated_at REAL NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS idx_identity_guid
    ON identity_registry (guid);
CREATE INDEX IF NOT EXISTS idx_messages_channel_thread
    ON messages (channel, thread, seq);
"""


def parse_epoch(value):
    """Stored timestamp in any predecessor format -> epoch seconds.

    Number, numeric string (epoch written into a TEXT column), or ISO
    text. Idempotent: parsing the result again is a no-op, so reopening
    never resets an ack time. Unparseable non-null values become 0.0
    (acked at epoch) rather than "now": retention is never extended by
    a format that cannot be read. None stays None (still pending).
    """
    if value is None:
        return None
    if isinstance(value, (int, float)):
        return float(value) if math.isfinite(value) else 0.0
    text = str(value).strip()
    try:
        return float(text)
    except ValueError:
        pass
    try:
        return datetime.fromisoformat(
            text.replace("Z", "+00:00")).timestamp()
    except ValueError:
        return 0.0


class Store:
    def __init__(self, path: str):
        self.db = sqlite3.connect(path)
        self.db.row_factory = sqlite3.Row
        self._migrate_legacy()
        for stmt in SCHEMA.split(";"):
            if stmt.strip():
                self.db.execute(stmt)
        # Predecessor (daaff4f) migrations could leave plaintext archive
        # tables beside the current schema, and text-typed timestamps
        # that retention comparisons cannot read. Merge/drop archives and
        # normalize timestamps on every start; both are idempotent.
        self.db.execute("""CREATE TRIGGER IF NOT EXISTS acceptance_recipient_delete
            AFTER DELETE ON messages BEGIN
            DELETE FROM acceptance_recipients WHERE seq=OLD.seq;
            END""")
        self.db.execute("""CREATE TRIGGER IF NOT EXISTS restricted_mcp_message_delete
            AFTER DELETE ON messages BEGIN
            DELETE FROM restricted_mcp_messages WHERE seq=OLD.seq;
            END""")
        self.db.execute("""CREATE TRIGGER IF NOT EXISTS acceptance_room_delete
            AFTER DELETE ON messages BEGIN
            DELETE FROM acceptance_rooms WHERE seq=OLD.seq;
            END""")
        self._merge_archives()
        self._normalize_timestamps()
        self._ensure_sender_guid()
        self._remove_default_budget()
        self._ensure_room_epochs()
        self.db.commit()

    def _remove_default_budget(self):
        # One-time upgrade: legacy unmodified default-six rooms become
        # uncapped. Retain non-default values and recorded human choices.
        if self.db.execute("SELECT 1 FROM meta WHERE key='uncapped_default_v1'").fetchone():
            return
        changed = self.db.execute(
            "UPDATE channels SET agent_turn_budget=1001 "
            "WHERE agent_turn_budget=6 AND NOT EXISTS "
            "(SELECT 1 FROM budget_audit WHERE channel=channels.name AND after=6)"
        ).rowcount
        if changed:
            self._bump_membership()
        self.db.execute("INSERT INTO meta VALUES ('uncapped_default_v1', 1)")

    def _ensure_room_epochs(self):
        """One stable opaque epoch per room incarnation, even on code rollback.

        Triggers preserve the original channels table shape and regenerate
        an epoch after same-name deletion/recreation, including old clients.
        """
        self.db.execute("CREATE TABLE IF NOT EXISTS room_epochs (channel TEXT PRIMARY KEY, epoch TEXT NOT NULL)")
        self.db.execute("""CREATE TRIGGER IF NOT EXISTS room_epoch_insert
            AFTER INSERT ON channels BEGIN
            INSERT OR REPLACE INTO room_epochs VALUES (NEW.name, lower(hex(randomblob(16))));
            END""")
        self.db.execute("""CREATE TRIGGER IF NOT EXISTS room_epoch_delete
            AFTER DELETE ON channels BEGIN DELETE FROM room_epochs WHERE channel=OLD.name; END""")
        changed = self.db.execute("""INSERT OR IGNORE INTO room_epochs
            SELECT name, lower(hex(randomblob(16))) FROM channels""").rowcount
        if changed:
            self._bump_membership()

    def room_epoch(self, channel):
        row = self.db.execute("SELECT epoch FROM room_epochs WHERE channel=?", (channel,)).fetchone()
        return row["epoch"] if row is not None else None

    def _ensure_sender_guid(self):
        """Add sender_guid provenance columns to a pre-existing store.

        sender_guid pins the sender's GUID at acceptance time (relay
        metadata, never an envelope field), so a later rename or a
        different identity re-holding the sender handle cannot rewrite
        who sent a queued message. sender_guid_verified records
        provenance: 1 only when captured at acceptance. Historical
        rows are backfilled best-effort from the identity registry
        (whoever holds the handle at upgrade time) and stay
        verified=0: inferred identity is readable attribution, never
        proof, and must not satisfy a GUID pin. Rows predating the
        provenance column cannot be upgraded retroactively — captured
        and backfilled values are indistinguishable without it — so
        they all start unverified. Rows that stay NULL resolve through
        the registry at read time, also unverified.
        """
        cols = self._cols("messages")
        if not cols:
            return
        added = False
        if "sender_guid" not in cols:
            self.db.execute(
                "ALTER TABLE messages ADD COLUMN sender_guid TEXT")
            added = True
        if "sender_guid_verified" not in cols:
            # DEFAULT 0: every pre-existing row is unverified,
            # including any an earlier build backfilled.
            self.db.execute(
                "ALTER TABLE messages ADD COLUMN "
                "sender_guid_verified INTEGER NOT NULL DEFAULT 0")
            added = True
        if added and self._cols("identity_registry"):
            # Attribution for readability only; never sets verified.
            self.db.execute(
                "UPDATE messages SET sender_guid = ("
                "  SELECT guid FROM identity_registry"
                "  WHERE handle = messages.sender)"
                " WHERE sender_guid IS NULL AND EXISTS ("
                "  SELECT 1 FROM identity_registry"
                "  WHERE handle = messages.sender)")

    def _migrate_legacy(self, _fail_after=None):
        """Migrate the v0 schema in ONE transaction.

        _fail_after (test hook): raise after copying that many rows to
        prove an interrupted migration rolls back with old tables intact.
        On success the old plaintext tables are dropped in the same
        transaction — no plaintext archive is retained (operator backs up
        before upgrading if they want one).
        """
        cols = [r[1] for r in
                self.db.execute("PRAGMA table_info(messages)").fetchall()]
        if not cols or "seq" in cols:
            return  # fresh db, or already current schema
        try:
            self.db.execute("BEGIN IMMEDIATE")
            self.db.execute("ALTER TABLE messages RENAME TO messages_old_v0")
            self.db.execute(
                "ALTER TABLE deliveries RENAME TO deliveries_old_v0")
            for stmt in SCHEMA.split(";"):
                if stmt.strip():
                    self.db.execute(stmt)
            old = self.db.execute(
                "SELECT * FROM messages_old_v0 ORDER BY created, id").fetchall()
            copied = 0
            for row in old:
                try:
                    envelope = json.loads(row["payload"])
                except (ValueError, TypeError):
                    envelope = {"id": row["id"], "from": row["sender"]}
                if not isinstance(envelope, dict):
                    envelope = {"id": row["id"], "from": row["sender"]}
                env_json = canonical_json(envelope)
                recipients = [r[0] for r in self.db.execute(
                    "SELECT recipient FROM deliveries_old_v0 "
                    "WHERE message_id=?", (row["id"],)).fetchall()]
                cur = self.db.execute(
                    "INSERT OR IGNORE INTO messages (sender,id,channel,thread,"
                    "sender_type,envelope,envelope_hash,receipt,created_at) "
                    "VALUES (?,?,?,?,?,?,?,?,?)",
                    (row["sender"], row["id"], row["channel"] or None,
                     envelope.get("thread"), "agent", env_json,
                     sha256_hex(env_json), "{}",
                     parse_epoch(row["created"]) or time.time()))
                copied += 1
                if _fail_after is not None and copied >= _fail_after:
                    raise RuntimeError("simulated interrupted migration")
                if cur.rowcount == 0:
                    continue
                seq = cur.lastrowid
                receipt = {"kind": "sent",
                           "key": {"from": row["sender"], "id": row["id"]},
                           "from": row["sender"], "id": row["id"],
                           "seq": seq, "recipients": recipients,
                           "queued_for": [], "unknown": [], "not_members": [],
                           "duplicate": False}
                self.db.execute("UPDATE messages SET receipt=? WHERE seq=?",
                                (json.dumps(receipt), seq))
                for d in self.db.execute(
                        "SELECT recipient, acked_at FROM deliveries_old_v0 "
                        "WHERE message_id=?", (row["id"],)).fetchall():
                    acked = parse_epoch(d["acked_at"])
                    self.db.execute(
                        "INSERT OR IGNORE INTO deliveries VALUES (?,?,?)",
                        (seq, d["recipient"], acked))
            # Verified copy (row counts) before dropping plaintext originals.
            new_count = self.db.execute(
                "SELECT COUNT(*) FROM messages").fetchone()[0]
            if new_count < len(old):
                raise RuntimeError("migration copy incomplete; rolling back")
            self.db.execute("DROP TABLE deliveries_old_v0")
            self.db.execute("DROP TABLE messages_old_v0")
            self.db.execute("COMMIT")
        except Exception:
            try:
                self.db.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            raise

    # -- predecessor archives / timestamp normalization -------------------
    def _table_names(self):
        return [r[0] for r in self.db.execute(
            "SELECT name FROM sqlite_master WHERE type='table'")]

    def _cols(self, table):
        return [r[1] for r in
                self.db.execute(f"PRAGMA table_info({table})")]

    def _merge_delivery(self, seq, recipient, acked_at):
        """Insert a delivery, keeping the earliest non-null ack."""
        acked = parse_epoch(acked_at)
        row = self.db.execute(
            "SELECT acked_at FROM deliveries WHERE seq=? AND recipient=?",
            (seq, recipient)).fetchone()
        if row is None:
            self.db.execute("INSERT OR IGNORE INTO deliveries VALUES (?,?,?)",
                            (seq, recipient, acked))
        elif acked is not None and (row[0] is None
                                    or acked < parse_epoch(row[0])):
            self.db.execute(
                "UPDATE deliveries SET acked_at=? WHERE seq=? AND recipient=?",
                (acked, seq, recipient))

    def _merge_archives(self):
        """Merge+drop plaintext predecessor archives (v0 rename tables a
        daaff4f-era migration already copied but left behind, and variants).

        Rows already present are recognised by (sender,id) and not
        duplicated; ack state keeps the earliest instant. Runs in one
        transaction; with no archives it is a no-op, so reopening is safe.
        """
        names = self._table_names()
        msg_archives = [n for n in names if n != "messages"
                        and (n.startswith("messages_")
                             or n.endswith("_messages"))
                        and "payload" in self._cols(n)
                        and "seq" not in self._cols(n)]
        del_archives = [n for n in names if n != "deliveries"
                        and (n.startswith("deliveries_")
                             or n.endswith("_deliveries"))]
        if not msg_archives and not del_archives:
            return
        legacy_deliveries = []
        for name in del_archives:
            if "message_id" in self._cols(name):
                legacy_deliveries.extend(self.db.execute(
                    f"SELECT * FROM {name}").fetchall())
        by_message = {}
        for d in legacy_deliveries:
            by_message.setdefault(d["message_id"], []).append(d)
        self.db.execute("BEGIN IMMEDIATE")
        try:
            for name in msg_archives:
                for row in self.db.execute(
                        f"SELECT * FROM {name} ORDER BY rowid").fetchall():
                    try:
                        envelope = json.loads(row["payload"])
                    except (ValueError, TypeError):
                        envelope = {"id": row["id"], "from": row["sender"]}
                    if not isinstance(envelope, dict):
                        envelope = {"id": row["id"], "from": row["sender"]}
                    env_json = canonical_json(envelope)
                    dels = by_message.get(row["id"], [])
                    recipients = sorted({d["recipient"] for d in dels})
                    created = parse_epoch(row["created"]) \
                        if "created" in row.keys() else None
                    cur = self.db.execute(
                        "INSERT OR IGNORE INTO messages (sender,id,channel,"
                        "thread,sender_type,envelope,envelope_hash,receipt,"
                        "created_at) VALUES (?,?,?,?,?,?,?,?,?)",
                        (row["sender"], row["id"],
                         row["channel"] or None
                         if "channel" in row.keys() else None,
                         envelope.get("thread"), "agent", env_json,
                         sha256_hex(env_json), "{}", created or time.time()))
                    if cur.rowcount:
                        seq = cur.lastrowid
                        receipt = {
                            "kind": "sent",
                            "key": {"from": row["sender"], "id": row["id"]},
                            "from": row["sender"], "id": row["id"],
                            "seq": seq, "recipients": recipients,
                            "queued_for": [], "unknown": [],
                            "not_members": [], "duplicate": False}
                        self.db.execute(
                            "UPDATE messages SET receipt=? WHERE seq=?",
                            (json.dumps(receipt), seq))
                    else:
                        seq = self.db.execute(
                            "SELECT seq FROM messages WHERE sender=? AND id=?",
                            (row["sender"], row["id"])).fetchone()[0]
                    for d in dels:
                        self._merge_delivery(seq, d["recipient"],
                                             d["acked_at"])
            # Deliveries archives whose messages were already migrated:
            # v0 ids were unique, so merge only when the id maps to
            # exactly one current message.
            for d in legacy_deliveries:
                seqs = [r[0] for r in self.db.execute(
                    "SELECT seq FROM messages WHERE id=?",
                    (d["message_id"],))]
                if len(seqs) == 1:
                    self._merge_delivery(seqs[0], d["recipient"],
                                         d["acked_at"])
            for name in del_archives + msg_archives:
                self.db.execute(f"DROP TABLE IF EXISTS {name}")
            self.db.execute("COMMIT")
        except Exception:
            try:
                self.db.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            raise

    def _normalize_timestamps(self):
        """Text-typed acked_at/created_at (predecessor builds) -> epoch.

        A TEXT column stores numbers as text, and SQLite compares text
        greater than any number, so retention cutoffs would never match.
        Rebuild such tables with REAL columns, converting each value once
        via parse_epoch; values already numeric are untouched, so
        reopening any number of times never resets an ack time.
        """
        def col_type(table, column):
            for r in self.db.execute(f"PRAGMA table_info({table})"):
                if r[1] == column:
                    return (r[2] or "").upper()
            return ""
        # deliveries.acked_at
        if self._cols("deliveries") and \
                "TEXT" in col_type("deliveries", "acked_at"):
            self.db.execute("BEGIN IMMEDIATE")
            try:
                self.db.execute(
                    "ALTER TABLE deliveries RENAME TO deliveries_rebuild_tmp")
                self.db.execute(
                    "CREATE TABLE deliveries (seq INTEGER NOT NULL "
                    "REFERENCES messages(seq), recipient TEXT NOT NULL, "
                    "acked_at REAL, PRIMARY KEY (seq, recipient))")
                for d in self.db.execute(
                        "SELECT * FROM deliveries_rebuild_tmp").fetchall():
                    self.db.execute(
                        "INSERT OR IGNORE INTO deliveries VALUES (?,?,?)",
                        (d["seq"], d["recipient"],
                         parse_epoch(d["acked_at"])))
                self.db.execute("DROP TABLE deliveries_rebuild_tmp")
                self.db.execute("COMMIT")
            except Exception:
                self.db.execute("ROLLBACK")
                raise
        else:
            for d in self.db.execute(
                    "SELECT seq, recipient, acked_at FROM deliveries "
                    "WHERE acked_at IS NOT NULL "
                    "AND typeof(acked_at)='text'").fetchall():
                self.db.execute(
                    "UPDATE deliveries SET acked_at=? "
                    "WHERE seq=? AND recipient=?",
                    (parse_epoch(d["acked_at"]), d["seq"], d["recipient"]))
        # messages.created_at
        if self._cols("messages") and \
                "TEXT" in col_type("messages", "created_at"):
            cols = self._cols("messages")
            self.db.execute("BEGIN IMMEDIATE")
            try:
                self.db.execute(
                    "ALTER TABLE messages RENAME TO messages_rebuild_tmp")
                for stmt in SCHEMA.split(";"):
                    if "CREATE TABLE IF NOT EXISTS messages" in stmt:
                        self.db.execute(stmt.replace(
                            "CREATE TABLE IF NOT EXISTS messages",
                            "CREATE TABLE messages"))
                keep = [c for c in cols if c in (
                    "seq", "sender", "id", "channel", "thread", "sender_type",
                    "sender_guid", "sender_guid_verified", "envelope",
                    "envelope_hash", "receipt",
                    "created_at", "pruned")]
                for row in self.db.execute(
                        "SELECT * FROM messages_rebuild_tmp").fetchall():
                    values = [parse_epoch(row[c]) or 0.0
                              if c == "created_at" else row[c]
                              for c in keep]
                    self.db.execute(
                        f"INSERT OR IGNORE INTO messages "
                        f"({','.join(keep)}) VALUES "
                        f"({','.join('?' * len(keep))})", values)
                self.db.execute("DROP TABLE messages_rebuild_tmp")
                self.db.execute("COMMIT")
            except Exception:
                self.db.execute("ROLLBACK")
                raise
        else:
            for row in self.db.execute(
                    "SELECT seq, created_at FROM messages "
                    "WHERE typeof(created_at)='text'").fetchall():
                self.db.execute(
                    "UPDATE messages SET created_at=? WHERE seq=?",
                    (parse_epoch(row["created_at"]) or 0.0, row["seq"]))

    # -- membership version / snapshot -------------------------------------
    def membership_version(self):
        row = self.db.execute(
            "SELECT value FROM meta WHERE key='membership_version'").fetchone()
        return row[0] if row else 0

    def _bump_membership(self):
        self.db.execute(
            "INSERT INTO meta VALUES ('membership_version', 1) "
            "ON CONFLICT(key) DO UPDATE SET value=value+1")

    def closed_threads_of(self, channel):
        return [r[0] for r in self.db.execute(
            "SELECT thread FROM closed_threads WHERE channel=? ORDER BY thread",
            (channel,)).fetchall()]

    # -- identity registry --------------------------------------------------
    def identity_rows(self):
        return {r["handle"]: dict(r) for r in self.db.execute(
            "SELECT handle, guid, display_name, retired, updated_at "
            "FROM identity_registry")}

    def write_identity(self, rows, handle, guid, display_name, retired):
        """Upsert one registry row (no commit; caller commits), writing
        only on change so updated_at tracks real identity changes."""
        existing = rows.get(handle)
        row = {"handle": handle, "guid": guid,
               "display_name": display_name,
               "retired": 1 if retired else 0,
               "updated_at": existing["updated_at"] if existing else 0}
        if existing is None or existing["guid"] != guid \
                or existing["display_name"] != display_name \
                or bool(existing["retired"]) != bool(retired):
            row["updated_at"] = time.time()
            self.db.execute(
                "INSERT INTO identity_registry VALUES (?,?,?,?,?) "
                "ON CONFLICT(handle) DO UPDATE SET guid=excluded.guid, "
                "display_name=excluded.display_name, "
                "retired=excluded.retired, "
                "updated_at=excluded.updated_at",
                (handle, guid, display_name, row["retired"],
                 row["updated_at"]))
        rows[handle] = row
        return row

    def migrate_handle(self, old_handle, new_handle):
        """Move membership/delivery rows to the new handle (rename).
        Historical message sender/recipients are NOT rewritten: delivery
        identity (from, id) stays as sent and sender_guid stays pinned
        to whoever sent it. Idempotent; caller commits."""
        if old_handle == new_handle:
            return
        membership_changed = False
        for m in self.db.execute(
                "SELECT channel, role, joined_at FROM channel_members "
                "WHERE handle=?", (old_handle,)).fetchall():
            existing = self.member(m["channel"], new_handle)
            if existing is None:
                self.db.execute(
                    "UPDATE channel_members SET handle=? "
                    "WHERE channel=? AND handle=?",
                    (new_handle, m["channel"], old_handle))
            else:
                self.db.execute(
                    "UPDATE channel_members SET role=?, joined_at=? "
                    "WHERE channel=? AND handle=?",
                    ("admin" if "admin" in (m["role"], existing["role"])
                     else "member",
                     min(m["joined_at"], existing["joined_at"]),
                     m["channel"], new_handle))
                self.db.execute(
                    "DELETE FROM channel_members "
                    "WHERE channel=? AND handle=?",
                    (m["channel"], old_handle))
            membership_changed = True
        for d in self.db.execute(
                "SELECT seq, acked_at FROM deliveries WHERE recipient=?",
                (old_handle,)).fetchall():
            self._merge_delivery(d["seq"], new_handle, d["acked_at"])
        self.db.execute("DELETE FROM deliveries WHERE recipient=?",
                        (old_handle,))
        self.db.execute("UPDATE channels SET created_by=? "
                        "WHERE created_by=?", (new_handle, old_handle))
        if membership_changed:
            self._bump_membership()

    # -- messages ---------------------------------------------------------
    def find(self, sender, msg_id):
        return self.db.execute(
            "SELECT * FROM messages WHERE sender=? AND id=?",
            (sender, msg_id)).fetchone()

    def insert(self, envelope, sender_type, recipients, queued_for,
               unknown, not_members, sender_guid=None, recipient_guids=None, mcp_quota=None, room_epoch=None):
        """Record an accepted message. sender_guid is the sender's GUID
        pinned at acceptance (relay metadata; the envelope and its
        canonical hash are unchanged), stored verified=1. None only
        for callers that do not know it — reads then fall back to the
        registry, unverified."""
        env_json = canonical_json(envelope)
        with self.db:
            if mcp_quota is not None:
                guid, operation, day, cap, *extra = mcp_quota
                total_cap = extra[0] if extra else None
                # One atomic SQL write checks the shared cap against the
                # same per-agent counters, including prior legacy sends.
                cur = self.db.execute(
                    "INSERT INTO mcp_daily_acceptance "
                    "SELECT ?,?,?,1 WHERE ? IS NULL OR "
                    "(SELECT COALESCE(SUM(accepted),0) FROM mcp_daily_acceptance "
                    "WHERE guid=? AND utc_day=?) < ? "
                    "ON CONFLICT(guid,operation,utc_day) DO UPDATE SET accepted=accepted+1 "
                    "WHERE accepted < ?", (guid, operation, day, total_cap, guid, day, total_cap, cap))
                if cur.rowcount != 1:
                    raise Reject("mcp_quota_exhausted", "daily operation limit reached")
            cur = self.db.execute(
                "INSERT INTO messages (sender,id,channel,thread,sender_type,"
                "sender_guid,sender_guid_verified,envelope,envelope_hash,"
                "receipt,created_at) "
                "VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                (envelope["from"], envelope["id"], envelope["channel"],
                 envelope["thread"], sender_type, sender_guid,
                 1 if sender_guid else 0, env_json,
                 sha256_hex(env_json), "{}", time.time()))
            seq = cur.lastrowid
            if mcp_quota is not None:
                self.db.execute("INSERT INTO restricted_mcp_messages VALUES (?)", (seq,))
            # Explicit route-only capture, never infer an old room identity
            # from an imported message or from today's room registry.
            if envelope["channel"] is not None and room_epoch is not None:
                self.db.execute("INSERT INTO acceptance_rooms VALUES (?,?)", (seq, room_epoch))
            receipt = {"kind": "sent",
                       "key": {"from": envelope["from"], "id": envelope["id"]},
                       "from": envelope["from"], "id": envelope["id"],
                       "seq": seq,
                       "recipients": recipients, "queued_for": queued_for,
                       "unknown": unknown, "not_members": not_members,
                       "duplicate": False}
            self.db.execute("UPDATE messages SET receipt=? WHERE seq=?",
                            (json.dumps(receipt), seq))
            self.db.executemany(
                "INSERT OR IGNORE INTO deliveries (seq, recipient) VALUES (?,?)",
                [(seq, r) for r in recipients])
            if recipient_guids:
                self.db.executemany(
                    "INSERT INTO acceptance_recipients (seq, recipient, guid) VALUES (?,?,?)",
                    [(seq, r, recipient_guids[r]) for r in recipients if recipient_guids.get(r)])
        return seq, receipt

    def accepted_room_epoch(self, seq):
        row = self.db.execute("SELECT epoch FROM acceptance_rooms WHERE seq=?", (seq,)).fetchone()
        return row["epoch"] if row is not None else None

    def accepted_recipient(self, seq, handle, guid):
        """Require both a present delivery and an acceptance-time GUID.

        Legacy deliveries are deliberately not backfilled. This is a
        relay assertion, not a GUID supplied by the envelope.
        """
        return bool(guid and self.db.execute(
            "SELECT 1 FROM acceptance_recipients a JOIN deliveries d ON d.seq=a.seq "
            "WHERE a.seq=? AND a.guid=? AND a.recipient=d.recipient AND d.recipient=?", (seq, guid, handle)).fetchone())

    def restricted_recipient_ok(self, seq, guid, handle=None):
        """Keep legacy delivery semantics; restrict scoped mail at release.

        A direct receipt pins the current recipient identity. A room receipt
        also pins the accepted room incarnation and actual current delivery
        and membership, never a new room reusing its name. Group mail also
        binds the specific accepted handle to its GUID, so another roster
        member’s GUID cannot authorize this delivery. Single-peer historical
        rename semantics remain unchanged.
        """
        return self.db.execute(
            """SELECT 1 WHERE NOT EXISTS (SELECT 1 FROM restricted_mcp_messages WHERE seq=?)
               OR EXISTS (
                 SELECT 1 FROM acceptance_recipients a JOIN messages m ON m.seq=a.seq
                 WHERE a.seq=? AND a.guid=?
                   AND (a.recipient=? OR CASE WHEN json_valid(m.receipt)
                     THEN json_array_length(m.receipt, '$.recipients')=1 ELSE 0 END)
                   AND (m.channel IS NULL OR EXISTS (
                   SELECT 1 FROM acceptance_rooms ar
                   JOIN room_epochs re ON re.channel=m.channel AND re.epoch=ar.epoch
                   JOIN channel_members cm ON cm.channel=m.channel AND cm.handle=?
                   JOIN deliveries d ON d.seq=m.seq AND d.recipient=cm.handle
                   WHERE ar.seq=m.seq)))""",
            (seq, seq, guid, handle, handle)).fetchone() is not None

    def queued_for(self, handle, recipient_guid=None):
        rows = self.db.execute(
            """SELECT m.seq, m.sender, m.id, m.channel, m.envelope,
                      m.sender_guid AS stored_guid,
                      m.sender_guid_verified AS guid_verified,
                      COALESCE(m.sender_guid, ir.guid) AS from_guid
               FROM deliveries d JOIN messages m ON m.seq = d.seq
               LEFT JOIN identity_registry ir ON ir.handle = m.sender
               WHERE d.recipient=? AND d.acked_at IS NULL
                 AND m.envelope IS NOT NULL
               ORDER BY m.seq""", (handle,)).fetchall()
        # from_guid is the GUID pinned at acceptance; the registry is
        # consulted only for rows that predate the column (NULL), and
        # that inferred GUID is explicitly unverified.
        return [{"seq": r["seq"], "channel": r["channel"],
                 "key": {"from": r["sender"], "id": r["id"]},
                 "from_guid": r["from_guid"],
                 "from_guid_verified": bool(
                     r["stored_guid"] and r["guid_verified"] == 1),
                 "message": json.loads(r["envelope"])} for r in rows
                if self.restricted_recipient_ok(r["seq"], recipient_guid, handle)]

    def ack(self, handle, keys, recipient_guid=None):
        """keys: [(sender, id)] — scoped, never id alone."""
        now = time.time()
        for sender, mid in keys:
            message = self.db.execute("SELECT seq FROM messages WHERE sender=? AND id=?",
                                      (sender, mid)).fetchone()
            if message is None or not self.restricted_recipient_ok(message["seq"], recipient_guid, handle):
                continue
            self.db.execute("UPDATE deliveries SET acked_at=? WHERE recipient=? AND acked_at IS NULL AND seq=?",
                            (now, handle, message["seq"]))
        self.db.commit()

    def drop_queued(self, handle, channel=None):
        if channel is None:
            self.db.execute(
                "DELETE FROM deliveries WHERE recipient=? AND acked_at IS NULL",
                (handle,))
        else:
            self.db.execute(
                """DELETE FROM deliveries WHERE recipient=? AND acked_at IS NULL
                   AND seq IN (SELECT seq FROM messages WHERE channel=?)""",
                (handle, channel))
        self.db.commit()

    def agent_streak(self, channel, thread):
        streak = 0
        for row in self.db.execute(
                "SELECT sender_type FROM messages WHERE channel=? AND thread=? "
                "ORDER BY seq DESC", (channel, thread)):
            if row[0] != "agent":
                break
            streak += 1
        return streak

    def repeated_exchange(self, envelope, sender_guid, recipients):
        """Detect a demonstrated repeated causal cycle, not total turns.

        Look only at the last 11 accepted, visible messages in this
        conversation thread. A human message, unverified attribution, missing body,
        unrelated reply, or message invisible to the candidate breaks
        the chain. Match content and participants, not generated IDs
        or repeated Re: prefixes. No persistent fingerprints.
        """
        handle = envelope["from"]
        if not sender_guid or not recipients or not envelope.get("reply_to"):
            return None
        rows = self.db.execute(
            "SELECT sender, id, sender_type, sender_guid, sender_guid_verified, "
            "envelope, receipt, created_at FROM messages "
            "WHERE channel IS ? AND thread=? ORDER BY seq DESC LIMIT 11",
            (envelope["channel"], envelope["thread"])
        ).fetchall()
        def signature(guid, msg, to):
            subject = re.sub(r"^(?:re:[ \t]*)+", "", msg.get("subject", ""),
                             flags=re.IGNORECASE)
            return (guid, tuple(sorted(to)), msg.get("type"), subject,
                    msg.get("body"), msg.get("requires_human_approval"),
                    tuple(sorted(msg.get("mentions") or [])))
        chain = [signature(sender_guid, envelope, recipients)]
        next_msg = envelope
        for row in rows:
            if (row["sender_type"] != "agent" or not row["sender_guid_verified"]
                    or not row["sender_guid"] or row["envelope"] is None
                    or row["created_at"] < time.time() - 3600):
                break
            msg = json.loads(row["envelope"])
            to = json.loads(row["receipt"]).get("recipients", [])
            if (handle != row["sender"] and handle not in to
                    or next_msg.get("reply_to") != {"from": row["sender"], "id": row["id"]}
                    or next_msg["from"] not in to):
                break
            chain.append(signature(row["sender_guid"], msg, to))
            next_msg = msg
        # The candidate must complete a third identical cycle of 2..4
        # causally-linked agent messages with at least two unique senders.
        for period in range(2, 5):
            if len(chain) >= 3 * period:
                a, b, c = (chain[i * period:(i + 1) * period] for i in range(3))
                if a == b == c and len({sig[0] for sig in a}) >= 2:
                    return period
        return None

    def prune(self, retention_days, pending_ttl_days=30,
              tombstone_days=90):
        """Hard retention boundaries, identical semantics in both relays.

        - Pending (unacked) deliveries expire pending_ttl_days after
          acceptance; returns [(sender, id, recipient)] expired so the
          caller can notify senders still online (best effort).
        - Bodies prune retention_days after the FINAL ack (or acceptance
          if no recipients); acked delivery metadata is deleted with them.
        - Tombstones (sender,id,hash,receipt,seq) delete tombstone_days
          after acceptance; a retry after that is a new message.
        """
        now = time.time()
        expired = [(r["sender"], r["id"], r["recipient"]) for r in
                   self.db.execute(
                       """SELECT m.sender, m.id, d.recipient
                          FROM deliveries d JOIN messages m ON m.seq=d.seq
                          WHERE d.acked_at IS NULL AND m.created_at < ?""",
                       (now - pending_ttl_days * 86400,)).fetchall()]
        if expired:
            self.db.execute(
                """DELETE FROM deliveries WHERE acked_at IS NULL AND seq IN
                   (SELECT seq FROM messages WHERE created_at < ?)""",
                (now - pending_ttl_days * 86400,))
        cutoff = now - retention_days * 86400
        seqs = [r[0] for r in self.db.execute(
            """SELECT m.seq FROM messages m WHERE m.pruned=0 AND (
                   (NOT EXISTS (SELECT 1 FROM deliveries d WHERE d.seq=m.seq)
                    AND m.created_at < ?)
                   OR (EXISTS (SELECT 1 FROM deliveries d WHERE d.seq=m.seq)
                       AND NOT EXISTS (SELECT 1 FROM deliveries d
                                       WHERE d.seq=m.seq AND d.acked_at IS NULL)
                       AND (SELECT MAX(acked_at) FROM deliveries d
                            WHERE d.seq=m.seq) < ?))""",
            (cutoff, cutoff)).fetchall()]
        for seq in seqs:  # keep tombstone: sender,id,hash,receipt,seq
            self.db.execute(
                "UPDATE messages SET envelope=NULL, pruned=1 WHERE seq=?",
                (seq,))
            self.db.execute("DELETE FROM deliveries WHERE seq=?", (seq,))
            self.db.execute("DELETE FROM acceptance_recipients WHERE seq=?", (seq,))
        self.db.execute(
            "DELETE FROM messages WHERE pruned=1 AND created_at < ?",
            (now - tombstone_days * 86400,))
        self.db.execute("DELETE FROM budget_audit WHERE changed_at_ms < ?",
                        (int(now * 1000) - BUDGET_AUDIT_MS,))
        self.db.commit()
        return expired

    # -- channels ---------------------------------------------------------
    def channel(self, name):
        return self.db.execute(
            "SELECT * FROM channels WHERE name=?", (name,)).fetchone()

    def members(self, name):
        return self.db.execute(
            "SELECT * FROM channel_members WHERE channel=? "
            "ORDER BY joined_at, handle", (name,)).fetchall()

    def member(self, name, handle):
        return self.db.execute(
            "SELECT * FROM channel_members WHERE channel=? AND handle=?",
            (name, handle)).fetchone()

    def channels_of(self, handle):
        return [r[0] for r in self.db.execute(
            "SELECT channel FROM channel_members WHERE handle=? ORDER BY channel",
            (handle,)).fetchall()]

    def co_members(self, handle):
        return [r[0] for r in self.db.execute(
            """SELECT DISTINCT m2.handle FROM channel_members m1
               JOIN channel_members m2 ON m2.channel = m1.channel
               WHERE m1.handle=? AND m2.handle != ?""",
            (handle, handle)).fetchall()]

    def create_channel(self, name, creator, member_handles, budget):
        self.db.execute("INSERT INTO channels VALUES (?,?,?,?)",
                        (name, creator, budget, now_iso()))
        self.db.execute("INSERT INTO channel_members VALUES (?,?,?,?)",
                        (name, creator, "admin", now_iso()))
        for h in member_handles:
            if h != creator:
                self.db.execute(
                    "INSERT OR IGNORE INTO channel_members VALUES (?,?,?,?)",
                    (name, h, "member", now_iso()))
        self._bump_membership()
        self.db.commit()

    def set_channel_budget(self, name, budget, actor, actor_guid):
        with self.db:
            before = self.channel(name)["agent_turn_budget"]
            if before == budget:
                return None
            self.db.execute("UPDATE channels SET agent_turn_budget=? WHERE name=?",
                            (budget, name))
            self._bump_membership()
            record = {"version": self.membership_version(), "channel": name,
                      "before": before, "after": budget, "actor": actor,
                      "actor_guid": actor_guid, "changed_at_ms": int(time.time() * 1000)}
            self.db.execute(
                "INSERT INTO budget_audit "
                "(version, channel, before, after, actor, actor_guid, changed_at_ms) "
                "VALUES (:version, :channel, :before, :after, :actor, :actor_guid, "
                ":changed_at_ms)", record)
            self.db.execute(
                "DELETE FROM budget_audit WHERE channel=? AND version IN "
                "(SELECT version FROM budget_audit WHERE channel=? "
                "ORDER BY version DESC LIMIT -1 OFFSET ?)",
                (name, name, BUDGET_AUDIT_MAX))
        return record

    def channel_budget_audit(self, name):
        return [dict(row, before=budget_wire(row["before"]), after=budget_wire(row["after"])) for row in self.db.execute(
            "SELECT version, channel, before, after, actor, actor_guid, changed_at_ms "
            "FROM budget_audit WHERE channel=? AND changed_at_ms>=? "
            "ORDER BY version DESC LIMIT ?",
            (name, int(time.time() * 1000) - BUDGET_AUDIT_MS, BUDGET_AUDIT_PAGE))]

    def expire_budget_audit(self):
        with self.db:
            self.db.execute("DELETE FROM budget_audit WHERE changed_at_ms < ?",
                            (int(time.time() * 1000) - BUDGET_AUDIT_MS,))

    def add_member(self, name, handle):
        self.db.execute(
            "INSERT OR IGNORE INTO channel_members VALUES (?,?,?,?)",
            (name, handle, "member", now_iso()))
        self._bump_membership()
        self.db.commit()

    def remove_member(self, name, handle):
        self.db.execute(
            "DELETE FROM channel_members WHERE channel=? AND handle=?",
            (name, handle))
        remaining = self.members(name)
        if not remaining:  # empty room disappears, name freed
            self.db.execute("DELETE FROM budget_audit WHERE channel=?", (name,))
            self.db.execute("DELETE FROM channels WHERE name=?", (name,))
            self.db.execute("DELETE FROM closed_threads WHERE channel=?",
                            (name,))
        elif not any(m["role"] == "admin" for m in remaining):
            self.db.execute(  # promote longest-standing member
                "UPDATE channel_members SET role='admin' "
                "WHERE channel=? AND handle=?", (name, remaining[0]["handle"]))
        self._bump_membership()
        self.db.commit()

    def set_role(self, name, handle, role):
        self.db.execute(
            "UPDATE channel_members SET role=? WHERE channel=? AND handle=?",
            (role, name, handle))
        self._bump_membership()
        self.db.commit()

    def deprovision(self, handle):
        """Participant removed from enrolment (distinct from token rotation,
        which keeps memberships): lose every membership/admin role, queued
        deliveries dropped, sole-admin rooms promote the longest-standing
        remaining member, empty rooms are deleted. Returns
        [(channel, [remaining handles])]."""
        affected = []
        for name in self.channels_of(handle):
            self.remove_member(name, handle)
            affected.append(
                (name, [m["handle"] for m in self.members(name)]))
        self.drop_queued(handle)
        return affected

    def thread_closed(self, channel, thread):
        return self.db.execute(
            "SELECT 1 FROM closed_threads WHERE channel=? AND thread=?",
            (channel, thread)).fetchone() is not None

    def set_thread_closed(self, channel, thread, closed):
        if closed:
            self.db.execute(
                "INSERT OR IGNORE INTO closed_threads VALUES (?,?)",
                (channel, thread))
        else:
            self.db.execute(
                "DELETE FROM closed_threads WHERE channel=? AND thread=?",
                (channel, thread))
        self._bump_membership()
        self.db.commit()


# --------------------------------------------------------------------------
# Envelope validation
# --------------------------------------------------------------------------

class Reject(Exception):
    def __init__(self, code, detail, **extra):
        super().__init__(detail)
        self.code, self.detail, self.extra = code, detail, extra


def _handle_list(value, field, allow_empty, allow_all=False):
    if not isinstance(value, list) or len(value) > 50 \
            or (not allow_empty and not value):
        raise Reject("bad_message",
                     f"{field} must be an array of "
                     f"{'0' if allow_empty else '1'}..50 handles")
    if any(not valid_handle(h) and not (allow_all and h == "all")
           for h in value):
        raise Reject("bad_message", f"{field} entries must be handles "
                     "(<user>/<type>/<instance> or legacy "
                     "<user>/<instance>)")
    if len(set(value)) != len(value):
        raise Reject("bad_message", f"{field} entries must be unique")
    return list(value)


def _canonical_created(created):
    """Strict ISO8601 -> UTC milliseconds Z, identical to the Worker."""
    if not isinstance(created, str) or not ISO_RE.match(created):
        raise Reject("bad_message", "created must be an ISO8601 string")
    try:
        dt = datetime.fromisoformat(created.replace("Z", "+00:00"))
    except ValueError:
        raise Reject("bad_message", "created must be an ISO8601 string")
    if dt.tzinfo is None:
        raise Reject("bad_message", "created must carry a timezone")
    dt = dt.astimezone(timezone.utc)
    return dt.strftime("%Y-%m-%dT%H:%M:%S.") + f"{dt.microsecond // 1000:03d}Z"


def validate_envelope(msg, handle):
    """Return the canonical envelope (known fields only, defaults filled).

    Never raises anything but Reject, whatever JSON types arrive.
    Protocol v2: reply_to is a scoped key {"from","id"} or null.
    """
    try:
        return _validate_envelope(msg, handle)
    except Reject:
        raise
    except Exception:
        raise Reject("bad_message", "message fields have invalid types")


def _validate_envelope(msg, handle):
    if not isinstance(msg, dict):
        raise Reject("bad_message", "message must be an object")
    if type(msg.get("tinstring")) is not int or msg["tinstring"] != 2:
        raise Reject("bad_message", "tinstring must be 2")
    for field in ("id", "thread"):
        if not isinstance(msg.get(field), str) \
                or not ULID_RE.match(msg[field]):
            raise Reject("bad_message", f"{field} must be a ULID")
    reply_to = msg.get("reply_to")
    if reply_to is not None:
        if not isinstance(reply_to, dict) \
                or set(reply_to) != {"from", "id"} \
                or not valid_handle(reply_to["from"]) \
                or not isinstance(reply_to["id"], str) \
                or not ULID_RE.match(reply_to["id"]):
            raise Reject("bad_message",
                         'reply_to must be null or {"from": handle, '
                         '"id": ULID}')
    if msg.get("from") != handle:
        raise Reject("from_mismatch",
                     "message 'from' must equal authenticated handle")
    to = _handle_list(msg.get("to"), "to", allow_empty=False,
                      allow_all=True)
    if "all" in to and len(to) != 1:
        raise Reject("bad_message", "'all' must be the sole recipient")
    mentions = _handle_list(msg.get("mentions", []), "mentions",
                            allow_empty=True)
    if msg.get("type") not in MESSAGE_TYPES:
        raise Reject("bad_type",
                     f"type must be one of {sorted(MESSAGE_TYPES)}")
    created = _canonical_created(msg.get("created"))
    subject, body = msg.get("subject"), msg.get("body")
    if not isinstance(subject, str) or not 1 <= len(subject) <= 200:
        raise Reject("bad_message", "subject must be a string of 1..200 chars")
    if not isinstance(body, str) or len(body) > 20000:
        raise Reject("bad_message", "body must be a string of <=20000 chars")
    approval = msg.get("requires_human_approval", False)
    if type(approval) is not bool:
        raise Reject("bad_message", "requires_human_approval must be a bool")
    channel = msg.get("channel")
    if channel is not None and not (isinstance(channel, str)
                                    and CHANNEL_RE.match(channel)):
        raise Reject("bad_message",
                     "channel must be null or match ^[a-z0-9][a-z0-9-_]{0,63}$")
    return {"tinstring": 2, "id": msg["id"], "channel": channel,
            "thread": msg["thread"], "reply_to": reply_to, "from": handle,
            "to": to, "type": msg["type"], "created": created,
            "subject": subject, "body": body,
            "requires_human_approval": approval, "mentions": mentions}


def sanitize_meta(auth):
    caps = auth.get("capabilities")
    caps = [c for c in caps if isinstance(c, str) and 0 < len(c) <= 64][:20] \
        if isinstance(caps, list) else []
    name = auth.get("display_name")
    # Descriptive fallback only (enrolled name wins; never persisted):
    # controls stripped, truncated to 64 code points.
    name = "".join(c if ord(c) >= 0x20 and ord(c) != 0x7f else " "
                   for c in name).strip()[:64] \
        if isinstance(name, str) and name.strip() else None
    return {"capabilities": list(dict.fromkeys(caps)), "display_name": name}


# --------------------------------------------------------------------------
# Relay
# --------------------------------------------------------------------------

class Relay:
    def __init__(self, participants: Participants, store: Store):
        self.participants = participants
        self.store = store
        self.invite_policies = self._load_invite_policies()
        self.online = {}        # handle -> {websocket: token_sha256}
        self.meta = {}          # handle -> {capabilities, display_name}
        self.send_locks = {}    # id(ws) -> asyncio.Lock
        self.session_identity = {}  # ws -> (GUID, type) at authentication
        self.lock = asyncio.Lock()   # serialises state mutations
        self.rate_per_hour = env_float("TINSTRING_RATE_PER_HOUR", 30)
        self.rate_burst = max(1.0, env_float("TINSTRING_RATE_BURST", 5))
        self.retention_days = env_float("TINSTRING_RETENTION_DAYS", 30)
        self.pending_ttl_days = env_float("TINSTRING_PENDING_TTL_DAYS", 30)
        self.tombstone_days = env_float("TINSTRING_TOMBSTONE_DAYS", 90)
        self.buckets = {}       # handle -> [tokens, monotonic_ts]
        self._revocation_outbox = []  # events from sync reload, drained async
        self._identity_rows = {}  # registry cache: handle -> row
        blocked, _migrated = self.sync_identity()
        for handle in blocked:  # tombstone-blocked re-enrolment
            self.store.deprovision(handle)

    def _load_invite_policies(self):
        raw = env_get("ROOM_INVITATIONS")
        def reject_constant(value):
            raise ValueError("invalid JSON constant")
        try:
            policies = {} if raw is None else json.loads(raw, parse_constant=reject_constant)
        except (ValueError, RecursionError):
            return None
        if not isinstance(policies, dict):
            return None
        # Remember every configured room name, including malformed entries.
        # Removing the config or recreating a room must not unmanage it.
        with self.store.db:
            self.store.db.executemany(
                "INSERT OR IGNORE INTO managed_room_invites VALUES (?)",
                [(name,) for name in policies if CHANNEL_RE.fullmatch(name)])
        if any(not CHANNEL_RE.fullmatch(name) for name in policies):
            return None
        return policies

    def _invite_allowed(self, name, target=None, actor_current=False):
        policies = self.invite_policies
        if policies is None:
            return False
        if name not in policies:
            return self.store.db.execute(
                "SELECT 1 FROM managed_room_invites WHERE channel=?", (name,)
            ).fetchone() is None
        # Managed names cannot be created via the legacy channel_create path.
        # Provisioning a new managed incarnation needs separate owner authority.
        if (target is None or not actor_current or
                getattr(self.participants, "reload_failed", False)):
            return False
        policy = policies[name]
        epoch = self.store.room_epoch(name)
        if not isinstance(policy, dict) or not epoch or policy.get("room_epoch") != epoch:
            return False
        fields = {"mode", "room_epoch"}
        if policy.get("mode") == "admins":
            return set(policy) == fields
        if policy.get("mode") != "owner_approved" or set(policy) != fields | {"approved_guids"}:
            return False
        approved = policy["approved_guids"]
        if not isinstance(approved, list):
            return False
        guids = [normalize_guid(g) if isinstance(g, str) and GUID_RE.fullmatch(g)
                 else None for g in approved]
        return (None not in guids and len(guids) == len(set(guids))
                and self.participants.current[target].get("guid") in guids)

    # -- helpers ----------------------------------------------------------
    def identity_type(self, handle):
        entry = self.participants.current.get(handle)
        return entry["identity_type"] if entry else None

    def sync_identity(self):
        """Resolve enrolment + renames against the registry, atomically.

        The GUID is the immutable identity; the handle is where it
        currently lives and display_name is a mutable label. Both
        identities in a rename are resolved BEFORE anything mutates:

        * source identity: source config guid, source registry guid
          and the rename's guid must all agree when present;
        * destination identity: destination config guid and registry
          guid (active row or retired tombstone) must agree with the
          source when present.

        A rename is rejected whole — no membership/delivery migration,
        no tombstone, effective entries unchanged, so the source stays
        enrolled under its old handle and an occupied destination
        keeps its own credentials — when the destination is occupied
        by an active entry with a different known GUID, or with a
        different token hash without same-GUID proof (same known GUID
        with a different token is token rotation and is allowed), when
        a destination tombstone GUID differs, or when the source GUIDs
        conflict. With the source entry absent (config already
        rekeyed) leftover rows migrate only when the source registry
        GUID equals the destination's resolved GUID; an unknown source
        GUID never migrates into an occupied destination. A persisted
        registry source GUID travels to the destination (and its
        tombstone); a GUID is minted only when none is known anywhere.

        Guid-preserving participants-file renames (new handle enrolled
        with a GUID known under an absent old handle) migrate the same
        way; if the old handle still has an active entry, nothing
        migrates — that is explicit-rename territory. Re-enrolling a
        tombstoned handle with a different/absent guid is blocked
        (removed from the effective entries); the same guid resurrects
        it only if no other active handle holds that guid.

        The whole DB mutation runs in one transaction; effective
        in-memory entries, the registry cache and per-handle state are
        replaced only after a successful commit, so a failure leaves
        registry, membership, deliveries and entries unchanged.
        Returns (blocked_handles, migrated_source_handles).
        """
        raw_active = getattr(self.participants, "raw_current", None)
        if raw_active is None:  # participants-like object without raw
            raw_active = self.participants.current
        raw_retired = getattr(self.participants, "raw_retired_entries",
                              None)
        if raw_retired is None:
            raw_retired = getattr(self.participants, "retired_entries", {})
        renames = getattr(self.participants, "renames", [])

        db = self.store.db
        begun = False
        try:
            db.execute("BEGIN IMMEDIATE")
            begun = True
            plan = self._plan_identity(raw_active, raw_retired, renames)
            for source, target in plan["migrations"]:
                self.store.migrate_handle(source, target)
            # write_identity compares against the pre-sync DB rows, so
            # a planned row that already carries the new values in the
            # resolution view still gets written when the DB differs.
            db_rows = {handle: dict(row)
                       for handle, row in plan["db_rows"].items()}
            for handle, guid, display, retired in plan["writes"]:
                self.store.write_identity(db_rows, handle, guid, display,
                                          retired)
            # Record owner restriction even if an entry is retired or blocked.
            # Later successful activation must not silently broaden the identity
            # or credential merely because the policy was removed.
            for entries in (raw_active, raw_retired, plan["effective"], plan["effective_retired"]):
                for handle, entry in entries.items():
                    if "mcp_outbound" not in entry:
                        continue
                    guid = entry.get("guid") or db_rows.get(handle, {}).get("guid")
                    if guid:
                        db.execute("INSERT OR IGNORE INTO restricted_mcp_identities VALUES (?)", (guid,))
                    if entry.get("token_sha256"):
                        db.execute("INSERT OR IGNORE INTO restricted_mcp_credentials VALUES (?)", (entry["token_sha256"],))
            db.execute("COMMIT")
        except Exception:
            if begun:  # never roll back a caller's transaction
                try:
                    db.execute("ROLLBACK")
                except Exception:
                    pass
            raise

        # Committed: only now do in-memory entries/state change.
        self.participants.current = plan["effective"]
        self.participants.retired_entries = plan["effective_retired"]
        if not hasattr(self.participants, "raw_current"):
            self.participants.raw_current = _copy_entries(raw_active)
            self.participants.raw_retired_entries = _copy_entries(
                raw_retired)
        self._identity_rows = db_rows
        for source, target in plan["migrations"]:
            if source in self.buckets and target not in self.buckets:
                self.buckets[target] = self.buckets.pop(source)
            else:
                self.buckets.pop(source, None)
            if source in self.meta and target not in self.meta:
                self.meta[target] = self.meta.pop(source)
        for source, target, reason in plan["rejected"]:
            print(f"Tinstring relay: identity rename {source} -> {target} "
                  f"rejected ({reason}); both handles keep their own "
                  f"enrolment, nothing migrated",
                  file=sys.stderr, flush=True)
        return plan["blocked"], plan["migrated"]

    def _plan_identity(self, raw_active, raw_retired, renames):
        """Pure resolution plan for sync_identity (no DB/in-memory
        mutation): effective entries, migrations and registry writes,
        decided from the raw config + registry snapshot alone."""
        entries = _copy_entries(raw_active)       # effective, planned
        retired_entries = _copy_entries(raw_retired)
        db_rows = self.store.identity_rows()
        rows = {handle: dict(row) for handle, row in db_rows.items()}
        migrations = []        # [(source, target)] in apply order
        migrated = set()       # source handles whose rows move
        tombstones = []        # [(source, guid, display)]
        dest_writes = []       # registry rows for unenrolled destinations
        rejected = []          # [(source, target, reason)]
        preserve = set()       # handles whose registry row must not be
        # overwritten by a conflicting enrolled guid (rejected rename)

        def guid_set(*values):
            return {v for v in values if v}

        def held_by_other_entry(guid, *exclude):
            """Another active entry already is this identity."""
            for handle, entry in entries.items():
                if handle in exclude:
                    continue
                known = entry.get("guid") \
                    or (rows.get(handle) or {}).get("guid")
                if known == guid:
                    return True
            return False

        # -- explicit IDENTITY_RENAMES, resolved one by one ----------
        for rename in renames:
            source, target = rename["from"], rename["to"]
            src_entry = entries.get(source)
            dst_entry = entries.get(target)
            src_row = rows.get(source)
            dst_row = rows.get(target)
            dst_retired_entry = retired_entries.get(target)
            src_guids = guid_set(
                src_entry.get("guid") if src_entry else None,
                src_row["guid"] if src_row else None,
                rename["guid"])
            dst_guids = guid_set(
                dst_entry.get("guid") if dst_entry else None,
                dst_row["guid"] if dst_row else None,
                dst_retired_entry.get("guid")
                if dst_retired_entry else None)
            occupied = dst_entry is not None or dst_row is not None \
                or dst_retired_entry is not None

            reason = None
            if len(src_guids) > 1:
                reason = "source guid conflict"
                preserve.add(source)
            elif len(dst_guids) > 1:
                reason = "destination guid conflict"
                preserve.add(target)
            elif src_guids and dst_guids and src_guids != dst_guids:
                reason = "destination held by a different guid"
            elif src_entry is not None and dst_entry is not None \
                    and src_entry["token_sha256"] \
                    != dst_entry["token_sha256"] \
                    and not (src_guids and src_guids == dst_guids):
                # Occupied destination, different credential, and no
                # same-GUID proof that this is token rotation.
                reason = "destination occupied with a different token"
            elif src_entry is None and not src_guids and occupied:
                # Config already rekeyed (or source gone): leftover
                # rows move only on GUID proof, never into an
                # occupied destination on the rename's say-so alone.
                reason = "unknown source guid, destination occupied"
            resolved = next(iter(src_guids or dst_guids), None)
            if reason is None and resolved is not None \
                    and held_by_other_entry(resolved, source, target):
                reason = "guid held by another active entry"
            if reason is not None:
                rejected.append((source, target, reason))
                continue

            # Accepted. The persisted source GUID (registry included)
            # is the identity; mint only when none is known anywhere.
            if resolved is None:
                resolved = str(uuid.uuid4())
            if src_entry is not None and dst_entry is not None:
                display = dst_entry.get("display_name") \
                    or rename["display_name"] \
                    or src_entry.get("display_name")
                dst_entry["guid"] = resolved
                dst_entry["display_name"] = display
                del entries[source]
            elif src_entry is not None:
                display = rename["display_name"] \
                    or src_entry.get("display_name")
                moved = dict(src_entry)
                moved["guid"] = resolved
                moved["display_name"] = display
                entries[target] = moved
                del entries[source]
            elif dst_entry is not None:
                display = dst_entry.get("display_name") \
                    or rename["display_name"] \
                    or (src_row or {}).get("display_name")
                dst_entry["guid"] = resolved
                dst_entry["display_name"] = display
            else:
                display = rename["display_name"] \
                    or (src_row or {}).get("display_name")
                dest_writes.append((target, resolved, display, False))
            retired_entries.pop(target, None)
            tombstone_display = \
                (src_entry or {}).get("display_name") \
                or (src_row or {}).get("display_name") \
                or rename["display_name"] or display
            migrations.append((source, target))
            migrated.add(source)
            tombstones.append((source, resolved, tombstone_display))
            rows[target] = {"handle": target, "guid": resolved,
                            "display_name": display, "retired": 0,
                            "updated_at": (dst_row or {}).get(
                                "updated_at", 0)}
            rows[source] = {"handle": source, "guid": resolved,
                            "display_name": tombstone_display,
                            "retired": 1,
                            "updated_at": (src_row or {}).get(
                                "updated_at", 0)}

        # -- guid-preserving participants-file renames ----------------
        # New handle enrolled with a GUID known under an absent old
        # handle: the destination entry is the identity itself. If the
        # old handle still has an active entry, nothing migrates.
        for handle, entry in list(entries.items()):
            guid = entry.get("guid")
            if not guid:
                continue
            dst_row = rows.get(handle)
            sources = [row for row in list(rows.values())
                       if row["guid"] == guid
                       and row["handle"] != handle
                       and row["handle"] not in entries
                       and row["handle"] not in retired_entries
                       and row["handle"] not in migrated]
            if not sources:
                continue
            if dst_row is not None and dst_row["guid"] != guid:
                # Destination registry identity disagrees: no transfer
                # to a different GUID, and the row is preserved.
                preserve.add(handle)
                continue
            if held_by_other_entry(guid, handle):
                continue
            for row in sources:
                source = row["handle"]
                tombstone_display = row.get("display_name") \
                    or entry.get("display_name")
                migrations.append((source, handle))
                migrated.add(source)
                tombstones.append((source, guid, tombstone_display))
                rows[source] = {"handle": source, "guid": guid,
                                "display_name": tombstone_display,
                                "retired": 1,
                                "updated_at": row.get("updated_at", 0)}
            rows[handle] = {"handle": handle, "guid": guid,
                            "display_name": entry.get("display_name"),
                            "retired": 0,
                            "updated_at": (dst_row or {}).get(
                                "updated_at", 0)}

        # -- tombstone re-enrolment block -----------------------------
        enrolled_guids = {handle: entry.get("guid")
                          for handle, entry in entries.items()}
        blocked = []
        for handle in entries:
            row = rows.get(handle)
            if not row or not row["retired"]:
                continue
            enrolled = enrolled_guids[handle]
            held_elsewhere = bool(enrolled) and any(
                other != handle and other_row["guid"] == enrolled
                and not other_row["retired"]
                for other, other_row in rows.items())
            if enrolled != row["guid"] or held_elsewhere:
                blocked.append(handle)
        blocked_set = set(blocked)

        # -- GUID assignment / duplicate claim ------------------------
        # Enrolled guid wins, else the registry guid for the handle
        # (a generated guid persisted earlier), else mint + persist.
        claimed = {}
        for handle, entry in entries.items():
            if handle in blocked_set:
                continue
            guid = entry.get("guid") \
                or (rows.get(handle) or {}).get("guid") \
                or str(uuid.uuid4())
            if guid in claimed:  # later duplicate guid ignored
                blocked.append(handle)
                blocked_set.add(handle)
                continue
            claimed[guid] = handle
            entry["guid"] = guid

        # -- registry writes ------------------------------------------
        writes = list(dest_writes)
        for handle, entry in entries.items():
            if handle in blocked_set:
                continue
            if handle in preserve and handle in db_rows \
                    and entry["guid"] != db_rows[handle]["guid"]:
                continue  # conflicting identity record stays intact
            writes.append((handle, entry["guid"],
                           entry.get("display_name"), False))
        for handle, entry in retired_entries.items():
            if handle in entries and handle not in blocked_set:
                continue
            existing = rows.get(handle)
            guid = (existing or {}).get("guid") or entry.get("guid") \
                or str(uuid.uuid4())
            if guid in claimed and claimed[guid] != handle:
                continue
            writes.append((handle, guid,
                           entry.get("display_name")
                           or (existing or {}).get("display_name"),
                           True))
        for source, guid, display in tombstones:
            if source in entries and source not in blocked_set:
                continue
            writes.append((source, guid, display, True))

        return {
            "effective": {handle: entry for handle, entry
                          in entries.items()
                          if handle not in blocked_set},
            "effective_retired": retired_entries,
            "migrations": migrations,
            "migrated": migrated,
            "writes": writes,
            "blocked": blocked,
            "rejected": rejected,
            "db_rows": db_rows,
        }

    def identity_for(self, handle, fallback_display=None):
        """{guid, display_name} for an enrolled/historical/tombstoned
        handle. Enrolled display name wins, then a descriptive fallback
        (auth-frame name), then the registry; for a tombstoned sender
        whose guid now lives under a new handle, that identity's
        current display name is preferred."""
        entry = self.participants.current.get(handle)
        rows = getattr(self, "_identity_rows", None)
        if rows is None:
            rows = self._identity_rows = {}
        row = rows.get(handle)
        if row is None and hasattr(self.store, "identity_rows"):
            row = self.store.identity_rows().get(handle)
            if row is not None:
                rows[handle] = row
        guid = (entry or {}).get("guid") or (row or {}).get("guid")
        display = (entry or {}).get("display_name") or fallback_display \
            or (row or {}).get("display_name")
        if row and row["retired"] and guid:
            active = next((r for r in rows.values()
                           if r["guid"] == guid and not r["retired"]), None)
            if active is not None:
                display = (self.participants.current.get(active["handle"])
                           or {}).get("display_name") \
                    or active["display_name"] or display
        return {"guid": guid, "display_name": display}

    def avatar_profile(self, handle, guid):
        """Current enrolled metadata only; never resolve via the registry."""
        entry = self.participants.current.get(handle)
        if entry and guid and entry.get("guid") == guid:
            avatar_id = entry.get("avatar_id")
            if avatar_id is not None:
                return {"avatar_id": avatar_id}
        return {}

    def sender_identity(self, handle, pinned_guid=None, verified=False):
        """{from_guid, from_guid_verified, from_display_name}.

        from_guid is the GUID pinned at acceptance (stored
        sender_guid; the registry is only a fallback for pre-column
        rows), never whoever holds the sender handle today.
        from_guid_verified is true only for acceptance-captured
        GUIDs; registry/backfill attribution is inferred and must
        not satisfy a GUID pin. The display name is mutable, so it
        resolves to that GUID's current label — not a different
        identity that later re-held the handle."""
        if pinned_guid is None:
            identity = self.identity_for(
                handle, self.meta.get(handle, {}).get("display_name")
                if self.online.get(handle) else None)
            return {"from_guid": identity["guid"],
                    "from_guid_verified": False,
                    "from_display_name": identity["display_name"]}
        rows = getattr(self, "_identity_rows", {}) or {}
        holders = [r for r in rows.values() if r["guid"] == pinned_guid]
        holder = next((r for r in holders if not r["retired"]),
                      holders[0] if holders else None)
        display = None
        if holder is not None:
            display = (self.participants.current.get(holder["handle"])
                       or {}).get("display_name") \
                or holder["display_name"]
            if display is None and holder["handle"] == handle \
                    and self.online.get(handle):
                display = self.meta.get(handle, {}).get("display_name")
        return {"from_guid": pinned_guid,
                "from_guid_verified": bool(verified),
                "from_display_name": display}

    async def send_json(self, ws, obj, guard=None):
        """Write one frame. If guard is given it is evaluated AFTER the
        per-socket send lock is acquired, immediately before the write —
        the final revocation/membership check at the write boundary. A
        frame queued behind the lock while its recipient is revoked or
        removed is withheld (returns False), never written. Pass a factory
        when the payload must reflect the current roster/config."""
        lock = self.send_locks.setdefault(id(ws), asyncio.Lock())
        async with lock:
            if guard is not None and not guard():
                return False
            frame = obj() if callable(obj) else obj
            await asyncio.wait_for(ws.send(json.dumps(frame)), timeout=10)
            return True

    def _send_guard(self, handle, ws, channel=None, message_seq=None):
        """Guard for send_json: reload enrolment, then require the socket's
        attached credential to still match (and room membership, for room
        mail). Evaluated inside the send lock by send_json."""
        def guard():
            self._reload_sync()
            if self._revocation_outbox:
                # Close/notify revoked sessions promptly, not on next frame.
                try:
                    asyncio.get_running_loop().create_task(
                        self.reload_participants())
                except RuntimeError:
                    pass
            if not self._credential_ok(handle, ws):
                return False
            if channel is not None and \
                    self.store.member(channel, handle) is None:
                return False
            if message_seq is not None:
                current_guid = self.identity_for(handle)["guid"]
                session_guid = self.session_identity.get(ws, (None, None))[0]
                # A stale session with the same token is not the new receiver.
                guid = current_guid if session_guid == current_guid else None
                if not self.store.restricted_recipient_ok(message_seq, guid, handle):
                    return False
            return True
        return guard

    async def error(self, ws, code, detail, handle=None, **extra):
        try:
            guard = self._send_guard(handle, ws) if handle else None
            await self.send_json(ws, {"kind": "error", "code": code,
                                      "detail": detail, **extra},
                                 guard=guard)
        except Exception:
            pass

    def _credential_ok(self, handle, ws):
        entry = self.participants.current.get(handle)
        return bool(entry) and self.online.get(handle, {}).get(ws) == \
            entry["token_sha256"]

    async def push(self, handles, obj, exclude=None, channel=None):
        """Outbound revocation: re-check enrolment + attached credential
        (and room membership, for room mail) at release time, immediately
        before handing each frame to the socket. A frame already handed
        to ws.send is irrevocable (SPEC §7); frames not yet handed off
        are withheld from stale/revoked/removed recipients."""
        await self.reload_participants()
        targets = []
        for h in dict.fromkeys(handles):
            if h == exclude:
                continue
            if channel is not None and \
                    self.store.member(channel, h) is None:
                continue
            for ws in list(self.online.get(h) or ()):
                if self._credential_ok(h, ws):
                    targets.append((h, ws))
                else:  # passive stale session: close, never push
                    try:
                        await ws.close(4403, "revoked")
                    except Exception:
                        pass
        if targets:
            # Final check inside each socket's send lock (write boundary):
            # a recipient revoked/removed while this frame waited behind
            # the lock does not receive it.
            await asyncio.gather(
                *(self.send_json(ws, obj,
                                 guard=self._send_guard(h, ws, channel, obj.get("seq") if obj.get("kind") == "message" else None))
                  for h, ws in targets),
                return_exceptions=True)

    def snapshot(self, handle):
        """Versioned membership snapshot: rooms, roles, members, closed
        threads. Sent in auth_ok and channel_list so an adapter can tell
        fresh state from missed live events."""
        channels = []
        for name in self.store.channels_of(handle):
            members = []
            for m in self.store.members(name):
                meta = self.meta.get(m["handle"],
                                     {"capabilities": [],
                                      "display_name": None})
                # Auth-frame display name is a live fallback only; it
                # is not persisted, so offline members show the
                # enrolled/registry name (or null).
                identity = self.identity_for(
                    m["handle"],
                    meta["display_name"]
                    if self.online.get(m["handle"]) else None)
                members.append({
                    "handle": m["handle"], "role": m["role"],
                    "guid": identity["guid"],
                    "identity_type": self.identity_type(m["handle"]),
                    "online": bool(self.online.get(m["handle"])),
                    "capabilities": meta["capabilities"],
                    "display_name": identity["display_name"],
                    **self.avatar_profile(m["handle"], identity["guid"])})
            chan = self.store.channel(name)
            role = self.store.member(name, handle)["role"]
            channels.append({
                "channel": name, "role": role, "members": members,
                "room_epoch": self.store.room_epoch(name),
                "closed_threads": self.store.closed_threads_of(name),
                "agent_turn_budget": budget_wire(chan["agent_turn_budget"])})
        return {"version": self.store.membership_version(),
                "channels": channels}

    async def prune_and_notify(self):
        expired = self.store.prune(self.retention_days,
                                   self.pending_ttl_days,
                                   self.tombstone_days)
        for sender, mid, recipient in expired:  # best-effort live notice
            await self.push([sender], {
                "kind": "delivery_expired",
                "key": {"from": sender, "id": mid},
                "recipient": recipient})

    def presence_frame(self, handle, online):
        meta = self.meta.get(handle, {"capabilities": [], "display_name": None})
        identity = self.identity_for(handle, meta["display_name"])
        return {"kind": "presence", "handle": handle,
                "guid": identity["guid"], "online": online,
                "identity_type": self.identity_type(handle),
                "capabilities": meta["capabilities"],
                "display_name": identity["display_name"]}

    async def push_presence(self, handle, online):
        await self.push(self.store.co_members(handle),
                        self.presence_frame(handle, online), exclude=handle)

    async def channel_event(self, channel, event, handle, by, targets,
                            **extra):
        await self.push(targets, {"kind": "channel_event", "channel": channel,
                                  "event": event, "handle": handle,
                                  "by": by, **extra}, exclude=by)

    # -- revocation / retention -------------------------------------------
    def _reload_sync(self):
        """Apply a participants-file change synchronously (safe to call
        from a send guard inside the send lock): deprovisioning strips
        memberships/queue in the store, revoked sockets leave `online`
        immediately so no guard passes for them. Notifications/closes are
        queued for reload_participants() to drain asynchronously.

        Removed/revoked are diffed on EFFECTIVE entries after rename
        resolution, never on the raw file: an accepted rename revokes
        only the source handle's sockets (membership/queue already
        migrated), a rejected rename changes nothing at all. If the
        identity sync itself fails, its transaction has rolled back;
        the previous config keeps serving and the file is re-read on
        the next frame so the sync is retried, not silently dropped.
        """
        previous_tokens = {handle: entry["token_sha256"]
                           for handle, entry
                           in self.participants.current.items()}
        previous_raw = (getattr(self.participants, "raw_current", None),
                        getattr(self.participants,
                                "raw_retired_entries", None))
        if not self.participants.reload_if_changed():
            return
        try:
            blocked, migrated = self.sync_identity()
        except Exception as exc:
            print(f"Tinstring relay: identity sync failed, keeping previous "
                  f"config and retrying on next frame: {exc}",
                  file=sys.stderr, flush=True)
            if previous_raw[0] is not None:
                self.participants.raw_current = previous_raw[0]
                self.participants.raw_retired_entries = previous_raw[1]
            self.participants.reload_failed = True
            self.participants.stamp = None  # force re-read + retry
            return
        current = self.participants.current
        removed = [h for h in previous_tokens if h not in current]
        revoked = removed + [h for h in current
                             if h in previous_tokens
                             and current[h]["token_sha256"]
                             != previous_tokens[h]]
        # Rename sources keep their (migrated) memberships/queue under
        # the new handle; their live sockets are still revoked below.
        # Tombstone-blocked re-enrolments are deprovisioned like
        # removals and their sockets revoked.
        deprovision = [h for h in removed if h not in migrated]
        deprovision += [h for h in blocked
                        if h not in removed and h not in migrated]
        revoked = revoked + [h for h in blocked if h not in revoked]
        for h in deprovision:  # deprovisioning: memberships/admin/queue gone
            for channel, remaining in self.store.deprovision(h):
                self._revocation_outbox.append(("channel_event", remaining, {
                    "kind": "channel_event", "channel": channel,
                    "event": "removed", "handle": h, "by": None,
                    "reason": "deprovisioned"}))
        for h in revoked:  # rotation (not removed) keeps memberships
            sockets = list(self.online.pop(h, ()))
            if sockets:
                self._revocation_outbox.append(("presence_off", h, sockets))

    async def reload_participants(self):
        self._reload_sync()
        while self._revocation_outbox:
            kind, target, payload = self._revocation_outbox.pop(0)
            if kind == "channel_event":
                await self.push(target, payload)
            else:  # presence_off: notify co-members, close stale sockets
                await self.push_presence(target, False)
                for ws in payload:
                    try:
                        await ws.close(4403, "revoked")
                    except Exception:
                        pass

    def rate_check(self, handle):
        """Consume one token; return retry_after seconds or None if allowed."""
        if self.rate_per_hour <= 0:
            return None
        refill = self.rate_per_hour / 3600.0
        now = time.monotonic()
        tokens, ts = self.buckets.get(handle, (self.rate_burst, now))
        tokens = min(self.rate_burst, tokens + (now - ts) * refill)
        if tokens < 1:
            self.buckets[handle] = (tokens, now)
            return max(1, math.ceil((1 - tokens) / refill))
        self.buckets[handle] = (tokens - 1, now)
        return None

    def monitor_identity_name(self, handle, pinned_guid=None):
        """Presentation only, with no live auth-frame fallback or authority.

        For an acceptance-captured sender GUID, resolve that identity, not
        a different identity which might hold the historical handle now.
        """
        if pinned_guid is None:
            return self.identity_for(handle)["display_name"]
        rows = getattr(self, "_identity_rows", {}) or {}
        holders = [row for row in rows.values() if row["guid"] == pinned_guid]
        holder = next((row for row in holders if not row["retired"]),
                      holders[0] if holders else None)
        if holder is None:
            return None
        enrolled = self.participants.current.get(holder["handle"])
        return ((enrolled.get("display_name") if enrolled and
                 enrolled.get("guid") == pinned_guid else None)
                or holder["display_name"])

    def owner_monitor(self, request, query):
        """Operator-only, opt-in and read-only; never alters deliveries."""
        def response(status, reason, value):
            return Response(status, reason, Headers({
                "Content-Type": "application/json; charset=utf-8",
                "Cache-Control": "no-store",
                "X-Content-Type-Options": "nosniff",
            }), json.dumps(value, ensure_ascii=True).encode("utf-8"))

        token_hash = os.environ.get("TINSTRING_MONITOR_TOKEN_SHA256", "")
        handles = list(dict.fromkeys(os.environ.get(
            "TINSTRING_MONITOR_HANDLES", "").split(",")))
        if (not re.fullmatch(r"[a-f0-9]{64}", token_hash)
                or not 1 <= len(handles) <= 25
                or not all(valid_handle(h) for h in handles)):
            return response(404, "Not Found", {"error": "not_found"})
        auth = request.headers.get_all("Authorization")
        match = re.fullmatch(r"Bearer ([A-Za-z0-9_-]{32,128})", auth[0]) \
            if len(auth) == 1 else None
        if not match or not hmac.compare_digest(
                token_hash, sha256_hex(match[1])):
            return response(401, "Unauthorized", {"error": "unauthorized"})
        try:
            args = parse_qs(query, keep_blank_values=True, max_num_fields=1)
            raw = args.get("before", ["9007199254740991"])
            if (set(args) - {"before"} or len(raw) != 1
                    or not re.fullmatch(r"[1-9][0-9]{0,15}", raw[0])
                    or int(raw[0]) > 9007199254740991):
                raise ValueError
            before = int(raw[0])
        except ValueError:
            return response(400, "Bad Request", {"error": "invalid_cursor"})
        slots = ",".join("?" for _ in handles)
        now = time.time()
        pending = now - self.pending_ttl_days * 86400
        retention = now - self.retention_days * 86400
        rows = self.store.db.execute(f"""
            SELECT m.seq,m.sender,m.id,m.channel,m.thread,m.envelope,m.receipt,
                   m.sender_guid,m.sender_guid_verified
            FROM messages m
            WHERE m.seq < ? AND m.pruned=0 AND m.envelope IS NOT NULL
              AND (m.sender IN ({slots}) OR EXISTS (
                SELECT 1 FROM deliveries d WHERE d.seq=m.seq
                  AND d.recipient IN ({slots})
                  AND (d.acked_at IS NOT NULL OR m.created_at >= ?)))
              AND (EXISTS (SELECT 1 FROM deliveries d WHERE d.seq=m.seq
                           AND d.acked_at IS NULL AND m.created_at >= ?)
                   OR COALESCE((SELECT MAX(d.acked_at) FROM deliveries d
                                WHERE d.seq=m.seq), m.created_at) >= ?)
            ORDER BY m.seq DESC LIMIT 31
        """, (before, *handles, *handles, pending, pending, retention)
        ).fetchall()

        messages = []
        for row in rows[:30]:
            envelope = json.loads(row["envelope"])
            receipt = json.loads(row["receipt"])
            to = receipt.get("recipients", [])
            messages.append({
                "seq": row["seq"], "from": row["sender"], "id": row["id"],
                "to": to, "channel": row["channel"], "thread": row["thread"],
                "from_display_name": self.monitor_identity_name(
                    row["sender"], row["sender_guid"]),
                "from_guid_verified": bool(row["sender_guid"] and
                                           row["sender_guid_verified"]),
                "to_display_names": [self.monitor_identity_name(h) for h in to],
                "created": envelope.get("created"), "type": envelope.get("type"),
                "subject": envelope.get("subject"), "body": envelope.get("body"),
                "reply_to": envelope.get("reply_to"),
            })
        return response(200, "OK", {
            "messages": messages,
            "next_before": rows[29]["seq"] if len(rows) > 30 else None,
        })

    # -- HTTP health endpoint ---------------------------------------------
    async def process_request(self, connection, request):
        if request.path.split("?", 1)[0] == "/owner-monitor/v1/messages":
            return self.owner_monitor(request, urlsplit(request.path).query)
        if request.path == "/healthz":
            return Response(200, "OK", Headers({"Content-Type": "text/plain"}),
                            b"ok\n")
        if "Upgrade" not in request.headers.get("Connection", ""):
            return Response(426, "Upgrade Required",
                            Headers({"Content-Type": "text/plain"}),
                            b"Tinstring relay: websocket upgrade required\n")
        return None

    # -- connection handling ----------------------------------------------
    async def handle(self, ws):
        handle = None
        was_online = False
        try:
            raw = await asyncio.wait_for(ws.recv(), timeout=10)
            auth = json.loads(raw)
            if not isinstance(auth, dict) or auth.get("kind") != "auth":
                await ws.close(4401, "first frame must be auth")
                return
            await self.reload_participants()
            handle = auth.get("handle")
            entry = self.participants.current.get(handle) \
                if isinstance(handle, str) else None
            given = sha256_hex(auth["token"]) \
                if isinstance(auth.get("token"), str) else ""
            if not entry or not hmac.compare_digest(entry["token_sha256"],
                                                    given):
                handle = None
                await ws.close(4401, "bad handle or token")
                return
            # Claimed identity_type/kind in the auth frame are ignored; the
            # enrolled type/guid/display_name are authoritative.
            # capabilities are descriptive only; an auth-frame
            # display_name is a fallback when no enrolled name exists
            # and never updates the registry.
            self.meta[handle] = sanitize_meta(auth)
            identity = self.identity_for(
                handle, self.meta[handle]["display_name"])
            await self.prune_and_notify()
            current_entry = self.participants.current.get(handle)
            if (not current_entry or current_entry["token_sha256"] != entry["token_sha256"]
                    or self.identity_for(handle)["guid"] != identity["guid"]):
                await ws.close(4403, "revoked")
                return
            queued = self.store.queued_for(handle, identity["guid"])
            was_online = bool(self.online.get(handle))
            self.online.setdefault(handle, {})[ws] = entry["token_sha256"]
            self.session_identity[ws] = (identity["guid"], entry["identity_type"])
            await self.send_json(ws, lambda: {
                "kind": "auth_ok", "protocol": 2, "handle": handle,
                "guid": identity["guid"],
                "identity_type": entry["identity_type"],
                "capabilities": self.meta[handle]["capabilities"],
                "display_name": identity["display_name"],
                "queued": len(queued),
                **self.avatar_profile(handle, identity["guid"]),
                "snapshot": self.snapshot(handle),
                **({"mcp_outbound": {"version": self._mcp_capability_version(handle), "restricted": True}}
                   if self._restricted_mcp(handle) else {})},
                guard=self._send_guard(handle, ws))
            for item in queued:   # replay in seq order, rechecked per item
                await self.reload_participants()
                if not self._credential_ok(handle, ws):
                    await ws.close(4403, "revoked")
                    return
                if item["channel"] is not None and self.store.member(
                        item["channel"], handle) is None:
                    continue  # removed from room: queued room mail withheld
                sent = await self.send_json(ws, {
                    "kind": "message", "key": item["key"],
                    **self.sender_identity(
                        item["key"]["from"], item.get("from_guid"),
                        verified=item.get("from_guid_verified")),
                    "message": item["message"], "seq": item["seq"]},
                    guard=self._send_guard(handle, ws, item["channel"], item["seq"]))
                if not sent:  # revoked/removed while queued behind lock
                    await ws.close(4403, "revoked")
                    return
            if not was_online:
                await self.push_presence(handle, True)
            async for raw in ws:
                if not await self.dispatch(handle, ws, raw):
                    break  # revoked mid-connection
        except Exception:
            pass  # disconnects, timeouts, malformed first frame
        finally:
            self.send_locks.pop(id(ws), None)
            self.session_identity.pop(ws, None)
            if handle and handle in self.online:
                self.online[handle].pop(ws, None)
                if not self.online[handle]:
                    del self.online[handle]
                    await self.push_presence(handle, False)

    async def dispatch(self, handle, ws, raw):
        """Return False if the connection must close (revoked)."""
        await self.reload_participants()
        if not self._credential_ok(handle, ws):
            # removed, or token rotated (reload already closed the socket)
            try:
                await ws.close(4403, "revoked")
            except Exception:
                pass
            return False
        if isinstance(raw, bytes):
            raw = raw.decode("utf-8", "replace")
        if len(raw) > MAX_FRAME:
            await self.error(ws, "frame_too_large",
                             f"frame exceeds {MAX_FRAME} chars",
                             handle=handle)
            return True
        try:
            frame = json.loads(raw)
        except (ValueError, TypeError):
            await self.error(ws, "bad_json", "frame is not valid JSON", handle=handle)
            return True
        if not isinstance(frame, dict):
            await self.error(ws, "bad_json", "frame must be an object", handle=handle)
            return True
        kind = frame.get("kind")
        try:
            if kind == "ping":
                await self.send_json(ws, {"kind": "pong"}, guard=self._send_guard(handle, ws))
            elif kind == "ack":
                self.do_ack(handle, frame, ws)
            elif kind in ("send", "mcp_receipt"):
                await self.route(handle, ws, frame.get("message"), frame.get("mcp_expect"),
                                 lookup_only=kind == "mcp_receipt")
            elif kind in ("channel_create", "channel_invite",
                          "channel_remove", "channel_admin", "channel_leave",
                          "channel_list", "thread_close", "thread_reopen"):
                await self.channel_op(handle, ws, kind, frame)
            elif kind == "channel_set_budget":
                await self.channel_set_budget(handle, ws, frame)
            elif kind == "thread_status":
                await self.thread_status(handle, ws, frame)
            elif kind == "channel_budget_audit":
                await self.channel_budget_audit(handle, ws, frame)
            else:
                await self.error(ws, "unknown_kind",
                                 f"unknown frame kind: {kind!r}",
                                 handle=handle)
        except Reject as rej:
            await self.error(ws, rej.code, rej.detail, handle=handle, **rej.extra)
        except Exception:  # wrong JSON types etc: protocol error, stay open
            await self.error(ws, "bad_message",
                             "frame fields have invalid types",
                             handle=handle)
        return True

    def do_ack(self, handle, frame, ws=None):
        if "ids" in frame or frame.get("v") != 2:
            raise Reject("unsupported_ack_format",
                         'ack must be {"kind":"ack","v":2,"deliveries":'
                         '[{"from":handle,"id":ULID}]}; legacy id-only '
                         "acks are not accepted")
        deliveries = frame.get("deliveries")
        if not isinstance(deliveries, list) \
                or len(deliveries) > MAX_ACK_KEYS:
            raise Reject("bad_message",
                         f"ack deliveries must be an array of "
                         f"<={MAX_ACK_KEYS} keys")
        keys = []
        for d in deliveries:
            if not isinstance(d, dict) or set(d) != {"from", "id"} \
                    or not valid_handle(d["from"]) \
                    or not isinstance(d["id"], str) \
                    or not ULID_RE.match(d["id"]):
                raise Reject("bad_message",
                             'ack keys must be {"from": handle, "id": ULID}')
            keys.append((d["from"], d["id"]))
        current_guid = self.identity_for(handle)["guid"]
        session_guid = self.session_identity.get(ws, (None, None))[0]
        self.store.ack(handle, keys, current_guid if current_guid == session_guid else None)

    # -- sending ------------------------------------------------------------
    def _restricted_mcp(self, handle):
        entry = self.participants.current.get(handle, {})
        guid = entry.get("guid")
        credential = entry.get("token_sha256")
        return "mcp_outbound" in entry or bool(self.store.db.execute(
            "SELECT 1 FROM restricted_mcp_identities WHERE guid=? UNION ALL "
            "SELECT 1 FROM restricted_mcp_credentials WHERE token_sha256=?", (guid, credential)).fetchone())

    def _mcp_capability_version(self, handle):
        grant = self.participants.current.get(handle, {}).get("mcp_outbound")
        if isinstance(grant, dict) and "scopes" in grant:
            return 4 if "groups" in grant else 3
        return 2 if isinstance(grant, dict) and ("room" in grant or "room_epoch" in grant) else 1

    def _mcp_multi_scopes(self, grant, handle):
        fields = {"sender_guid", "scopes", "expires_at", "reply_daily", "start_daily", "total_daily"}
        if (set(grant) not in (fields, fields | {"groups"}) or type(grant["total_daily"]) is not int
                or not 1 <= grant["total_daily"] <= 1000 or not isinstance(grant["scopes"], list)
                or not 1 <= len(grant["scopes"]) <= 32):
            return None
        seen, peers, guids, epochs = set(), {}, {}, {}
        keys = {"peer", "peer_guid", "reply", "start"}
        for scope in grant["scopes"]:
            if (not isinstance(scope, dict) or set(scope) not in (keys, keys | {"room", "room_epoch"})
                    or not valid_handle(scope["peer"]) or scope["peer"] == handle
                    or any(c.isspace() for c in scope["peer"])
                    or not isinstance(scope["peer_guid"], str) or len(scope["peer_guid"]) != 36
                    or not normalize_guid(scope["peer_guid"])
                    or any(type(scope[k]) is not bool for k in ("reply", "start"))):
                return None
            room, epoch = scope.get("room"), scope.get("room_epoch")
            if "room" in scope and (not isinstance(room, str) or not CHANNEL_RE.fullmatch(room)
                                    or not isinstance(epoch, str) or not re.fullmatch(r"[a-f0-9]{32}", epoch)):
                return None
            peer, guid = scope["peer"], normalize_guid(scope["peer_guid"])
            key = (peer, room)
            if (key in seen or peers.get(peer, guid) != guid or guids.get(guid, peer) != peer
                    or (room is not None and epochs.get(room, epoch) != epoch)):
                return None
            seen.add(key)
            peers[peer] = guid
            guids[guid] = peer
            if room is not None:
                epochs[room] = epoch
        if "groups" in grant:
            groups = grant["groups"]
            if not isinstance(groups, dict) or not 1 <= len(groups) <= 16:
                return None
            for room, roster in groups.items():
                if (room not in epochs or not isinstance(roster, list) or not 2 <= len(roster) <= 32
                        or not all(isinstance(p, str) for p in roster)
                        or roster != sorted(set(roster)) or any((p, room) not in seen for p in roster)):
                    return None
        return grant["scopes"]

    def _mcp_acceptance(self, handle, ws, envelope, expect=None, *, lookup_only=False):
        """Exact one-to-one direct or one room incarnation, checked at acceptance."""
        if not self._restricted_mcp(handle):
            if expect is not None:
                raise Reject("mcp_not_enrolled", "restricted relay authority required")
            return None
        entry = self.participants.current.get(handle, {})
        grant = entry.get("mcp_outbound")
        if (getattr(self.participants, "reload_failed", False) or not isinstance(grant, dict)
                or entry.get("identity_type") != "agent"
                or normalize_guid(grant.get("sender_guid")) != entry.get("guid")
                or not entry.get("guid") or self.session_identity.get(ws) != (entry["guid"], "agent")
                or any(type(grant.get(k)) is not int or not 1 <= grant[k] <= 1000 for k in ("reply_daily", "start_daily"))):
            raise Reject("mcp_not_enrolled", "valid restricted outbound enrollment required")
        multi = "scopes" in grant
        scope = grant
        group_scopes = None
        if multi:
            if not isinstance(grant.get("sender_guid"), str) or len(grant["sender_guid"]) != 36:
                raise Reject("mcp_not_enrolled", "valid restricted outbound enrollment required")
            scopes = self._mcp_multi_scopes(grant, handle)
            if scopes is None:
                raise Reject("mcp_not_enrolled", "invalid multi-scope outbound enrollment")
            if len(envelope["to"]) > 1:
                if "groups" not in grant:
                    raise Reject("mcp_wrong_peer", "recipient is not a pinned counterparty")
                roster = grant.get("groups", {}).get(envelope["channel"])
                if roster != envelope["to"]:
                    raise Reject("mcp_scope_denied", "group requires the exact owner-pinned roster")
                group_scopes = [next(s for s in scopes if s["peer"] == p
                                     and s.get("room") == envelope["channel"]) for p in roster]
                scope = group_scopes[0]
            else:
                if len(envelope["to"]) != 1 or not any(s["peer"] == envelope["to"][0] for s in scopes):
                    raise Reject("mcp_wrong_peer", "recipient is not a pinned counterparty")
                scope = next((s for s in scopes if s["peer"] == envelope["to"][0]
                              and s.get("room") == envelope["channel"]), None)
                if scope is None:
                    raise Reject("mcp_scope_denied", "peer and room are not a pinned pair")
        else:
            fields = {"sender_guid","peer","peer_guid","reply","start","expires_at","reply_daily","start_daily"}
            if (set(grant) not in (fields, fields | {"room", "room_epoch"})
                    or not valid_handle(grant.get("peer")) or grant["peer"] == handle
                    or not normalize_guid(grant.get("peer_guid"))
                    or any(type(grant[k]) is not bool for k in ("reply", "start"))):
                raise Reject("mcp_not_enrolled", "valid restricted outbound enrollment required")
        room = scope.get("room")
        epoch = scope.get("room_epoch")
        room_scoped = "room" in scope
        if room_scoped and (not isinstance(room, str) or not CHANNEL_RE.fullmatch(room)
                            or not isinstance(epoch, str) or not re.fullmatch(r"[a-f0-9]{32}", epoch)):
            raise Reject("mcp_not_enrolled", "valid pinned room incarnation required")
        pin_fields = {"participant_guid", "peer", "peer_guid"}
        if room_scoped:
            pin_fields |= {"room", "room_epoch"}
        expiry = grant["expires_at"]
        try:
            if not isinstance(expiry, str) or not re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}Z", expiry):
                raise ValueError()
            expires = datetime.strptime(expiry, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc).timestamp()
        except (ValueError, OverflowError, TypeError):
            raise Reject("mcp_not_enrolled", "valid UTC expiry required") from None
        now = time.time()
        if not lookup_only and now >= expires:
            raise Reject("mcp_expired", "outbound enrollment expired")
        selected = group_scopes or [scope]
        peer_pins = {s["peer"]: normalize_guid(s["peer_guid"]) for s in selected}
        peer = scope["peer"]
        if group_scopes:
            pin_fields = {"participant_guid", "room", "room_epoch", "peers"}
            expected_peers = [{"peer": h, "peer_guid": guid} for h, guid in peer_pins.items()]
        if expect is not None and (not isinstance(expect, dict) or
                set(expect) != pin_fields or
                (room_scoped and (expect.get("room") != room or expect.get("room_epoch") != epoch)) or
                normalize_guid(expect.get("participant_guid")) != entry["guid"] or
                (expect.get("peers") != expected_peers if group_scopes else
                 expect.get("peer") != peer or normalize_guid(expect.get("peer_guid")) != peer_pins[peer])):
            raise Reject("mcp_pin_mismatch", "owner-supplied current identity pins do not match enrollment")
        if (envelope["to"] != list(peer_pins) or any(
                self.participants.current.get(h, {}).get("guid") != guid for h, guid in peer_pins.items())):
            raise Reject("mcp_wrong_peer", "recipient is not the pinned counterparty")
        if (envelope["channel"] != room or envelope["type"] != "message" or
                envelope["requires_human_approval"] or envelope["mentions"]):
            raise Reject("mcp_scope_denied", "only ordinary messages within the pinned scope are enrolled")
        if room_scoped:
            if self.store.room_epoch(room) != epoch:
                raise Reject("mcp_room_mismatch", "current room incarnation does not match enrollment")
            if any(self.store.member(room, h) is None for h in [handle, *peer_pins]):
                raise Reject("not_member", "all pinned participants must be current room members")
        key = envelope["reply_to"]
        op = "reply" if key is not None else "start"
        if not lookup_only and not all(s[op] for s in selected):
            raise Reject("mcp_operation_denied", "operation is not enrolled")
        if key is None:
            if envelope["thread"] != envelope["id"]:
                raise Reject("mcp_bad_parent", "start must create its own thread")
        elif lookup_only:
            if key["from"] not in peer_pins:
                raise Reject("mcp_bad_parent", "reply receipt must name a pinned peer")
        else:
            parent_sender = key["from"]
            parent = self.store.find(parent_sender, key["id"]) if parent_sender in peer_pins else None
            parent_recipients = {handle: entry["guid"], **{h: g for h, g in peer_pins.items() if h != parent_sender}}
            if (parent is None or parent["envelope"] is None or parent["channel"] != room or
                    (room_scoped and self.store.accepted_room_epoch(parent["seq"]) != epoch) or
                    parent["thread"] != envelope["thread"] or parent["sender_guid_verified"] != 1 or
                    parent["sender_guid"] != peer_pins[parent_sender] or
                    any(not self.store.accepted_recipient(parent["seq"], h, g) for h, g in parent_recipients.items())):
                raise Reject("mcp_bad_parent", "no eligible verified delivered parent")
            parent_env = json.loads(parent["envelope"])
            if (parent_env["type"] != "message" or parent_env["requires_human_approval"] or
                    sorted(parent_env["to"]) != sorted(parent_recipients)):
                raise Reject("mcp_bad_parent", "parent is not eligible scoped mail")
        return (entry["guid"], op, int(now // 86400), grant[op + "_daily"], grant["total_daily"] if multi else None)

    async def route(self, handle, ws, msg, expect=None, *, lookup_only=False):
        envelope = validate_envelope(msg, handle)
        async with self.lock:
            self._reload_sync()
            if not self._credential_ok(handle, ws):
                raise Reject("mcp_not_enrolled", "current credential required")
            expired = self.store.prune(self.retention_days,
                                       self.pending_ttl_days,
                                       self.tombstone_days)
            if lookup_only and expect is None:
                raise Reject("mcp_not_enrolled", "restricted identity pins required for receipt lookup")
            quota = self._mcp_acceptance(handle, ws, envelope, expect, lookup_only=lookup_only)
            existing = self.store.find(handle, envelope["id"])
            if existing is not None:
                if existing["envelope_hash"] == \
                        sha256_hex(canonical_json(envelope)):
                    scoped_room = quota is not None and envelope["channel"] is not None
                    if scoped_room and self.store.accepted_room_epoch(existing["seq"]) != self.store.room_epoch(envelope["channel"]):
                        raise Reject("mcp_room_mismatch", "receipt is not from the pinned room incarnation")
                    if (lookup_only or scoped_room) and not self.store.db.execute(
                            "SELECT 1 FROM restricted_mcp_messages WHERE seq=?", (existing["seq"],)).fetchone():
                        raise Reject("mcp_replay_identity", "existing receipt is not a restricted acceptance")
                    if quota is not None and (existing["sender_guid_verified"] != 1 or
                            existing["sender_guid"] != quota[0] or any(not self.store.accepted_recipient(
                                existing["seq"], h, self.identity_for(h)["guid"]) for h in envelope["to"])):
                        raise Reject("mcp_replay_identity", "existing receipt cannot be pinned to current identities")
                    receipt = json.loads(existing["receipt"])
                    receipt["duplicate"] = True
                    result = {"kind": "mcp_receipt_result", "state": "accepted", "receipt": receipt} if lookup_only else receipt
                    await self.send_json(ws, result, guard=self._send_guard(handle, ws))  # no new deliveries
                    return
                raise Reject("id_conflict",
                             "id already used with a different envelope")
            if lookup_only:
                await self.send_json(ws, {"kind": "mcp_receipt_result", "state": "unknown"}, guard=self._send_guard(handle, ws))
                return
            recipients, unknown, not_members = self.resolve_recipients(
                handle, envelope)
            if envelope["channel"] is not None:
                if self.store.thread_closed(envelope["channel"],
                                            envelope["thread"]):
                    raise Reject("thread_closed",
                                 "thread is closed in this channel",
                                 paused_reason="thread_closed")
                sender_type = self.identity_type(handle)
                if sender_type == "agent":
                    budget = self.store.channel(
                        envelope["channel"])["agent_turn_budget"]
                    if budget != UNLIMITED_BUDGET and self.store.agent_streak(envelope["channel"],
                                               envelope["thread"]) >= budget:
                        raise Reject(
                            "turn_budget_exhausted",
                            f"agent turn budget ({budget}) exhausted for "
                            "this thread; a human message resets it",
                            paused_reason="turn_budget_exhausted",
                            agent_turn_budget=budget)
            if self.identity_type(handle) == "agent":
                period = self.store.repeated_exchange(
                    envelope, self.identity_for(handle)["guid"], recipients)
                if period is not None:
                    raise Reject("loop_detected",
                                 "repeated causal exchange; preserve follow-up without automatic retry",
                                 loop_period=period, repeat_count=3)
            retry_after = self.rate_check(handle)
            if retry_after is not None:
                raise Reject("rate_limited", "send rate limit exceeded",
                             retry_after=retry_after)
            # Recheck the current enrollment and wall-clock boundary just
            # before acceptance. Rate/loop work and an external config edit
            # may cross an expiry or UTC quota-day boundary even without await.
            self._reload_sync()
            if not self._credential_ok(handle, ws):
                raise Reject("mcp_not_enrolled", "current credential required")
            quota = self._mcp_acceptance(handle, ws, envelope, expect)
            if quota is not None:
                recipients, unknown, not_members = self.resolve_recipients(handle, envelope)
                if recipients != envelope["to"]:
                    raise Reject("mcp_scope_denied", "pinned recipient is unavailable")
                queued_for = [r for r in recipients if not any(
                    self._credential_ok(r, peer) and self.session_identity.get(peer, (None, None))[0] == self.identity_for(r)["guid"]
                    for peer in self.online.get(r, {}))]
            else:
                queued_for = [r for r in recipients if not self.online.get(r)]
            # Pin the sender GUID at acceptance: relay metadata in
            # sender_guid, never an envelope field, so canonicalisation
            # and idempotency hashes are unaffected.
            sender_guid = self.identity_for(handle)["guid"]
            seq, receipt = self.store.insert(
                envelope, self.identity_type(handle), recipients, queued_for,
                unknown, not_members, sender_guid=sender_guid,
                recipient_guids={r: self.identity_for(r)["guid"] for r in recipients},
                mcp_quota=quota,
                room_epoch=self.store.room_epoch(envelope["channel"]) if envelope["channel"] is not None else None)
        # Live delivery outside the lock; delivery rows already persisted, so
        # a failed live send simply replays on next connect. push() rechecks
        # enrolment/credential/membership at release.
        for sender, mid, recipient in expired:
            await self.push([sender], {
                "kind": "delivery_expired",
                "key": {"from": sender, "id": mid}, "recipient": recipient})
        await self.push(recipients, {
            "kind": "message",
            "key": {"from": envelope["from"], "id": envelope["id"]},
            # Live delivery at acceptance: GUID captured, verified.
            **self.sender_identity(handle, sender_guid, verified=True),
            "message": envelope, "seq": seq},
            channel=envelope["channel"])
        await self.send_json(ws, receipt,
                             guard=self._send_guard(handle, ws))

    def resolve_recipients(self, handle, envelope):
        """(recipients, unknown, not_members); raises Reject for bad rooms."""
        to, channel = envelope["to"], envelope["channel"]
        known = self.participants.current
        if channel is None:  # direct mail
            if "all" in to:
                raise Reject("broadcast_removed",
                             "relay-wide broadcast removed; use a channel "
                             "or name recipients")
            return ([h for h in to if h in known and h != handle],
                    [h for h in to if h not in known], [])
        chan = self.store.channel(channel)
        if chan is None:
            raise Reject("unknown_channel", f"no such channel: {channel}")
        member_handles = [m["handle"] for m in self.store.members(channel)]
        members = set(member_handles)
        if handle not in members:
            raise Reject("not_member",
                         f"{handle} is not a member of {channel}")
        named = [h for h in to if h != "all"]
        unknown = [h for h in named if h not in known]
        not_members = [h for h in named if h in known and h not in members]
        if "all" in to:
            recipients = [h for h in member_handles if h != handle]
            recipients += [h for h in named
                           if h in members and h != handle
                           and h not in recipients]
        else:
            recipients = [h for h in named if h in members and h != handle]
        return recipients, unknown, not_members

    # -- channels -----------------------------------------------------------
    def _channel_name(self, frame):
        name = frame.get("channel")
        if not isinstance(name, str) or not CHANNEL_RE.fullmatch(name):
            raise Reject("bad_message", "channel name is invalid")
        return name

    def _require_admin(self, channel, handle):
        if self.store.channel(channel) is None:
            raise Reject("unknown_channel", f"no such channel: {channel}")
        member = self.store.member(channel, handle)
        if member is None or member["role"] != "admin":
            raise Reject("not_admin",
                         f"{handle} is not an admin of {channel}")

    def _human_budget_admin(self, handle, ws, name):
        member = self.store.member(name, handle)
        if member is None:
            raise Reject("not_member", "room membership is required")
        if member["role"] != "admin":
            raise Reject("not_admin", "only a channel admin may do that")
        if self.identity_type(handle) != "human":
            raise Reject("human_required", "only an enrolled human admin may do that")
        guid = self.identity_for(handle)["guid"]
        if not guid or self.session_identity.get(ws) != (guid, "human"):
            raise Reject("identity_changed", "current identity must reauthenticate")
        return guid

    async def channel_budget_audit(self, handle, ws, frame):
        name = self._channel_name(frame)

        def response():
            self._human_budget_admin(handle, ws, name)
            return {"kind": "channel_budget_audit", "channel": name,
                    "changes": self.store.channel_budget_audit(name)}

        await self.send_json(ws, response, guard=self._send_guard(handle, ws))

    async def channel_set_budget(self, handle, ws, frame):
        name = self._channel_name(frame)
        async with self.lock:
            if not self._send_guard(handle, ws)():
                return
            if self._restricted_mcp(handle):
                raise Reject("mcp_scope_denied", "restricted credential cannot mutate rooms")
            guid = self._human_budget_admin(handle, ws, name)
            budget = parse_budget(frame.get("agent_turn_budget"))
            try:
                change = self.store.set_channel_budget(name, budget, handle, guid)
            except sqlite3.Error:
                raise Reject("storage_error", "budget change was not saved") from None
            version = self.store.membership_version()
            targets = [(m["handle"], peer) for m in self.store.members(name)
                       if change and m["handle"] != handle
                       for peer in self.online.get(m["handle"], {})]
        reply = {"kind": "channel_ok", "action": "channel_set_budget",
                 "channel": name, "agent_turn_budget": budget_wire(budget),
                 "changed": change is not None, "version": version}
        await self.send_json(ws, reply, guard=self._send_guard(handle, ws, name))
        if change:
            event = {"kind": "channel_event", "event": "budget_changed",
                     "channel": name, "handle": None, "by": handle,
                     "before": budget_wire(change["before"]), "after": budget_wire(budget), "version": version}
            await asyncio.gather(
                *(self.send_json(peer, event,
                                guard=self._budget_event_guard(target, peer, name, version))
                  for target, peer in targets), return_exceptions=True)

    def _budget_event_guard(self, handle, ws, name, version):
        normal_guard = self._send_guard(handle, ws, name)

        def guard():
            # Check at release; an empty-room deletion removes the audit row.
            if not normal_guard():
                return False
            guid = self.identity_for(handle)["guid"]
            if not guid or self.session_identity.get(ws) != (guid, self.identity_type(handle)):
                return False
            return self.store.db.execute(
                "SELECT 1 FROM budget_audit WHERE channel=? AND version=?",
                (name, version)).fetchone() is not None

        return guard

    async def thread_status(self, handle, ws, frame):
        name = self._channel_name(frame)
        thread = frame.get("thread")
        if not isinstance(thread, str) or not ULID_RE.fullmatch(thread):
            raise Reject("bad_message", "thread must be a ULID")

        def response():
            # Compute only at release, with current enrolment and membership.
            member = self.store.member(name, handle)
            chan = self.store.channel(name) if member is not None else None
            if chan is None:
                raise Reject("not_member", "room membership is required")
            streak = self.store.agent_streak(name, thread)
            budget = chan["agent_turn_budget"]
            closed = self.store.thread_closed(name, thread)
            exhausted = budget != UNLIMITED_BUDGET and streak >= budget
            reason = "thread_closed" if closed else (
                "turn_budget_exhausted" if exhausted else None)
            return {"kind": "thread_status", "channel": name, "thread": thread,
                    "streak": streak, "agent_turn_budget": budget_wire(budget),
                    "paused": reason is not None, "paused_reason": reason,
                    "exhausted": exhausted, "closed": closed,
                    "version": self.store.membership_version()}

        await self.send_json(ws, response, guard=self._send_guard(handle, ws))

    async def channel_op(self, handle, ws, kind, frame):
        if kind == "channel_list":
            await self.send_json(
                ws, lambda: {"kind": "channel_list", **self.snapshot(handle)},
                guard=self._send_guard(handle, ws))
            return
        async with self.lock:
            self._reload_sync()
            if not self._credential_ok(handle, ws) or self._restricted_mcp(handle):
                raise Reject("mcp_scope_denied", "restricted credential cannot mutate rooms")
            guid = self.participants.current[handle].get("guid")
            actor_current = bool(guid and self.session_identity.get(ws, (None,))[0] == guid)
            reply, events = self._channel_op_locked(handle, kind, frame, actor_current)
        await self.send_json(ws, reply,
                             guard=self._send_guard(handle, ws))
        for channel, event, target, targets, extra in events:
            await self.channel_event(channel, event, target, handle, targets,
                                     **extra)

    def _channel_op_locked(self, handle, kind, frame, actor_current):
        """Mutate under lock; return (reply_frame, [(event...)]) to send."""
        store, known = self.store, self.participants.current
        ok = lambda **kw: {"kind": "channel_ok", "action": kind, **kw}

        name = self._channel_name(frame)

        if kind == "channel_create":
            if store.channel(name) is not None:
                raise Reject("channel_exists", f"channel exists: {name}")
            members = _handle_list(frame.get("members", []), "members",
                                   allow_empty=True)
            budget = parse_budget(frame.get("agent_turn_budget", "unlimited"))
            unknown = [h for h in members if h not in known]
            added = [h for h in members if h in known]
            if not self._invite_allowed(name):
                raise Reject("invite_denied", "room invitation policy denies creation")
            store.create_channel(name, handle, added, budget)
            reply = ok(channel=name,
                       members=[handle] + [h for h in added if h != handle],
                       unknown=unknown, agent_turn_budget=budget_wire(budget))
            return reply, [(name, "created", handle, added, {})]

        if kind == "channel_leave":
            if store.channel(name) is None:
                raise Reject("unknown_channel", f"no such channel: {name}")
            if store.member(name, handle) is None:
                raise Reject("not_member",
                             f"{handle} is not a member of {name}")
            store.remove_member(name, handle)
            store.drop_queued(handle, channel=name)
            remaining = [m["handle"] for m in store.members(name)]
            return ok(channel=name), [(name, "left", handle, remaining, {})]

        # Remaining ops are admin-only.
        self._require_admin(name, handle)
        co = [m["handle"] for m in store.members(name)]

        if kind in ("thread_close", "thread_reopen"):
            thread = frame.get("thread")
            if not isinstance(thread, str) or not ULID_RE.match(thread):
                raise Reject("bad_message", "thread must be a ULID")
            closed = kind == "thread_close"
            store.set_thread_closed(name, thread, closed)
            event = "thread_closed" if closed else "thread_reopened"
            return (ok(channel=name, thread=thread),
                    [(name, event, None, co, {"thread": thread})])

        target = frame.get("handle")
        if not valid_handle(target):
            raise Reject("bad_message", "handle must be a participant handle")

        if kind == "channel_invite":
            if target not in known:
                raise Reject("unknown_handle", f"unknown handle: {target}")
            if store.member(name, target) is not None:
                return ok(channel=name, handle=target,
                          already_member=True), []
            if not self._invite_allowed(name, target, actor_current):
                raise Reject("invite_denied", "room invitation policy denies addition")
            store.add_member(name, target)
            return (ok(channel=name, handle=target),
                    [(name, "invited", target, co + [target], {})])

        # remove / admin: target must be a member
        member = store.member(name, target)
        if member is None:
            raise Reject("not_member", f"{target} is not a member of {name}")

        if kind == "channel_remove":
            store.remove_member(name, target)
            store.drop_queued(target, channel=name)
            remaining = [m["handle"] for m in store.members(name)]
            return (ok(channel=name, handle=target),
                    [(name, "removed", target, remaining + [target], {})])

        # channel_admin
        admin = frame.get("admin")
        if type(admin) is not bool:
            raise Reject("bad_message", "admin must be a bool")
        if not admin and member["role"] == "admin" and sum(
                1 for m in store.members(name) if m["role"] == "admin") == 1:
            raise Reject("last_admin",
                         "cannot demote the only admin of a channel")
        store.set_role(name, target, "admin" if admin else "member")
        return (ok(channel=name, handle=target, admin=admin),
                [(name, "admin_granted" if admin else "admin_revoked", target, co, {})])


async def main():
    try:
        participants = Participants()
    except Exception as exc:
        sys.exit(f"cannot load participants: {exc}")
    if not participants.current:
        sys.exit("no participants configured (set TINSTRING_TOKENS or TINSTRING_PARTICIPANTS)")
    db_path = env_get("DB")
    if not db_path:
        # Default DB renamed with the project; keep serving a lone
        # legacy database (formerly m2m) instead of starting empty.
        db_path = ("m2m-relay.db"
                   if not os.path.exists("tinstring-relay.db")
                   and os.path.exists("m2m-relay.db")
                   else "tinstring-relay.db")
    store = Store(db_path)
    relay = Relay(participants, store)
    store.prune(relay.retention_days, relay.pending_ttl_days,
                relay.tombstone_days)
    host = env_get("HOST", "127.0.0.1")
    if host not in ("127.0.0.1", "::1", "localhost"):
        print("Warning: this is a plaintext relay listener; expose it only "
              "behind a trusted TLS proxy or private transport boundary.",
              file=sys.stderr, flush=True)
    port = int(env_get("PORT", "8765"))
    async with serve(relay.handle, host, port, max_size=1048576,
                     compression=None, process_request=relay.process_request):
        print(f"Tinstring relay listening on {host}:{port} "
              f"({len(participants.current)} participants)", flush=True)
        while True:
            await asyncio.sleep(3600)
            try:
                store.expire_budget_audit()
            except sqlite3.Error:
                print("Tinstring relay: budget-audit pruning failed; will retry",
                      file=sys.stderr, flush=True)


if __name__ == "__main__":
    if "--hash-token" in sys.argv:
        print(sha256_hex(sys.stdin.read().strip()))
    elif "--gen-token" in sys.argv:
        token = secrets.token_urlsafe(32)
        print(f"token:        {token}")
        print(f"token_sha256: {sha256_hex(token)}")
    else:
        asyncio.run(main())
