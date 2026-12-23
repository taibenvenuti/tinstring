#!/usr/bin/env python3
"""Identity-model tests against the Python relay.

Covers: handle validation + extensible type registry, guid/display_name
enrolment (duplicate guid and invalid entries ignored, retired
tombstones), guid/display_name in auth_ok/presence/snapshot, enrolled
display name winning over the auth-frame fallback (which is never
persisted), legacy 2-segment handles with generated guids stable across
restart, guid-preserving rename via the participants file (membership +
queued deliveries migrate, old handle tombstoned, re-enrolment with a
different/absent guid rejected), and IDENTITY_RENAMES env parity.
Rename resolution against the registry: occupied destination with a
different guid (or unknown source guid) rejected whole with both
identities, membership and queued mail intact; same-guid token
rotation allowed; a registry-generated guid travels on explicit
rename; sync atomicity under failure injection; sender_guid pinned
at acceptance (from_guid survives rename/re-holding, registry
fallback only for pre-column rows, column migration backfill).
Worker parity: tests/worker_harness.mjs.

Run:  PYTHONPATH=<websockets> python tests/test_identity.py
"""

import asyncio
import hashlib
import json
import os
import sqlite3
import subprocess
import sys
import tempfile
import time
import urllib.request
from pathlib import Path

from websockets.asyncio.client import connect
from websockets.exceptions import ConnectionClosed

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "client"))
sys.path.insert(0, str(ROOT / "relay"))
from tinstring_client import make_message  # noqa: E402
from relay import (KNOWN_HANDLE_TYPES, Participants, Relay, Store,  # noqa: E402
                   parse_participants_detailed, valid_handle)

PORT = 18768
URL = f"ws://127.0.0.1:{PORT}"
G1 = "11111111-1111-4111-8111-111111111111"
G2 = "22222222-2222-4222-8222-222222222222"
G3 = "33333333-3333-4333-8333-333333333333"
G4 = "44444444-4444-4444-8444-444444444444"
G9 = "99999999-9999-4999-8999-999999999999"


def entry(token, **extra):
    return {"token_sha256": hashlib.sha256(token.encode()).hexdigest(),
            "identity_type": "agent", **extra}


def write_participants(path, entries):
    Path(path).write_text(json.dumps({"participants": entries}))
    # Force a distinct mtime stamp so the relay reloads even when the
    # file size happens to stay the same.
    st = Path(path).stat()
    os.utime(path, ns=(st.st_atime_ns, st.st_mtime_ns + 1_000_000))


class Raw:
    def __init__(self, handle, token):
        self.handle, self.token = handle, token
        self.frames = []

    async def open(self, **auth_extra):
        self.ws = await connect(URL)
        await self.ws.send(json.dumps(
            {"kind": "auth", "handle": self.handle, "token": self.token,
             **auth_extra}))
        self.auth_ok = await self.recv()
        assert self.auth_ok["kind"] == "auth_ok", self.auth_ok
        return self

    async def recv(self, timeout=5):
        frame = json.loads(await asyncio.wait_for(self.ws.recv(), timeout))
        self.frames.append(frame)
        return frame

    async def recv_kind(self, kind, timeout=5):
        deadline = time.time() + timeout
        while time.time() < deadline:
            frame = await self.recv(max(0.1, deadline - time.time()))
            if frame.get("kind") == kind:
                return frame
        raise AssertionError(f"no {kind} frame; got {self.frames}")

    async def send(self, frame):
        await self.ws.send(json.dumps(frame))

    async def send_msg(self, msg):
        await self.send({"kind": "send", "message": msg})
        deadline = time.time() + 5
        while time.time() < deadline:
            frame = await self.recv(max(0.1, deadline - time.time()))
            if frame.get("kind") in ("sent", "error"):
                return frame
        raise AssertionError(f"no receipt; got {self.frames}")

    async def channel_list(self):
        await self.send({"kind": "channel_list"})
        return await self.recv_kind("channel_list")

    async def close(self):
        try:
            await self.ws.close()
        except Exception:
            pass


async def auth_rejected(handle, token):
    async with connect(URL) as ws:
        await ws.send(json.dumps(
            {"kind": "auth", "handle": handle, "token": token}))
        try:
            frame = await asyncio.wait_for(ws.recv(), timeout=5)
            raise AssertionError(f"{handle} auth not rejected: {frame}")
        except ConnectionClosed as exc:
            assert exc.code == 4401, exc


def start_relay(tmp, participants, extra_env=None):
    env = {**os.environ, "TINSTRING_PORT": str(PORT), "TINSTRING_HOST": "127.0.0.1",
           "TINSTRING_DB": str(Path(tmp) / "relay.db"),
           "TINSTRING_PARTICIPANTS": str(participants),
           "TINSTRING_RATE_PER_HOUR": "10000", "TINSTRING_RATE_BURST": "1000"}
    env.pop("TINSTRING_TOKENS", None)
    env.pop("IDENTITY_RENAMES", None)
    env.pop("TINSTRING_IDENTITY_RENAMES", None)
    # Legacy pre-rename fallback names must not leak into the test relay.
    env.pop("M2M_TOKENS", None)
    env.pop("M2M_IDENTITY_RENAMES", None)
    env.update(extra_env or {})
    proc = subprocess.Popen(
        [sys.executable, str(ROOT / "relay" / "relay.py")], env=env,
        stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    for _ in range(50):
        try:
            with urllib.request.urlopen(
                    f"http://127.0.0.1:{PORT}/healthz", timeout=1) as r:
                assert r.read() == b"ok\n"
            return proc
        except Exception:
            time.sleep(0.1)
    raise RuntimeError("relay did not come up")


def unit_tests():
    assert KNOWN_HANDLE_TYPES == ("dot", "muse", "grokbot", "hermes",
                                  "openclaw", "duet")
    for ok in ("tai/lodra", "tai/muse/lodra", "tai/dot/lodra-2",
               "a1/grokbot/x_y", "kim/wibble/wobble"):
        assert valid_handle(ok), ok
    for bad in ("tai", "a/b/c/d", "Tai/lodra", "tai//lodra", "-tai/lodra",
                "tai/_lodra", "tai/lodra/", "/tai/lodra", "all", "",
                "tai/lo dra", 42, None):
        assert not valid_handle(bad), bad
    active, retired = parse_participants_detailed({"participants": {
        "tai/muse/lodra": entry("tok-a", guid=G1.upper(),
                                display_name="Lödra ✨"),
        "eve/muse/mallory": entry("tok-c", guid=G1),      # duplicate guid
        "Bad Handle": entry("tok-x"),
        "tai": entry("tok-x"),
        "bad/muse/guid": entry("tok-x", guid="not-a-uuid"),
        "sam/muse/old": {"retired": True, "guid": G3,
                         "display_name": "Old Sam"},
        "kim/wibble/wobble": entry("tok-k", guid=G4,
                                   display_name="x" * 65),  # dropped field
        "jo/pepper": hashlib.sha256(b"tok-j").hexdigest(),  # legacy shape
    }})
    assert set(active) == {"tai/muse/lodra", "kim/wibble/wobble",
                           "jo/pepper"}, active
    assert active["tai/muse/lodra"]["guid"] == G1  # normalized lowercase
    assert active["tai/muse/lodra"]["display_name"] == "Lödra ✨"
    assert active["kim/wibble/wobble"]["display_name"] is None
    assert active["jo/pepper"]["identity_type"] == "agent"
    assert set(retired) == {"sam/muse/old"}
    assert retired["sam/muse/old"]["token_sha256"] is None
    print("PASS identity unit: validation, duplicate guid, tombstone parse")


def make_participants(tmp, entries, renames=None):
    path = Path(tmp) / "participants.json"
    write_participants(path, entries)
    keys = ("TINSTRING_PARTICIPANTS", "TINSTRING_TOKENS", "IDENTITY_RENAMES",
            "TINSTRING_IDENTITY_RENAMES",
            # Legacy pre-rename fallback names, isolated likewise.
            "M2M_PARTICIPANTS", "M2M_TOKENS", "M2M_IDENTITY_RENAMES")
    saved = {k: os.environ.get(k) for k in keys}
    os.environ["TINSTRING_PARTICIPANTS"] = str(path)
    os.environ.pop("TINSTRING_TOKENS", None)
    os.environ.pop("TINSTRING_IDENTITY_RENAMES", None)
    os.environ.pop("M2M_PARTICIPANTS", None)
    os.environ.pop("M2M_TOKENS", None)
    os.environ.pop("M2M_IDENTITY_RENAMES", None)
    if renames:
        os.environ["IDENTITY_RENAMES"] = json.dumps(renames)
    else:
        os.environ.pop("IDENTITY_RENAMES", None)
    try:
        return Participants()
    finally:
        for key, value in saved.items():
            if value is None:
                os.environ.pop(key, None)
            else:
                os.environ[key] = value


def make_relay(tmp, entries, renames=None, store=None):
    participants = make_participants(tmp, entries, renames)
    store = store or Store(str(Path(tmp) / "relay.db"))
    return Relay(participants, store), store


def queue_mail(store, sender, recipient, sender_guid, subject="hi"):
    msg = make_message({"handle": sender}, recipient, None, "message",
                       subject, "")
    store.insert(msg, "agent", [recipient], [recipient], [], [],
                 sender_guid=sender_guid)
    return msg


def members_of(store, channel="room"):
    return {m["handle"]: m["role"] for m in store.members(channel)}


def rename_resolution_tests():
    src, dst, other = "tai/muse/lodra", "tai/dot/lodra", "alex/dot/pepper"

    # Occupied destination, different GUID: rename rejected whole.
    tmp = tempfile.mkdtemp(prefix="tinstring-identity-occupied-")
    entries = {src: entry("tok-a", guid=G1, display_name="Source"),
               dst: entry("tok-b", guid=G2, display_name="Dest"),
               other: entry("tok-x", guid=G3)}
    relay, store = make_relay(tmp, entries)
    store.create_channel("room", src, [dst, other], 6)
    queue_mail(store, other, src, G3, "for-source")
    queue_mail(store, other, dst, G3, "for-dest")
    relay, _ = make_relay(tmp, entries,
                          renames={src: {"handle": dst}}, store=store)
    current = relay.participants.current
    assert current[src]["guid"] == G1, current
    assert current[src]["token_sha256"] == entry("tok-a")["token_sha256"]
    assert current[dst]["guid"] == G2, current
    assert current[dst]["token_sha256"] == entry("tok-b")["token_sha256"]
    rows = store.identity_rows()
    assert rows[src]["guid"] == G1 and not rows[src]["retired"], rows
    assert rows[dst]["guid"] == G2 and not rows[dst]["retired"], rows
    assert members_of(store) == {src: "admin", dst: "member",
                                 other: "member"}, members_of(store)
    assert [i["message"]["subject"] for i in store.queued_for(src)] \
        == ["for-source"]
    assert [i["message"]["subject"] for i in store.queued_for(dst)] \
        == ["for-dest"]
    print("PASS identity: occupied-destination different-guid rename "
          "rejected, membership+queue+both identities intact")

    # Source entry absent, source GUID unknown, destination occupied:
    # leftover rows must not migrate on the rename's say-so alone.
    tmp = tempfile.mkdtemp(prefix="tinstring-identity-unknown-src-")
    store = Store(str(Path(tmp) / "relay.db"))
    store.create_channel("room", src, [other], 6)
    queue_mail(store, other, src, G3, "leftover")
    relay, _ = make_relay(
        tmp, {dst: entry("tok-b", guid=G2), other: entry("tok-x", guid=G3)},
        renames={src: {"handle": dst}}, store=store)
    assert relay.participants.current[dst]["guid"] == G2
    assert src not in store.identity_rows()  # no tombstone written
    assert members_of(store) == {src: "admin", other: "member"}
    assert len(store.queued_for(src)) == 1
    assert store.queued_for(dst) == []
    print("PASS identity: unknown source guid does not migrate into "
          "occupied destination")

    # Same GUID, different token at the destination: token rotation.
    tmp = tempfile.mkdtemp(prefix="tinstring-identity-rotation-")
    store = Store(str(Path(tmp) / "relay.db"))
    rows = {}
    store.write_identity(rows, src, G1, "Source", False)
    store.write_identity(rows, dst, G1, "Dest", False)
    store.db.commit()
    store.create_channel("room", src, [other], 6)
    queue_mail(store, other, src, G3, "for-source")
    relay, _ = make_relay(
        tmp, {src: entry("tok-a", guid=G1, display_name="Source"),
              dst: entry("tok-b"), other: entry("tok-x", guid=G3)},
        renames={src: {"handle": dst}}, store=store)
    current = relay.participants.current
    assert src not in current, current
    assert current[dst]["guid"] == G1, current
    assert current[dst]["token_sha256"] == entry("tok-b")["token_sha256"]
    assert members_of(store) == {dst: "admin", other: "member"}
    assert len(store.queued_for(dst)) == 1
    assert store.identity_rows()[src]["retired"]
    print("PASS identity: same-guid destination token rotation allowed")

    # Registry-generated GUID (no config GUID anywhere) travels on an
    # explicit rename instead of being lost / re-minted.
    tmp = tempfile.mkdtemp(prefix="tinstring-identity-generated-")
    entries = {src: entry("tok-a", display_name="Gen"),
               other: entry("tok-x", guid=G3)}
    relay, store = make_relay(tmp, entries)
    generated = relay.participants.current[src]["guid"]
    assert generated and generated != G3
    assert store.identity_rows()[src]["guid"] == generated
    store.create_channel("room", src, [other], 6)
    queue_mail(store, other, src, G3, "for-source")
    relay, _ = make_relay(tmp, entries,
                          renames={src: {"handle": dst}}, store=store)
    current = relay.participants.current
    assert src not in current, current
    assert current[dst]["guid"] == generated, current
    assert current[dst]["token_sha256"] == entry("tok-a")["token_sha256"]
    rows = store.identity_rows()
    assert rows[dst]["guid"] == generated and not rows[dst]["retired"]
    assert rows[src]["guid"] == generated and rows[src]["retired"]
    assert members_of(store) == {dst: "admin", other: "member"}
    queued = store.queued_for(dst)
    assert len(queued) == 1 and queued[0]["from_guid"] == G3, queued
    assert store.queued_for(src) == []
    print("PASS identity: generated guid preserved across explicit rename")

    # Atomicity: failure mid-sync rolls back registry, membership and
    # deliveries, and leaves in-memory entries unchanged; retry works.
    tmp = tempfile.mkdtemp(prefix="tinstring-identity-atomic-")
    entries = {src: entry("tok-a", guid=G1, display_name="Source"),
               other: entry("tok-x", guid=G3)}
    relay, store = make_relay(tmp, entries)
    store.create_channel("room", src, [other], 6)
    queue_mail(store, other, src, G3, "for-source")
    participants = make_participants(tmp, entries,
                                     renames={src: {"handle": dst}})
    relay = Relay.__new__(Relay)
    relay.participants, relay.store = participants, store
    relay.online, relay.meta, relay.buckets = {}, {}, {}
    relay._revocation_outbox = []
    relay._identity_rows = store.identity_rows()
    before_rows = store.identity_rows()
    before_members = members_of(store)
    before_queued = [i["key"]["id"] for i in store.queued_for(src)]
    before_current = {h: dict(e) for h, e in participants.current.items()}
    original_write = store.write_identity
    calls = []

    def flaky_write(*args):
        calls.append(args)
        if len(calls) == 2:  # after migration + first registry write
            raise RuntimeError("injected sync failure")
        return original_write(*args)

    store.write_identity = flaky_write
    try:
        relay.sync_identity()
        raise AssertionError("sync_identity did not raise")
    except RuntimeError:
        pass
    finally:
        del store.write_identity
    assert store.identity_rows() == before_rows
    assert members_of(store) == before_members
    assert [i["key"]["id"] for i in store.queued_for(src)] == before_queued
    assert store.queued_for(dst) == []
    assert participants.current == before_current
    assert dst not in participants.current
    relay.sync_identity()  # retry after the failure succeeds whole
    assert participants.current[dst]["guid"] == G1
    assert src not in participants.current
    assert members_of(store) == {dst: "admin", other: "member"}
    assert len(store.queued_for(dst)) == 1
    assert store.identity_rows()[src]["retired"]
    print("PASS identity: sync failure rolls back registry+membership+"
          "deliveries+entries, retry succeeds")

    # Reload diffs effective entries after resolution: a rejected
    # rename reload changes nothing; an accepted rename re-resolves
    # from the raw file without revoking/deprovisioning the
    # destination; a failed sync keeps the previous config and the
    # next frame retries it.
    tmp = tempfile.mkdtemp(prefix="tinstring-identity-reload-rejected-")
    entries = {src: entry("tok-a", guid=G1), dst: entry("tok-b", guid=G2),
               other: entry("tok-x", guid=G3, display_name="X1")}
    relay, store = make_relay(tmp, entries,
                              renames={src: {"handle": dst}})
    store.create_channel("room", src, [dst, other], 6)
    changed = dict(entries)
    changed[other] = entry("tok-x", guid=G3, display_name="X2")
    write_participants(Path(tmp) / "participants.json", changed)
    relay._reload_sync()
    assert relay.participants.current[src]["guid"] == G1
    assert relay.participants.current[dst]["guid"] == G2
    assert members_of(store) == {src: "admin", dst: "member",
                                 other: "member"}
    assert relay._revocation_outbox == [], relay._revocation_outbox

    tmp = tempfile.mkdtemp(prefix="tinstring-identity-reload-accepted-")
    entries = {src: entry("tok-a", guid=G1),
               other: entry("tok-x", guid=G3, display_name="X1")}
    relay, store = make_relay(tmp, entries,
                              renames={src: {"handle": dst}})
    assert dst in relay.participants.current
    store.create_channel("room", dst, [other], 6)
    changed = dict(entries)
    changed[other] = entry("tok-x", guid=G3, display_name="X2")
    write_participants(Path(tmp) / "participants.json", changed)
    relay._reload_sync()
    assert relay.participants.current[dst]["guid"] == G1
    assert relay.participants.current[other]["display_name"] == "X2"
    assert members_of(store) == {dst: "admin", other: "member"}
    assert relay._revocation_outbox == [], relay._revocation_outbox
    changed[other] = entry("tok-x", guid=G3, display_name="X3")
    write_participants(Path(tmp) / "participants.json", changed)
    original_write = store.write_identity
    store.write_identity = lambda *args: (_ for _ in ()).throw(
        RuntimeError("injected reload failure"))
    relay._reload_sync()
    assert relay.participants.current[other]["display_name"] == "X2"
    del store.write_identity
    relay._reload_sync()  # retry on the next frame
    assert relay.participants.current[other]["display_name"] == "X3"
    assert members_of(store) == {dst: "admin", other: "member"}
    print("PASS identity: reload diffs effective entries (rejected "
          "rename inert, accepted rename no revoke, failure retries)")

    # sender_guid pinned at acceptance: re-holding the sender handle
    # under a different GUID does not rewrite from_guid; a NULL
    # (pre-column) row falls back to the registry at read time.
    tmp = tempfile.mkdtemp(prefix="tinstring-identity-sender-guid-")
    entries = {src: entry("tok-a", guid=G1, display_name="Source"),
               other: entry("tok-x", guid=G3)}
    relay, store = make_relay(tmp, entries)
    queue_mail(store, src, other, G1, "pinned")
    queue_mail(store, src, other, None, "pre-column")
    assert [i["from_guid"] for i in store.queued_for(other)] == [G1, G1]
    # Provenance: acceptance-captured is verified; the NULL row's
    # registry-resolved GUID is inferred, explicitly unverified.
    assert [i["from_guid_verified"]
            for i in store.queued_for(other)] == [True, False]
    relay, _ = make_relay(
        tmp, {src: entry("tok-a2", guid=G9, display_name="New Holder"),
              other: entry("tok-x", guid=G3)}, store=store)
    assert store.identity_rows()[src]["guid"] == G9
    assert [i["from_guid"] for i in store.queued_for(other)] == [G1, G9]
    assert [i["from_guid_verified"]
            for i in store.queued_for(other)] == [True, False]
    identity = relay.sender_identity(src, G1, verified=True)
    assert identity["from_guid_verified"] is True, identity
    assert relay.sender_identity(src)["from_guid_verified"] is False
    assert identity["from_guid"] == G1, identity
    assert identity["from_display_name"] != "New Holder", identity
    print("PASS identity: sender_guid pinned at acceptance, registry "
          "fallback only for NULL rows")

    # Column migration: a store without sender_guid gains it on open,
    # backfilled from the registry by sender handle (best-effort).
    tmp = tempfile.mkdtemp(prefix="tinstring-identity-sender-migration-")
    db_path = str(Path(tmp) / "old.db")
    msg = make_message({"handle": src}, other, None, "message", "old", "")
    conn = sqlite3.connect(db_path)
    conn.executescript("""
        CREATE TABLE messages (
            seq INTEGER PRIMARY KEY AUTOINCREMENT, sender TEXT NOT NULL,
            id TEXT NOT NULL, channel TEXT, thread TEXT,
            sender_type TEXT NOT NULL DEFAULT 'agent', envelope TEXT,
            envelope_hash TEXT NOT NULL, receipt TEXT NOT NULL,
            created_at REAL NOT NULL, pruned INTEGER NOT NULL DEFAULT 0,
            UNIQUE (sender, id));
        CREATE TABLE deliveries (
            seq INTEGER NOT NULL, recipient TEXT NOT NULL, acked_at REAL,
            PRIMARY KEY (seq, recipient));
        CREATE TABLE identity_registry (
            handle TEXT PRIMARY KEY, guid TEXT NOT NULL,
            display_name TEXT, retired INTEGER NOT NULL DEFAULT 0,
            updated_at REAL NOT NULL DEFAULT 0);
    """)
    conn.execute("INSERT INTO identity_registry VALUES (?,?,?,?,?)",
                 (src, G1, "Source", 0, 0))
    conn.execute(
        "INSERT INTO messages (sender,id,channel,thread,sender_type,"
        "envelope,envelope_hash,receipt,created_at) "
        "VALUES (?,?,?,?,?,?,?,?,?)",
        (src, msg["id"], None, msg["thread"], "agent", json.dumps(msg),
         "hash", "{}", time.time()))
    conn.execute("INSERT INTO deliveries VALUES (1, ?, NULL)", (other,))
    conn.commit()
    conn.close()
    store = Store(db_path)
    cols = [r[1] for r in store.db.execute("PRAGMA table_info(messages)")]
    assert "sender_guid" in cols, cols
    assert "sender_guid_verified" in cols, cols
    stored, verified = store.db.execute(
        "SELECT sender_guid, sender_guid_verified FROM messages"
    ).fetchone()
    assert stored == G1, stored
    # Backfilled attribution is inferred: readable, never proof.
    assert verified == 0, verified
    queued = store.queued_for(other)
    assert len(queued) == 1 and queued[0]["from_guid"] == G1, queued
    assert queued[0]["from_guid_verified"] is False, queued
    # Reopening never silently upgrades provenance; a fresh accept
    # (sender_guid supplied at insert) is verified.
    store = Store(db_path)
    assert store.db.execute(
        "SELECT sender_guid_verified FROM messages").fetchone()[0] == 0
    queue_mail(store, src, other, G1, "fresh")
    fresh = [i for i in store.queued_for(other)
             if i["message"]["subject"] == "fresh"]
    assert fresh and fresh[0]["from_guid_verified"] is True, fresh
    print("PASS identity: sender_guid migration backfill unverified, "
          "fresh accept verified")

async def profile_snapshot_write_boundary_tests():
    """A queued roster reply reflects changes before the socket write."""
    owner, peer = "alice/muse/1", "bob/dot/1"
    config = {owner: entry("tok-owner", guid=G1, avatar_id="owl"),
              peer: entry("tok-peer", guid=G2)}

    class ParticipantsFixture:
        dirty = True

        def reload_if_changed(self):
            if not self.dirty:
                return False
            self.raw_current, self.raw_retired_entries = (
                parse_participants_detailed({"participants": config}))
            self.dirty = False
            return True

    class SocketFixture:
        def __init__(self):
            self.frames = []

        async def send(self, raw):
            self.frames.append(json.loads(raw))

    class QueuedSendLock(asyncio.Lock):
        def __init__(self):
            super().__init__()
            self.waiting = asyncio.Event()

        async def acquire(self):
            if self.locked():
                self.waiting.set()
            return await super().acquire()

    participants = ParticipantsFixture()
    participants.reload_if_changed()
    store = Store(":memory:")
    try:
        relay = Relay(participants, store)
        store.create_channel("profile-room", owner, [peer], 6)
        peer_ws = SocketFixture()
        relay.online[peer] = {peer_ws: config[peer]["token_sha256"]}
        roster = relay.snapshot(peer)["channels"][0]["members"]
        assert next(m for m in roster if m["guid"] == G1)["avatar_id"] == "owl"
        lock = QueuedSendLock()
        relay.send_locks[id(peer_ws)] = lock

        async def queued_list(change):
            lock.waiting.clear()
            async with lock:
                request = asyncio.create_task(relay.dispatch(
                    peer, peer_ws, json.dumps({"kind": "channel_list"})))
                await asyncio.wait_for(lock.waiting.wait(), 1)
                change()
            assert await asyncio.wait_for(request, 1)
            reply = peer_ws.frames.pop()
            assert reply["kind"] == "channel_list", reply
            return reply["channels"]

        def update_icon(value):
            if value is None:
                config[owner].pop("avatar_id")
            else:
                config[owner]["avatar_id"] = value
            participants.dirty = True

        for value in ("fox", None):
            channels = await queued_list(lambda: update_icon(value))
            member = next(m for m in channels[0]["members"] if m["guid"] == G1)
            assert member.get("avatar_id") == value, member
            if value is None:
                assert "avatar_id" not in member
        update_icon("owl")
        await relay.reload_participants()
        removed = await queued_list(
            lambda: store.remove_member("profile-room", peer))
        assert removed == [], removed
    finally:
        store.db.close()
    print("PASS profile: queued snapshot follows enrolment and membership at write")


async def main():
    unit_tests()
    rename_resolution_tests()
    await profile_snapshot_write_boundary_tests()
    tmp = tempfile.mkdtemp(prefix="tinstring-identity-")
    participants = Path(tmp) / "participants.json"
    entries = {
        "tai/muse/lodra": entry("tok-a", guid=G1, display_name="Lödra ✨",
                                avatar_id="owl"),
        "alex/dot/pepper": entry("tok-b", guid=G2, display_name="Pepper",
                                avatar_id="https://example.com/avatar.png"),
        "eve/muse/mallory": entry("tok-c", guid=G1),  # duplicate guid
        "sam/muse/old": {"retired": True, "guid": G3,
                         "display_name": "Old Sam"},
        "kim/wibble/wobble": entry("tok-k", guid=G4),
        "jo/pepper": entry("tok-j", avatar_id="star"),  # generated guid
    }
    write_participants(participants, entries)
    relay = start_relay(tmp, participants)
    try:
        tai = await Raw("tai/muse/lodra", "tok-a").open(
            display_name="Impostor", avatar_id="fox")
        assert tai.auth_ok["guid"] == G1, tai.auth_ok
        assert tai.auth_ok["avatar_id"] == "owl", tai.auth_ok
        assert tai.auth_ok["display_name"] == "Lödra ✨", tai.auth_ok
        await tai.send({"kind": "channel_create", "channel": "id-room",
                        "members": ["alex/dot/pepper", "kim/wibble/wobble"]})
        await tai.recv_kind("channel_ok")
        alex = await Raw("alex/dot/pepper", "tok-b").open()
        assert alex.auth_ok["guid"] == G2
        assert "avatar_id" not in alex.auth_ok, alex.auth_ok
        alex_roster = alex.auth_ok["snapshot"]["channels"][0]["members"]
        assert next(m for m in alex_roster if m["guid"] == G1)["avatar_id"] == "owl"
        presence = await tai.recv_kind("presence")
        assert presence["handle"] == "alex/dot/pepper", presence
        assert presence["guid"] == G2, presence
        assert presence["display_name"] == "Pepper", presence
        live = make_message({"handle": "tai/muse/lodra"},
                            "alex/dot/pepper", None, "message", "live", "")
        receipt = await tai.send_msg(live)
        assert receipt["kind"] == "sent", receipt
        frame = await alex.recv_kind("message")
        assert frame["from_guid"] == G1, frame
        assert frame["from_display_name"] == "Lödra ✨", frame
        assert "avatar_id" not in frame and "from_avatar_id" not in frame, frame
        kim = await Raw("kim/wibble/wobble", "tok-k").open(
            display_name="Kimmy")
        assert kim.auth_ok["guid"] == G4
        assert kim.auth_ok["display_name"] == "Kimmy", kim.auth_ok
        listing = await tai.channel_list()
        members = {m["handle"]: m for c in listing["channels"]
                   if c["channel"] == "id-room" for m in c["members"]}
        assert members["tai/muse/lodra"]["guid"] == G1
        assert members["tai/muse/lodra"]["display_name"] == "Lödra ✨"
        assert members["tai/muse/lodra"]["avatar_id"] == "owl"
        assert "avatar_id" not in members["alex/dot/pepper"]
        assert members["alex/dot/pepper"]["guid"] == G2
        assert members["kim/wibble/wobble"]["display_name"] == "Kimmy"
        await kim.close()
        # offline: auth-frame fallback name is not persisted
        for _ in range(50):
            listing = await tai.channel_list()
            members = {m["handle"]: m for c in listing["channels"]
                       if c["channel"] == "id-room" for m in c["members"]}
            if not members["kim/wibble/wobble"]["online"]:
                break
            await asyncio.sleep(0.1)
        assert members["kim/wibble/wobble"]["display_name"] is None, members
        print("PASS identity: auth_ok/presence/snapshot guid+display, "
              "enrolled wins, fallback not persisted")

        await auth_rejected("eve/muse/mallory", "tok-c")   # duplicate guid
        await auth_rejected("sam/muse/old", "tok-any")     # tombstone
        bad = make_message({"handle": "tai/muse/lodra"}, "Not A Handle",
                           None, "fyi", "bad", "")
        receipt = await tai.send_msg(bad)
        assert receipt["kind"] == "error" and receipt["code"] == "bad_message"
        ghost = make_message({"handle": "tai/muse/lodra"},
                             "ghost/muse/nobody", None, "fyi", "ghost", "")
        receipt = await tai.send_msg(ghost)
        assert receipt["unknown"] == ["ghost/muse/nobody"], receipt
        print("PASS identity: duplicate guid ignored, tombstone auth "
              "rejected, handle validation")

        # Profiles are scoped to current room snapshots, including updates.
        outsider = await Raw("jo/pepper", "tok-j").open(avatar_id="robot")
        assert "avatar_id" not in outsider.auth_ok, outsider.auth_ok
        assert (await outsider.channel_list())["channels"] == []
        await outsider.close()
        for value in ("fox", None):
            if value is None:
                entries["tai/muse/lodra"].pop("avatar_id")
            else:
                entries["tai/muse/lodra"]["avatar_id"] = value
            write_participants(participants, entries)
            listing = await alex.channel_list()
            member = next(m for m in listing["channels"][0]["members"]
                          if m["guid"] == G1)
            assert member.get("avatar_id") == value, member
            if value is None:
                assert "avatar_id" not in member
        print("PASS profile: GUID-bound roster icon, scope, replace and clear")

        # legacy handle: generated guid stable across restart
        jo = await Raw("jo/pepper", "tok-j").open()
        jo_guid = jo.auth_ok["guid"]
        assert jo_guid and jo.auth_ok["display_name"] is None, jo.auth_ok
        await jo.close()
        await tai.close()
        await alex.close()
        relay.terminate()
        relay.communicate(timeout=5)
        relay = start_relay(tmp, participants)
        jo = await Raw("jo/pepper", "tok-j").open()
        assert jo.auth_ok["guid"] == jo_guid, jo.auth_ok
        await jo.close()
        print("PASS identity: legacy compat, generated guid stable "
              "across restart")

        # ---- rename via participants file: same guid+token, new handle,
        # old handle dropped in the same edit
        tai = await Raw("tai/muse/lodra", "tok-a").open()
        alex = await Raw("alex/dot/pepper", "tok-b").open()
        await tai.close()  # tai offline; mail queues
        await asyncio.sleep(0.2)
        direct = make_message({"handle": "alex/dot/pepper"},
                              "tai/muse/lodra", None, "message",
                              "direct", "")
        receipt = await alex.send_msg(direct)
        assert receipt["kind"] == "sent", receipt
        room_msg = make_message({"handle": "alex/dot/pepper"}, ["all"],
                                "id-room", "message", "room", "")
        receipt = await alex.send_msg(room_msg)
        assert receipt["kind"] == "sent", receipt

        renamed = dict(entries)
        del renamed["tai/muse/lodra"]
        del renamed["eve/muse/mallory"]  # duplicate-guid entry cleaned up
        renamed["tai/dot/lodra"] = entry(
            "tok-a", guid=G1, display_name="Lödra II")
        write_participants(participants, renamed)
        await alex.send({"kind": "ping"})  # trigger reload + migration
        await alex.recv_kind("pong")
        listing = await alex.channel_list()
        members = {m["handle"]: m for c in listing["channels"]
                   if c["channel"] == "id-room" for m in c["members"]}
        assert "tai/muse/lodra" not in members, members
        assert members["tai/dot/lodra"]["role"] == "admin", members
        assert members["tai/dot/lodra"]["guid"] == G1, members
        assert members["tai/dot/lodra"]["display_name"] == "Lödra II"
        await auth_rejected("tai/muse/lodra", "tok-a")  # old handle dead
        tai2 = await Raw("tai/dot/lodra", "tok-a").open()
        assert tai2.auth_ok["guid"] == G1, tai2.auth_ok
        assert tai2.auth_ok["display_name"] == "Lödra II"
        assert "avatar_id" not in tai2.auth_ok
        assert tai2.auth_ok["queued"] == 2, tai2.auth_ok
        for _ in range(2):  # queued replay carries the pinned sender guid
            frame = await tai2.recv_kind("message")
            assert frame["key"]["from"] == "alex/dot/pepper", frame
            assert frame["from_guid"] == G2, frame
            assert frame["from_display_name"] == "Pepper", frame
        rooms = {c["channel"] for c in tai2.auth_ok["snapshot"]["channels"]}
        assert "id-room" in rooms
        print("PASS identity: rename migrates membership+queue, guid "
              "stable across rename+display change")

        # tombstone re-enrolment (different or absent guid) rejected
        for extra in ({"guid": G9}, {}):
            attempt = dict(renamed)
            attempt["tai/muse/lodra"] = entry("tok-z", **extra)
            write_participants(participants, attempt)
            await auth_rejected("tai/muse/lodra", "tok-z")
        write_participants(participants, renamed)
        await tai2.send({"kind": "ping"})
        await tai2.recv_kind("pong")
        print("PASS identity: tombstone re-enrolment rejected")

        await tai2.close()
        await alex.close()
        relay.terminate()
        relay.communicate(timeout=5)

        # ---- IDENTITY_RENAMES env parity (fresh db, old handle enrolled)
        tmp2 = tempfile.mkdtemp(prefix="tinstring-identity-renames-")
        participants2 = Path(tmp2) / "participants.json"
        write_participants(participants2, {
            "tai/lodra": entry("tok-a", guid=G1, display_name="Lödra"),
            "alex/pepper": entry("tok-b", guid=G2),
        })
        relay = start_relay(tmp2, participants2, extra_env={
            "IDENTITY_RENAMES": json.dumps(
                {"tai/lodra": {"handle": "tai/muse/lodra",
                               "display_name": "Lödra the Great"}})})
        tai3 = await Raw("tai/muse/lodra", "tok-a").open()
        assert tai3.auth_ok["guid"] == G1, tai3.auth_ok
        assert tai3.auth_ok["display_name"] == "Lödra the Great"
        await auth_rejected("tai/lodra", "tok-a")
        await tai3.close()
        print("PASS identity: IDENTITY_RENAMES env parity")
        print("\nALL IDENTITY TESTS PASSED")
    finally:
        relay.terminate()
        out, _ = relay.communicate(timeout=5)
        print("--- relay output ---")
        print(out.strip())


if __name__ == "__main__":
    asyncio.run(main())
