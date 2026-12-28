#!/usr/bin/env python3
"""Round-2 audit integration tests against the Python relay (raw frames).

Covers: (sender,id) delivery identity + scoped ack, legacy ack rejection,
same-connection validation with wrong JSON types, membership snapshot
(version + closed threads), sole-admin succession on leave, outbound
revocation of a passive stale session, deprovisioning cleanup distinct
from rotation, identical retry after relay restart.

Run:  PYTHONPATH=<websockets> python tests/test_round2.py
"""

import asyncio
from contextlib import AsyncExitStack
import hashlib
import http.client
import importlib.util
import threading
from http.server import ThreadingHTTPServer
import json
import os
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
from pathlib import Path

from websockets.asyncio.client import connect
from websockets.asyncio.server import serve
from websockets.exceptions import ConnectionClosed

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "client"))
sys.path.insert(0, str(ROOT / "relay"))
from tinstring_client import channel_command, make_message, new_id  # noqa: E402
from relay import Relay, Store, parse_participants  # noqa: E402

MONITOR_TOKEN = "test_owner_monitor_" + "x"*32
PORT = 18767
URL = f"ws://127.0.0.1:{PORT}"
TOKENS = {"tai/lodra": "tok-a", "alex/pepper": "tok-b",
          "eve/mallory": "tok-c"}


def write_participants(path, tokens):
    data = {"participants": {
        h: {"token_sha256": hashlib.sha256(t.encode()).hexdigest(),
            "identity_type": "agent",
            "display_name": {"tai/lodra": "Lödra", "eve/mallory": "Mallory"}.get(h)}
        for h, t in tokens.items()}}
    Path(path).write_text(json.dumps(data))


class Raw:
    def __init__(self, handle):
        self.handle = handle
        self.frames = []

    async def open(self, token=None):
        self.ws = await connect(URL)
        await self.ws.send(json.dumps(
            {"kind": "auth", "handle": self.handle,
             "token": token or TOKENS[self.handle]}))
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
        return await self.recv_kind("sent") if True else None

    async def close(self):
        try:
            await self.ws.close()
        except Exception:
            pass


def start_relay(tmp, participants):
    env = {**os.environ, "TINSTRING_PORT": str(PORT), "TINSTRING_HOST": "127.0.0.1",
           "TINSTRING_DB": str(Path(tmp) / "relay.db"),
           "TINSTRING_PARTICIPANTS": str(participants),
           "TINSTRING_RATE_PER_HOUR": "10000", "TINSTRING_RATE_BURST": "1000",
           "TINSTRING_MONITOR_TOKEN_SHA256": hashlib.sha256(
               MONITOR_TOKEN.encode()).hexdigest(),
           "TINSTRING_MONITOR_HANDLES": "tai/lodra"}
    env.pop("TINSTRING_TOKENS", None)
    env.pop("M2M_TOKENS", None)  # legacy fallback must not leak in
    env.pop("M2M_IDENTITY_RENAMES", None)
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


async def unit_write_boundary_race():
    """Revocation while a frame waits behind the socket send lock: the
    final guard inside the lock must withhold the frame."""
    class FakeWS:
        def __init__(self):
            self.sent = []
            self.closed = None

        async def send(self, data):
            self.sent.append(data)

        async def close(self, code, reason=""):
            self.closed = code

    class FakeParticipants:
        def __init__(self):
            self.current = {"alex/pepper": {"token_sha256": "hash-1",
                                            "identity_type": "agent"}}

        def reload_if_changed(self):
            return None

    class FakeStore:
        def __init__(self):
            self.members = {("room1", "alex/pepper")}

        def member(self, channel, handle):
            return object() if (channel, handle) in self.members else None

    for revoke in ("credential", "membership"):
        relay = Relay.__new__(Relay)
        relay.participants = FakeParticipants()
        relay.store = FakeStore()
        relay.meta = {}
        relay.send_locks = {}
        relay._revocation_outbox = []
        ws = FakeWS()
        relay.online = {"alex/pepper": {ws: "hash-1"}}
        lock = asyncio.Lock()
        relay.send_locks[id(ws)] = lock
        await lock.acquire()  # frame will queue behind this
        task = asyncio.create_task(relay.push(
            ["alex/pepper"], {"kind": "message", "subject": "secret"},
            channel="room1"))
        await asyncio.sleep(0.05)  # push is now waiting on the send lock
        if revoke == "credential":  # token rotated while queued
            relay.participants.current["alex/pepper"]["token_sha256"] = \
                "hash-2"
        else:  # removed from the room while queued
            relay.store.members.clear()
        lock.release()
        await asyncio.wait_for(task, timeout=5)
        assert ws.sent == [], (revoke, ws.sent)
    print("PASS revocation at write boundary (queued behind send lock)")


async def budget_control_tests(db_path=":memory:"):
    """Drive both new operations through the real loopback wire/CLI."""
    admin, human, agent, outsider = (
        "alice/human/1", "bob/human/1", "cy/muse/1", "dee/muse/1")
    roles = {admin: "human", human: "human", agent: "agent", outsider: "agent"}
    entries = {h: {"identity_type": role, "token_sha256":
                   hashlib.sha256(h.encode()).hexdigest()}
               for h, role in roles.items()}
    original_guid = "11111111-1111-4111-8111-111111111111"
    replacement_guid = "22222222-2222-4222-8222-222222222222"
    entries[admin]["guid"] = original_guid

    class Config:
        current = parse_participants(entries)
        config_nonempty = True
        dirty = False

        def reload_if_changed(self):
            if not self.dirty:
                return False
            self.raw_current = parse_participants(entries)
            self.dirty = False
            return True

    channel, thread = "budget-room", new_id()
    observed = {}

    async def exchange(socket, payload, expected):
        await socket.send(json.dumps(payload))
        while True:
            frame = json.loads(await asyncio.wait_for(socket.recv(), 3))
            observed.setdefault(socket, []).append(frame)
            if frame["kind"] in (expected, "error"):
                return frame

    async def login(stack, url, handle):
        socket = await stack.enter_async_context(connect(url))
        hello = await exchange(socket, {"kind": "auth", "handle": handle,
                                        "token": handle, "identity_type": "human"},
                               "auth_ok")
        assert hello["identity_type"] == roles[handle], hello
        return socket, hello

    async def budget(socket, value, room=channel):
        return await exchange(socket, {"kind": "channel_set_budget",
                                       "channel": room,
                                       "agent_turn_budget": value}, "channel_ok")

    async def audit(socket, room=channel):
        return await exchange(socket, {"kind": "channel_budget_audit",
                                       "channel": room}, "channel_budget_audit")

    async def status(socket, room=channel, key=thread):
        return await exchange(socket, {"kind": "thread_status", "channel": room,
                                       "thread": key}, "thread_status")

    async def send(socket, handle):
        msg = make_message({"handle": handle}, "all", channel, "message",
                           "synthetic turn", "", thread=thread)
        return await exchange(socket, {"kind": "send", "message": msg}, "sent")

    store = Store(db_path)
    reopened = None
    try:
        relay = Relay(Config(), store)
        async with serve(relay.handle, "127.0.0.1", 0) as listener, AsyncExitStack() as stack:
            url = f"ws://127.0.0.1:{listener.sockets[0].getsockname()[1]}"
            a, _ = await login(stack, url, admin)
            b, _ = await login(stack, url, human)
            c, _ = await login(stack, url, agent)
            d, _ = await login(stack, url, outsider)
            assert (await exchange(a, {"kind": "channel_create", "channel": channel,
                                       "members": [human, agent],
                                       "agent_turn_budget": 2},
                                   "channel_ok"))["kind"] == "channel_ok"
            assert (await exchange(a, {"kind": "channel_admin", "channel": channel,
                                       "handle": agent, "admin": True},
                                   "channel_ok"))["kind"] == "channel_ok"
            initial = await status(c)
            assert initial["streak"] == 0 and not initial["paused"], initial
            assert (await budget(b, 5))["code"] == "not_admin"
            assert (await budget(c, 5))["code"] == "human_required"
            assert (await budget(d, 5))["code"] == "not_member"
            assert (await status(d)) == (await status(d, "nonexistent"))
            assert (await status(d))["code"] == "not_member"
            for suffix in ("\n", "\r\n", "\u2028", "\u2029"):
                bad_room = channel + suffix
                assert (await status(a, bad_room))["code"] == "bad_message"
                assert (await budget(a, 2, bad_room))["code"] == "bad_message"
            for key in (thread + "\n", thread[:-1], "U" * 26, None, []):
                assert (await status(a, key=key))["code"] == "bad_message"
            missing = await exchange(a, {"kind": "channel_set_budget",
                                         "channel": channel}, "channel_ok")
            assert missing["code"] == "bad_message", missing
            for value in (None, True, "2", 1.5, -1, 1001, []):
                assert (await budget(a, value))["code"] == "bad_message"
            assert (await status(c))["version"] == initial["version"]
            assert (await audit(a))["changes"] == []
            assert (await audit(b))["code"] == "not_admin"
            assert (await audit(c))["code"] == "human_required"
            assert (await audit(d)) == (await audit(d, "nonexistent"))
            assert (await audit(d))["code"] == "not_member"
            store.db.execute("CREATE TRIGGER reject_budget_audit BEFORE INSERT ON budget_audit "
                             "BEGIN SELECT RAISE(ABORT, 'synthetic write failure'); END")
            assert (await budget(a, 1))["code"] == "storage_error"
            assert (await status(c)) == initial
            assert (await audit(a))["changes"] == []
            store.db.execute("DROP TRIGGER reject_budget_audit")

            assert (await send(c, agent))["kind"] == "sent"
            assert (await send(c, agent))["kind"] == "sent"
            denied = await send(c, agent)
            assert denied["code"] == "turn_budget_exhausted", denied
            assert denied["paused_reason"] == denied["code"], denied
            queued_before = store.queued_for(human)
            via_cli = await channel_command(
                {"relay_url": url, "handle": human, "token": human,
                 "inbox_db": ":memory:"}, "thread_status", channel, thread=thread)
            assert via_cli["streak"] == 2 and via_cli["paused"], via_cli
            assert queued_before and store.queued_for(human) == queued_before

            lowered = await budget(a, 1)
            assert lowered["changed"] and lowered["version"] == initial["version"] + 1
            same = await budget(a, 1)
            assert not same["changed"] and same["version"] == lowered["version"]
            paused = await status(c)
            assert paused["streak"] == 2 and paused["exhausted"], paused
            audit_reply = await audit(a)
            records = audit_reply["changes"]
            assert len(records) == 1, audit_reply
            record = records[0]
            assert record["actor"] == admin and record["actor_guid"] == original_guid
            assert (record["before"], record["after"], record["version"]) == (2, 1, lowered["version"])
            assert 0 < record["changed_at_ms"] <= int(time.time() * 1000)
            events = [f for f in observed[c] if f.get("event") == "budget_changed"]
            assert len(events) == 1 and events[0]["version"] == record["version"], events
            assert "actor_guid" not in events[0]
            queued_admin_mail = store.queued_for(admin)
            via_cli = await channel_command(
                {"relay_url": url, "handle": admin, "token": admin,
                 "inbox_db": ":memory:"}, "channel_budget_audit", channel)
            assert via_cli == audit_reply
            assert queued_admin_mail and store.queued_for(admin) == queued_admin_mail
            entries[admin]["guid"] = replacement_guid
            relay.participants.dirty = True
            assert (await audit(a))["code"] == "identity_changed"
            assert (await budget(a, 3))["code"] == "identity_changed"
            entries[admin]["guid"] = original_guid
            relay.participants.dirty = True
            assert (await budget(a, 3))["changed"]
            ready = await status(c)
            assert ready["streak"] == 2 and not ready["paused"], ready
            assert (await send(c, agent))["kind"] == "sent"
            assert (await send(c, agent))["code"] == "turn_budget_exhausted"

            assert (await exchange(a, {"kind": "thread_close", "channel": channel,
                                       "thread": thread}, "channel_ok"))["kind"] == "channel_ok"
            assert (await budget(a, 4))["changed"]
            closed = await status(c)
            assert closed["closed"] and closed["paused_reason"] == "thread_closed", closed
            assert (await send(a, admin))["code"] == "thread_closed"
            assert (await exchange(a, {"kind": "thread_reopen", "channel": channel,
                                       "thread": thread}, "channel_ok"))["kind"] == "channel_ok"
            assert (await budget(a, 0))["changed"]
            assert (await send(a, admin))["kind"] == "sent"
            assert (await send(c, agent))["code"] == "turn_budget_exhausted"
            zero = await status(c)
            assert zero["streak"] == 0 and zero["exhausted"] and zero["agent_turn_budget"] == 0
            persisted = await budget(a, 2)
            assert (await send(c, agent))["kind"] == "sent"

        if db_path == ":memory:":
            reopened = Store(":memory:")
            store.db.backup(reopened.db)
        else:
            store.db.close()
            store = None
            reopened = Store(db_path)
        relay = Relay(Config(), reopened)
        async with serve(relay.handle, "127.0.0.1", 0) as listener, AsyncExitStack() as stack:
            url = f"ws://127.0.0.1:{listener.sockets[0].getsockname()[1]}"
            c, hello = await login(stack, url, agent)
            assert hello["snapshot"]["version"] == persisted["version"]
            resumed = await status(c)
            assert resumed["agent_turn_budget"] == 2 and resumed["streak"] == 1, resumed
            # Hold the co-member's socket across a real budget change,
            # then remove them before the best-effort live event can leave.
            a, _ = await login(stack, url, admin)
            target = next(ws for ws in relay.online[agent]
                          if ws.remote_address == c.local_address)
            event_lock = relay.send_locks[id(target)]
            event_waiting = asyncio.Event()
            original_event_send = relay.send_json

            async def observe_event(ws, frame, guard=None):
                if (ws is target and isinstance(frame, dict)
                        and frame.get("event") == "budget_changed"):
                    event_waiting.set()
                return await original_event_send(ws, frame, guard=guard)

            relay.send_json = observe_event
            async with event_lock:
                changed = await budget(a, 3)
                assert changed["changed"]
                await asyncio.wait_for(event_waiting.wait(), 1)
                reopened.remove_member(channel, agent)
            await exchange(c, {"kind": "ping"}, "pong")
            assert not any(f.get("event") == "budget_changed" for f in observed[c])
            assert (await audit(a))["changes"][0]["version"] == changed["version"]
            reopened.add_member(channel, agent)
            reopened.set_channel_budget(channel, 2, admin, original_guid)

            reopened.db.execute("UPDATE messages SET created_at=? WHERE seq="
                                "(SELECT MAX(seq) FROM messages)",
                                (time.time() - 100 * 86400,))
            reopened.db.commit()
            reopened.prune(30)
            assert (await status(c))["streak"] == 0
            # Hold the outbound lock until the query reaches its write
            # boundary, then remove the member. No stale status can escape.
            peer = next(ws for ws in relay.online[agent]
                        if ws.remote_address == c.local_address)
            lock = relay.send_locks[id(peer)]
            waiting = asyncio.Event()
            send_json = relay.send_json

            async def observe_reply(ws, frame, guard=None):
                if ws is peer:
                    waiting.set()
                return await send_json(ws, frame, guard=guard)

            relay.send_json = observe_reply
            async with lock:
                pending = asyncio.create_task(status(c))
                await asyncio.wait_for(waiting.wait(), 1)
                reopened.remove_member(channel, agent)
            refused = await asyncio.wait_for(pending, 1)
            assert refused["code"] == "not_member" and "streak" not in refused, refused

            # A setter waiting on the mutation lock must also recheck
            # authority, not retain the role the caller had on arrival.
            a, _ = await login(stack, url, admin)
            past = await audit(a)
            assert any(r["version"] == persisted["version"] for r in past["changes"])
            assert past["changes"][-1]["actor_guid"] == original_guid
            assert not any(f.get("event") == "budget_changed" for f in observed[a])
            reopened.db.execute("UPDATE budget_audit SET changed_at_ms=?",
                                (int(time.time() * 1000) - 31 * 86400 * 1000,))
            reopened.db.commit()
            assert (await audit(a))["changes"] == []
            reopened.prune(30)
            assert reopened.db.execute("SELECT COUNT(*) FROM budget_audit").fetchone()[0] == 0
            for i in range(70):
                reopened.set_channel_budget(channel, i + 10, admin, original_guid)
            assert len((await audit(a))["changes"]) == 25
            assert reopened.db.execute("SELECT COUNT(*) FROM budget_audit").fetchone()[0] == 64
            reopened.set_channel_budget(channel, 2, admin, original_guid)
            reopened.set_role(channel, human, "admin")
            entered = asyncio.Event()

            class WaitingLock(asyncio.Lock):
                async def acquire(self):
                    if self.locked():
                        entered.set()
                    return await super().acquire()

            relay.lock = WaitingLock()
            async with relay.lock:
                pending = asyncio.create_task(budget(a, 9))
                await asyncio.wait_for(entered.wait(), 1)
                reopened.remove_member(channel, admin)
            refused = await asyncio.wait_for(pending, 1)
            assert refused["code"] == "not_member", refused
            assert reopened.channel(channel)["agent_turn_budget"] == 2
            reopened.remove_member(channel, human)
            assert reopened.db.execute("SELECT COUNT(*) FROM budget_audit").fetchone()[0] == 0
    finally:
        if store is not None:
            store.db.close()
        if reopened is not None:
            reopened.db.close()
    print("PASS human-admin cap changes, targeted status, scope, zero, "
          "restart and retention")


async def causal_loop_tests(db_path):
    owner, a, b, c = "alice/human/1", "alice/muse/1", "alice/dot/1", "alice/openclaw/1"
    entries = {h: {"identity_type": "human" if h == owner else "agent",
                   "token_sha256": hashlib.sha256(h.encode()).hexdigest()}
               for h in (owner, a, b, c)}

    class Config:
        current = parse_participants(entries)
        config_nonempty = True
        def reload_if_changed(self):
            return False

    # Simulate the predecessor database: default six room, explicit
    # non-default room, and a recorded human choice of six.
    store = Store(db_path)
    store.create_channel("old-default", owner, [a,b], 6)
    store.create_channel("old-manual", owner, [a,b], 3)
    store.create_channel("old-audited", owner, [a,b], 4)
    store.set_channel_budget("old-audited", 6, owner, "synthetic-guid")
    store.db.execute("DELETE FROM meta WHERE key='uncapped_default_v1'")
    store.db.commit()
    store.db.close()
    store = Store(db_path)
    assert store.channel("old-default")["agent_turn_budget"] == 1001
    assert store.channel("old-manual")["agent_turn_budget"] == 3
    assert store.channel("old-audited")["agent_turn_budget"] == 6
    version = store.membership_version()
    store.db.close()
    store = Store(db_path)
    assert store.membership_version() == version
    # Room epochs are distinct from human moderation/version settings.
    store.create_channel("epoch-room", owner, [a], 1001)
    first_epoch = store.room_epoch("epoch-room")
    assert first_epoch and len(first_epoch) == 32
    store.remove_member("epoch-room", a)
    store.remove_member("epoch-room", owner)
    assert store.room_epoch("epoch-room") is None
    store.create_channel("epoch-room", owner, [a], 1001)
    second_epoch = store.room_epoch("epoch-room")
    assert second_epoch != first_epoch
    store.db.close()
    store = Store(db_path)
    assert store.room_epoch("epoch-room") == second_epoch
    relay = Relay(Config(), store)
    assert next(c for c in relay.snapshot(a)["channels"] if c["channel"] == "epoch-room")["room_epoch"] == second_epoch
    assert not relay.snapshot(c)["channels"]
    relay.rate_burst = relay.rate_per_hour = 1000

    async def req(ws, frame, expected):
        await ws.send(json.dumps(frame))
        while True:
            result = json.loads(await asyncio.wait_for(ws.recv(), 3))
            if result["kind"] in (expected, "error"):
                return result

    try:
        async with serve(relay.handle, "127.0.0.1", 0) as listener, AsyncExitStack() as stack:
            url = f"ws://127.0.0.1:{listener.sockets[0].getsockname()[1]}"
            sockets = {}
            for h in (owner,a,b,c):
                sockets[h] = await stack.enter_async_context(connect(url))
                assert (await req(sockets[h], {"kind":"auth","handle":h,"token":h}, "auth_ok"))["kind"] == "auth_ok"
            room = "loop-room"
            created = await req(sockets[owner], {"kind":"channel_create","channel":room,"members":[a,b,c]}, "channel_ok")
            assert created["agent_turn_budget"] == "unlimited", created

            async def turn(handle, other, thread, body, previous=None, subject="progress", channel=room):
                msg = make_message({"handle":handle}, other, channel, "message",
                                   subject, body, thread=thread, reply_to=previous)
                result = await req(sockets[handle], {"kind":"send","message":msg}, "sent")
                return result, {"from":handle,"id":msg["id"]}

            thread, previous = new_id(), None
            for i in range(1002):
                sender, target = (a,b) if i % 2 == 0 else (b,a)
                result, previous = await turn(sender,target,thread,f"real progress {i}",previous)
                assert result["kind"] == "sent", result
            status = await req(sockets[a], {"kind":"thread_status","channel":room,"thread":thread}, "thread_status")
            assert status["streak"] == 1002 and not status["paused"], status

            thread, previous = new_id(), None
            for i in range(6):
                sender, target = (a,b) if i % 2 == 0 else (b,a)
                result, new_key = await turn(sender,target,thread,"ping" if sender==a else "pong",
                                             previous, "Re: " * i + "cycle")
                if i < 5:
                    assert result["kind"] == "sent", result
                    previous = new_key
                else:
                    assert result["code"] == "loop_detected" and result["loop_period"] == 2, result
            result, previous = await turn(b,a,thread,"new finding",previous,"Re: cycle")
            assert result["kind"] == "sent", result
            # A human reply breaks a previously repetitive causal chain.
            thread, previous = new_id(), None
            for i in range(5):
                sender, target = (a,b) if i % 2 == 0 else (b,a)
                result, previous = await turn(sender,target,thread,
                                              "ping" if sender==a else "pong",
                                              previous,"cycle")
                assert result["kind"] == "sent", result
            result, previous = await turn(owner,b,thread,"human intervention")
            assert result["kind"] == "sent", result
            for i in range(5):
                sender, target = (b,a) if i % 2 == 0 else (a,b)
                result, previous = await turn(sender,target,thread,
                                              "ping" if sender==a else "pong",
                                              previous,"cycle")
                assert result["kind"] == "sent", result
            # Repeated but non-causal notifications from one sender are not loops.
            thread = new_id()
            for _ in range(8):
                result, _ = await turn(a,b,thread,"same alert")
                assert result["kind"] == "sent", result

            # A causal group broadcast may have a three-agent cycle.
            thread, previous = new_id(), None
            for i in range(9):
                sender = (a,b,c)[i % 3]
                result,key = await turn(sender,"all",thread,f"cycle phase {i%3}",previous)
                if i < 8:
                    assert result["kind"] == "sent", result
                    previous = key
                else:
                    assert result["code"] == "loop_detected" and result["loop_period"] == 3, result
            # Same length/wording through private subsets lacks candidate-visible
            # evidence; do not infer a loop from messages the sender cannot see.
            thread, previous = new_id(), None
            for i in range(12):
                sender, target = (a,b,c)[i%3], (b,c,a)[i%3]
                result,previous = await turn(sender,target,thread,f"cycle phase {i%3}",previous)
                assert result["kind"] == "sent", result

            # Direct conversations use the same causal detector.
            thread, previous = new_id(), None
            for i in range(6):
                sender, target = (a,b) if i % 2 == 0 else (b,a)
                result, key = await turn(sender,target,thread,
                                         "ping" if sender==a else "pong",
                                         previous,"direct-cycle",channel=None)
                if i < 5:
                    assert result["kind"] == "sent", result
                    previous = key
                else:
                    assert result["code"] == "loop_detected", result

            # Human can still set an explicit budget and remove it.
            for value in (0, "unlimited"):
                r = await req(sockets[owner], {"kind":"channel_set_budget","channel":room,
                                               "agent_turn_budget":value}, "channel_ok")
                assert r["agent_turn_budget"] == value, r
            r = await req(sockets[owner], {"kind":"channel_budget_audit","channel":room}, "channel_budget_audit")
            assert r["changes"][0]["after"] == "unlimited", r
    finally:
        store.db.close()
    print("PASS uncapped defaults, legacy migration and causal loop detection")


async def main():
    with tempfile.TemporaryDirectory(prefix="tinstring-loop-") as tmp:
        await causal_loop_tests(str(Path(tmp) / "loop.db"))
    await unit_write_boundary_race()
    with tempfile.TemporaryDirectory(prefix="tinstring-budget-") as tmp:
        await budget_control_tests(str(Path(tmp) / "budget.db"))
    tmp = tempfile.mkdtemp(prefix="tinstring-round2-")
    participants = Path(tmp) / "participants.json"
    write_participants(participants, TOKENS)
    relay = start_relay(tmp, participants)
    try:
        tai = await Raw("tai/lodra").open()
        eve = await Raw("eve/mallory").open()

        # two senders, same id -> both delivered to alex, acked separately
        shared = new_id()
        m_tai = make_message({"handle": "tai/lodra"}, "alex/pepper", None,
                             "message", "from tai", "")
        m_tai["id"] = m_tai["thread"] = shared
        m_eve = make_message({"handle": "eve/mallory"}, "alex/pepper", None,
                             "message", "from eve", "")
        m_eve["id"] = m_eve["thread"] = shared
        r = await tai.send_msg(m_tai)
        assert r["key"] == {"from": "tai/lodra", "id": shared}, r
        r = await eve.send_msg(m_eve)
        assert r["key"] == {"from": "eve/mallory", "id": shared}, r

        alex = await Raw("alex/pepper").open()
        assert alex.auth_ok["protocol"] == 2
        assert "snapshot" in alex.auth_ok
        got = [await alex.recv_kind("message") for _ in range(2)]
        assert {g["key"]["from"] for g in got} == {"tai/lodra", "eve/mallory"}
        assert all(g["key"]["id"] == shared for g in got)

        # legacy id-only ack rejected on the SAME socket; scoped ack works
        await alex.send({"kind": "ack", "ids": [shared]})
        err = await alex.recv_kind("error")
        assert err["code"] == "unsupported_ack_format", err
        await alex.send({"kind": "ack", "v": 2, "deliveries": [
            {"from": "tai/lodra", "id": shared}]})
        await alex.send({"kind": "ping"})
        assert (await alex.recv_kind("pong"))["kind"] == "pong"
        await alex.close()
        alex = await Raw("alex/pepper").open()
        replay = await alex.recv_kind("message")
        assert replay["key"] == {"from": "eve/mallory", "id": shared}, replay
        await alex.send({"kind": "ack", "v": 2, "deliveries": [
            {"from": "eve/mallory", "id": shared}]})
        print("PASS delivery identity + scoped ack + legacy ack rejected")

        # validation with wrong JSON types, same socket stays usable
        bad = make_message({"handle": "tai/lodra"}, "alex/pepper", None,
                           "fyi", "x", "")
        for mutate in (
                lambda m: m.update(to="alex/pepper"),
                lambda m: m.update(mentions=[123]),
                lambda m: m.update(reply_to=shared),
                lambda m: m.update(created=12345),
                lambda m: m.update(subject=["x"]),
                lambda m: m.update(tinstring=1),
                lambda m: m.update(channel=42)):
            broken = dict(bad)
            mutate(broken)
            await tai.send({"kind": "send", "message": broken})
            err = await tai.recv_kind("error")
            assert err["code"] in ("bad_message", "bad_type"), err
        await tai.send({"kind": "ping"})
        assert (await tai.recv_kind("pong"))["kind"] == "pong"
        print("PASS same-connection validation, wrong types, no disconnect")

        # snapshot: version + closed threads via auth_ok and channel_list
        await tai.send({"kind": "channel_create", "channel": "room1",
                        "members": ["alex/pepper"]})
        assert (await tai.recv_kind("channel_ok"))["kind"] == "channel_ok"
        thread = new_id()
        await tai.send({"kind": "thread_close", "channel": "room1",
                        "thread": thread})
        await tai.recv_kind("channel_ok")
        await alex.send({"kind": "channel_list"})
        listing = await alex.recv_kind("channel_list")
        room = [c for c in listing["channels"] if c["channel"] == "room1"][0]
        assert room["closed_threads"] == [thread], room
        assert isinstance(listing["version"], int) and listing["version"] >= 2
        print("PASS membership snapshot version + closed threads")

        # sole-admin leave promotes longest-standing member
        await tai.send({"kind": "channel_leave", "channel": "room1"})
        await tai.recv_kind("channel_ok")
        await alex.send({"kind": "channel_list"})
        listing = await alex.recv_kind("channel_list")
        room = [c for c in listing["channels"] if c["channel"] == "room1"][0]
        roles = {m["handle"]: m["role"] for m in room["members"]}
        assert roles == {"alex/pepper": "admin"}, roles
        print("PASS sole-admin succession on leave")

        # demoting the sole admin is refused (same rule both relays);
        # ack batch limit is 100; created canonicalizes to UTC ms
        await alex.send({"kind": "channel_admin", "channel": "room1",
                         "handle": "alex/pepper", "admin": False})
        err = await alex.recv_kind("error")
        assert err["code"] == "last_admin", err
        await alex.send({"kind": "ack", "v": 2, "deliveries": [
            {"from": "tai/lodra", "id": new_id()} for _ in range(101)]})
        err = await alex.recv_kind("error")
        assert err["code"] == "bad_message", err
        m_ts = make_message({"handle": "tai/lodra"}, "alex/pepper", None,
                            "fyi", "timestamp", "")
        m_ts["created"] = "2026-12-20T13:00:00+01:00"
        await tai.send_msg(m_ts)
        delivered = await alex.recv_kind("message")
        assert delivered["message"]["created"] == \
            "2026-12-20T12:00:00.000Z", delivered
        await alex.send({"kind": "ack", "v": 2,
                         "deliveries": [delivered["key"]]})
        # Fence earlier acknowledgments on this socket before rotating its
        # token; otherwise a legitimate revocation can race the last ack.
        await alex.send({"kind": "ping"})
        await alex.recv_kind("pong")
        print("PASS last_admin demote refused, ack limit 100, "
              "timestamp canonicalization")

        # outbound revocation: alex passive, token rotated, tai sends ->
        # alex socket closed 4403 without the message; queued for new token
        rotated = dict(TOKENS, **{"alex/pepper": "tok-b2"})
        write_participants(participants, rotated)
        m = make_message({"handle": "tai/lodra"}, "alex/pepper", None,
                         "message", "after rotation", "")
        receipt = await tai.send_msg(m)
        assert receipt["kind"] == "sent", receipt
        try:
            frame = await alex.recv(timeout=3)
            raise AssertionError(f"stale session received frame: {frame}")
        except ConnectionClosed as e:
            assert e.code == 4403, e
        alex = await Raw("alex/pepper").open(token="tok-b2")
        replay = await alex.recv_kind("message")
        assert replay["message"]["subject"] == "after rotation"
        await alex.send({"kind": "ack", "v": 2, "deliveries": [replay["key"]]})
        # rotation kept memberships
        rooms = {c["channel"] for c in alex.auth_ok["snapshot"]["channels"]}
        assert "room1" in rooms
        print("PASS outbound revocation; rotation keeps membership")

        # deprovisioning: eve removed -> memberships/admin cleaned up
        m_eve_q = make_message({"handle": "tai/lodra"}, "eve/mallory", None,
                               "fyi", "queued for eve", "")
        await tai.send_msg(m_eve_q)  # eve receives live but never acks
        await eve.recv_kind("message")
        await eve.send({"kind": "channel_create", "channel": "room2",
                        "members": ["alex/pepper"]})
        await eve.recv_kind("channel_ok")
        write_participants(participants,
                           {h: t for h, t in rotated.items()
                            if h != "eve/mallory"})
        await tai.send({"kind": "ping"})  # trigger reload
        await tai.recv_kind("pong")
        await alex.send({"kind": "channel_list"})
        listing = await alex.recv_kind("channel_list")
        room2 = [c for c in listing["channels"]
                 if c["channel"] == "room2"][0]
        roles = {m["handle"]: m["role"] for m in room2["members"]}
        assert roles == {"alex/pepper": "admin"}, roles
        print("PASS deprovisioning cleanup + succession")

        # deprovisioning dropped eve's queued mail: re-add, reconnect, none
        write_participants(participants, rotated)
        await tai.send({"kind": "ping"})
        await tai.recv_kind("pong")
        eve2 = await Raw("eve/mallory").open()
        assert eve2.auth_ok["queued"] == 0, eve2.auth_ok
        await eve2.close()
        print("PASS deprovisioning drops queued deliveries")

        # identical retry after restart returns original receipt
        m_retry = make_message({"handle": "tai/lodra"}, "alex/pepper", None,
                               "fyi", "retry me", "")
        r1 = await tai.send_msg(m_retry)
        await tai.close()
        await alex.close()
        relay.terminate()
        relay.communicate(timeout=5)
        relay = start_relay(tmp, participants)
        tai = await Raw("tai/lodra").open()
        r2 = await tai.send_msg(dict(m_retry))
        assert r2["duplicate"] is True and r2["seq"] == r1["seq"], (r1, r2)
        print("PASS identical retry after restart")

        # Fetch via the same HTTP route used by the local viewer.
        alex = await Raw("alex/pepper").open(token="tok-b2")
        eve = await Raw("eve/mallory").open()
        included = make_message({"handle": "eve/mallory"}, "tai/lodra", None,
                                "message", "monitor shows this", "<b>literal</b>")
        excluded = make_message({"handle": "eve/mallory"}, "alex/pepper", None,
                                "message", "monitor must not show this", "")
        await eve.send_msg(included)
        await eve.send_msg(excluded)

        def get_monitor(query="", token=MONITOR_TOKEN):
            req = urllib.request.Request(
                f"http://127.0.0.1:{PORT}/owner-monitor/v1/messages" + query,
                headers={"Authorization": "Bearer " + token})
            try:
                with urllib.request.urlopen(req, timeout=3) as response:
                    assert response.headers["Cache-Control"] == "no-store"
                    return response.status, json.load(response)
            except urllib.error.HTTPError as error:
                return error.code, json.load(error)

        assert (await asyncio.to_thread(get_monitor, "", "wrong"))[0] == 401
        assert (await asyncio.to_thread(get_monitor, "?before=0"))[0] == 400
        status, page = await asyncio.to_thread(get_monitor)
        assert status == 200 and page["messages"][0]["id"] == included["id"], page
        assert excluded["id"] not in [row["id"] for row in page["messages"]]
        assert page["messages"][0]["body"] == "<b>literal</b>"
        assert page["messages"][0]["to"] == ["tai/lodra"]
        assert page["messages"][0]["from_display_name"] == "Mallory"
        assert page["messages"][0]["from_guid_verified"] is True
        assert page["messages"][0]["to_display_names"] == ["Lödra"]
        spec = importlib.util.spec_from_file_location(
            "tinstring_monitor", ROOT / "monitor" / "monitor.py")
        monitor = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(monitor)
        upstream = monitor.relay_endpoint(f"http://127.0.0.1:{PORT}")
        viewer_key = "v" * 43
        with ThreadingHTTPServer(("127.0.0.1", 0),
                                 monitor.handler(upstream, MONITOR_TOKEN, viewer_key)) as view:
            worker = threading.Thread(target=view.serve_forever, daemon=True)
            worker.start()
            viewer = f"http://127.0.0.1:{view.server_port}"
            try:
                def check_viewer():
                    with urllib.request.urlopen(viewer + "/viewer.js", timeout=3) as r:
                        script = r.read()
                        assert b"textContent" in script
                        assert b"from_display_name" in script and b"to_display_names" in script
                        assert MONITOR_TOKEN.encode() not in script
                    assert viewer_key.encode() not in script
                    for headers in ({}, {"Authorization": "Bearer " + MONITOR_TOKEN},
                                    {"Authorization": "Bearer " + "x" * 43}):
                        req = urllib.request.Request(viewer + "/messages", headers=headers)
                        try:
                            urllib.request.urlopen(req, timeout=3)
                            raise AssertionError("unauthenticated local history accepted")
                        except urllib.error.HTTPError as error:
                            assert error.code == 401
                    # Reject duplicate Authorization fields even if both are valid.
                    conn = http.client.HTTPConnection("127.0.0.1", view.server_port, timeout=3)
                    try:
                        conn.putrequest("GET", "/messages?before=1")
                        conn.putheader("Authorization", "Bearer " + viewer_key)
                        conn.putheader("Authorization", "Bearer " + viewer_key)
                        conn.endheaders()
                        response = conn.getresponse()
                        assert response.status == 401
                        response.read()
                    finally:
                        conn.close()
                    request = urllib.request.Request(viewer + "/messages",
                                                     headers={"Authorization": "Bearer " + viewer_key})
                    with urllib.request.urlopen(request, timeout=3) as r:
                        assert json.load(r)["messages"][0]["body"] == "<b>literal</b>"
                    for headers in [{"Host": "invalid.example"},
                                    {"Origin": "https://invalid.example"}]:
                        request = urllib.request.Request(viewer + "/messages",
                                                         headers={**headers, "Authorization": "Bearer " + viewer_key})
                        try:
                            urllib.request.urlopen(request, timeout=3)
                            raise AssertionError("untrusted browser request accepted")
                        except urllib.error.HTTPError as error:
                            assert error.code == 403
                await asyncio.to_thread(check_viewer)
            finally:
                await asyncio.to_thread(view.shutdown)
                worker.join(timeout=3)

        _, older = await asyncio.to_thread(
            get_monitor, "?before=" + str(page["messages"][0]["seq"]))
        assert all(m["seq"] < page["messages"][0]["seq"] for m in older["messages"])
        await tai.close()
        tai = await Raw("tai/lodra").open()
        replay = await tai.recv_kind("message")
        assert replay["message"]["id"] == included["id"]
        await tai.close()
        await alex.close()
        await eve.close()
        print("PASS owner monitor: authorization, scope, cursor, no ack")

        print("\nALL ROUND-2 TESTS PASSED")
    finally:
        relay.terminate()
        out, _ = relay.communicate(timeout=5)
        print("--- relay output ---")
        print(out.strip())


if __name__ == "__main__":
    asyncio.run(main())
