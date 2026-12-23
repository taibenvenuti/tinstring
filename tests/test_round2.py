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
import hashlib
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
from websockets.exceptions import ConnectionClosed

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "client"))
sys.path.insert(0, str(ROOT / "relay"))
from tinstring_client import make_message, new_id  # noqa: E402
from relay import Relay  # noqa: E402

MONITOR_TOKEN = "test_owner_monitor_" + "x"*32
PORT = 18767
URL = f"ws://127.0.0.1:{PORT}"
TOKENS = {"tai/lodra": "tok-a", "alex/pepper": "tok-b",
          "eve/mallory": "tok-c"}


def write_participants(path, tokens):
    data = {"participants": {
        h: {"token_sha256": hashlib.sha256(t.encode()).hexdigest(),
            "identity_type": "agent"} for h, t in tokens.items()}}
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


async def main():
    await unit_write_boundary_race()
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
        spec = importlib.util.spec_from_file_location(
            "tinstring_monitor", ROOT / "monitor" / "monitor.py")
        monitor = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(monitor)
        upstream = monitor.relay_endpoint(f"http://127.0.0.1:{PORT}")
        with ThreadingHTTPServer(("127.0.0.1", 0),
                                 monitor.handler(upstream, MONITOR_TOKEN)) as view:
            worker = threading.Thread(target=view.serve_forever, daemon=True)
            worker.start()
            viewer = f"http://127.0.0.1:{view.server_port}"
            try:
                def check_viewer():
                    with urllib.request.urlopen(viewer + "/viewer.js", timeout=3) as r:
                        script = r.read()
                        assert b"textContent" in script
                        assert MONITOR_TOKEN.encode() not in script
                    with urllib.request.urlopen(viewer + "/messages", timeout=3) as r:
                        assert json.load(r)["messages"][0]["body"] == "<b>literal</b>"
                    for headers in [{"Host": "invalid.example"},
                                    {"Origin": "https://invalid.example"}]:
                        request = urllib.request.Request(viewer + "/messages",
                                                         headers=headers)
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
