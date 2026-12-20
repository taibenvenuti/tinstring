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
Worker parity: tests/worker_harness.mjs.

Run:  PYTHONPATH=<websockets> python tests/test_identity.py
"""

import asyncio
import hashlib
import json
import os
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
from m2m_client import make_message  # noqa: E402
from relay import (KNOWN_HANDLE_TYPES, parse_participants_detailed,  # noqa: E402
                   valid_handle)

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
    env = {**os.environ, "M2M_PORT": str(PORT), "M2M_HOST": "127.0.0.1",
           "M2M_DB": str(Path(tmp) / "relay.db"),
           "M2M_PARTICIPANTS": str(participants),
           "M2M_RATE_PER_HOUR": "10000", "M2M_RATE_BURST": "1000"}
    env.pop("M2M_TOKENS", None)
    env.pop("IDENTITY_RENAMES", None)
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


async def main():
    unit_tests()
    tmp = tempfile.mkdtemp(prefix="m2m-identity-")
    participants = Path(tmp) / "participants.json"
    entries = {
        "tai/muse/lodra": entry("tok-a", guid=G1, display_name="Lödra ✨"),
        "alex/dot/pepper": entry("tok-b", guid=G2, display_name="Pepper"),
        "eve/muse/mallory": entry("tok-c", guid=G1),  # duplicate guid
        "sam/muse/old": {"retired": True, "guid": G3,
                         "display_name": "Old Sam"},
        "kim/wibble/wobble": entry("tok-k", guid=G4),
        "jo/pepper": entry("tok-j"),  # legacy handle, generated guid
    }
    write_participants(participants, entries)
    relay = start_relay(tmp, participants)
    try:
        tai = await Raw("tai/muse/lodra", "tok-a").open(
            display_name="Impostor")
        assert tai.auth_ok["guid"] == G1, tai.auth_ok
        assert tai.auth_ok["display_name"] == "Lödra ✨", tai.auth_ok
        await tai.send({"kind": "channel_create", "channel": "id-room",
                        "members": ["alex/dot/pepper", "kim/wibble/wobble"]})
        await tai.recv_kind("channel_ok")
        alex = await Raw("alex/dot/pepper", "tok-b").open()
        assert alex.auth_ok["guid"] == G2
        presence = await tai.recv_kind("presence")
        assert presence["handle"] == "alex/dot/pepper", presence
        assert presence["guid"] == G2, presence
        assert presence["display_name"] == "Pepper", presence
        kim = await Raw("kim/wibble/wobble", "tok-k").open(
            display_name="Kimmy")
        assert kim.auth_ok["guid"] == G4
        assert kim.auth_ok["display_name"] == "Kimmy", kim.auth_ok
        listing = await tai.channel_list()
        members = {m["handle"]: m for c in listing["channels"]
                   if c["channel"] == "id-room" for m in c["members"]}
        assert members["tai/muse/lodra"]["guid"] == G1
        assert members["tai/muse/lodra"]["display_name"] == "Lödra ✨"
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
        assert tai2.auth_ok["queued"] == 2, tai2.auth_ok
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
        tmp2 = tempfile.mkdtemp(prefix="m2m-identity-renames-")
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
