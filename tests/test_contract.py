#!/usr/bin/env python3
"""Contract tests for the audit fixes, against the Python relay.

Covers: idempotent retry / id_conflict, direct vs room access boundary,
broadcast removal, not_members/unknown partial success, removal drops
queued room mail, durable client inbox states, validation without
disconnect (same socket). Worker parity: tests/worker_harness.mjs.

Run:  PYTHONPATH=<websockets> python tests/test_contract.py
"""

import asyncio
import json
import os
import subprocess
import sys
import tempfile
import time
import tomllib
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "client"))
from tinstring_client import Inbox, channel_command, listen, make_message, send_message  # noqa: E402

PORT = 18766
URL = f"ws://127.0.0.1:{PORT}"


def cfg(tmp, handle, token):
    return {"relay_url": URL, "handle": handle, "token": token,
            "inbox": str(Path(tmp) / f"{handle.replace('/', '-')}.jsonl")}


def check_adapter_route_examples():
    """Uncommenting the documented routes must configure top-level domains."""
    for filename, host in (
        ("wrangler.toml", "mcp.example.com"),
        ("wrangler.auth.toml", "auth.example.com"),
    ):
        source = (ROOT / "adapter" / "tinstring" / filename).read_text(encoding="utf-8")
        assert source.count("# routes =") == 1, filename
        original = tomllib.loads(source)
        assert "routes" not in original, filename
        enabled = tomllib.loads(source.replace("# routes =", "routes =", 1))
        assert enabled.pop("routes", None) == [
            {"pattern": host, "custom_domain": True}
        ], filename
        assert enabled == original, filename
    print("PASS documented adapter routes configure only top-level custom domains")


async def main():
    check_adapter_route_examples()
    tmp = tempfile.mkdtemp(prefix="tinstring-contract-")
    env = {**os.environ,
           "TINSTRING_PORT": str(PORT), "TINSTRING_HOST": "127.0.0.1",
           "TINSTRING_DB": str(Path(tmp) / "relay.db"),
           "TINSTRING_RATE_PER_HOUR": "10000", "TINSTRING_RATE_BURST": "1000",
           "TINSTRING_TOKENS": "tai/lodra:tok-a,alex/pepper:tok-b,eve/mallory:tok-c"}
    relay = subprocess.Popen(
        [sys.executable, str(ROOT / "relay" / "relay.py")], env=env,
        stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    try:
        for _ in range(50):
            try:
                with urllib.request.urlopen(
                        f"http://127.0.0.1:{PORT}/healthz", timeout=1) as r:
                    assert r.read() == b"ok\n"
                break
            except Exception:
                time.sleep(0.1)
        tai, alex, eve = (cfg(tmp, "tai/lodra", "tok-a"),
                          cfg(tmp, "alex/pepper", "tok-b"),
                          cfg(tmp, "eve/mallory", "tok-c"))

        # direct mail + idempotent retry + changed retry
        m1 = make_message(tai, "alex/pepper", None, "task", "Audit", "body")
        r1 = await send_message(tai, m1)
        assert r1["kind"] == "sent" and r1["duplicate"] is False, r1
        r2 = await send_message(tai, dict(m1))
        assert r2["duplicate"] is True and r2["seq"] == r1["seq"], r2
        assert r2["recipients"] == r1["recipients"], r2
        changed = dict(m1, body="different")
        r3 = await send_message(tai, changed)
        assert r3["kind"] == "error" and r3["code"] == "id_conflict", r3
        print("PASS idempotent retry / id_conflict")

        # exactly one delivery despite retry; durable inbox states
        await listen(alex, once=True)
        box = Inbox(alex["inbox"])
        msgs = box.messages()
        assert len(msgs) == 1 and msgs[0]["id"] == m1["id"], msgs
        assert len(box.unread()) == 1
        box.mark_read([{"from": m1["from"], "id": m1["id"]}])
        assert Inbox(alex["inbox"]).unread() == []  # survives reopen
        print("PASS single delivery + durable unread/read state")

        # legacy broadcast removed in direct mail
        r = await send_message(tai, make_message(tai, ["all"], None, "fyi", "hi", ""))
        assert r["code"] == "broadcast_removed", r
        print("PASS direct broadcast removed")

        # unknown recipient = partial success
        r = await send_message(tai, make_message(
            tai, ["alex/pepper", "ghost/nobody"], None, "fyi", "hi", ""))
        assert r["kind"] == "sent" and r["unknown"] == ["ghost/nobody"], r
        assert r["recipients"] == ["alex/pepper"], r
        print("PASS unknown recipient partial success")

        # room: create, member send, non-member named + sender excluded
        r = await channel_command(tai, "channel_create", "lovegasm",
                                  members=["alex/pepper"])
        assert r["kind"] == "channel_ok", r
        r = await send_message(tai, make_message(
            tai, ["all"], "lovegasm", "message", "room hi", ""))
        assert r["recipients"] == ["alex/pepper"], r
        r = await send_message(tai, make_message(
            tai, ["alex/pepper", "eve/mallory"], "lovegasm", "message", "x", ""))
        assert r["not_members"] == ["eve/mallory"], r
        assert r["recipients"] == ["alex/pepper"], r
        # non-member cannot post; unknown room rejected
        r = await send_message(eve, make_message(
            eve, ["all"], "lovegasm", "message", "sneak", ""))
        assert r["code"] == "not_member", r
        r = await send_message(tai, make_message(
            tai, ["all"], "no-such-room", "message", "x", ""))
        assert r["code"] == "unknown_channel", r
        print("PASS room membership boundary")

        # removal drops queued room mail: queue for alex, remove alex, reconnect
        await listen(alex, once=True)  # drain + ack everything so far
        m2 = make_message(tai, ["all"], "lovegasm", "message", "queued", "")
        r = await send_message(tai, m2)
        assert r["queued_for"] == ["alex/pepper"], r
        r = await channel_command(tai, "channel_remove", "lovegasm",
                                  handle="alex/pepper")
        assert r["kind"] == "channel_ok", r
        before = len(Inbox(alex["inbox"]).messages())
        await listen(alex, once=True)
        after = Inbox(alex["inbox"]).messages()
        assert len(after) == before and all(m["id"] != m2["id"] for m in after)
        print("PASS removal drops queued room mail")

        # validation error does not kill the SAME connection: bad frame,
        # then a good send on the identical socket
        from websockets.asyncio.client import connect as ws_connect
        async with ws_connect(URL) as ws:
            await ws.send(json.dumps(
                {"kind": "auth", "handle": "tai/lodra", "token": "tok-a"}))
            assert json.loads(await ws.recv())["kind"] == "auth_ok"
            bad = make_message(tai, "alex/pepper", None, "fyi", "x",
                               "y" * 20001)
            await ws.send(json.dumps({"kind": "send", "message": bad}))
            err = json.loads(await ws.recv())
            assert err["kind"] == "error", err
            good = make_message(tai, "alex/pepper", None, "fyi",
                                "still alive", "")
            await ws.send(json.dumps({"kind": "send", "message": good}))
            receipt = json.loads(await ws.recv())
            assert receipt["kind"] == "sent", receipt
        print("PASS validation error without disconnect (same socket)")

        print("\nALL CONTRACT TESTS PASSED")
    finally:
        relay.terminate()
        out, _ = relay.communicate(timeout=5)
        print("--- relay output ---")
        print(out.strip())


if __name__ == "__main__":
    asyncio.run(main())
