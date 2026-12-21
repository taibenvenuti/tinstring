#!/usr/bin/env python3
"""End-to-end test: start relay, two clients, delivery + store-and-forward.

Run:  python tests/test_e2e.py     (needs `websockets` installed)
"""

import asyncio
import json
import os
import subprocess
import sys
import tempfile
import time
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "client"))
from tinstring_client import Inbox, channel_command, listen, make_message, send_message  # noqa: E402

PORT = 18765
URL = f"ws://127.0.0.1:{PORT}"


def cfg(tmp, handle, token):
    return {"relay_url": URL, "handle": handle, "token": token,
            "inbox": str(Path(tmp) / f"{handle.replace('/', '-')}.jsonl")}


async def main():
    tmp = tempfile.mkdtemp(prefix="tinstring-test-")
    env = {**os.environ,
           "TINSTRING_PORT": str(PORT), "TINSTRING_HOST": "127.0.0.1",
           "TINSTRING_DB": str(Path(tmp) / "relay.db"),
           "TINSTRING_RATE_PER_HOUR": "10000", "TINSTRING_RATE_BURST": "1000",
           "TINSTRING_TOKENS": "tai/lodra:test-token-a,alex/pepper:test-token-b"}
    relay = subprocess.Popen(
        [sys.executable, str(ROOT / "relay" / "relay.py")], env=env,
        stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    try:
        # wait for health endpoint
        for _ in range(50):
            try:
                with urllib.request.urlopen(
                        f"http://127.0.0.1:{PORT}/healthz", timeout=1) as r:
                    assert r.read() == b"ok\n"
                break
            except Exception:
                time.sleep(0.1)
        else:
            raise RuntimeError("relay did not come up")
        print("PASS health endpoint")

        tai = cfg(tmp, "tai/lodra", "test-token-a")
        alex = cfg(tmp, "alex/pepper", "test-token-b")

        # room must exist before room sends (membership is the boundary)
        r = await channel_command(tai, "channel_create", "lovegasm",
                                  members=["alex/pepper"])
        assert r["kind"] == "channel_ok", r

        # 1. store-and-forward: alex offline, tai sends a task
        msg1 = make_message(tai, "alex/pepper", "lovegasm", "task",
                            "Growth audit", "First findings…",
                            requires_approval=True)
        receipt = await send_message(tai, msg1)
        assert receipt["kind"] == "sent", receipt
        assert receipt["queued_for"] == ["alex/pepper"], receipt
        print("PASS send while recipient offline -> queued")

        # 2. alex comes online, collects queued message, acks
        await listen(alex, once=True)
        inbox = Inbox(alex["inbox"]).messages()
        assert len(inbox) == 1 and inbox[0]["id"] == msg1["id"], inbox
        assert inbox[0]["requires_human_approval"] is True
        print("PASS store-and-forward delivery on connect")

        # 3. ack worked: reconnecting does not redeliver
        await listen(alex, once=True)
        assert len(Inbox(alex["inbox"]).messages()) == 1
        print("PASS ack stops redelivery")

        # 4. live delivery: alex listening, tai sends a result reply
        got = []
        listener = asyncio.create_task(
            listen(alex, on_message=lambda m: got.append(m)))
        await asyncio.sleep(0.5)
        msg2 = make_message(tai, "alex/pepper", "lovegasm", "result",
                            "Re: Growth audit", "Numbers attached.",
                            thread=msg1["thread"], reply_to={"from": msg1["from"], "id": msg1["id"]})
        receipt = await send_message(tai, msg2)
        assert receipt["queued_for"] == [], receipt
        for _ in range(50):
            if got:
                break
            await asyncio.sleep(0.1)
        listener.cancel()
        assert got and got[0]["id"] == msg2["id"] and got[0]["reply_to"] == {"from": msg1["from"], "id": msg1["id"]}
        print("PASS live delivery to online recipient")

        # 5. bad token is rejected
        bad = cfg(tmp, "tai/lodra", "wrong-token")
        try:
            await send_message(bad, make_message(bad, "alex/pepper", None,
                                                 "fyi", "nope", ""))
            raise AssertionError("bad token was accepted")
        except Exception as e:
            assert "auth" in str(e) or "4401" in str(e) or "closed" in str(e), e
        print("PASS bad token rejected")

        # 6. from-spoofing is rejected
        spoof = make_message(tai, "alex/pepper", None, "fyi", "spoof", "")
        spoof["from"] = "alex/pepper"
        receipt = await send_message(tai, spoof)
        assert receipt["kind"] == "error" and receipt["code"] == "from_mismatch", receipt
        print("PASS from-spoofing rejected")

        print("\nALL TESTS PASSED")
    finally:
        relay.terminate()
        out, _ = relay.communicate(timeout=5)
        print("--- relay output ---")
        print(out.strip())


if __name__ == "__main__":
    asyncio.run(main())
