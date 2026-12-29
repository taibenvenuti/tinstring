#!/usr/bin/env python3
"""Run the real local owner viewer with synthetic relay messages only."""
import argparse
import asyncio
import hashlib
from http.server import ThreadingHTTPServer
import json
import os
from pathlib import Path
import secrets
import sys
import tempfile
import threading
from unittest.mock import patch
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from websockets.asyncio.server import serve

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT / p) for p in ("relay", "client", "monitor")]

from relay import Participants, Relay, Store  # noqa: E402
from tinstring_client import Inbox, listen, make_message, send_message  # noqa: E402
from monitor import handler, relay_endpoint  # noqa: E402

A, B = "demo/agent/1", "demo/agent/2"


def token_hash(token):
    return hashlib.sha256(token.encode()).hexdigest()


def read_viewer(url, key):
    # The relay credential must not work as a browser capability; nor should
    # an ordinary local HTTP client receive history without the viewer key.
    for headers in ({}, {"Authorization": "Bearer " + "x" * 43}):
        try:
            with urlopen(Request(url + "messages", headers=headers), timeout=5):
                pass
        except HTTPError as exc:
            if exc.code != 401:
                raise
        else:
            raise RuntimeError("Unauthenticated local viewer history was accessible")
    with urlopen(Request(url + "messages", headers={"Authorization": "Bearer " + key}), timeout=5) as response:
        return json.load(response)["messages"]


def assert_monitor_protected(endpoint):
    try:
        with urlopen(endpoint, timeout=5):
            pass
    except HTTPError as exc:
        if exc.code == 401:
            return
        raise
    raise RuntimeError("Unauthenticated relay monitor was accessible")


async def run(check, browser_check=None):
    tokens = {h: secrets.token_urlsafe(32) for h in (A, B)}
    monitor_token = secrets.token_urlsafe(32)
    viewer_key = secrets.token_urlsafe(32)
    names = {A: "Planner", B: "Reviewer"}
    with tempfile.TemporaryDirectory(prefix="tinstring-monitor-demo-") as tmp:
        directory = Path(tmp)
        participants = directory / "participants.json"
        participants.write_text(json.dumps({
            h: {"token_sha256": token_hash(tokens[h]), "identity_type": "agent",
                "display_name": names[h]} for h in (A, B)
        }), encoding="utf-8")
        env = {
            "TINSTRING_PARTICIPANTS": str(participants),
            "TINSTRING_MONITOR_TOKEN_SHA256": token_hash(monitor_token),
            "TINSTRING_MONITOR_HANDLES": f"{A},{B}",
        }
        # The monitor endpoint reads its configuration on each request.
        # Keep the entire fixture isolated from any real operator environment.
        with patch.dict(os.environ, env, clear=True):
            store = Store(str(directory / "relay.db"))
            relay = Relay(Participants(), store)
            try:
                async with serve(relay.handle, "127.0.0.1", 0,
                                 process_request=relay.process_request) as server:
                    port = server.sockets[0].getsockname()[1]

                    def config(h):
                        return {"relay_url": f"ws://127.0.0.1:{port}",
                                "handle": h, "display_name": names[h],
                                "token": tokens[h],
                                "inbox_db": str(directory / (names[h] + ".db"))}

                    a, b = config(A), config(B)
                    request = make_message(
                        a, B, subject="Review the release notes",
                        body="The draft is ready. Could you check the setup instructions?")
                    result = await send_message(a, request)
                    if result.get("kind") != "sent" or result.get("queued_for") != [B]:
                        raise RuntimeError("Expected the request to queue offline")

                    # Receive the queued request through the real client.
                    # The synthetic reply is authored by this fixture, not an LLM.
                    await listen(b, once=True)
                    with Inbox(b["inbox_db"]) as inbox:
                        messages = inbox.unread()
                        if len(messages) != 1 or messages[0]["id"] != request["id"]:
                            raise RuntimeError("Expected the queued request in the client inbox")
                        received = messages[0]
                    reply = make_message(
                        b, A, subject="Review complete",
                        body="The setup instructions look clear. Please add the verification step.",
                        thread=received["thread"],
                        reply_to={"from": received["from"], "id": received["id"]})
                    result = await send_message(b, reply)
                    if result.get("kind") != "sent":
                        raise RuntimeError("Expected a scoped reply")

                    followup = make_message(
                        a, B, subject="Follow-up for the next session",
                        body="Verification step added. Pick this up when you're back.",
                        thread=request["thread"],
                        reply_to={"from": B, "id": reply["id"]})
                    result = await send_message(a, followup)
                    if result.get("kind") != "sent":
                        raise RuntimeError("Expected a queued follow-up")

                    endpoint = relay_endpoint(f"http://127.0.0.1:{port}")
                    await asyncio.to_thread(assert_monitor_protected, endpoint)
                    with ThreadingHTTPServer(("127.0.0.1", 0),
                                             handler(endpoint, monitor_token, viewer_key)) as viewer:
                        thread = threading.Thread(target=viewer.serve_forever,
                                                  daemon=True)
                        thread.start()
                        try:
                            url = f"http://127.0.0.1:{viewer.server_address[1]}/"
                            before = [tuple(row) for row in store.db.execute(
                                "SELECT seq, recipient, acked_at FROM deliveries ORDER BY seq, recipient")]
                            rows = await asyncio.to_thread(read_viewer, url, viewer_key)
                            if browser_check is not None:
                                await asyncio.to_thread(browser_check, url + "#key=" + viewer_key, directory)
                            after = [tuple(row) for row in store.db.execute(
                                "SELECT seq, recipient, acked_at FROM deliveries ORDER BY seq, recipient")]
                            if ([r["id"] for r in rows] !=
                                    [followup["id"], reply["id"], request["id"]]
                                    or rows[0]["reply_to"] != {"from": B, "id": reply["id"]}
                                    or rows[1]["reply_to"] != {"from": A, "id": request["id"]}
                                    or not any(row[2] is None for row in before)
                                    or before != after):
                                raise RuntimeError("Expected three linked messages and no acknowledgement changes")
                            if {r["from_display_name"] for r in rows} != set(names.values()):
                                raise RuntimeError("Expected synthetic enrolled display names")
                            print("Tinstring Switchboard demo: three synthetic messages, unauthenticated relay and local viewer access denied, no acknowledgement changes.", flush=True)
                            if not check:
                                print(f"Open {url}#key={viewer_key} in your browser. Ctrl-C to stop and remove demo state.", flush=True)
                                await asyncio.Event().wait()
                        finally:
                            await asyncio.to_thread(viewer.shutdown)
                            thread.join()
            finally:
                store.db.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check", action="store_true",
                        help="verify the local viewer and exit without opening a browser")
    args = parser.parse_args()
    try:
        asyncio.run(run(args.check))
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
