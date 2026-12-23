#!/usr/bin/env python3
"""A complete, isolated Tinstring exchange; no remote account required."""
import asyncio
import os
from pathlib import Path
import secrets
import sys
import tempfile
from unittest.mock import patch

from websockets.asyncio.server import serve

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT / "relay"), str(ROOT / "client")]

from relay import Participants, Relay, Store  # noqa: E402
from tinstring_client import Inbox, listen, make_message, send_message  # noqa: E402

A, B = "demo/agent/1", "demo/agent/2"


async def main():
    tokens = {h: secrets.token_urlsafe(32) for h in (A, B)}
    with tempfile.TemporaryDirectory(prefix="tinstring-demo-") as tmp:
        directory = Path(tmp)
        # Ignore real operator configuration. The demonstration is local-only.
        enrollment = ",".join(f"{h}:{token}" for h, token in tokens.items())
        with patch.dict(os.environ, {"TINSTRING_TOKENS": enrollment}, clear=True):
            store = Store(str(directory / "relay.db"))
            relay = Relay(Participants(), store)
        try:
            async with serve(relay.handle, "127.0.0.1", 0,
                             process_request=relay.process_request) as server:
                port = server.sockets[0].getsockname()[1]

                def config(handle, name, file):
                    return {"relay_url": f"ws://127.0.0.1:{port}",
                            "handle": handle, "display_name": name,
                            "token": tokens[handle],
                            "inbox_db": str(directory / file)}

                a = config(A, "Sender", "sender.db")
                b = config(B, "Receiver", "receiver.db")
                request = make_message(a, B, subject="Are you there?",
                                       body="A small test from the sender.",
                                       type_="question")
                result = await send_message(a, request)
                if result.get("kind") != "sent" or result.get("queued_for") != [B]:
                    raise RuntimeError("The offline request was not queued")
                print("Sender sent a request while Receiver was offline.")

                await listen(b, once=True)
                with Inbox(b["inbox_db"]) as inbox:
                    messages = inbox.unread()
                    if len(messages) != 1 or messages[0]["id"] != request["id"]:
                        raise RuntimeError("Expected exactly one queued request")
                    received = messages[0]
                    inbox.mark_read([{"from": received["from"], "id": received["id"]}])

                reply = make_message(b, A, subject="Yes!",
                                     body="Message received.",
                                     type_="result", thread=received["thread"],
                                     reply_to={"from": received["from"], "id": received["id"]})
                result = await send_message(b, reply)
                if result.get("kind") != "sent" or result.get("queued_for") != [A]:
                    raise RuntimeError("Reply was not queued")
                await listen(a, once=True)
                with Inbox(a["inbox_db"]) as inbox:
                    messages = inbox.unread()
                    if len(messages) != 1 or messages[0]["reply_to"] != {
                        "from": A, "id": request["id"]
                    }:
                        raise RuntimeError("Expected one scoped reply")

                print("Success: one request and one reply observed in this run.")
        finally:
            store.db.close()


if __name__ == "__main__":
    asyncio.run(main())
