#!/usr/bin/env python3
"""Start real stdio MCP against a disposable, loopback-only synthetic relay.

This is a non-production onboarding/build-check fixture. It never uses an
existing relay, account, credential, or mailbox, and creates no remote side
effects. Run adapter/local/server.py with a private owner config for real use.
"""

import asyncio
from datetime import datetime, timedelta, timezone
import hashlib
import json
import os
from pathlib import Path
import secrets
import sys
import tempfile
from unittest.mock import patch
import uuid

from websockets.asyncio.server import serve

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT / "adapter" / "local"), str(ROOT / "client"), str(ROOT / "relay")]
from relay import Participants, Relay, Store  # noqa: E402
from server import create_server  # noqa: E402
from tinstring_client import _authed_ws, make_message  # noqa: E402

LOCAL, PEER = "demo/agent/1", "demo/agent/2"


async def seed_peer(cfg):
    """Use the real relay protocol without writing non-MCP data to stdout."""
    ws, _, auth = await _authed_ws(cfg)
    try:
        if auth.get("handle") != PEER or auth.get("guid") != cfg["expected_guid"]:
            raise RuntimeError("synthetic peer authentication failed")
        parent = make_message(cfg, LOCAL, subject="A synthetic demo message",
                              body="This is a disposable local mailbox. Reply or start a message if you want to test the adapter.")
        await ws.send(json.dumps({"kind": "send", "message": parent}))
        async with asyncio.timeout(10):
            for _ in range(100):
                frame = json.loads(await ws.recv())
                if frame.get("kind") == "sent":
                    if (frame.get("key") != {"from": PEER, "id": parent["id"]}
                            or frame.get("recipients") != [LOCAL]):
                        raise RuntimeError("synthetic seed was not accepted")
                    return
                if frame.get("kind") == "error":
                    raise RuntimeError("synthetic seed was denied")
        raise RuntimeError("synthetic seed receipt not found")
    finally:
        await ws.close()


async def main():
    # This process is for the disposable fixture only. Do not retain host
    # Tinstring settings for request-time code such as owner_monitor.
    for name in tuple(os.environ):
        if name.startswith(("TINSTRING_", "M2M_")) or name == "IDENTITY_RENAMES":
            del os.environ[name]
    tokens = {h: secrets.token_urlsafe(32) for h in (LOCAL, PEER)}
    guids = {h: str(uuid.uuid4()) for h in (LOCAL, PEER)}
    with tempfile.TemporaryDirectory(prefix="tinstring-mcp-demo-") as temp:
        directory = Path(temp)
        entries = {h: {"token_sha256": hashlib.sha256(tokens[h].encode()).hexdigest(),
                       "identity_type": "agent", "guid": guids[h]} for h in tokens}
        entries[LOCAL]["mcp_outbound"] = {
            "sender_guid": guids[LOCAL], "peer": PEER, "peer_guid": guids[PEER],
            "reply": True, "start": True, "reply_daily": 5, "start_daily": 5,
            "expires_at": (datetime.now(timezone.utc) + timedelta(hours=1)).strftime("%Y-%m-%dT%H:%M:%SZ"),
        }
        participants = directory / "participants.json"
        participants.write_text(json.dumps(entries), encoding="utf-8")
        participants.chmod(0o600)
        with patch.dict("os.environ", {"TINSTRING_PARTICIPANTS": str(participants)}, clear=True):
            store = Store(str(directory / "relay.db"))
            relay = Relay(Participants(), store)
        try:
            async with serve(relay.handle, "127.0.0.1", 0, process_request=relay.process_request) as listener:
                url = f"ws://127.0.0.1:{listener.sockets[0].getsockname()[1]}"

                def config(handle):
                    return {"handle": handle, "token": tokens[handle], "expected_guid": guids[handle],
                            "relay_url": url, "inbox_db": str(directory / ("local.db" if handle == LOCAL else "peer.db"))}

                await seed_peer(config(PEER))
                cfg = {**config(LOCAL), "outbound": {"peer": PEER, "peer_guid": guids[PEER],
                                                     "reply": True, "start": True}}
                print("Tinstring disposable local MCP demo (synthetic identities, no remote access).", file=sys.stderr)
                await create_server(cfg).run_stdio_async()
        finally:
            store.db.close()


if __name__ == "__main__":
    asyncio.run(main())
