#!/usr/bin/env python3
"""Operator-managed room invitations through the actual Python websocket relay."""
import asyncio
from contextlib import asynccontextmanager
import hashlib
import json
import os
from pathlib import Path
import socket
import sqlite3
import tempfile
import uuid

import test_round2 as harness

a, b, c, d = "test/admin", "test/member", "test/outsider", "test/restricted"
handles = (a, b, c, d)
room = "managed"
harness.TOKENS = {h: h for h in handles}
with socket.socket() as sock:
    sock.bind(("127.0.0.1", 0))
    harness.PORT = sock.getsockname()[1]
harness.URL = f"ws://127.0.0.1:{harness.PORT}"


async def main():
    with tempfile.TemporaryDirectory() as tmp:
        path = Path(tmp) / "participants.json"
        entries = {h: {"token_sha256": hashlib.sha256(h.encode()).hexdigest(),
                       "guid": str(uuid.uuid4()), "identity_type": "agent"}
                   for h in handles}
        entries[d]["mcp_outbound"] = None

        def write_entries():
            path.write_text(json.dumps(entries))

        write_entries()

        @asynccontextmanager
        async def running(policy=None, current=handles):
            os.environ.pop("M2M_ROOM_INVITATIONS", None)
            if policy is None:
                os.environ.pop("TINSTRING_ROOM_INVITATIONS", None)
            else:
                os.environ["TINSTRING_ROOM_INVITATIONS"] = (
                    policy if isinstance(policy, str) else json.dumps(policy))
            proc = harness.start_relay(tmp, path)
            clients = {}
            try:
                for h in current:
                    clients[h] = await harness.Raw(h).open()
                yield clients
            finally:
                for client in clients.values():
                    await client.close()
                proc.terminate()
                proc.communicate(timeout=5)

        async def req(client, kind, expected="channel_ok", **fields):
            await client.send({"kind": kind, **fields})
            return await client.recv_kind(expected)

        async def invite(client, target, code=None, channel=room, **extra):
            result = await req(client, "channel_invite",
                               "error" if code else "channel_ok",
                               channel=channel, handle=target, **extra)
            if code:
                assert result["code"] == code, result
            return result

        async def mail(client, sender, target, subject, expected="sent"):
            return await req(client, "send", expected,
                             message=harness.make_message(
                                 {"handle": sender}, target, room, "message",
                                 subject, "synthetic", requires_approval=False))

        def rows(query, params=()):
            with sqlite3.connect(Path(tmp) / "relay.db") as db:
                return db.execute(query, params).fetchall()

        def room_rows(client):
            return req(client, "channel_list", "channel_list")

        async with running() as clients:
            await req(clients[a], "channel_create", channel=room, members=[b, d])
            await req(clients[a], "channel_create", channel="legacy", members=[b])
            epoch = rows("SELECT epoch FROM room_epochs WHERE channel=?", (room,))[0][0]
            assert (await mail(clients[c], c, a, "outside", "error"))["code"] == "not_member"
            await mail(clients[a], a, b, "before")
            await clients[b].recv_kind("message")

        def owner(guids=(), epoch=epoch):
            return {room: {"room_epoch": epoch, "mode": "owner_approved",
                           "approved_guids": list(guids)}}

        old_guid = entries[c]["guid"]
        async with running(owner()) as clients:
            before = rows("SELECT * FROM channel_members WHERE channel=?", (room,))
            deliveries = rows("SELECT * FROM deliveries")
            await invite(clients[c], c, "not_admin")
            await invite(clients[b], c, "not_admin")
            await invite(clients[a], c, "invite_denied", mode="admins",
                         approved_guids=[old_guid])
            assert rows("SELECT * FROM channel_members WHERE channel=?", (room,)) == before
            assert rows("SELECT * FROM deliveries") == deliveries
            assert not (await room_rows(clients[c]))["channels"]
            await req(clients[a], "channel_admin", channel=room, handle=b, admin=True)
            await req(clients[a], "channel_admin", channel=room, handle=d, admin=True)
            await invite(clients[b], c, "invite_denied")
            await invite(clients[d], c, "mcp_scope_denied")
            await invite(clients[a], c, channel="legacy")

        async with running(owner([old_guid])) as clients:
            await invite(clients[b], c)
            assert (await invite(clients[a], c))["already_member"]
            assert not clients[c].auth_ok["queued"]
            assert not rows("SELECT * FROM deliveries WHERE recipient=?", (c,))
            await mail(clients[a], a, c, "after")
            assert (await clients[c].recv_kind("message"))["message"]["subject"] == "after"

        async with running(owner()) as clients:
            assert clients[c].auth_ok["queued"] == 1
            assert room in [ch["channel"] for ch in (await room_rows(clients[c]))["channels"]]
            await req(clients[a], "channel_remove", channel=room, handle=c)
            await invite(clients[a], c, "invite_denied")

        renamed = "test/renamed"
        entries[renamed] = entries.pop(c)
        harness.TOKENS[renamed] = c
        write_entries()
        active = (a, b, renamed, d)
        async with running(owner([old_guid]), current=active) as clients:
            await invite(clients[a], renamed)
            await req(clients[a], "channel_remove", channel=room, handle=renamed)
            entries[renamed]["guid"] = str(uuid.uuid4())
            write_entries()
            await invite(clients[a], renamed, "invite_denied")

        current_guid = entries[renamed]["guid"]
        async with running(owner([current_guid]), current=active) as clients:
            await invite(clients[a], renamed)
            await req(clients[a], "channel_remove", channel=room, handle=renamed)

        bad_policies = [None, "{", {room: None}, owner([current_guid], "0" * 32),
                        owner([current_guid, current_guid.upper()]),
                        owner([current_guid, old_guid + "\n"]),
                        owner([current_guid, None]), {room: {"mode": "admins"}},
                        {room: {"mode": "admins", "room_epoch": epoch, "extra": True}}]
        for policy in bad_policies:
            async with running(policy, current=active) as clients:
                await invite(clients[a], renamed, "invite_denied")

        delegated = {room: {"mode": "admins", "room_epoch": epoch}}
        async with running(delegated, current=active) as clients:
            await invite(clients[d], renamed, "mcp_scope_denied")
            # A still-current authorized admin remains sufficient only in
            # the explicit delegated mode.
            await invite(clients[b], renamed)
            entries[b]["guid"] = str(uuid.uuid4())
            write_entries()
            await req(clients[a], "channel_remove", channel=room, handle=renamed)
            await invite(clients[b], renamed, "invite_denied")
            for h in (d, b):
                await req(clients[a], "channel_remove", channel=room, handle=h)
            await req(clients[a], "channel_leave", channel=room)
            failure = await req(clients[a], "channel_create", "error",
                                channel=room, members=[renamed])
            assert failure["code"] == "invite_denied", failure
            assert not rows("SELECT * FROM channels WHERE name=?", (room,))

        async with running(current=active) as clients:
            failure = await req(clients[a], "channel_create", "error",
                                channel=room, members=[renamed])
            assert failure["code"] == "invite_denied", failure
            await req(clients[a], "channel_create", channel="new-legacy",
                      members=[renamed])

        # Merely naming a room in config reserves it, before any invitation.
        async with running({"reserved": {"mode": "owner_approved",
                                         "room_epoch": epoch, "approved_guids": []}},
                           current=active):
            pass
        async with running(current=active) as clients:
            failure = await req(clients[a], "channel_create", "error",
                                channel="reserved", members=[renamed])
            assert failure["code"] == "invite_denied"
            await req(clients[a], "channel_create", channel="unrelated")
        async with running('{"legacy":NaN}', current=active) as clients:
            failure = await req(clients[a], "channel_create", "error",
                                channel="invalid-global")
            assert failure["code"] == "invite_denied"

        # Simulate same-name recreation by a predecessor or offline operator.
        # The existing epoch trigger assigns a distinct incarnation.
        with sqlite3.connect(Path(tmp) / "relay.db") as db:
            db.execute("INSERT INTO channels VALUES (?,?,?,?)", (room,a,1001,"2026-01-01"))
            db.execute("INSERT INTO channel_members VALUES (?,?,?,?)", (room,a,"admin","2026-01-01"))
        current_epoch = rows("SELECT epoch FROM room_epochs WHERE channel=?", (room,))[0][0]
        assert epoch != current_epoch
        async with running(delegated, current=active) as clients:
            await invite(clients[a], renamed, "invite_denied")
        async with running(owner([current_guid], current_epoch), current=active) as clients:
            await invite(clients[a], renamed)
        print("PASS room invitations: legacy, owner-approved, GUID/epoch, malformed, sticky, delegated")


if __name__ == "__main__":
    asyncio.run(main())
