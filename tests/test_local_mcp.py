#!/usr/bin/env python3
"""Synthetic local stdio MCP/relay acceptance, with no external accounts."""

import asyncio
from contextlib import asynccontextmanager
import hashlib
import json
import os
from pathlib import Path
import secrets
import subprocess
import sys
import tempfile
from types import SimpleNamespace
from unittest.mock import patch
import uuid

from mcp import ClientSession, StdioServerParameters
from mcp.client.stdio import stdio_client
from websockets.asyncio.server import serve

ROOT = Path(__file__).resolve().parents[1]
LOCAL = ROOT / "adapter" / "local"
sys.path[:0] = [str(LOCAL), str(ROOT / "client"), str(ROOT / "relay")]
import tinstring_client as client  # noqa: E402
from relay import Participants, Relay, Store  # noqa: E402
from server import load_config  # noqa: E402
from local_sync import (LocalBoundaryError, bind_db, binding, list_local,
                        mark_local_read, read_local_message, sync_pending,
                        validated_delivery)  # noqa: E402

PYTHON = sys.executable
CHILD_ENV = {k: v for k, v in os.environ.items()
             if k in ("PATH", "HOME", "LANG", "LC_ALL", "SYSTEMROOT", "TEMP", "TMP")}


def require_denial(call):
    try:
        call()
    except LocalBoundaryError:
        return
    raise AssertionError("expected a local boundary denial")


async def require_async_denial(call):
    try:
        await call()
    except LocalBoundaryError:
        return
    raise AssertionError("expected a local boundary denial")


@asynccontextmanager
async def fixture(count=2, *, rate_burst=None):
    with tempfile.TemporaryDirectory(prefix="tinstring-local-mcp-") as temp:
        directory = Path(temp)
        handles = [f"fixture/agent/{i + 1}" for i in range(count)]
        tokens = {h: secrets.token_urlsafe(32) for h in handles}
        guids = {h: str(uuid.uuid4()) for h in handles}
        participants = directory / "participants.json"
        participants.write_text(json.dumps({h: {
            "token_sha256": hashlib.sha256(tokens[h].encode()).hexdigest(),
            "identity_type": "agent", "guid": guids[h],
        } for h in handles}), encoding="utf-8")
        relay_env = {"TINSTRING_PARTICIPANTS": str(participants)}
        if rate_burst is not None:
            relay_env["TINSTRING_RATE_BURST"] = str(rate_burst)
        with patch.dict(os.environ, relay_env, clear=True):
            store = Store(str(directory / "relay.db"))
            relay = Relay(Participants(), store)
            try:
                async with serve(relay.handle, "127.0.0.1", 0,
                                 process_request=relay.process_request) as server:
                    port = server.sockets[0].getsockname()[1]
                    cfgs = [{"handle": h, "token": tokens[h],
                             "expected_guid": guids[h],
                             "relay_url": f"ws://127.0.0.1:{port}",
                             "inbox_db": str(directory / f"participant-{i}.db")}
                            for i, h in enumerate(handles)]
                    yield directory, cfgs
            finally:
                store.db.close()


async def send(sender, target, subject, **kwargs):
    message = client.make_message(sender, target, subject=subject,
                                  body="Synthetic fixture", **kwargs)
    receipt = await client.send_message(sender, message)
    assert receipt.get("kind") == "sent", receipt
    return message, receipt


async def test_delivery():
    async with fixture(3) as (_, (a, b, c)):
        assert list_local(b) == {"initialized": False, "messages": [], "next_after": None}
        msg, receipt = await send(a, b["handle"], "Offline one")
        assert receipt["queued_for"] == [b["handle"]]
        duplicate_id = client.make_message(c, b["handle"], subject="Offline two", body="Fixture")
        duplicate_id["id"] = msg["id"]
        assert (await client.send_message(c, duplicate_id))["queued_for"] == [b["handle"]]
        wrong = {**b, "expected_guid": str(uuid.uuid4())}
        await require_async_denial(lambda: sync_pending(wrong))
        assert not Path(b["inbox_db"]).exists()

        def fail_before(*args, **kwargs):
            raise RuntimeError("synthetic before-commit failure")

        async def fail_after(*args, **kwargs):
            raise RuntimeError("synthetic after-commit failure")

        with patch.object(client.Inbox, "append", fail_before):
            try:
                await sync_pending(b)
            except RuntimeError as exc:
                assert str(exc) == "synthetic before-commit failure"
            else:
                raise AssertionError("expected precommit failpoint")
        assert list_local(b)["messages"] == []
        with patch.object(client, "_ack", fail_after):
            try:
                await sync_pending(b)
            except RuntimeError as exc:
                assert str(exc) == "synthetic after-commit failure"
            else:
                raise AssertionError("expected postcommit failpoint")
        assert len(list_local(b)["messages"]) == 1
        assert (await sync_pending(b))["ack_frames_submitted"] == 2
        rows = list_local(b)["messages"]
        assert len(rows) == 2 and len({(x["from"], x["id"]) for x in rows}) == 2
        assert all(x["read_at"] is None and x["notified_at"] is None for x in rows)
        other = {**c, "inbox_db": b["inbox_db"]}
        require_denial(lambda: list_local(other))
        await require_async_denial(lambda: sync_pending(other))
        assert (await sync_pending(b))["ack_frames_submitted"] == 0

        response = await client.channel_command(a, "channel_create", "fixture-room", members=[b["handle"]])
        assert response.get("kind") in ("channel_ok", "channel_event"), response
        _, receipt = await send(a, "all", "Room broadcast", channel="fixture-room")
        assert receipt["queued_for"] == [b["handle"]]
        assert (await sync_pending(b))["ack_frames_submitted"] == 1
        assert len(list_local(b)["messages"]) == 3
        assert (await sync_pending(b))["ack_frames_submitted"] == 0
        print("PASS offline, scoped ID, failpoints, identity binding and room broadcast")


async def test_concurrency():
    child = ("import asyncio,json,sys; from local_sync import sync_pending; "
             "print(json.dumps(asyncio.run(sync_pending(json.load(sys.stdin)))))")
    async with fixture() as (_, (a, b)):
        for i in range(5):
            _, receipt = await send(a, b["handle"], f"Concurrent {i}")
            assert receipt["queued_for"] == [b["handle"]]
        processes = await asyncio.gather(*[asyncio.create_subprocess_exec(
            PYTHON, "-c", child, cwd=str(LOCAL), env=CHILD_ENV,
            stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE) for _ in range(2)])
        results = await asyncio.gather(*[p.communicate(json.dumps(b).encode()) for p in processes])
        for proc, (out, err) in zip(processes, results):
            assert proc.returncode == 0, (proc.returncode, err.decode())
            assert json.loads(out)["end"] in ("idle_observed", "connection_closed")
        rows = list_local(b)["messages"]
        assert len(rows) == 5 and all(x["notified_at"] is None for x in rows)
        assert (await sync_pending(b))["ack_frames_submitted"] == 0
        print("PASS two real processes share a fresh identity-bound mailbox")


async def test_stdio():
    async with fixture() as (directory, (a, b)):
        config = directory / "owner-config.json"
        config.write_text(json.dumps(b), encoding="utf-8")
        config.chmod(0o600)
        msg, receipt = await send(a, b["handle"], "MCP handoff")
        assert receipt["queued_for"] == [b["handle"]]
        params = StdioServerParameters(command=PYTHON, args=[str(LOCAL / "server.py")],
                                       env={**CHILD_ENV, "TINSTRING_LOCAL_CONFIG": str(config)})
        async with stdio_client(params) as (read, write):
            async with ClientSession(read, write) as session:
                info = await session.initialize()
                tools = {t.name: t.annotations for t in (await session.list_tools()).tools}
                assert set(tools) == {"tinstring_local_status", "tinstring_local_sync",
                                      "tinstring_local_inbox", "tinstring_local_message",
                                      "tinstring_local_mark_read"}
                assert not tools["tinstring_local_sync"].readOnlyHint
                assert tools["tinstring_local_sync"].openWorldHint
                assert not tools["tinstring_local_mark_read"].openWorldHint
                assert tools["tinstring_local_inbox"].readOnlyHint

                async def call(name, args=None):
                    result = await session.call_tool(name, args or {})
                    assert not result.isError, result
                    return result.structuredContent or json.loads(result.content[0].text)

                assert await call("tinstring_local_inbox") == {
                    "initialized": False, "messages": [], "next_after": None}
                assert not Path(b["inbox_db"]).exists()
                assert (await call("tinstring_local_sync"))["ack_frames_submitted"] == 1
                row = (await call("tinstring_local_inbox"))["messages"][0]
                key = {k: row[k] for k in ("from", "id")}
                assert (await call("tinstring_local_message", {"key": key}))["message"]["body"] == msg["body"]
                assert row["read_at"] is None and row["notified_at"] is None
                assert (await call("tinstring_local_mark_read", {"keys": [key]}))["marked_read"] == 1
                assert (await call("tinstring_local_mark_read", {"keys": [key]}))["marked_read"] == 0
                row = (await call("tinstring_local_inbox"))["messages"][0]
                assert row["read_at"] and row["notified_at"] is None
                assert (await call("tinstring_local_sync"))["ack_frames_submitted"] == 0
                print("PASS actual MCP SDK stdio and synthetic relay", info.protocolVersion)


async def test_twolt_instructions():
    expected = (ROOT / "skill" / "twolt" / "SKILL.md").read_text(
        encoding="utf-8").split("\n---\n", 1)[1].strip()
    async with fixture() as (directory, (a, b)):
        config = directory / "twolt-config.json"
        for outbound in ({}, {"outbound": {"peer": a["handle"], "peer_guid": a["expected_guid"],
                                            "reply": True, "start": True}}):
            baseline = None
            for extra in ({}, {"twolt": False}, {"twolt": True}):
                config.write_text(json.dumps({**b, **outbound, **extra}), encoding="utf-8")
                config.chmod(0o600)
                params = StdioServerParameters(command=PYTHON, args=[str(LOCAL / "server.py")],
                    env={**CHILD_ENV, "TINSTRING_LOCAL_CONFIG": str(config)})
                async with stdio_client(params) as (read, write):
                    async with ClientSession(read, write) as session:
                        info = await session.initialize()
                        assert info.instructions == (expected if extra.get("twolt") else None)
                        tools = (await session.list_tools()).model_dump()
                        if baseline is None:
                            baseline = tools
                        assert tools == baseline, "TWOLT must not change tool schemas or availability"
                        status = await session.call_tool("tinstring_local_status", {})
                        assert not status.isError, status
                        assert (status.structuredContent or json.loads(status.content[0].text))["send_enabled"] == bool(outbound)
                        assert not Path(b["inbox_db"]).exists()
        for invalid in (1, "true", None, {"enabled": True}):
            config.write_text(json.dumps({**b, "twolt": invalid}), encoding="utf-8")
            with patch.dict(os.environ, {"TINSTRING_LOCAL_CONFIG": str(config)}, clear=True):
                require_denial(load_config)
        print("PASS SDK stdio TWOLT absent/false/true, strict boolean opt-in, unchanged tools and no mailbox initialization")


async def test_malformed():
    with tempfile.TemporaryDirectory(prefix="tinstring-local-malformed-") as temp:
        target, sender = "fixture/agent/2", "fixture/agent/1"
        guid, token = str(uuid.uuid4()), secrets.token_urlsafe(32)
        seen = []
        msg = client.make_message({"handle": sender}, target, subject="Fixture", body="Synthetic")
        key = {"from": sender, "id": msg["id"]}
        frame = {"kind": "message", "key": key, "message": msg, "seq": 1,
                 "from_guid": str(uuid.uuid4()), "from_guid_verified": True}

        async def handler(ws):
            auth = json.loads(await ws.recv())
            assert auth["handle"] == target and auth["token"] == token
            await ws.send(json.dumps({"kind": "auth_ok", "handle": target, "guid": guid, "queued": 4}))
            await ws.send("malformed synthetic")
            await ws.send(json.dumps({**frame, "message": {**msg, "type": {"malformed": "fixture"}}}))
            await ws.send(json.dumps({**frame, "key": {"from": sender}}))
            await ws.send(json.dumps(frame))
            seen.append(json.loads(await ws.recv()))

        async with serve(handler, "127.0.0.1", 0) as server:
            port = server.sockets[0].getsockname()[1]
            cfg = {"handle": target, "token": token, "expected_guid": guid,
                   "relay_url": f"ws://127.0.0.1:{port}", "inbox_db": str(Path(temp) / "box.db")}
            result = await sync_pending(cfg)
            assert result["ack_frames_submitted"] == 1 and result["invalid_frames_ignored"] == 3
            assert result["end"] == "connection_closed", result
            assert seen == [{"kind": "ack", "v": 2, "deliveries": [key]}]
            assert len(list_local(cfg)["messages"]) == 1
            print("PASS malformed frames ignored, valid scoped delivery committed and ack submitted")


def test_local_storage():
    with tempfile.TemporaryDirectory(prefix="tinstring-local-storage-") as temp:
        path = Path(temp) / "box.db"
        cfg = {"handle": "fixture/agent/2", "expected_guid": str(uuid.uuid4()),
               "relay_url": "ws://127.0.0.1:12345", "inbox_db": str(path)}
        bind_db(path, binding(cfg))
        with client.Inbox(str(path), import_legacy=False) as inbox:
            for i in range(117):
                msg = client.make_message({"handle": "fixture/agent/1"}, cfg["handle"],
                                          subject=f"Fixture {i}", body="Synthetic")
                assert inbox.append(msg)
        cursor, rows = 0, []
        while True:
            page = list_local(cfg, after=cursor, limit=20)
            rows.extend(page["messages"])
            cursor = page["next_after"]
            if cursor is None:
                break
        assert len(rows) == 117 and len({(r["from"], r["id"]) for r in rows}) == 117
        key = {k: rows[0][k] for k in ("from", "id")}
        assert mark_local_read(cfg, [key]) == 1
        assert list_local(cfg, limit=1, unread_only=True)["messages"][0]["id"] != key["id"]
        for opts in ({"limit": 0}, {"limit": 51}, {"after": -1}, {"after": True}, {"after": 2**63}):
            require_denial(lambda: list_local(cfg, **opts))
        if os.name == "posix":
            path.chmod(0o644)
            for call in (lambda: list_local(cfg), lambda: read_local_message(cfg, key),
                         lambda: mark_local_read(cfg, [key])):
                require_denial(call)
            path.chmod(0o600)
        path.with_suffix(".jsonl").write_text('{"id":"never import"}', encoding="utf-8")
        require_denial(lambda: list_local(cfg))
        with client.Inbox(str(path), import_legacy=False) as inbox:
            assert len(inbox.entries()) == 117
        msg = client.make_message({"handle": "fixture/agent/1"}, cfg["handle"], subject="Fixture", body="Synthetic")
        frame = {"kind": "message", "key": {"from": msg["from"], "id": msg["id"]},
                 "message": {**msg, "unexpected_raw_field": "fixture"},
                 "from_guid": str(uuid.uuid4()), "from_guid_verified": True}
        assert "unexpected_raw_field" not in validated_delivery(frame, cfg["handle"])[1]
        for bad in ({**frame, "from_guid": "X" * 100}, {**frame, "from_guid": None},
                    {**frame, "message": {**msg, "mentions": [msg["from"]] * 51}},
                    {**frame, "message": {**msg, "reply_to": {"from": msg["from"], "id": "bad"}}}):
            assert validated_delivery(bad, cfg["handle"]) is None
        print("PASS bounded pagination, exact local reads, permissions, legacy and metadata guards")


def test_path_trust():
    if os.name != "posix":
        return
    with tempfile.TemporaryDirectory(prefix="tinstring-local-path-trust-") as temp:
        directory = Path(temp).resolve()
        shared = directory / "shared"
        shared.mkdir(mode=0o700)
        private = shared / "private"
        private.mkdir(mode=0o700)
        config = private / "config.json"
        cfg = {"handle": "fixture/agent/2", "token": "synthetic-path-test",
               "expected_guid": str(uuid.uuid4()), "relay_url": "ws://127.0.0.1:12345",
               "inbox_db": str(private / "box.db")}
        config.write_text(json.dumps(cfg), encoding="utf-8")
        config.chmod(0o600)
        with patch.dict(os.environ, {"TINSTRING_LOCAL_CONFIG": str(config)}, clear=True):
            assert load_config() == cfg
            assert not list_local(cfg)["initialized"]
            # The leaf alone is private but another local user can rename it
            # from a writable non-sticky ancestor.
            shared.chmod(0o777)
            require_denial(load_config)
            require_denial(lambda: list_local(cfg))
            proc = subprocess.run([PYTHON, str(LOCAL / "server.py")],
                                  stdin=subprocess.DEVNULL, capture_output=True,
                                  timeout=5, env={**CHILD_ENV, "TINSTRING_LOCAL_CONFIG": str(config)})
            assert proc.returncode != 0 and not proc.stdout
            assert b"synthetic-path-test" not in proc.stderr
            assert not Path(cfg["inbox_db"]).exists()
            shared.chmod(0o700)
            private.chmod(0o777)
            require_denial(load_config)
            private.chmod(0o700)
            assert load_config() == cfg
            # An owned sticky ancestor (like /tmp) cannot have its trusted
            # child renamed by a different ordinary user.
            shared.chmod(0o1777)
            assert load_config() == cfg
            shared.chmod(0o700)
            config.write_bytes(b"x" * 8193)
            require_denial(load_config)
            actual_fstat = os.fstat
            def stale_size(fd):
                info = actual_fstat(fd)
                return SimpleNamespace(st_mode=info.st_mode, st_uid=info.st_uid, st_size=0)
            with patch("server.os.fstat", stale_size):
                require_denial(load_config)
            config.write_text(json.dumps(cfg), encoding="utf-8")
            actual_open = os.open
            def substitute_fifo(path, flags):
                assert Path(path) == config
                config.unlink()
                os.mkfifo(config, 0o600)
                assert flags & os.O_NONBLOCK
                return actual_open(path, flags)
            with patch("server.os.open", substitute_fifo):
                require_denial(load_config)
            config.unlink()
            os.mkfifo(config, 0o600)
            require_denial(load_config)
            config.unlink()
            target = private / "target.json"
            target.write_text(json.dumps(cfg), encoding="utf-8")
            target.chmod(0o600)
            config.symlink_to(target)
            require_denial(load_config)
        print("PASS private config and mailbox path trust, unsafe ancestors, bounded read and special-file refusal")


async def main():
    await test_delivery()
    await test_concurrency()
    await test_stdio()
    await test_twolt_instructions()
    await test_malformed()
    test_local_storage()
    test_path_trust()
    print("ALL LOCAL MCP ACCEPTANCE TESTS PASSED")


if __name__ == "__main__":
    asyncio.run(main())
