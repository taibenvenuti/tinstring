"""Fresh owner-side configuration and real offline MCP exchange, POSIX only."""
import asyncio
from contextlib import asynccontextmanager
import hashlib
import signal
import json
import os
from pathlib import Path
import socket
import stat
import subprocess
import sys
import tempfile

from mcp import ClientSession, StdioServerParameters
from mcp.client.stdio import stdio_client
from test_restricted_direct import execute, client, update

ROOT = Path(__file__).resolve().parents[1]
A, B = "alice/mcp/1", "bob/mcp/1"


def setup(path, *flags, port=8765, handles=(A, B)):
    return subprocess.run([sys.executable, str(ROOT / "adapter/local/bootstrap.py"),
                           str(path), "--a", handles[0], "--b", handles[1],
                           "--port", str(port), *flags], capture_output=True, text=True)


def read(path):
    return json.loads(path.read_text())


@asynccontextmanager
async def host(path):
    params = StdioServerParameters(**read(path / "mcp.json")["mcpServers"]["tinstring-local"])
    async with stdio_client(params) as (r, w), ClientSession(r, w) as session:
        await session.initialize()
        tools = {t.name for t in (await session.list_tools()).tools}

        async def call(name, args=None):
            result = await session.call_tool("tinstring_local_" + name, args or {})
            assert not result.isError, result
            return result.structuredContent or json.loads(result.content[0].text)
        yield tools, call


def check_files(path, result):
    assert result.returncode == 0, result.stderr
    entries = read(path / "participants.json")
    configs = [read(path / name / "config.json") for name in ("a", "b")]
    assert configs[0]["token"] != configs[1]["token"]
    assert configs[0]["expected_guid"] != configs[1]["expected_guid"]
    for i, cfg in enumerate(configs):
        entry = entries[cfg["handle"]]
        assert entry["token_sha256"] == hashlib.sha256(cfg["token"].encode()).hexdigest()
        assert entry["guid"] == cfg["expected_guid"]
        grant = entry["mcp_outbound"]
        peer = configs[1-i]
        assert grant["peer_guid"] == peer["expected_guid"]
        label = ("A", "B")[i]
        expected = (f'{label}: {cfg["handle"]} (GUID {cfg["expected_guid"]}) -> '
                    f'{peer["handle"]} (GUID {peer["expected_guid"]}); '
                    f'reply={str(grant["reply"]).lower()}, start={str(grant["start"]).lower()}')
        assert expected in result.stdout.splitlines()
        if grant["reply"] or grant["start"]:
            assert (f'Grant expiry: {grant["expires_at"]}; each operation capped at '
                    f'{grant["reply_daily"]} per UTC day.') in result.stdout.splitlines()
            assert grant["reply_daily"] == grant["start_daily"]
        assert cfg["token"] not in result.stdout + result.stderr
        assert cfg["token"] not in (path / "participants.json").read_text()
        assert all(cfg["token"] not in (path / name / "mcp.json").read_text() for name in ("a", "b"))
    for p in (path, *path.rglob("*")):
        assert stat.S_IMODE(p.stat().st_mode) == (0o700 if p.is_dir() else 0o600)
    return configs


@asynccontextmanager
async def generated_relay(result):
    command = next(line.removeprefix("Relay (run separately): ") for line in result.stdout.splitlines()
                   if line.startswith("Relay (run separately): "))
    # The generated command must not inherit owner-monitor or other relay
    # state, even if those environment values are present in the terminal.
    env = {**os.environ, "TINSTRING_MONITOR_TOKEN_SHA256": hashlib.sha256(b"synthetic-token").hexdigest(),
           "TINSTRING_MONITOR_HANDLES": A, "TINSTRING_HOST": "0.0.0.0"}
    proc = await asyncio.create_subprocess_shell(command, stdout=asyncio.subprocess.PIPE,
                                                 stderr=asyncio.subprocess.PIPE, env=env, start_new_session=True)
    try:
        assert b"relay listening on 127.0.0.1:" in await asyncio.wait_for(proc.stdout.readline(), 10)
        yield
    finally:
        if proc.returncode is None:
            os.killpg(proc.pid, signal.SIGTERM)
        await proc.wait()


def local_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


async def run():
    with tempfile.TemporaryDirectory() as temp:
        parent = Path(temp).resolve()
        fresh = parent / "default"
        result = setup(fresh, port=local_port())
        a, b = check_files(fresh, result)
        assert "outbound" not in a and "outbound" not in b
        assert all(not e["mcp_outbound"]["reply"] and not e["mcp_outbound"]["start"]
                   for e in read(fresh / "participants.json").values())
        original = (fresh / "a/config.json").read_bytes()
        assert setup(fresh).returncode and (fresh / "a/config.json").read_bytes() == original
        (parent / "alias").symlink_to(parent, target_is_directory=True)
        assert setup(parent / "alias/new").returncode and not (parent / "new").exists()
        (parent / "link").symlink_to(fresh, target_is_directory=True)
        assert setup(parent / "link").returncode and (fresh / "a/config.json").read_bytes() == original
        assert setup(ROOT / "should-not-create-bootstrap-state").returncode
        assert not (ROOT / "should-not-create-bootstrap-state").exists()
        assert setup(parent / "bad", handles=(A, A)).returncode and not (parent / "bad").exists()
        assert setup(parent / "bad", "--daily-limit", "0").returncode and not (parent / "bad").exists()
        assert setup(parent / "bad", "--a-start").returncode and not (parent / "bad").exists()
        assert setup(parent / "bad", "--a-start", "--grant-hours", "1").returncode and not (parent / "bad").exists()
        assert setup(parent / "bad", "--a-start", "--grant-hours", "721", "--daily-limit", "1").returncode
        unsafe = parent / "unsafe"
        unsafe.mkdir(mode=0o777)
        unsafe.chmod(0o777)
        assert setup(unsafe / "new").returncode and not (unsafe / "new").exists()
        async with host(fresh / "a") as (tools, call):
            assert len(tools) == 5 and not (await call("status"))["send_enabled"]

        async with generated_relay(result):
            denied = await execute(a, client.make_message(a, B, subject="Denied", body="Fixture"))
            assert denied["code"] == "mcp_operation_denied", denied
            denied = await execute(b, client.make_message(b, A, subject="Denied", body="Fixture"))
            assert denied["code"] == "mcp_operation_denied", denied
            from urllib.parse import urlsplit
            url = urlsplit(a["relay_url"])
            reader, writer = await asyncio.open_connection(url.hostname, url.port)
            try:
                writer.write((f"GET /owner-monitor/v1/messages HTTP/1.1\r\nHost: {url.hostname}:{url.port}\r\n"
                              "Authorization: Bearer synthetic-token\r\nConnection: close\r\n\r\n").encode())
                await writer.drain()
                assert b" 404 " in await asyncio.wait_for(reader.readline(), 5)
            finally:
                writer.close()
                await writer.wait_closed()
        port = local_port()
        exchange = parent / "exchange with a space and 'quote'"
        result = setup(exchange, "--a-start", "--b-reply", "--daily-limit", "1", "--grant-hours", "1", port=port)
        a, b = check_files(exchange, result)
        async with generated_relay(result):
            # B cannot start even via the raw enrolled credential.
            denied = await execute(b, client.make_message(b, A, subject="Denied", body="Fixture"))
            assert denied["code"] == "mcp_operation_denied", denied
            async with host(exchange / "a") as (_, call):
                rid = (await call("new_request_id"))["request_id"]
                sent = await call("start", {"request_id": rid, "subject": "Hello", "body": "Fixture"})
                assert sent["state"] == "accepted", sent
                exhausted = await execute(a, client.make_message(a, B, subject="Second start", body="Fixture"))
                assert exhausted["code"] == "mcp_quota_exhausted", exhausted
            async with host(exchange / "b") as (_, call):
                assert (await call("sync"))["ack_frames_submitted"] == 1
                row = (await call("inbox"))["messages"][0]
                key = {k: row[k] for k in ("from", "id")}
                rid = (await call("new_request_id"))["request_id"]
                reply = await call("reply", {"request_id": rid, "key": key, "subject": "Reply", "body": "Fixture"})
                assert reply["state"] == "accepted", reply
                exhausted = await execute(b, client.make_message(b, A, subject="Second reply", body="Fixture",
                                                                  thread=(await call("message", {"key": key}))["message"]["thread"], reply_to=key))
                assert exhausted["code"] == "mcp_quota_exhausted", exhausted
                assert (await call("sync"))["ack_frames_submitted"] == 0
            async with host(exchange / "a") as (_, call):
                assert (await call("sync"))["ack_frames_submitted"] == 1
                rows = (await call("inbox"))["messages"]
                assert len(rows) == 1
                row = rows[0]
                denied = await execute(a, client.make_message(a, B, subject="Denied reply", body="Fixture",
                                                               thread=(await call("message", {"key": {"from": row["from"], "id": row["id"]}}))["message"]["thread"], reply_to={"from": row["from"], "id": row["id"]}))
                assert denied["code"] == "mcp_operation_denied", denied
                assert (await call("sync"))["ack_frames_submitted"] == 0
            grant = read(exchange / "participants.json")[A]["mcp_outbound"]
            update(exchange, a, {**grant, "expires_at": "2000-01-01T00:00:00Z"})
            expired = await execute(a, client.make_message(a, B, subject="Expired", body="Fixture"))
            assert expired["code"] == "mcp_expired", expired
        # Independently validate a receive-only mailbox that has a real
        # retained eligible parent from its only permitted peer.
        receive_only = parent / "receive-only"
        result = setup(receive_only, "--a-start", "--grant-hours", "1",
                       "--daily-limit", "1", port=local_port())
        a, b = check_files(receive_only, result)
        assert "outbound" not in b
        async with generated_relay(result):
            parent_message = client.make_message(a, B, subject="Real parent", body="Fixture")
            assert (await execute(a, parent_message))["kind"] == "sent"
            async with host(receive_only / "b") as (tools, call):
                assert len(tools) == 5 and "tinstring_local_reply" not in tools
                assert (await call("sync"))["ack_frames_submitted"] == 1
                row = (await call("inbox"))["messages"][0]
                key = {k: row[k] for k in ("from", "id")}
                assert key == {"from": A, "id": parent_message["id"]}
                assert (await call("message", {"key": key}))["message"]["thread"] == parent_message["thread"]
                denied = await execute(b, client.make_message(b, A, subject="Denied reply", body="Fixture",
                                                             thread=parent_message["thread"], reply_to=key))
                assert denied["code"] == "mcp_operation_denied", denied
    print("PASS fresh config modes/pins, no secrets in output, unsafe paths refused, default five tools and raw sends denied, real offline SDK start/reply, asymmetric raw denial, both quotas and expiry, valid-parent receive-only refusal, exact pinned summary, quoted path, inherited monitor off")


if __name__ == "__main__":
    if os.name == "posix":
        asyncio.run(run())
