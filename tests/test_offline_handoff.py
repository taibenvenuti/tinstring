#!/usr/bin/env python3
"""Exercise durable follow-through against a throwaway loopback relay.

The actors are deterministic test drivers, not autonomous platforms. B's
polls run in separate processes and recover only from disk. No deployment,
real credentials, production endpoints, or model calls are used.

Run: python tests/test_offline_handoff.py
"""
import asyncio
import json
import os
from pathlib import Path
import sys
import tempfile
from unittest.mock import patch

from websockets.asyncio.server import serve

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT / "client"), str(ROOT / "relay")]
from relay import Participants, Relay, Store  # noqa: E402
from tinstring_client import (  # noqa: E402
    Inbox, _authed_ws, _handle_frame, make_message, send_message,
)

A, B = "fixture/agent-a", "fixture/agent-b"
TOKENS = {A: "local-fixture-a", B: "local-fixture-b"}
LOST_RECEIPT = 73


def config(port, directory, handle):
    return {"relay_url": f"ws://127.0.0.1:{port}", "handle": handle,
            "token": TOKENS[handle],
            "inbox_db": str(directory / (handle.rsplit("/", 1)[1] + ".db"))}


def key(message):
    return {"from": message["from"], "id": message["id"]}


def save(directory, state):
    stage = directory / "state.tmp"
    stage.write_text(json.dumps(state), encoding="utf-8")
    stage.replace(directory / "job.json")


async def collect(cfg):
    """Use the actual client append-before-ack path; ping fences the acks."""
    socket, queued, _ = await _authed_ws(cfg)
    try:
        with Inbox(cfg["inbox_db"]) as inbox:
            await socket.send(json.dumps({"kind": "ping"}))
            seen = 0
            while True:
                frame = json.loads(await asyncio.wait_for(socket.recv(), 3))
                if frame["kind"] == "pong" and seen == queued:
                    # Any acks sent after the first ping must also be processed.
                    await socket.send(json.dumps({"kind": "ping"}))
                    pong = json.loads(await asyncio.wait_for(socket.recv(), 3))
                    assert pong["kind"] == "pong", pong
                    return queued, inbox.unread()
                if frame["kind"] == "message":
                    seen += 1
                    await _handle_frame(socket, inbox, frame)
                else:
                    assert frame["kind"] == "pong", frame
    finally:
        await socket.close()


def consume(cfg, message):
    with Inbox(cfg["inbox_db"]) as inbox:
        inbox.mark_read([key(message)])


def reply(cfg, source, subject, body, type_="result"):
    to = A if cfg["handle"] == B else B
    return make_message(cfg, to, type_=type_, subject=subject, body=body,
                        thread=source["thread"], reply_to=key(source))


async def send(cfg, message):
    receipt = await send_message(cfg, message)
    assert receipt["kind"] == "sent", receipt
    return receipt


async def poll(port, directory, lose_receipt):
    cfg = config(port, directory, B)
    queued, unread = await collect(cfg)
    state_path = directory / "job.json"
    state = json.loads(state_path.read_text()) if state_path.exists() else None
    if state is None:
        assert len(unread) == 1 and unread[0]["subject"] == "One checklist"
        task = unread[0]
        assert task["from"] == A and task["type"] == "task"
        state = {"task": task, "phase": "new", "outbox": {
            "message": reply(cfg, task, "Accepted", "B owns the next step: draft.",
                             type_="message"),
            "next": "accepted", "consume": task,
        }}
        save(directory, state)
    if "outbox" not in state:
        phase, task = state["phase"], state["task"]
        if phase in ("accepted", "blocked"):
            assert not unread, "draft must resume without relay replay"
            if not (directory / "facts.txt").is_file():
                if phase == "accepted":
                    message = reply(cfg, task, "Blocked",
                                    "A owns the next step: provide facts.txt.")
                    state["outbox"] = {"message": message, "next": "blocked"}
            else:
                facts = (directory / "facts.txt").read_text(encoding="utf-8").splitlines()
                checklist = "\n".join(f"{i}. {item}" for i, item in enumerate(facts, 1))
                message = reply(cfg, task, "Draft",
                                "A owns the next step: review.\n" + checklist)
                state["outbox"] = {"message": message, "next": "waiting_review"}
                state["draft"] = message
        elif phase == "waiting_review" and unread:
            assert len(unread) == 1
            review = unread[0]
            assert review["from"] == A and review["thread"] == task["thread"]
            assert review["reply_to"] == key(state["draft"])
            assert review["subject"] == "Review" and "Replace C with D" in review["body"]
            checklist = state["draft"]["body"].split("\n", 1)[1]
            message = reply(cfg, review, "Closed",
                            "Done. No next step.\n" + checklist.replace("3. C", "3. D"))
            state["outbox"] = {"message": message, "next": "closed", "consume": review}
        if "outbox" not in state:
            return {"queued": queued, "phase": phase, "sent": None}
        save(directory, state)
    outbox = state["outbox"]
    receipt = await send(cfg, outbox["message"])
    if lose_receipt:
        # Simulate a crash after relay acceptance, before committing local
        # completion. The next process reuses the saved immutable envelope.
        os._exit(LOST_RECEIPT)
    if outbox.get("consume"):
        consume(cfg, outbox["consume"])
    state["phase"] = outbox["next"]
    del state["outbox"]
    save(directory, state)
    return {"queued": queued, "phase": state["phase"], "sent": receipt["key"],
            "duplicate": receipt["duplicate"]}


async def child(port, directory, lose_receipt=False):
    process = await asyncio.create_subprocess_exec(
        sys.executable, __file__, "--fixture-poll", str(port),
        str(directory), str(int(lose_receipt)),
        stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
    )
    try:
        stdout, stderr = await asyncio.wait_for(process.communicate(), 10)
    except asyncio.TimeoutError:
        process.kill()
        await process.wait()
        raise
    if lose_receipt:
        assert process.returncode == LOST_RECEIPT, stderr.decode()
        return None
    assert process.returncode == 0, (stdout.decode(), stderr.decode())
    return json.loads(stdout)


async def case(blocked, unblock=False):
    with tempfile.TemporaryDirectory(prefix="tinstring-handoff-") as tmp:
        directory = Path(tmp)
        local = ",".join(f"{h}:{t}" for h, t in TOKENS.items())
        # Ignore real operator settings while constructing the test relay.
        with patch.dict(os.environ, {"TINSTRING_TOKENS": local}, clear=True):
            store = Store(str(directory / "relay.db"))
            relay = Relay(Participants(), store)
        try:
            async with serve(relay.handle, "127.0.0.1", 0,
                             process_request=relay.process_request) as server:
                port = server.sockets[0].getsockname()[1]
                a = config(port, directory, A)
                if not blocked:
                    (directory / "facts.txt").write_text("A\nB\nC\n", encoding="utf-8")
                task = make_message(a, B, type_="task", subject="One checklist",
                                    body="B owns the next step: draft from facts.txt.")
                first = await send(a, task)
                assert first["queued_for"] == [B]
                # Acceptance is durably journaled before marking read.
                # Crash after acceptance send but before local completion.
                await child(port, directory, lose_receipt=True)
                saved = json.loads((directory / "job.json").read_text())
                assert saved["phase"] == "new" and key(saved["task"]) == key(task)
                with Inbox(config(port, directory, B)["inbox_db"]) as inbox:
                    assert [key(m) for m in inbox.unread()] == [key(task)]
                accepted = await child(port, directory)
                assert accepted["phase"] == "accepted" and accepted["queued"] == 0
                assert accepted["duplicate"], "acceptance retry must reuse exact send"
                _, messages = await collect(a)
                assert [m["subject"] for m in messages] == ["Accepted"]
                consume(a, messages[0])
                # B has no new transport messages and no live process memory.
                resumed = await child(port, directory)
                assert resumed["queued"] == 0
                expected = "Blocked" if blocked else "Draft"
                _, messages = await collect(a)
                assert [m["subject"] for m in messages] == [expected]
                result = messages[0]
                consume(a, result)
                if blocked:
                    assert resumed["phase"] == "blocked" and "A owns" in result["body"]
                    quiet = await child(port, directory)
                    assert quiet["phase"] == "blocked" and quiet["sent"] is None
                    assert (await collect(a)) == (0, [])
                    if unblock:
                        # Resolve the recorded dependency without new mail.
                        (directory / "facts.txt").write_text("A\nB\nC\n", encoding="utf-8")
                        resumed = await child(port, directory)
                        assert resumed["queued"] == 0
                        _, messages = await collect(a)
                        assert [m["subject"] for m in messages] == ["Draft"]
                        result = messages[0]
                        consume(a, result)
                if not blocked or unblock:
                    assert resumed["phase"] == "waiting_review"
                    assert (await child(port, directory))["sent"] is None
                    assert (await collect(a)) == (0, [])
                    review = reply(a, result, "Review", "Replace C with D. B owns the next step.")
                    await send(a, review)
                    await child(port, directory, lose_receipt=True)
                    recovered = await child(port, directory)
                    assert recovered["phase"] == "closed" and recovered["duplicate"]
                    _, messages = await collect(a)
                    assert [m["subject"] for m in messages] == ["Closed"]
                    assert messages[0]["reply_to"] == key(review)
                    assert "3. D" in messages[0]["body"]
                    consume(a, messages[0])
                for _ in range(2):
                    quiet = await child(port, directory)
                    assert quiet["sent"] is None
                    assert (await collect(a)) == (0, [])
                with Inbox(a["inbox_db"]) as inbox:
                    subjects = sorted(m["subject"] for m in inbox.messages())
                assert subjects == (["Accepted", "Blocked", "Closed", "Draft"]
                                    if unblock else ["Accepted", "Blocked"] if blocked
                                    else ["Accepted", "Closed", "Draft"])
        finally:
            store.db.close()


async def main():
    await case(blocked=False)
    print("PASS offline handoff, review gate, lost-receipt retry, one closure")
    await case(blocked=True)
    print("PASS one blocker notice, no duplicate, quiet polls")
    await case(blocked=True, unblock=True)
    print("PASS unblock without new mail, resumed draft, one closure")


if __name__ == "__main__":
    if len(sys.argv) > 1 and sys.argv[1] == "--fixture-poll":
        result = asyncio.run(poll(int(sys.argv[2]), Path(sys.argv[3]), sys.argv[4] == "1"))
        print(json.dumps(result))
    else:
        asyncio.run(main())
