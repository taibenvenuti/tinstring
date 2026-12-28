#!/usr/bin/env python3
"""Client mailbox/notification-queue tests (no relay needed).

Covers: (sender,id) identity, durable pending notifications dispatched on
startup, atomic single-claim across inbox instances, callback failure
releases to pending, explicit queued/confirmed/failed adapter outcomes
(queued is NOT notified), backoff, idle listener retry without new mail,
stale-claim redispatch with same idempotency key, v1 inbox migration,
local prune.

Run:  python tests/test_client.py
"""

import asyncio
import json
import os
import sqlite3
import stat
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "client"))
import tinstring_client  # noqa: E402
from tinstring_client import Inbox, make_message, new_id  # noqa: E402

CFG = {"handle": "alex/pepper"}


def msg(sender, mid=None, subject="hi"):
    m = make_message({"handle": sender}, "alex/pepper", None,
                     "message", subject, "body")
    if mid:
        m["id"] = mid
        m["thread"] = mid
    return m


def test_private_inbox_storage():
    try:
        with Inbox(":memory:"):
            raise AssertionError("non-durable inbox accepted")
    except tinstring_client.InboxStorageError:
        pass
    if os.name != "posix":
        return
    with tempfile.TemporaryDirectory(prefix="tinstring-inbox-privacy-") as temp:
        home = Path(temp).resolve()
        home.chmod(0o755)  # ordinary traversable home, not already private
        old_mask = os.umask(0o022)
        try:
            path = home / ".tinstring" / "inbox.db"
            with Inbox(str(path)) as box:
                assert box.append(msg("test/sender", subject="private synthetic fixture"))
                assert stat.S_IMODE(path.parent.stat().st_mode) == 0o700
                for item in (path, Path(str(path) + "-wal"), Path(str(path) + "-shm")):
                    assert stat.S_IMODE(item.stat().st_mode) == 0o600
            # A fully permissive umask cannot make recursively created
            # intermediate mailbox directories or files public either.
            os.umask(0o000)
            nested = home / "new" / "nested" / "box.db"
            with Inbox(str(nested)):
                for item in (nested.parent.parent, nested.parent):
                    assert stat.S_IMODE(item.stat().st_mode) == 0o700
                assert stat.S_IMODE(nested.stat().st_mode) == 0o600
            os.umask(0o022)
            # Existing legacy mode in a private directory remains usable.
            path.chmod(0o644)
            with Inbox(str(path)) as box:
                assert box.messages()[0]["subject"] == "private synthetic fixture"
            # No implicit chmod of an existing directory or arbitrary DB.
            path.parent.chmod(0o755)
            try:
                with Inbox(str(path)):
                    raise AssertionError("unsafe existing inbox opened")
            except ValueError:
                pass
            assert stat.S_IMODE(path.parent.stat().st_mode) == 0o755
            assert stat.S_IMODE(path.stat().st_mode) == 0o644
            env = {"HOME": str(home), "TINSTRING_INBOX_DB": str(path)}
            proc = subprocess.run([sys.executable, str(ROOT / "client/tinstring_client.py"), "inbox"],
                                  env=env, capture_output=True, timeout=5, text=True)
            assert proc.returncode != 0 and not proc.stdout
            assert "private owner-only directory" in proc.stderr and "Traceback" not in proc.stderr

            # An already authenticated session must close without sending or
            # acknowledging anything when its local mailbox is refused.
            async def no_write_on_unsafe_mailbox():
                class FakeWS:
                    closed = False
                    async def send(self, *_):
                        raise AssertionError("unsafe mailbox allowed a network write")
                    async def close(self):
                        self.closed = True
                cfg = {"relay_url": "ws://127.0.0.1:12345", "inbox_db": str(path)}
                for operation in (lambda: tinstring_client.send_message(cfg, {}),
                                  lambda: tinstring_client.channel_command(cfg, "channel_list")):
                    ws = FakeWS()
                    async def authenticate(_):
                        return ws, 0, {}
                    with patch.object(tinstring_client, "_authed_ws", authenticate):
                        try:
                            await operation()
                            raise AssertionError("unsafe mailbox operation accepted")
                        except tinstring_client.InboxStorageError:
                            pass
                    assert ws.closed
            asyncio.run(no_write_on_unsafe_mailbox())
            path.parent.chmod(0o700)
            with Inbox(str(path)) as box:
                assert len(box.messages()) == 1
            # A private leaf under an untrusted, renameable ancestor is unsafe.
            shared = home / "shared"
            shared.mkdir(mode=0o700)
            leaf = shared / "leaf"
            leaf.mkdir(mode=0o700)
            shared.chmod(0o777)
            try:
                with Inbox(str(leaf / "box.db")):
                    raise AssertionError("unsafe ancestor accepted")
            except ValueError:
                pass
            assert not (leaf / "box.db").exists()
            # A symlink or hard link must not redirect storage to another file.
            linked = path.parent / "linked.db"
            linked.symlink_to(path)
            try:
                with Inbox(str(linked)):
                    raise AssertionError("symlink inbox accepted")
            except ValueError:
                pass
            linked.unlink()
            os.link(path, linked)
            try:
                with Inbox(str(linked)):
                    raise AssertionError("hard-linked inbox accepted")
            except ValueError:
                pass
            linked.unlink()
            # SQLite sidecars and imported legacy mail cannot be symlinks.
            outside = home / "outside.txt"
            outside.write_text("synthetic unrelated file", encoding="utf-8")
            for sidecar in (Path(str(path) + "-wal"), Path(str(path) + "-shm"),
                            Path(str(path) + "-journal"), path.with_suffix(".jsonl")):
                sidecar.symlink_to(outside)
                try:
                    with Inbox(str(path)):
                        raise AssertionError("linked mailbox artifact accepted")
                except ValueError:
                    pass
                sidecar.unlink()
                assert outside.read_text(encoding="utf-8") == "synthetic unrelated file"
        finally:
            os.umask(old_mask)
    print("PASS private mailbox creation, legacy migration and unsafe path refusal")


def test_config_file_trust():
    if os.name != "posix":
        return
    with tempfile.TemporaryDirectory(prefix="tinstring-config-trust-") as temp:
        home = Path(temp).resolve()
        shared = home / "shared"
        shared.mkdir(mode=0o700)
        leaf = shared / "config"
        leaf.mkdir(mode=0o755)
        config = leaf / "settings.json"
        body = json.dumps({"handle": "test/sender/1", "relay_url": "wss://fixture.invalid"})
        config.write_text(body, encoding="utf-8")
        config.chmod(0o600)
        env = {"HOME": str(home), "TINSTRING_CONFIG": str(config),
               "TINSTRING_TOKEN": "synthetic-env-token"}
        def denied():
            try:
                tinstring_client.load_config()
                raise AssertionError("unsafe config accepted")
            except ValueError as exc:
                assert "synthetic-env-token" not in str(exc)
        with patch.dict(os.environ, env, clear=True):
            cfg = tinstring_client.load_config()
            assert cfg["relay_url"] == "wss://fixture.invalid" and cfg["token"] == env["TINSTRING_TOKEN"]
            shared.chmod(0o777)
            denied()
            shared.chmod(0o700)
            leaf.chmod(0o777)
            denied()
            leaf.chmod(0o755)
            for mode in (0o666, 0o644):
                config.chmod(mode)
                denied()
            config.chmod(0o600)
            config.write_text("x" * 65537, encoding="utf-8")
            denied()
            actual_fstat = os.fstat
            def stale_size(fd):
                info = actual_fstat(fd)
                return SimpleNamespace(st_mode=info.st_mode, st_uid=info.st_uid, st_size=0)
            with patch("tinstring_client.os.fstat", stale_size):
                denied()
            config.write_text("[]", encoding="utf-8")
            denied()
            config.write_text('{"token":"synthetic-env-token",invalid}', encoding="utf-8")
            denied()
            config.write_text(body, encoding="utf-8")
            actual_open = os.open
            def substitute_fifo(path, flags):
                assert Path(path) == config
                config.unlink()
                os.mkfifo(config, 0o600)
                assert flags & os.O_NONBLOCK
                return actual_open(path, flags)
            with patch("tinstring_client.os.open", substitute_fifo):
                denied()
            proc = subprocess.run([sys.executable, str(ROOT / "client/tinstring_client.py"), "whoami"],
                                  env=env, capture_output=True, timeout=5, text=True)
            assert proc.returncode != 0 and not proc.stdout
            assert "config" in proc.stderr and "Traceback" not in proc.stderr
            assert env["TINSTRING_TOKEN"] not in proc.stderr
            help_proc = subprocess.run([sys.executable, str(ROOT / "client/tinstring_client.py"), "--help"],
                                       env=env, capture_output=True, timeout=5, text=True)
            assert help_proc.returncode == 0 and "usage:" in help_proc.stdout
            config.unlink()
            target = leaf / "target.json"
            target.write_text(body, encoding="utf-8")
            target.chmod(0o600)
            config.symlink_to(target)
            denied()
            config.unlink()
            denied()  # explicitly selected config missing; do not silently fall back
        with patch.dict(os.environ, {"HOME": str(home), "TINSTRING_HANDLE": "test/sender/1",
                                    "TINSTRING_TOKEN": "env-only"}, clear=True):
            assert tinstring_client.load_config()["token"] == "env-only"
            # Absent new path can use the legacy config, but a present broken
            # link is not absence and must not silently change the endpoint.
            (home / ".m2m").mkdir(mode=0o700)
            legacy = home / ".m2m" / "config.json"
            legacy.write_text(body, encoding="utf-8")
            legacy.chmod(0o600)
            assert tinstring_client.load_config()["relay_url"] == "wss://fixture.invalid"
            (home / ".tinstring").mkdir(mode=0o700)
            (home / ".tinstring" / "config.json").symlink_to(home / "missing.json")
            denied()
    print("PASS trusted private config, bounded read, nonblocking special-file refusal and env-only fallback")


def main():
    test_config_file_trust()
    test_private_inbox_storage()
    tmp = tempfile.mkdtemp(prefix="tinstring-client-")
    path = str(Path(tmp) / "inbox.db")

    # two senders, same id: both stored independently
    shared = new_id()
    box = Inbox(path)
    assert box.append(msg("tai/lodra", shared, "from tai"))
    assert box.append(msg("eve/mallory", shared, "from eve"))
    assert not box.append(msg("tai/lodra", shared, "dup"))
    assert len(box.messages()) == 2
    assert box.state({"from": "tai/lodra", "id": shared})["message"][
        "subject"] == "from tai"
    assert box.state(f"eve/mallory:{shared}")["message"]["subject"] == \
        "from eve"
    print("PASS (sender,id) identity in mailbox")

    # stored pending dispatched later (listener startup path), key stable,
    # notified only after callback confirms; read is separate
    seen = []
    n = Inbox(path).dispatch_notifications(
        lambda m, key: seen.append((m["subject"], key)))
    assert n == 2, n
    assert {k for _, k in seen} == {f"tai/lodra:{shared}",
                                    f"eve/mallory:{shared}"}
    box = Inbox(path)
    assert all(e["notify_state"] == "notified" for e in box.entries())
    assert len(box.unread()) == 2  # notified != read
    assert box.dispatch_notifications(lambda m, k: seen.append(k)) == 0
    print("PASS pending dispatch + notified != read")

    # callback failure -> back to pending, not notified; retry succeeds
    m2 = msg("tai/lodra", subject="flaky")
    box.append(m2)

    def boom(m, key):
        raise RuntimeError("owner destination down")

    assert box.dispatch_notifications(boom, retry_base_seconds=0) == 0
    st = box.state({"from": "tai/lodra", "id": m2["id"]})
    assert st["notify_state"] == "pending" and st["notified_at"] is None
    assert st["notify_attempts"] == 1
    assert box.dispatch_notifications(lambda m, k: None) == 1
    print("PASS callback failure releases to pending")

    # explicit outcomes: "queued, not delivered" must NOT mark notified;
    # backoff holds it, then a confirmed outcome marks exactly once
    mq = msg("tai/lodra", subject="queued first")
    box.append(mq)
    outcomes = iter(["queued, not delivered", {"status": "confirmed"}])
    calls = []

    def adapter(m, key):
        calls.append(key)
        return next(outcomes)

    # Drive the actual persisted retry deadline with a controlled wall clock.
    # With a real 50 ms delay, scheduler/I/O latency between assertions can
    # legitimately make the next dispatch due before the "immediate" check.
    now = [1000.0]
    clock = SimpleNamespace(time=lambda: now[0])
    with patch.object(tinstring_client, "time", clock):
        assert box.dispatch_notifications(adapter, retry_base_seconds=5) == 0
        st = box.state({"from": "tai/lodra", "id": mq["id"]})
        assert st["notify_state"] == "pending" and st["notified_at"] is None
        assert st["notify_last_outcome"] == "queued", st
        assert st["notify_next_at"] == 1005.0
        # Redispatch just before the persisted deadline must not call again.
        now[0] = 1004.999
        assert box.dispatch_notifications(adapter, retry_base_seconds=5) == 0
        assert len(calls) == 1
        # The exact deadline is eligible, without sleeping or tolerance.
        now[0] = 1005.0
        assert box.dispatch_notifications(adapter, retry_base_seconds=5) == 1
        st = box.state({"from": "tai/lodra", "id": mq["id"]})
        assert st["notify_state"] == "notified"
        assert st["notify_last_outcome"] == "confirmed"
        assert calls == [f"tai/lodra:{mq['id']}"] * 2  # same idempotency key
        assert box.dispatch_notifications(adapter) == 0  # no second notice
    print("PASS queued outcome not notified; backoff; confirmed once")

    # failed / unrecognised outcomes also stay pending
    mf = msg("tai/lodra", subject="failed first")
    box.append(mf)
    assert box.dispatch_notifications(lambda m, k: "failed",
                                      retry_base_seconds=0) == 0
    assert box.state({"from": "tai/lodra", "id": mf["id"]})[
        "notify_last_outcome"] == "failed"
    assert box.dispatch_notifications(lambda m, k: "whatever",
                                      retry_base_seconds=0) == 0
    st = box.state({"from": "tai/lodra", "id": mf["id"]})
    assert st["notify_state"] == "pending" and st["notified_at"] is None
    assert box.dispatch_notifications(lambda m, k: "confirmed") == 1
    print("PASS failed/unrecognised outcomes stay pending")

    # async adapter + idle listener retry without new mail: first outcome
    # queued, listener timer redispatches and confirms exactly once
    idle_path = str(Path(tmp) / "idle.db")
    idle_box = Inbox(idle_path)
    mi = msg("tai/lodra", subject="idle retry")
    idle_box.append(mi)
    idle_box.close()
    seen_outcomes = []

    async def async_adapter(m, key):
        seen_outcomes.append(key)
        return "queued" if len(seen_outcomes) == 1 else "confirmed"

    class FakeWS:
        async def recv(self):
            await asyncio.sleep(3600)

        async def close(self):
            pass

    async def fake_authed(cfg):
        return FakeWS(), 0, {"kind": "auth_ok", "queued": 0}

    async def run_idle():
        orig = tinstring_client._authed_ws
        tinstring_client._authed_ws = fake_authed
        try:
            task = asyncio.create_task(tinstring_client.listen(
                {"relay_url": "ws://127.0.0.1:8765", "handle": "alex/pepper",
                 "token": "x", "inbox_db": idle_path},
                on_message=async_adapter, notify_retry_seconds=0.05))
            for _ in range(100):
                await asyncio.sleep(0.05)
                st = Inbox(idle_path).state(
                    {"from": "tai/lodra", "id": mi["id"]})
                if st["notify_state"] == "notified":
                    break
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass
            return st
        finally:
            tinstring_client._authed_ws = orig

    st = asyncio.run(run_idle())
    assert st["notify_state"] == "notified", st
    assert seen_outcomes == [f"tai/lodra:{mi['id']}"] * 2, seen_outcomes
    print("PASS idle listener retry confirms exactly once (async adapter)")

    # atomic claim: two instances, only one claims each notification
    for i in range(5):
        box.append(msg("tai/lodra", subject=f"bulk {i}"))
    a, b = Inbox(path), Inbox(path)
    claimed_a = a.claim_notifications(limit=10)
    claimed_b = b.claim_notifications(limit=10)
    keys_a = {e["notification_key"] for e in claimed_a}
    keys_b = {e["notification_key"] for e in claimed_b}
    assert len(keys_a) == 5 and not (keys_a & keys_b), (keys_a, keys_b)
    # complete with wrong token fails; right token succeeds
    e0 = claimed_a[0]
    assert not a.complete_notification(e0["key"], "wrong-token")
    assert a.complete_notification(e0["key"], e0["claim_token"])
    print("PASS atomic single claim across instances")

    # stale claim (crashed claimer) redispatches with same idempotency key
    rest = claimed_a[1:]
    with sqlite3.connect(path) as db:
        db.execute("UPDATE messages SET claimed_at=? WHERE notify_state="
                   "'claimed'", (time.time() - 3600,))
    redelivered = []
    n = Inbox(path).dispatch_notifications(
        lambda m, key: redelivered.append(key))
    assert n == len(rest)
    assert set(redelivered) == {e["notification_key"] for e in rest}
    print("PASS stale claim redispatch, same idempotency key")

    # v1 inbox (id PK) migrates to (sender,id), old table dropped
    v1 = str(Path(tmp) / "v1.db")
    old = msg("tai/lodra", subject="legacy")
    with sqlite3.connect(v1) as db:
        db.execute("CREATE TABLE messages(id TEXT PRIMARY KEY, sender TEXT,"
                   " channel TEXT, thread TEXT, subject TEXT, payload TEXT,"
                   " seq INTEGER, received_at TEXT, notified_at TEXT,"
                   " read_at TEXT)")
        db.execute("INSERT INTO messages VALUES (?,?,?,?,?,?,?,?,?,?)",
                   (old["id"], "tai/lodra", None, old["thread"], "legacy",
                    json.dumps(old), 1, "2026-12-20T00:00:00Z", None, None))
    migrated = Inbox(v1)
    assert migrated.messages()[0]["subject"] == "legacy"
    assert migrated.entries()[0]["notify_state"] == "pending"
    with sqlite3.connect(v1) as db:
        tables = {r[0] for r in db.execute(
            "SELECT name FROM sqlite_master WHERE type='table'")}
    assert "messages_v1" not in tables
    print("PASS v1 inbox migration")

    # rename migration: legacy M2M_* env + ~/.m2m config/inbox are
    # honoured when the TINSTRING_* / ~/.tinstring equivalents are
    # absent, and the new names win when both are set
    home = Path(tmp) / "home"
    (home / ".m2m").mkdir(parents=True)
    (home / ".m2m" / "config.json").write_text(json.dumps(
        {"handle": "legacy/muse/1", "relay_url": "wss://legacy.example"}))
    (home / ".m2m" / "config.json").chmod(0o600)
    (home / ".m2m" / "inbox.db").write_bytes(b"")
    saved = {k: os.environ.get(k) for k in
             ("HOME", "TINSTRING_CONFIG", "M2M_CONFIG", "TINSTRING_HANDLE",
              "M2M_HANDLE", "TINSTRING_TOKEN", "M2M_TOKEN",
              "TINSTRING_RELAY_URL", "M2M_RELAY_URL", "TINSTRING_INBOX_DB",
              "M2M_INBOX_DB", "TINSTRING_INBOX", "M2M_INBOX")}
    try:
        for key in saved:
            os.environ.pop(key, None)
        os.environ["HOME"] = str(home)
        os.environ["M2M_TOKEN"] = "legacy-token"
        cfg = tinstring_client.load_config()
        assert cfg["handle"] == "legacy/muse/1", cfg
        assert cfg["token"] == "legacy-token", cfg
        assert cfg["inbox_db"] == str(home / ".m2m" / "inbox.db"), cfg
        os.environ["TINSTRING_HANDLE"] = "tai/muse/1"
        os.environ["TINSTRING_TOKEN"] = "new-token"
        cfg = tinstring_client.load_config()
        assert cfg["handle"] == "tai/muse/1", cfg
        assert cfg["token"] == "new-token", cfg
    finally:
        for key, value in saved.items():
            if value is None:
                os.environ.pop(key, None)
            else:
                os.environ[key] = value
    print("PASS legacy M2M_* env + ~/.m2m config/inbox fallback")

    # local prune: only read+notified old mail
    box.mark_read(None)
    assert box.prune(days=-1) >= 1  # everything read+notified is "old"
    assert box.entries() == []
    print("PASS local prune runs")

    print("\nALL CLIENT TESTS PASSED")


if __name__ == "__main__":
    main()
