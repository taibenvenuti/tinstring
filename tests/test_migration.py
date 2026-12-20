#!/usr/bin/env python3
"""Python relay migration rehearsal + retention boundaries.

- v0 schema (messages keyed by id) migrates: pending delivery preserved,
  acked delivery not replayed, old plaintext tables dropped.
- Interrupted migration rolls back with the old schema intact.
- Retention: pending TTL expiry, final-ack body prune (+ delivery
  metadata), tombstone expiry.

Run:  PYTHONPATH=<websockets> python tests/test_migration.py
"""

import json
import sqlite3
import sys
import tempfile
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "relay"))
sys.path.insert(0, str(ROOT / "client"))
from relay import Store  # noqa: E402
from m2m_client import make_message, new_id  # noqa: E402


def make_v0(path):
    pending = make_message({"handle": "tai/lodra"}, "alex/pepper", None,
                           "task", "pending one", "body")
    acked = make_message({"handle": "tai/lodra"}, "alex/pepper", None,
                         "fyi", "acked one", "body")
    with sqlite3.connect(path) as db:
        db.execute("CREATE TABLE messages(id TEXT PRIMARY KEY, sender TEXT,"
                   " channel TEXT, payload TEXT, created TEXT)")
        db.execute("CREATE TABLE deliveries(message_id TEXT,"
                   " recipient TEXT, acked_at TEXT)")
        for m, acked_at in [(pending, None),
                            (acked, "2026-12-20T10:00:00+00:00")]:
            db.execute("INSERT INTO messages VALUES (?,?,?,?,?)",
                       (m["id"], "tai/lodra", None, json.dumps(m),
                        m["created"]))
            db.execute("INSERT INTO deliveries VALUES (?,?,?)",
                       (m["id"], "alex/pepper", acked_at))
    return pending, acked


def tables(path):
    with sqlite3.connect(path) as db:
        return {r[0] for r in db.execute(
            "SELECT name FROM sqlite_master WHERE type='table'")}


def main():
    tmp = tempfile.mkdtemp(prefix="m2m-migration-")

    # interrupted migration: old schema intact, retry then succeeds
    path = str(Path(tmp) / "relay.db")
    pending, acked = make_v0(path)
    store = Store.__new__(Store)
    store.db = sqlite3.connect(path)
    store.db.row_factory = sqlite3.Row
    try:
        store._migrate_legacy(_fail_after=1)
        raise AssertionError("simulated interruption did not raise")
    except RuntimeError:
        pass
    store.db.close()
    assert "messages_old_v0" not in tables(path)
    with sqlite3.connect(path) as db:
        cols = [r[1] for r in db.execute("PRAGMA table_info(messages)")]
        assert "seq" not in cols  # still v0
        assert db.execute("SELECT COUNT(*) FROM messages").fetchone()[0] == 2
    print("PASS interrupted migration rolls back, old schema intact")

    # successful migration
    store = Store(path)
    queued = store.queued_for("alex/pepper")
    assert len(queued) == 1 and queued[0]["key"] == {
        "from": "tai/lodra", "id": pending["id"]}, queued
    assert "messages_old_v0" not in tables(path)
    assert "deliveries_old_v0" not in tables(path)
    print("PASS migration preserves pending, drops plaintext old tables")

    # retention boundaries on a fresh store
    store2 = Store(str(Path(tmp) / "retention.db"))
    old = time.time() - 40 * 86400

    def insert(subject, recipients, created_at):
        m = make_message({"handle": "tai/lodra"}, recipients, None,
                         "fyi", subject, "body")
        seq, _ = store2.insert(m, "agent", recipients, recipients, [], [])
        store2.db.execute("UPDATE messages SET created_at=? WHERE seq=?",
                          (created_at, seq))
        store2.db.commit()
        return m, seq

    # pending older than TTL expires + reported for sender notice
    m_pending, _ = insert("stale pending", ["alex/pepper"], old)
    expired = store2.prune(30, pending_ttl_days=30, tombstone_days=90)
    assert ("tai/lodra", m_pending["id"], "alex/pepper") in expired
    assert store2.queued_for("alex/pepper") == []
    print("PASS pending TTL expiry")

    # body prunes retention_days after FINAL ack, metadata deleted,
    # tombstone still binds retry; tombstone itself expires later
    m_acked, seq = insert("acked long ago", ["alex/pepper"], old)
    store2.ack("alex/pepper", [("tai/lodra", m_acked["id"])])
    store2.db.execute("UPDATE deliveries SET acked_at=? WHERE seq=?",
                      (old, seq))
    store2.db.commit()
    store2.prune(30, pending_ttl_days=30, tombstone_days=90)
    row = store2.find("tai/lodra", m_acked["id"])
    assert row is not None and row["envelope"] is None and row["pruned"] == 1
    assert store2.db.execute(
        "SELECT COUNT(*) FROM deliveries WHERE seq=?",
        (seq,)).fetchone()[0] == 0
    store2.prune(30, pending_ttl_days=30, tombstone_days=30)
    assert store2.find("tai/lodra", m_acked["id"]) is None
    print("PASS final-ack prune + tombstone expiry")

    # recently-acked body survives even if message is old
    m_recent, seq = insert("acked recently", ["alex/pepper"], old)
    store2.ack("alex/pepper", [("tai/lodra", m_recent["id"])])
    store2.prune(30, pending_ttl_days=30, tombstone_days=90)
    assert store2.find("tai/lodra", m_recent["id"])["envelope"] is not None
    print("PASS retention measured from final ack, not message age")

    print("\nALL MIGRATION/RETENTION TESTS PASSED")


if __name__ == "__main__":
    main()
