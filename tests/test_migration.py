#!/usr/bin/env python3
"""Python relay migration rehearsal + retention boundaries.

- v0 schema (messages keyed by id) migrates: pending delivery preserved,
  acked delivery not replayed, old plaintext tables dropped.
- Predecessor upgrade paths (v0 and daaff4f), reopened twice: a body
  acked 40 days ago prunes, pending is preserved, no plaintext archive
  remains, ack timestamps never reset.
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
from tinstring_client import make_message, new_id  # noqa: E402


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
    tmp = tempfile.mkdtemp(prefix="tinstring-migration-")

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

    # predecessor upgrade: v0 with a 40-day-old ack, reopened twice
    old = time.time() - 40 * 86400
    v0path = str(Path(tmp) / "v0-old.db")
    pend = make_message({"handle": "tai/lodra"}, "alex/pepper", None,
                        "task", "v0 pending", "body")
    ackd = make_message({"handle": "tai/lodra"}, "alex/pepper", None,
                        "fyi", "v0 acked old", "body")
    with sqlite3.connect(v0path) as db:
        db.execute("CREATE TABLE messages(id TEXT PRIMARY KEY, sender TEXT,"
                   " channel TEXT, payload TEXT, created TEXT)")
        db.execute("CREATE TABLE deliveries(message_id TEXT,"
                   " recipient TEXT, acked_at TEXT)")
        for m, acked_at, created in [
                (pend, None, time.time()),
                (ackd, old, old)]:
            from datetime import datetime, timezone
            iso = lambda t: datetime.fromtimestamp(
                t, timezone.utc).isoformat()
            db.execute("INSERT INTO messages VALUES (?,?,?,?,?)",
                       (m["id"], "tai/lodra", None, json.dumps(m), iso(created)))
            db.execute("INSERT INTO deliveries VALUES (?,?,?)",
                       (m["id"], "alex/pepper",
                        iso(acked_at) if acked_at else None))
    store = Store(v0path)
    store = Store(v0path)  # reopen: ack time must not reset
    row = store.db.execute(
        "SELECT acked_at FROM deliveries d JOIN messages m ON m.seq=d.seq "
        "WHERE m.id=?", (ackd["id"],)).fetchone()
    assert abs(row[0] - old) < 1, row
    store.prune(30, pending_ttl_days=30, tombstone_days=90)
    assert store.find("tai/lodra", ackd["id"])["envelope"] is None
    assert [q["key"]["id"] for q in store.queued_for("alex/pepper")] == \
        [pend["id"]]
    assert not [t for t in tables(v0path)
                if "old" in t or "legacy" in t or "rebuild" in t]
    print("PASS v0 upgrade x2 reopen: 40d ack prunes, pending kept, "
          "no archive")

    # predecessor upgrade: daaff4f schema — current tables, text-typed
    # acked_at (epoch stored as text), plaintext archive left behind
    dpath = str(Path(tmp) / "daaff.db")
    pend = make_message({"handle": "tai/lodra"}, "alex/pepper", None,
                        "task", "daaff pending", "body")
    ackd = make_message({"handle": "tai/lodra"}, "alex/pepper", None,
                        "fyi", "daaff acked old", "body")
    with sqlite3.connect(dpath) as db:
        db.execute("""CREATE TABLE messages (
            seq INTEGER PRIMARY KEY AUTOINCREMENT, sender TEXT NOT NULL,
            id TEXT NOT NULL, channel TEXT, thread TEXT,
            sender_type TEXT NOT NULL DEFAULT 'agent', envelope TEXT,
            envelope_hash TEXT NOT NULL, receipt TEXT NOT NULL,
            created_at REAL NOT NULL, pruned INTEGER NOT NULL DEFAULT 0,
            UNIQUE (sender, id))""")
        db.execute("""CREATE TABLE deliveries (
            seq INTEGER NOT NULL, recipient TEXT NOT NULL,
            acked_at TEXT, PRIMARY KEY (seq, recipient))""")
        db.execute("CREATE TABLE messages_old_v0(id TEXT PRIMARY KEY,"
                   " sender TEXT, channel TEXT, payload TEXT, created TEXT)")
        db.execute("CREATE TABLE deliveries_old_v0(message_id TEXT,"
                   " recipient TEXT, acked_at TEXT)")
        for m, acked_at, created in [(pend, None, time.time()),
                                     (ackd, str(old), old)]:
            cur = db.execute(
                "INSERT INTO messages (sender,id,channel,thread,sender_type,"
                "envelope,envelope_hash,receipt,created_at) "
                "VALUES (?,?,?,?,?,?,?,?,?)",
                ("tai/lodra", m["id"], None, m["thread"], "agent",
                 json.dumps(m), "x", "{}", created))
            db.execute("INSERT INTO deliveries VALUES (?,?,?)",
                       (cur.lastrowid, "alex/pepper", acked_at))
            from datetime import datetime, timezone
            iso = lambda t: datetime.fromtimestamp(
                t, timezone.utc).isoformat()
            db.execute("INSERT INTO messages_old_v0 VALUES (?,?,?,?,?)",
                       (m["id"], "tai/lodra", None, json.dumps(m),
                        iso(created)))
            db.execute("INSERT INTO deliveries_old_v0 VALUES (?,?,?)",
                       (m["id"], "alex/pepper",
                        iso(old) if acked_at else None))
    store = Store(dpath)
    store = Store(dpath)  # reopen twice: no ack reset, no archive return
    store = Store(dpath)
    row = store.db.execute(
        "SELECT acked_at, typeof(acked_at) FROM deliveries d "
        "JOIN messages m ON m.seq=d.seq WHERE m.id=?",
        (ackd["id"],)).fetchone()
    assert row[1] == "real" and abs(row[0] - old) < 1, row
    col = [r for r in store.db.execute("PRAGMA table_info(deliveries)")
           if r[1] == "acked_at"][0]
    assert "TEXT" not in col[2].upper(), col
    store.prune(30, pending_ttl_days=30, tombstone_days=90)
    assert store.find("tai/lodra", ackd["id"])["envelope"] is None
    assert [q["key"]["id"] for q in store.queued_for("alex/pepper")] == \
        [pend["id"]]
    assert store.db.execute(
        "SELECT COUNT(*) FROM messages").fetchone()[0] == 2
    assert not [t for t in tables(dpath)
                if "old" in t or "legacy" in t or "rebuild" in t]
    print("PASS daaff4f upgrade x3 reopen: ack preserved, prunes, "
          "no archive")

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
