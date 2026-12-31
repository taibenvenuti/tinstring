"""Explicit, relay-enforced direct outbound MCP requests.

The local database only preserves intent and receipt state. It cannot grant
send authority: every attempt requires the relay's restricted capability
and matching acceptance-time identity pins. Ambiguous sends are never
resubmitted; reconciliation queries the exact immutable request only.
"""
from __future__ import annotations

import asyncio
import hashlib
import json
import sqlite3
import time
import uuid
from datetime import datetime, timezone

from local_sync import (LocalBoundaryError, ULID, CHANNEL, binding, bind_db,
                        dedicated_path, _connect_existing, _check_binding,
                        _scoped_key, valid_handle, client)

SCHEMA = """CREATE TABLE IF NOT EXISTS mcp_outbox (
    request_id TEXT PRIMARY KEY, args_hash TEXT NOT NULL, envelope TEXT NOT NULL,
    pins TEXT NOT NULL, created_at REAL NOT NULL, send_before REAL NOT NULL,
    state TEXT NOT NULL, lease_id TEXT, lease_until REAL, receipt TEXT, reason TEXT
)"""
LEASE_SECONDS = 60
SEND_WINDOW = 3600
NETWORK_DEADLINE = 20
MAX_FRAMES = 1000
_UNSELECTED = object()
# Only explicit pre-acceptance refusals are terminal. In particular the
# Python dispatcher can emit a generic bad_message after an unexpected
# post-commit failure; that is outcome_unknown, not evidence of no send.
DENIAL_CODES = frozenset({
    "mcp_not_enrolled", "mcp_wrong_peer", "mcp_scope_denied", "mcp_expired",
    "mcp_operation_denied", "mcp_bad_parent", "mcp_quota_exhausted",
    "mcp_pin_mismatch", "mcp_replay_identity", "id_conflict", "rate_limited",
    "loop_detected", "from_mismatch", "frame_too_large",
    "mcp_room_mismatch", "not_member", "thread_closed", "turn_budget_exhausted",
    "owner_paused",
})


def canonical(value):
    return json.dumps(value, ensure_ascii=True, sort_keys=True, separators=(",", ":"))


def canonical_guid(value):
    try:
        if not isinstance(value, str) or len(value) != 36:
            raise ValueError()
        guid = str(uuid.UUID(value))
        if guid == "00000000-0000-0000-0000-000000000000":
            raise ValueError()
        return guid
    except (ValueError, TypeError, AttributeError):
        raise LocalBoundaryError("invalid configured outbound GUID") from None


def _scope(cfg, grant):
    fields = {"peer", "peer_guid", "reply", "start"}
    if (not isinstance(grant, dict) or set(grant) not in (fields, fields | {"room", "room_epoch"})
            or not valid_handle(grant["peer"]) or grant["peer"] == cfg["handle"]
            or type(grant["reply"]) is not bool or type(grant["start"]) is not bool):
        raise LocalBoundaryError("invalid explicit outbound configuration")
    if "room" in grant and (not isinstance(grant["room"], str) or not CHANNEL.fullmatch(grant["room"])
                            or not isinstance(grant["room_epoch"], str)
                            or len(grant["room_epoch"]) != 32
                            or any(c not in "0123456789abcdef" for c in grant["room_epoch"])):
        raise LocalBoundaryError("invalid pinned room incarnation")
    return {**grant, "peer_guid": canonical_guid(grant["peer_guid"])}


def outbound_config(cfg):
    """Return exact owner opt-in: single scope, multi-scope with optional group, or None."""
    if "outbound" not in cfg:
        return None
    grant = cfg["outbound"]
    if not isinstance(grant, dict) or "scopes" not in grant:
        return _scope(cfg, grant)
    if set(grant) not in ({"scopes"}, {"scopes", "groups"}) or not isinstance(grant["scopes"], list) or not 1 <= len(grant["scopes"]) <= 32:
        raise LocalBoundaryError("invalid explicit multi-scope outbound configuration")
    scopes, seen, peers, guids, epochs = [], set(), {}, {}, {}
    for raw in grant["scopes"]:
        scope = _scope(cfg, raw)
        peer, guid = scope["peer"], scope["peer_guid"]
        room, epoch = scope.get("room"), scope.get("room_epoch")
        key = (peer, room)
        if (any(c.isspace() for c in peer) or key in seen or peers.get(peer, guid) != guid
                or guids.get(guid, peer) != peer or (room is not None and epochs.get(room, epoch) != epoch)):
            raise LocalBoundaryError("conflicting outbound scope pins")
        seen.add(key)
        peers[peer] = guid
        guids[guid] = peer
        if room is not None:
            epochs[room] = epoch
        scopes.append(scope)
    result = {"scopes": scopes}
    if "groups" in grant:
        groups = grant["groups"]
        if not isinstance(groups, dict) or not 1 <= len(groups) <= 16:
            raise LocalBoundaryError("invalid pinned group roster")
        for room, roster in groups.items():
            if (room not in epochs or not isinstance(roster, list) or not 2 <= len(roster) <= 32
                    or not all(isinstance(p, str) for p in roster)
                    or roster != sorted(set(roster)) or any((p, room) not in seen for p in roster)):
                raise LocalBoundaryError("invalid pinned group roster")
        result["groups"] = groups
    return result


def outbound_scopes(grant):
    return [] if grant is None else grant.get("scopes", [grant])


def select_scope(grant, peer, room):
    """Exact tuple only; a multi-scope selector never creates a cross product."""
    scope = next((s for s in outbound_scopes(grant)
                  if s["peer"] == peer and s.get("room") == room), None)
    if scope is None:
        raise LocalBoundaryError("peer and room are not a configured outbound scope")
    return scope


def group_scope(grant, room, *, parent_sender=None):
    roster = grant.get("groups", {}).get(room)
    if not roster or (parent_sender is not None and parent_sender not in roster):
        raise LocalBoundaryError("group requires an explicitly pinned roster")
    scopes = [select_scope(grant, p, room) for p in roster]
    return {"room": room, "room_epoch": scopes[0]["room_epoch"],
            "peers": [{"peer": s["peer"], "peer_guid": s["peer_guid"]} for s in scopes],
            "reply": all(s["reply"] for s in scopes), "start": all(s["start"] for s in scopes)}


def scope_recipients(scope):
    return [p["peer"] for p in scope["peers"]] if "peers" in scope else [scope["peer"]]


def pins_for(cfg, scope=None):
    if scope is None:
        grant = outbound_config(cfg)
        if grant is None or "scopes" in grant:
            raise LocalBoundaryError("explicit outbound scope required")
        scope = grant

    pins = {"participant_guid": canonical_guid(cfg["expected_guid"])}
    if "peers" in scope:
        pins["peers"] = scope["peers"]
    else:
        pins.update(peer=scope["peer"], peer_guid=scope["peer_guid"])
    if "room" in scope:
        pins.update(room=scope["room"], room_epoch=scope["room_epoch"])
    return pins


def request_key(request_id):
    if not isinstance(request_id, str) or ULID.fullmatch(request_id) is None:
        raise LocalBoundaryError("invalid request id")
    return request_id


def _db(cfg, write=False, create=False):
    path, expected = dedicated_path(cfg), binding(cfg)
    if create:
        bind_db(path, expected)
    if not path.exists():
        return None
    db = _connect_existing(path, "rw" if write else "ro")
    db.row_factory = sqlite3.Row
    try:
        if write:
            db.execute("PRAGMA synchronous=FULL")
            db.execute("BEGIN IMMEDIATE")
        else:
            db.execute("PRAGMA query_only=ON")
        _check_binding(db, expected)
        if create:
            db.execute(SCHEMA)
        return db
    except BaseException:
        if db.in_transaction:
            db.execute("ROLLBACK")
        db.close()
        raise


def _get(db, request_id):
    if db is None or db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='mcp_outbox'").fetchone() is None:
        return None
    return db.execute("SELECT * FROM mcp_outbox WHERE request_id=?", (request_id,)).fetchone()


def _view(row, request_id, now=None):
    if row is None:
        return {"request_id": request_id, "state": "not_found", "automatic_retry": False}
    now = time.time() if now is None else now
    state = row["state"]
    if state == "inflight" and row["lease_until"] <= now:
        state = "outcome_unknown"
    if state == "prepared" and row["send_before"] <= now:
        state = "expired"
    result = {"request_id": request_id, "state": state, "automatic_retry": False}
    if row["reason"] and state != "inflight":
        result["reason"] = row["reason"]
    if row["receipt"] and state == "accepted":
        result["receipt"] = json.loads(row["receipt"])
    return result


def outcome(cfg, request_id):
    request_key(request_id)
    db = _db(cfg)
    try:
        return _view(_get(db, request_id), request_id)
    finally:
        if db is not None:
            db.close()


def prepare(cfg, request_id, operation, subject, body, key=None, *, peer=None, room=_UNSELECTED, group=False):
    """Persist immutable envelope and pins before any network action.

    Compare an existing intent before consulting mutable local parent data
    or send switches. Reopening its result cannot create a new send.
    """
    request_key(request_id)
    grant = outbound_config(cfg)
    if grant is None or operation not in ("reply", "start"):
        raise LocalBoundaryError("operation not enabled by local owner")
    if not isinstance(subject, str) or not 1 <= len(subject) <= 200 or not isinstance(body, str) or len(body) > 20000:
        raise LocalBoundaryError("invalid subject or body")
    multi = "scopes" in grant
    parent_key = None
    if operation == "start":
        if key is not None:
            raise LocalBoundaryError("start cannot name a parent")
        if group:
            if peer is not None or room is _UNSELECTED or not isinstance(room, str):
                raise LocalBoundaryError("group start requires an explicit room")
            scope = group_scope(grant, room)
        elif multi:
            if peer is None or room is _UNSELECTED:
                raise LocalBoundaryError("multi-scope start requires an explicit peer and room (null for direct)")
            scope = select_scope(grant, peer, room)
        else:
            if (peer is not None and peer != grant["peer"]) or (room is not _UNSELECTED and room != grant.get("room")):
                raise LocalBoundaryError("start selector does not match the configured outbound scope")
            scope = grant
    else:
        if peer is not None or room is not _UNSELECTED:
            raise LocalBoundaryError("reply scope comes only from the verified parent")
        sender, parent_id = _scoped_key(key)
        if not any(s["peer"] == sender for s in outbound_scopes(grant)):
            raise LocalBoundaryError("reply parent is not a pinned counterparty")
        parent_key = {"from": sender, "id": parent_id}
        scope = None
    now = time.time()
    db = _db(cfg, write=True, create=True)
    try:
        row = _get(db, request_id)
        if row is not None:
            previous = json.loads(row["envelope"])
            if operation == "reply":
                scope = group_scope(grant, previous["channel"], parent_sender=sender) if group else select_scope(grant, sender, previous["channel"])
            pins = pins_for(cfg, scope)
            args = {"operation": operation, "subject": subject, "body": body,
                    "thread": previous["thread"], "reply_to": parent_key, "pins": pins}
            if row["args_hash"] != hashlib.sha256(canonical(args).encode()).hexdigest():
                raise LocalBoundaryError("request_id_conflict")
            db.execute("COMMIT")
            return _view(row, request_id, now)
        if operation == "start":
            thread = request_id
        else:
            local_row = db.execute("SELECT payload FROM messages WHERE sender=? AND id=?", (sender, parent_id)).fetchone()
            parent = json.loads(local_row[0]) if local_row else None
            if (not isinstance(parent, dict) or parent.get("from_guid_verified") is not True
                    or parent.get("from") != sender or parent.get("id") != parent_id
                    or not isinstance(parent.get("to"), list)
                    or parent.get("type") != "message" or parent.get("requires_human_approval") is not False
                    or not isinstance(parent.get("thread"), str) or ULID.fullmatch(parent["thread"]) is None):
                raise LocalBoundaryError("verified scoped reply parent required")
            scope = group_scope(grant, parent.get("channel"), parent_sender=sender) if group else select_scope(grant, sender, parent.get("channel"))
            parent_recipients = sorted([cfg["handle"], *[p for p in scope_recipients(scope) if p != sender]])
            pin = next((p["peer_guid"] for p in scope["peers"] if p["peer"] == sender), None) if group else scope["peer_guid"]
            if sorted(parent["to"]) != parent_recipients or parent.get("from_guid") != pin:
                raise LocalBoundaryError("verified scoped reply parent required")
            thread = parent["thread"]
        if not scope[operation]:
            raise LocalBoundaryError("operation not enabled by local owner")
        pins = pins_for(cfg, scope)
        args = {"operation": operation, "subject": subject, "body": body,
                "thread": thread, "reply_to": parent_key, "pins": pins}
        digest = hashlib.sha256(canonical(args).encode()).hexdigest()
        env = {"tinstring": 2, "id": request_id, "channel": scope.get("room"),
               "thread": thread, "reply_to": parent_key, "from": cfg["handle"],
               "to": scope_recipients(scope), "mentions": [], "type": "message",
               "created": datetime.fromtimestamp(now, timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.000Z"),
               "subject": subject, "body": body, "requires_human_approval": False}
        db.execute("INSERT INTO mcp_outbox VALUES (?,?,?,?,?,?,'prepared',NULL,NULL,NULL,NULL)",
                   (request_id, digest, canonical(env), canonical(pins), now, now+SEND_WINDOW))
        row = _get(db, request_id)
        db.execute("COMMIT")
        return _view(row, request_id, now)
    except BaseException:
        if db.in_transaction:
            db.execute("ROLLBACK")
        raise
    finally:
        db.close()


def claim(cfg, request_id, *, lookup=False):
    """Atomically lease only an unsent request, or an explicit lookup.

    An abandoned send lease is indistinguishable from accepted-without-
    receipt. Never send that request again, even after lease expiry.
    """
    request_key(request_id)
    grant = outbound_config(cfg)
    if grant is None:
        raise LocalBoundaryError("outbound not configured")
    db = _db(cfg, write=True)
    if db is None:
        return None, _view(None, request_id)
    try:
        now = time.time()
        row = _get(db, request_id)
        view = _view(row, request_id, now)
        if row is not None:
            envelope = json.loads(row["envelope"])
            operation = "reply" if envelope["reply_to"] is not None else "start"
            scope = group_scope(grant, envelope["channel"]) if len(envelope["to"]) > 1 else select_scope(grant, envelope["to"][0], envelope["channel"])
            current_pins = pins_for(cfg, scope)
            if json.loads(row["pins"]) != current_pins or (not lookup and view["state"] == "prepared" and not scope[operation]):
                raise LocalBoundaryError("current outbound owner configuration changed")
        eligible = row is not None and (view["state"] == "outcome_unknown" if lookup else view["state"] == "prepared")
        if not eligible:
            db.execute("COMMIT")
            return None, view
        lease_id = uuid.uuid4().hex
        db.execute("UPDATE mcp_outbox SET state='inflight', lease_id=?,lease_until=?,reason=NULL WHERE request_id=?",
                   (lease_id, now+LEASE_SECONDS, request_id))
        leased = dict(_get(db, request_id))
        db.execute("COMMIT")
        return leased, _view(leased, request_id, now)
    except BaseException:
        if db.in_transaction:
            db.execute("ROLLBACK")
        raise
    finally:
        db.close()


def _checked_receipt(row, receipt):
    envelope = json.loads(row["envelope"])
    if (not isinstance(receipt, dict) or receipt.get("kind") != "sent"
            or receipt.get("key") != {"from": envelope["from"], "id": row["request_id"]}
            or receipt.get("from") != envelope["from"] or receipt.get("id") != row["request_id"]
            or receipt.get("recipients") != envelope["to"]
            or receipt.get("unknown") != [] or receipt.get("not_members") != []
            or type(receipt.get("seq")) is not int or receipt["seq"] < 1
            or type(receipt.get("duplicate")) is not bool):
        raise LocalBoundaryError("unverified outbound receipt")
    return {k: receipt[k] for k in ("kind", "key", "seq", "recipients", "duplicate")}


def finish(cfg, row, state, *, receipt=None, reason=None):
    if state not in ("accepted", "denied", "outcome_unknown", "prepared"):
        raise LocalBoundaryError("invalid outbound outcome")
    verified = _checked_receipt(row, receipt) if state == "accepted" else None
    db = _db(cfg, write=True)
    try:
        current = _get(db, row["request_id"])
        if current is None or current["state"] != "inflight" or current["lease_id"] != row["lease_id"]:
            raise LocalBoundaryError("stale outbound lease")
        db.execute("UPDATE mcp_outbox SET state=?,lease_id=NULL,lease_until=NULL,receipt=?,reason=? WHERE request_id=?",
                   (state, canonical(verified) if verified is not None else None, reason, row["request_id"]))
        result = _view(_get(db, row["request_id"]), row["request_id"])
        db.execute("COMMIT")
        return result
    except BaseException:
        if db.in_transaction:
            db.execute("ROLLBACK")
        raise
    finally:
        db.close()


def lease_current(cfg, row):
    """A paused process must not submit once its durable lease expired."""
    db = _db(cfg)
    try:
        current = _get(db, row["request_id"])
        return bool(current and current["state"] == "inflight" and
                    current["lease_id"] == row["lease_id"] and current["lease_until"] > time.time())
    finally:
        if db is not None:
            db.close()


async def exchange(cfg, request_id, *, lookup=False):
    """One explicit send OR one exact receipt lookup; never an auto retry."""
    row, current = claim(cfg, request_id, lookup=lookup)
    if row is None:
        return current
    ws = None
    submitted = False
    state, receipt, reason = "outcome_unknown", None, "no_verified_receipt"
    try:
        async with asyncio.timeout(NETWORK_DEADLINE):
            ws, _queued, auth = await client._authed_ws(cfg)
            marker = auth.get("mcp_outbound")
            pins = json.loads(row["pins"])
            grant = outbound_config(cfg)
            expected_version = 4 if "groups" in grant else 3 if "scopes" in grant else (2 if "room" in pins else 1)
            if (auth.get("handle") != cfg["handle"] or auth.get("guid") != pins["participant_guid"]
                    or auth.get("identity_type") != "agent" or not isinstance(marker, dict)
                    or set(marker) != {"version", "restricted"} or type(marker["version"]) is not int
                    or marker["version"] != expected_version or marker["restricted"] is not True):
                state, reason = ("outcome_unknown" if lookup else "prepared"), "restricted_relay_authority_unavailable"
            else:
                if not lease_current(cfg, row):
                    return outcome(cfg, request_id)
                frame = {"kind": "mcp_receipt" if lookup else "send",
                         "message": json.loads(row["envelope"]), "mcp_expect": json.loads(row["pins"])}
                submitted = True
                await ws.send(json.dumps(frame))
                for _ in range(MAX_FRAMES):
                    result = json.loads(await ws.recv())
                    if not isinstance(result, dict):
                        continue
                    if not lookup and result.get("kind") == "sent":
                        _checked_receipt(row, result)
                        state, receipt, reason = "accepted", result, None
                        break
                    if lookup and result.get("kind") == "mcp_receipt_result":
                        if result.get("state") == "accepted" and result.get("receipt", {}).get("duplicate") is True:
                            _checked_receipt(row, result["receipt"])
                            state, receipt, reason = "accepted", result["receipt"], None
                        break
                    if result.get("kind") == "error":
                        code = result.get("code")
                        if isinstance(code, str) and code in DENIAL_CODES:
                            reason = code
                            if not lookup:
                                state = "denied"
                        break
                    # Incoming delivery frames are ignored, never acked or logged.
    except asyncio.CancelledError:
        finish(cfg, row, "outcome_unknown" if lookup or submitted else "prepared", reason="cancelled")
        raise
    except Exception:
        state = "outcome_unknown" if lookup or submitted else "prepared"
        reason = "no_verified_receipt" if lookup or submitted else "connection_not_submitted"
    finally:
        if ws is not None:
            try:
                await ws.close()
            except Exception:
                pass
    return finish(cfg, row, state, receipt=receipt, reason=reason)


async def submit(cfg, request_id, operation, subject, body, key=None, *, peer=None, room=_UNSELECTED, group=False):
    prepare(cfg, request_id, operation, subject, body, key, peer=peer, room=room, group=group)
    return await exchange(cfg, request_id)
