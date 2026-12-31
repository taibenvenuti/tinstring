"""Actual local stdio, scoped room authority and room incarnation acceptance."""
import asyncio
import json
import sqlite3
import tempfile
from unittest.mock import patch
from pathlib import Path
from types import SimpleNamespace
from test_local_mcp import fixture, client, sync_pending
from relay import Store, Relay
from test_local_mcp_outbound import host, grant, local
from test_restricted_direct import execute, update

ROOM = "epoch-fixture"


async def room_epoch(cfg):
    ws, _, auth = await client._authed_ws(cfg)
    try:
        return next(c["room_epoch"] for c in auth["snapshot"]["channels"] if c["channel"] == ROOM)
    finally:
        await ws.close()


async def setup_room(admin, a, b):
    result = await client.channel_command(admin, "channel_create", ROOM, members=[a["handle"], b["handle"]])
    assert result["kind"] == "channel_ok", result
    return await room_epoch(a)


async def recreate(admin, a, b):
    await client.channel_command(admin, "channel_remove", ROOM, handle=a["handle"])
    await client.channel_command(admin, "channel_remove", ROOM, handle=b["handle"])
    await client.channel_command(admin, "channel_leave", ROOM)
    return await setup_room(admin, a, b)


def room_grant(a, b, epoch, **flags):
    return grant(a, b, room=ROOM, room_epoch=epoch, **flags)


def room_local(a, b, epoch, **flags):
    return local(a,b,room=ROOM,room_epoch=epoch,**flags)


def message(a,b,subject, parent=None, **changes):
    kwargs = {"channel": ROOM, **changes}
    if parent is not None:
        kwargs.update(thread=parent["thread"], reply_to={"from":parent["from"],"id":parent["id"]})
    return client.make_message(a,b["handle"],subject=subject,body="Fixture",**kwargs)


def pins(a,b,epoch):
    return {"participant_guid":a["expected_guid"],"peer":b["handle"],"peer_guid":b["expected_guid"],"room":ROOM,"room_epoch":epoch}


async def actual_room():
    async with fixture(3) as (d, (a,b,admin)):
        first=await setup_room(admin,a,b)
        update(d,a,room_grant(a,b,first,reply=False,start=True))
        update(d,b,room_grant(b,a,first,reply=True,start=False))
        ca=room_local(a,b,first,reply=False,start=True)
        cb=room_local(b,a,first,reply=True,start=False)
        async with host(d,ca,"-a") as (tools,call):
            assert "tinstring_local_start" in tools and "tinstring_local_reply" not in tools
            status=await call("status")
            assert status["outbound_room"]==ROOM and status["outbound_room_epoch"]==first
            rid=(await call("new_request_id"))["request_id"]
            s=await call("start", {"request_id":rid,"subject":"Start","body":"Fixture"})
            assert s["state"]=="accepted",s
        async with host(d,cb,"-b") as (tools,call):
            assert "tinstring_local_reply" in tools and "tinstring_local_start" not in tools
            assert (await call("sync"))["ack_frames_submitted"]==1
            header=(await call("inbox"))["messages"][0]
            key={k:header[k] for k in ("from","id")}
            payload=(await call("message", {"key":key}))["message"]
            assert payload["channel"]==ROOM and payload["thread"]==rid
            reply_id=(await call("new_request_id"))["request_id"]
            reply=await call("reply", {"request_id":reply_id,"key":key,"subject":"Reply","body":"Fixture"})
            assert reply["state"]=="accepted",reply
            assert (await call("sync"))["ack_frames_submitted"]==0
        async with host(d,ca,"-a-reopen") as (_,call):
            assert (await call("sync"))["ack_frames_submitted"]==1
            header=(await call("inbox"))["messages"][0]
            payload=(await call("message", {"key":{k:header[k] for k in ("from","id")}}))["message"]
            assert payload["channel"]==ROOM and payload["thread"]==rid and payload["id"]==reply_id
            assert (await call("sync"))["ack_frames_submitted"]==0
        # Both scoped peers have no permission for direct or arbitrary recipients.
        assert (await execute(a,message(a,b,"Direct",channel=None)))["code"]=="mcp_scope_denied"
        assert (await execute(a,message(a,admin,"Wrong recipient")))["code"]=="mcp_wrong_peer"
        assert (await execute(b,message(b,a,"Forbidden start")))["code"]=="mcp_operation_denied"
        print("PASS actual SDK stdio offline room start/reply, only explicit operations, direct and third peer denied")


async def room_recreation():
    async with fixture(3) as (d,(a,b,admin)):
        first=await setup_room(admin,a,b)
        old=message(b,a,"Old parent")
        old_receipt=await execute(b,old)
        assert old_receipt["kind"]=="sent"
        assert (await sync_pending(a))["ack_frames_submitted"]==1
        update(d,a,room_grant(a,b,first))
        old_start=message(a,b,"Old start")
        receipt=await execute(a,old_start,expect=pins(a,b,first))
        assert receipt["kind"]=="sent"
        assert (await sync_pending(b))["ack_frames_submitted"]==1
        assert (await execute(a,old_start,kind="mcp_receipt",expect=pins(a,b,first)))["state"]=="accepted"
        second=await recreate(admin,a,b)
        assert second!=first
        assert (await execute(a,message(a,b,"Stale grant")))["code"]=="mcp_room_mismatch"
        assert (await execute(a,old_start,kind="mcp_receipt",expect=pins(a,b,first)))["code"]=="mcp_room_mismatch"
        update(d,a,room_grant(a,b,second))
        assert (await execute(a,message(a,b,"Old parent reply",old)))["code"]=="mcp_bad_parent"
        for kind in ("send","mcp_receipt"):
            assert (await execute(a,old_start,kind=kind,expect=pins(a,b,second)))["code"]=="mcp_room_mismatch"
        current=message(b,a,"Current")
        current_receipt=await execute(b,current)
        assert current_receipt["kind"]=="sent"
        assert (await sync_pending(a))["ack_frames_submitted"]==1
        assert (await execute(a,message(a,b,"Reply current",current)))["kind"]=="sent"
        # Simulate a pre-provenance room message (migration cannot infer it).
        legacy=message(b,a,"Legacy")
        lr=await execute(b,legacy)
        assert lr["kind"]=="sent"
        with sqlite3.connect(d/"relay.db") as db:
            db.execute("DELETE FROM acceptance_rooms WHERE seq=?",(lr["seq"],))
            assert db.execute("SELECT epoch FROM acceptance_rooms WHERE seq=?",(old_receipt["seq"],)).fetchone()==(first,)
        assert (await execute(a,message(a,b,"Legacy reply",legacy)))["code"]=="mcp_bad_parent"
        await client.channel_command(admin,"channel_remove",ROOM,handle=b["handle"])
        assert (await execute(a,message(a,b,"Removed")))["code"]=="not_member"
        print("PASS actual room recreation, stale grant, repin old parent/receipt, missing provenance, membership revocation")


async def scope_and_caps():
    async with fixture(3) as (d,(a,b,admin)):
        epoch=await setup_room(admin,a,b)
        update(d,a,room_grant(a,b,epoch,reply_daily=1,start_daily=1))
        base=message(a,b,"Scope")
        for changed, expected in (
            ({**base,"channel":"other-room"},"mcp_scope_denied"),
            ({**base,"to":["all"]},"mcp_wrong_peer"),
            ({**base,"to":[b["handle"],admin["handle"]]},"mcp_wrong_peer"),
            ({**base,"requires_human_approval":True},"mcp_scope_denied"),
            ({**base,"mentions":[b["handle"]]},"mcp_scope_denied"),
            ({**base,"type":"task"},"mcp_scope_denied"),
        ):
            result=await execute(a,changed)
            assert result["code"]==expected,result
        wrong={**pins(a,b,epoch),"room_epoch":"0"*32}
        assert (await execute(a,base,expect=wrong))["code"]=="mcp_pin_mismatch"
        parent=message(b,a,"Parent")
        assert (await execute(b,parent))["kind"]=="sent"
        bad={**message(a,b,"Wrong thread",parent),"thread":client.new_id()}
        assert (await execute(a,bad))["code"]=="mcp_bad_parent"
        await client.channel_command(admin,"thread_close",ROOM,thread=parent["thread"])
        assert (await execute(a,message(a,b,"Closed thread",parent)))["code"]=="thread_closed"
        await client.channel_command(admin,"thread_reopen",ROOM,thread=parent["thread"])
        valid=message(a,b,"Valid reply",parent)
        rr=await execute(a,valid)
        assert rr["kind"]=="sent",rr
        assert (await execute(a,valid))["duplicate"]
        assert (await execute(a,message(a,b,"Reply cap",parent)))["code"]=="mcp_quota_exhausted"
        start=message(a,b,"Start")
        sr=await execute(a,start)
        assert sr["kind"]=="sent"
        assert (await execute(a,message(a,b,"Start cap")))["code"]=="mcp_quota_exhausted"
        update(d,a,room_grant(a,b,epoch,reply=False,start=False,expires_at="2000-01-01T00:00:00Z"))
        assert (await execute(a,start,kind="mcp_receipt",expect=pins(a,b,epoch)))["receipt"]["seq"]==sr["seq"]
        assert (await execute(a,start))["code"]=="mcp_expired"
        with sqlite3.connect(d/"relay.db") as db:
            assert db.execute("SELECT SUM(accepted) FROM mcp_daily_acceptance").fetchone()[0]==2
        print("PASS wrong room/broadcast/extra peers/approval/mention/task/thread, closed thread, exact duplicate, both quotas and lookup after expiry")


async def room_budget():
    async with fixture(3) as (d,(a,b,admin)):
        result=await client.channel_command(admin,"channel_create",ROOM,members=[a["handle"],b["handle"]],agent_turn_budget=1)
        assert result["kind"]=="channel_ok"
        epoch=await room_epoch(a)
        update(d,a,room_grant(a,b,epoch))
        parent=message(b,a,"Budget parent")
        assert (await execute(b,parent))["kind"]=="sent"
        assert (await execute(a,message(a,b,"Budget blocked",parent)))["code"]=="turn_budget_exhausted"
        with sqlite3.connect(d/"relay.db") as db:
            assert db.execute("SELECT COUNT(*) FROM mcp_daily_acceptance").fetchone()[0]==0
        print("PASS pinned room reply obeys existing thread budget")


async def atomic_room_proof():
    async with fixture(3) as (d,(a,b,admin)):
        epoch=await setup_room(admin,a,b)
        update(d,a,room_grant(a,b,epoch))
        msg=message(a,b,"Atomic proof")
        with sqlite3.connect(d/"relay.db") as db:
            db.execute("CREATE TRIGGER test_fail_room_proof BEFORE INSERT ON acceptance_rooms "
                       "BEGIN SELECT RAISE(ABORT,'synthetic proof failure'); END")
        result=await execute(a,msg)
        assert result["kind"]=="error",result
        with sqlite3.connect(d/"relay.db") as db:
            for table in ("messages","deliveries","acceptance_rooms","acceptance_recipients",
                          "restricted_mcp_messages","mcp_daily_acceptance"):
                assert db.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]==0,table
            db.execute("DROP TRIGGER test_fail_room_proof")
        assert (await execute(a,msg))["kind"]=="sent"
        assert (await sync_pending(b))["ack_frames_submitted"]==1
        print("PASS room proof failure rolls back quota, message, receipt and all delivery metadata")


async def late_membership():
    async with fixture(3) as (d, (a,b,admin)):
        epoch=await setup_room(admin,a,b)
        update(d,a,room_grant(a,b,epoch))
        real_rate=Relay.rate_check

        def remove_at_boundary(self,handle):
            result=real_rate(self,handle)
            self.store.remove_member(ROOM,b["handle"])
            return result
        with patch.object(Relay,"rate_check",remove_at_boundary):
            result=await execute(a,message(a,b,"Removed at acceptance"))
        assert result["code"]=="not_member",result
        with sqlite3.connect(d/"relay.db") as db:
            assert db.execute("SELECT COUNT(*) FROM messages").fetchone()[0]==0
            assert db.execute("SELECT COUNT(*) FROM mcp_daily_acceptance").fetchone()[0]==0
        print("PASS room membership removed at final acceptance, no message or quota")


def storage_provenance():
    # Direct Store test intentionally models a retained pending row after a
    # room lifecycle interruption. The release predicate must fail closed
    # even if pending cleanup was not reached, and legacy rows stay legacy.
    a,b="fixture/a/1","fixture/b/1"
    ag="a93b4b10-c204-41b8-8ee8-aa79d2bf623e"
    bg="b93b4b10-c204-41b8-8ee8-aa79d2bf623e"
    with tempfile.TemporaryDirectory() as d:
        path=Path(d)/"room-store.db"
        st=Store(str(path))
        st.create_channel(ROOM,a,[b],1001)
        epoch=st.room_epoch(ROOM)
        cfg={"handle":a}
        def env(subject, channel=ROOM):
            return client.make_message(cfg,b,channel=channel,subject=subject,body="Fixture")
        scoped=env("Scoped")
        seq,_=st.insert(scoped,"agent",[b],[b],[],[],sender_guid=ag,recipient_guids={b:bg},
                        mcp_quota=(ag,"start",1,10),room_epoch=epoch)
        legacy=env("Legacy")
        old,_=st.insert(legacy,"agent",[b],[b],[],[],sender_guid=ag,recipient_guids={b:bg})
        assert st.accepted_room_epoch(seq)==epoch and st.accepted_room_epoch(old) is None
        assert st.restricted_recipient_ok(seq,bg,b)
        st.db.close()
        st=Store(str(path))
        assert st.accepted_room_epoch(old) is None
        assert st.accepted_room_epoch(seq)==epoch
        st.remove_member(ROOM,b)
        st.remove_member(ROOM,a)
        st.create_channel(ROOM,a,[b],1001)
        assert st.room_epoch(ROOM)!=epoch
        assert not st.restricted_recipient_ok(seq,bg,b)
        assert {r["seq"] for r in st.queued_for(b,bg)}=={old}
        st.ack(b,[(a,scoped["id"]),(a,legacy["id"])],bg)
        assert st.db.execute("SELECT acked_at FROM deliveries WHERE seq=?",(seq,)).fetchone()[0] is None
        assert st.db.execute("SELECT acked_at FROM deliveries WHERE seq=?",(old,)).fetchone()[0] is not None
        st.db.execute("DELETE FROM deliveries WHERE seq=?",(seq,))
        st.db.execute("DELETE FROM messages WHERE seq=?",(seq,))
        st.db.commit()
        assert st.accepted_room_epoch(seq) is None
        st.db.close()
    print("PASS stored room proof survives restart; no legacy inference; stale release/ack denied; legacy unchanged; proof deleted with tombstone")


async def multi_peer_room():
    # Keep the independent transport-rate ceiling above the grant cap
    # so both racing requests reach the aggregate acceptance boundary.
    async with fixture(4, rate_burst=20) as (d, (a,b,c,admin)):
        room2="second-room"
        for room in (ROOM,room2):
            assert (await client.channel_command(admin,"channel_create",room,
                     members=[a["handle"],b["handle"],c["handle"]]))["kind"]=="channel_ok"
        ws,_,auth=await client._authed_ws(a)
        epochs={r["channel"]:r["room_epoch"] for r in auth["snapshot"]["channels"]}
        await ws.close()
        def scope(peer,room,**flags):
            return {"peer":peer["handle"],"peer_guid":peer["expected_guid"],
                    "room":room,"room_epoch":epochs[room],"reply":True,"start":True,**flags}
        sb,sc=scope(b,ROOM),scope(c,room2)
        def msg(sender,recipient,room,subject,**kw):
            return client.make_message(sender,recipient,channel=room,subject=subject,body="Fixture",**kw)
        # One prior legacy send remains counted across the v3 grant change.
        update(d,a,room_grant(a,b,epochs[ROOM],reply_daily=3,start_daily=2))
        old=await execute(a,msg(a,b["handle"],ROOM,"Legacy start"))
        assert old["kind"]=="sent",old
        multi={"sender_guid":a["expected_guid"],"scopes":[sb,sc],
               "expires_at":"2099-01-01T00:00:00Z","reply_daily":3,"start_daily":2,"total_daily":3}
        cfg={**a,"outbound":{"scopes":[sb,sc]}}
        start_args={"request_id":client.new_id(),"subject":"Start","body":"Fixture"}
        selected={**start_args,"peer":c["handle"],"room":room2}
        async with host(d,cfg,"-multi-preflight") as (_,call):
            denied=await call("start",selected)
            assert denied["state"]=="prepared" and denied["reason"]=="restricted_relay_authority_unavailable",denied
        assert (await sync_pending(c))["ack_frames_submitted"]==0
        for invalid in ({**multi,"scopes":[sb,sb]},
                        {**multi,"scopes":[sb,{**sc,"peer_guid":sb["peer_guid"]}]},
                        {**multi,"scopes":[sb,{**sc,"room":ROOM}]},
                        {**multi,"scopes":[{**sb,"peer":b["handle"]+"\n"}]},
                        {**multi,"total_daily":0},{**multi,"peer":b["handle"]}):
            update(d,a,invalid)
            assert (await execute(a,msg(a,b["handle"],ROOM,"Invalid grant")) )["code"]=="mcp_not_enrolled"
        update(d,a,multi)
        assert (await execute(a,msg(a,b["handle"],room2,"Cross-pair")) )["code"]=="mcp_scope_denied"
        assert (await execute(a,msg(a,c["handle"],ROOM,"Cross-pair")) )["code"]=="mcp_scope_denied"
        parents=[]
        for peer,room in ((b,ROOM),(c,room2)):
            m=msg(peer,a["handle"],room,"Parent")
            assert (await execute(peer,m))["kind"]=="sent"
            parents.append({"from":peer["handle"],"id":m["id"]})
        async with host(d,cfg,"-multi") as (tools,call):
            assert len((await call("status"))["outbound_scopes"])==2
            assert (await call("sync"))["ack_frames_submitted"]==2
            assert {"peer","room"} <= set(tools["tinstring_local_start"].inputSchema["required"])
            assert (await call("start",{**start_args,"peer":b["handle"],"room":room2}))["error"]=="local_boundary"
            started=await call("start",selected)
            assert started["state"]=="accepted",started
            assert await call("start",selected)==started
            assert (await call("start",{**start_args,"peer":b["handle"],"room":ROOM}))["detail"]=="request_id_conflict"
            reply_args={"request_id":client.new_id(),"key":parents[0],"subject":"Reply B","body":"Fixture"}
            assert (await call("reply",reply_args))["state"]=="accepted"
            blocked=await call("reply",{**reply_args,"request_id":client.new_id(),"key":parents[1]})
            assert blocked["state"]=="denied" and blocked["reason"]=="mcp_quota_exhausted",blocked
        with sqlite3.connect(d/"relay.db") as db:
            assert db.execute("SELECT operation,accepted FROM mcp_daily_acceptance WHERE guid=? ORDER BY operation",
                              (a["expected_guid"],)).fetchall()==[("reply",1),("start",2)]
        assert (await sync_pending(b))["ack_frames_submitted"]==2 # legacy start + reply
        assert (await sync_pending(c))["ack_frames_submitted"]==1 # selected start
        assert (await sync_pending(c))["ack_frames_submitted"]==0
        update(d,a,{**multi,"start_daily":4,"total_daily":4})
        raced=await asyncio.gather(execute(a,msg(a,b["handle"],ROOM,"One slot B")),
                                   execute(a,msg(a,c["handle"],room2,"One slot C")))
        assert sum(r["kind"]=="sent" for r in raced)==1,raced
        assert sum(r.get("code")=="mcp_quota_exhausted" for r in raced)==1,raced
        print("PASS actual SDK multi-peer scope select, no cross-pair, shared legacy counters, aggregate cap and durable intent; raw concurrent cross-peer cap")


async def pinned_group_room():
    async with fixture(4, rate_burst=20) as (d, (a,b,c,admin)):
        # Admin is an extra room member, deliberately not enrolled in the roster.
        epoch=await setup_room(admin,a,b)
        assert (await client.channel_command(admin,"channel_invite",ROOM,handle=c["handle"]))["kind"]=="channel_ok"
        def group(owner, peers):
            scopes=[{"peer":p["handle"],"peer_guid":p["expected_guid"],"room":ROOM,
                     "room_epoch":epoch,"reply":True,"start":True} for p in peers]
            return {"scopes":scopes,"groups":{ROOM:sorted(p["handle"] for p in peers)}}
        ga,gb=group(a,[b,c]),group(b,[a,c])
        def enrolled(p,g,**limits):
            return {"sender_guid":p["expected_guid"], "expires_at":"2099-01-01T00:00:00Z",
                    "reply_daily":2,"start_daily":2,"total_daily":2,**g,**limits}
        update(d,a,enrolled(a,ga))
        update(d,b,enrolled(b,gb))
        ac={**a,"outbound":ga}
        bc={**b,"outbound":gb}
        group_args={"request_id":client.new_id(),"subject":"Group start","body":"Fixture","room":ROOM}
        raw=client.make_message(a,ga["groups"][ROOM],channel=ROOM,subject="Raw",body="Fixture")
        # Groups are independently opted in; merely granting both pairs
        # and a third pair to a room member must not extend or enable a group.
        update(d,a,enrolled(a,{"scopes":ga["scopes"]}))
        assert (await execute(a,raw))["code"]=="mcp_wrong_peer"
        update(d,a,enrolled(a,{**ga,"groups":{ROOM:[admin["handle"],*ga["groups"][ROOM]]}}))
        assert (await execute(a,raw))["code"]=="mcp_not_enrolled"
        update(d,a,enrolled(a,{**ga,"scopes":[ga["scopes"][0],{**ga["scopes"][1],"start":False}]}))
        assert (await execute(a,raw))["code"]=="mcp_operation_denied"
        extra={**ga["scopes"][0],"peer":admin["handle"],"peer_guid":admin["expected_guid"]}
        update(d,a,enrolled(a,{**ga,"scopes":[*ga["scopes"],extra]}))
        # Fail the second recipient proof after the first insertion. The
        # entire message, quota and both deliveries must roll back.
        with sqlite3.connect(d/"relay.db") as db:
            db.execute("CREATE TRIGGER test_fail_group_proof BEFORE INSERT ON acceptance_recipients "
                       "WHEN NEW.recipient='"+c["handle"]+"' BEGIN SELECT RAISE(ABORT,'synthetic second proof failure'); END")
        assert (await execute(a,raw))["kind"]=="error"
        with sqlite3.connect(d/"relay.db") as db:
            for table in ("messages","deliveries","acceptance_rooms","acceptance_recipients",
                          "restricted_mcp_messages","mcp_daily_acceptance"):
                assert db.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]==0,table
            db.execute("DROP TRIGGER test_fail_group_proof")
        # Raw WS named recipients can never become dynamic broadcast.
        assert (await execute(a,{**raw,"to":["all"]}))["code"]=="mcp_wrong_peer"
        assert (await execute(a,{**raw,"to":sorted([*raw["to"],admin["handle"]])}))["code"]=="mcp_scope_denied"
        async with host(d,ac,"-group") as (tools,call):
            assert "tinstring_local_group_start" in tools
            assert (await call("status"))["outbound_groups"]==ga["groups"]
            start=await call("group_start",group_args)
            assert start["state"]=="accepted",start
            assert start["receipt"]["recipients"]==ga["groups"][ROOM]
            assert await call("group_start",group_args)==start
            assert (await call("start",{**group_args,"peer":b["handle"]}))["detail"]=="request_id_conflict"
        with sqlite3.connect(d/"relay.db") as db:
            assert db.execute("SELECT COUNT(*) FROM deliveries WHERE recipient=?", (admin["handle"],)).fetchone()==(0,)
        async with host(d,bc,"-group-b") as (_,call):
            assert (await call("sync"))["ack_frames_submitted"]==1
            reply_args={"request_id":client.new_id(),"key":{"from":a["handle"],"id":group_args["request_id"]},
                        "subject":"Group reply","body":"Fixture"}
            assert (await call("reply",reply_args))["error"]=="local_boundary"
            reply=await call("group_reply",reply_args)
            assert reply["state"]=="accepted",reply
            assert reply["receipt"]["recipients"]==gb["groups"][ROOM]
        assert (await sync_pending(c))["ack_frames_submitted"]==2
        # A private parent cannot be widened into a group reply.
        private=message(c,a,"Private parent")
        assert (await execute(c,private))["kind"]=="sent"
        async with host(d,ac,"-group-a") as (_,call):
            assert (await call("sync"))["ack_frames_submitted"]==2
            key={"from":c["handle"],"id":private["id"]}
            bad=await call("group_reply",{"request_id":client.new_id(),"key":key,"subject":"No","body":"Fixture"})
            assert bad["error"]=="local_boundary",bad
            raw_reply={**message(a,c,"Private widened",private),"to":ga["groups"][ROOM]}
            assert (await execute(a,raw_reply))["code"]=="mcp_bad_parent"
        # Group send is one shared quota/receipt, one row with two deliveries.
        with sqlite3.connect(d/"relay.db") as db:
            assert db.execute("SELECT accepted FROM mcp_daily_acceptance WHERE guid=?",(a["expected_guid"],)).fetchone()==(1,)
            assert db.execute("SELECT COUNT(*) FROM deliveries WHERE seq=?",(start["receipt"]["seq"],)).fetchone()==(2,)
            seq=start["receipt"]["seq"]
            # Even another accepted roster GUID cannot authorize this
            # specific recipient's pending delivery. Legacy single-peer
            # GUID-only rename behavior is not used for multi-recipient mail.
            assert Store.restricted_recipient_ok(SimpleNamespace(db=db),seq,b["expected_guid"],b["handle"])
            assert not Store.restricted_recipient_ok(SimpleNamespace(db=db),seq,c["expected_guid"],b["handle"])
            db.execute("DELETE FROM acceptance_recipients WHERE seq=? AND recipient=?",(seq,b["handle"]))
            assert not Store.restricted_recipient_ok(SimpleNamespace(db=db),seq,c["expected_guid"],b["handle"])
            db.rollback()  # restore fixture's proof
        assert (await client.channel_command(admin,"channel_remove",ROOM,handle=c["handle"]))["kind"]=="channel_ok"
        r=await execute(a,raw)
        assert r["code"]=="not_member",r
        with sqlite3.connect(d/"relay.db") as db:
            assert db.execute("SELECT accepted FROM mcp_daily_acceptance WHERE guid=?",(a["expected_guid"],)).fetchone()==(1,)
        print("PASS actual SDK pinned group start/reply, one receipt two deliveries, no future member, no private widening or partial send")


async def main():
    await actual_room()
    await room_recreation()
    await scope_and_caps()
    await room_budget()
    await atomic_room_proof()
    await late_membership()
    storage_provenance()
    await multi_peer_room()
    await pinned_group_room()


if __name__=="__main__":
    asyncio.run(main())
