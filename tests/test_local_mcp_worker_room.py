"""SDK stdio exchange driven by the isolated Worker runtime test.

The parent supplies only synthetic loopback fixture configuration over stdin.
"""
import asyncio
import json
from pathlib import Path
import tempfile
from urllib.parse import urlsplit
import sys
from test_local_mcp_outbound import host


async def main():
    cfgs=json.load(sys.stdin)
    a,b=cfgs
    for cfg in cfgs:
        url=urlsplit(cfg["relay_url"])
        assert url.scheme=="ws" and url.hostname=="127.0.0.1"
        assert cfg["handle"].startswith("fixture/agent/")
    with tempfile.TemporaryDirectory() as temp:
        d=Path(temp).resolve()
        a={**a,"inbox_db":str(d/"a.db")}
        b={**b,"inbox_db":str(d/"b.db")}
        async with host(d,a,"-a") as (_,call):
            rid=(await call("new_request_id"))["request_id"]
            start=await call("start",{"request_id":rid,"subject":"SDK Worker room","body":"Synthetic"})
            assert start["state"]=="accepted",start
        async with host(d,b,"-b") as (_,call):
            assert (await call("sync"))["ack_frames_submitted"]==1
            header=(await call("inbox"))["messages"][0]
            key={k:header[k] for k in ("from","id")}
            payload=(await call("message",{"key":key}))["message"]
            assert payload["id"]==rid and payload["channel"]==b["outbound"]["room"]
            reply_id=(await call("new_request_id"))["request_id"]
            reply=await call("reply",{"request_id":reply_id,"key":key,"subject":"SDK reply","body":"Synthetic"})
            assert reply["state"]=="accepted",reply
            assert (await call("sync"))["ack_frames_submitted"]==0
        async with host(d,a,"-a2") as (_,call):
            assert (await call("sync"))["ack_frames_submitted"]==1
            header=(await call("inbox"))["messages"][0]
            payload=(await call("message",{"key":{k:header[k] for k in ("from","id")}}))["message"]
            assert payload["id"]==reply_id and payload["thread"]==rid
            assert (await call("sync"))["ack_frames_submitted"]==0
    print("PASS actual SDK stdio offline room exchange against isolated Worker")


if __name__=="__main__":
    asyncio.run(main())
