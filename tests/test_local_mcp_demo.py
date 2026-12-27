"""Exercise the no-account local MCP demo through actual SDK stdio."""

import asyncio
import hashlib
import json
import os
import sys
from unittest.mock import patch
from urllib.parse import urlsplit
from pathlib import Path
from mcp import ClientSession,StdioServerParameters
from mcp.client.stdio import stdio_client

async def monitor_isolation():
    # Probe the actual loopback HTTP listener with a deliberately configured
    # synthetic host monitor token. This must remain disabled even after the
    # relay constructor has returned; no existing host credentials are used.
    root = Path(__file__).resolve().parents[1]
    sys.path.insert(0, str(root / "examples"))
    import local_mcp_demo as demo

    token = "synthetic-monitor-credential-fixture-123456"

    class Probe:
        def __init__(self, cfg):
            self.cfg = cfg

        async def run_stdio_async(self):
            assert not any(name.startswith(("TINSTRING_", "M2M_"))
                           or name == "IDENTITY_RENAMES" for name in os.environ)
            url = urlsplit(self.cfg["relay_url"])
            reader, writer = await asyncio.open_connection(url.hostname, url.port)
            try:
                writer.write((f"GET /owner-monitor/v1/messages HTTP/1.1\r\n"
                              f"Host: {url.hostname}:{url.port}\r\n"
                              f"Authorization: Bearer {token}\r\n"
                              "Connection: close\r\n\r\n").encode())
                await writer.drain()
                async with asyncio.timeout(5):
                    status = (await reader.readline()).decode().strip()
                assert " 404 " in status, status
            finally:
                writer.close()
                await writer.wait_closed()

    with patch.dict(os.environ, {
        "TINSTRING_MONITOR_TOKEN_SHA256": hashlib.sha256(token.encode()).hexdigest(),
        "TINSTRING_MONITOR_HANDLES": "demo/agent/1",
        "TINSTRING_LOCAL_CONFIG": "/not-a-real-config",
        "M2M_TEST_FIXTURE": "ignored",
        "IDENTITY_RENAMES": "ignored",
    }), patch.object(demo, "create_server", Probe):
        await demo.main()


async def main():
    await monitor_isolation()
    root=Path(__file__).resolve().parents[1]
    params=StdioServerParameters(command=sys.executable,args=[str(root/'examples/local_mcp_demo.py')])
    async with stdio_client(params) as (read,write):
        async with ClientSession(read,write) as session:
            await session.initialize()
            tools={t.name for t in (await session.list_tools()).tools}
            assert 'tinstring_local_start' in tools and 'tinstring_local_reply' in tools
            async def call(name,args=None):
                result=await session.call_tool('tinstring_local_'+name,args or {})
                assert not result.isError,result
                return result.structuredContent or json.loads(result.content[0].text)
            assert (await call('sync'))['ack_frames_submitted']==1
            row=(await call('inbox'))['messages'][0]
            key={k:row[k] for k in ('from','id')}
            rid=(await call('new_request_id'))['request_id']
            result=await call('reply',{'request_id':rid,'key':key,'subject':'Synthetic reply','body':'Fixture'})
            assert result['state']=='accepted',result
            sid=(await call('new_request_id'))['request_id']
            start=await call('start',{'request_id':sid,'subject':'Synthetic start','body':'Fixture'})
            assert start['state']=='accepted',start
            assert (await call('outcome',{'request_id':sid}))==start
    print('PASS real source demo launcher via SDK stdio, synthetic reply/start, no external endpoint, host monitor disabled')
if __name__ == "__main__":
    asyncio.run(main())
