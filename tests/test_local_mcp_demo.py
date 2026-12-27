"""Exercise the no-account local MCP demo through actual SDK stdio."""

import asyncio
import json
import sys
from pathlib import Path
from mcp import ClientSession,StdioServerParameters
from mcp.client.stdio import stdio_client

async def main():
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
    print('PASS real source demo launcher via SDK stdio, synthetic reply/start, no external endpoint')
if __name__ == "__main__":
    asyncio.run(main())
