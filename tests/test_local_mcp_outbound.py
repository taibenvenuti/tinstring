"""Actual stdio MCP/relay outbound, loss, and durable recovery acceptance. No external accounts."""

import asyncio
import json
from contextlib import asynccontextmanager
from unittest.mock import patch
from test_local_mcp import fixture, client, CHILD_ENV, LOCAL, PYTHON, sync_pending, list_local
from test_restricted_direct import update, execute
from mcp import ClientSession, StdioServerParameters
from mcp.client.stdio import stdio_client
from relay import Relay

@asynccontextmanager
async def host(directory, cfg, suffix=''):
    config = directory / ('owner-config' + suffix + '.json')
    config.write_text(json.dumps(cfg))
    config.chmod(0o600)
    params = StdioServerParameters(command=PYTHON, args=[str(LOCAL / 'server.py')], env={**CHILD_ENV, 'TINSTRING_LOCAL_CONFIG': str(config)})
    async with stdio_client(params) as (read, write):
        async with ClientSession(read, write) as session:
            await session.initialize()
            tools = {t.name: t for t in (await session.list_tools()).tools}

            async def call(name, args=None):
                result = await session.call_tool('tinstring_local_' + name, args or {})
                assert not result.isError, result
                return result.structuredContent or json.loads(result.content[0].text)
            yield (tools, call)

def grant(a, b, **changes):
    return {**dict(sender_guid=a['expected_guid'], peer=b['handle'], peer_guid=b['expected_guid'], reply=True, start=True, expires_at='2099-01-01T00:00:00Z', reply_daily=3, start_daily=3), **changes}

def local(a, b, **flags):
    return {**a, 'outbound': {'peer': b['handle'], 'peer_guid': b['expected_guid'], 'reply': True, 'start': True, **flags}}

async def acceptance():
    async with fixture(3) as (d, (a, b, c)):
        update(d, a, grant(a, b))
        parent = client.make_message(b, a['handle'], subject='Parent', body='Fixture')
        assert (await execute(b, parent))['kind'] == 'sent'
        cfg = local(a, b)
        async with host(d, cfg) as (tools, call):
            assert set(tools) == {'tinstring_local_' + x for x in ('status', 'sync', 'inbox', 'message', 'mark_read', 'new_request_id', 'start', 'reply', 'outcome', 'reconcile')}, tools.keys()
            assert tools['tinstring_local_reply'].inputSchema['$defs']['ScopedKey']['required'] == ['from', 'id']
            assert (await call('status'))['relay_authority_verified'] is False
            assert (await call('sync'))['ack_frames_submitted'] == 1
            row = (await call('inbox'))['messages'][0]
            key = {k: row[k] for k in ('from', 'id')}
            rid = (await call('new_request_id'))['request_id']
            reply = {'request_id': rid, 'key': key, 'subject': 'Reply', 'body': 'Hello from local MCP'}
            result = await call('reply', reply)
            assert result['state'] == 'accepted', result
            again = await call('reply', reply)
            assert again == result, again
            assert (await call('reply', {**reply, 'body': 'changed'}))['detail'] == 'request_id_conflict'
            sid = (await call('new_request_id'))['request_id']
            start = {'request_id': sid, 'subject': 'Start', 'body': 'New thread'}
            started = await call('start', start)
            assert started['state'] == 'accepted', started
            assert await call('outcome', {'request_id': sid}) == started
            assert await call('reconcile', {'request_id': sid}) == started
            assert (await call('reply', {'request_id': client.new_id(), 'key': {'from': c['handle'], 'id': key['id']}, 'subject': 'No', 'body': 'No'}))['error'] == 'local_boundary'
        assert (await sync_pending(b))['ack_frames_submitted'] == 2
        assert len(list_local(b)['messages']) == 2
        assert (await sync_pending(b))['ack_frames_submitted'] == 0
        async with host(d, cfg, '-reopen') as (_, call):
            assert await call('outcome', {'request_id': rid}) == result
        print('PASS actual SDK stdio reply/start, exact keys/schema, durable accepted receipt, repeat/conflict, exactly 2 offline deliveries, reopen')

async def broad_preflight():
    async with fixture() as (d, (a, b)):
        cfg = local(a, b)
        async with host(d, cfg) as (_, call):
            sid = (await call('new_request_id'))['request_id']
            args = {'request_id': sid, 'subject': 'No broad', 'body': 'Fixture'}
            r = await call('start', args)
            assert r['state'] == 'prepared' and r['reason'] == 'restricted_relay_authority_unavailable', r
            assert (await sync_pending(b))['ack_frames_submitted'] == 0
            update(d, a, grant(a, b))
            r = await call('start', args)
            assert r['state'] == 'accepted', r
        assert (await sync_pending(b))['ack_frames_submitted'] == 1
        print('PASS actual old/broad credential preflight cannot send; same prepared intent after legitimate enrollment accepted')

async def lost_receipt():
    async with fixture() as (d, (a, b)):
        update(d, a, grant(a, b))
        cfg = local(a, b)
        mid = client.new_id()
        args = {'request_id': mid, 'subject': 'Receipt lost', 'body': 'Fixture exact once'}
        real_send = Relay.send_json
        dropped = []

        async def lose(self, ws, obj, guard=None):
            if isinstance(obj, dict) and obj.get('kind') == 'sent' and (obj.get('id') == mid) and (not obj.get('duplicate')):
                dropped.append(obj['seq'])
                await ws.close(1011, 'synthetic lost receipt')
                return False
            return await real_send(self, ws, obj, guard)
        async with host(d, cfg) as (_, call):
            with patch.object(Relay, 'send_json', lose):
                r = await call('start', args)
                assert r['state'] == 'outcome_unknown', r
            assert len(dropped) == 1
            r2 = await call('start', args)
            assert r2['state'] == 'outcome_unknown', r2
            assert (await call('outcome', {'request_id': mid}))['state'] == 'outcome_unknown'
        async with host(d, cfg, '-reopen') as (_, call):
            r = await call('reconcile', {'request_id': mid})
            assert r['state'] == 'accepted' and r['receipt']['duplicate'] and (r['receipt']['seq'] == dropped[0]), r
            assert await call('start', args) == r
        assert (await sync_pending(b))['ack_frames_submitted'] == 1
        assert len(list_local(b)['messages']) == 1
        assert (await sync_pending(b))['ack_frames_submitted'] == 0
        print('PASS actual lost receipt after commit, durable unknown across stdio restart, lookup-only recovery, exactly one delivery')

async def absent_receipt():
    async with fixture() as (d, (a, b)):
        update(d, a, grant(a, b))
        cfg = local(a, b)
        mid = client.new_id()
        args = {'request_id': mid, 'subject': 'Not accepted', 'body': 'Fixture'}
        real_route = Relay.route
        attempts = []

        async def lose(self, handle, ws, msg, expect=None, *, lookup_only=False):
            if msg.get('id') == mid and (not lookup_only):
                attempts.append(mid)
                await ws.close(1011, 'synthetic interrupted before acceptance')
                return
            return await real_route(self, handle, ws, msg, expect, lookup_only=lookup_only)
        async with host(d, cfg) as (_, call):
            with patch.object(Relay, 'route', lose):
                r = await call('start', args)
                assert r['state'] == 'outcome_unknown', r
            q = await call('reconcile', {'request_id': mid})
            assert q['state'] == 'outcome_unknown', q
            assert (await call('start', args))['state'] == 'outcome_unknown'
        assert attempts == [mid]
        assert (await sync_pending(b))['ack_frames_submitted'] == 0
        print('PASS unknown absent receipt never turns into fresh send; zero deliveries')

async def concurrent_and_abandoned():
    import sqlite3
    from outbound import prepare, claim, finish, LocalBoundaryError
    async with fixture() as (d, (a, b)):
        update(d, a, grant(a, b))
        cfg = local(a, b)
        mid = client.new_id()
        args = {'request_id': mid, 'subject': 'Concurrent', 'body': 'Fixture'}
        incoming = client.make_message(b, a['handle'], subject='Unconsumed', body='Fixture')
        assert (await execute(b, incoming))['kind'] == 'sent'
        async with host(d, cfg, '-1') as (_, call1), host(d, cfg, '-2') as (_, call2):
            results = await asyncio.gather(call1('start', args), call2('start', args))
            assert all((x['state'] in ('accepted', 'inflight') for x in results)), results
            assert (await call1('outcome', {'request_id': mid}))['state'] == 'accepted'
            assert (await call1('sync'))['ack_frames_submitted'] == 1
        assert (await sync_pending(b))['ack_frames_submitted'] == 1
        mid2 = client.new_id()
        args2 = {'request_id': mid2, 'subject': 'Abandoned', 'body': 'Fixture'}
        prepare(cfg, mid2, 'start', args2['subject'], args2['body'])
        leased, _ = claim(cfg, mid2)
        assert leased
        accepted = await execute(a, json.loads(leased['envelope']), expect=json.loads(leased['pins']))
        assert accepted['kind'] == 'sent'
        with sqlite3.connect(cfg['inbox_db']) as db:
            db.execute('UPDATE mcp_outbox SET lease_until=0 WHERE request_id=?', (mid2,))
        async with host(d, cfg, '-reopen') as (_, call):
            assert (await call('start', args2))['state'] == 'outcome_unknown'
            r = await call('reconcile', {'request_id': mid2})
            assert r['state'] == 'accepted' and r['receipt']['seq'] == accepted['seq']
        try:
            finish(cfg, leased, 'accepted', receipt=accepted)
        except LocalBoundaryError as exc:
            assert 'stale' in str(exc)
        else:
            raise AssertionError('stale lease settled')
        assert (await sync_pending(b))['ack_frames_submitted'] == 1
        assert len(list_local(b)['messages']) == 2
        print('PASS two real stdio processes race one request, incoming not implicitly acked, expired process lease only reconciliation, stale settlement denied')

async def bad_receipt_and_pins():
    async with fixture(3) as (directory, (a, b, c)):
        update(directory, a, grant(a, b))
        cfg = local(a, b)
        mid = client.new_id()
        args = {'request_id': mid, 'subject': 'Wrong receipt', 'body': 'Fixture'}
        real_send = Relay.send_json

        async def wrong(self, ws, obj, guard=None):
            if isinstance(obj, dict) and obj.get('kind') == 'sent' and obj.get('id') == mid:
                obj = {**obj, 'recipients': [c['handle']]}
            return await real_send(self, ws, obj, guard)

        async with host(directory, cfg) as (_, call):
            with patch.object(Relay, 'send_json', wrong):
                result = await call('start', args)
                assert result['state'] == 'outcome_unknown', result
            assert (await call('start', args))['state'] == 'outcome_unknown'
            result = await call('reconcile', {'request_id': mid})
            assert result['state'] == 'accepted', result
        assert (await sync_pending(b))['ack_frames_submitted'] == 1
        assert (await sync_pending(c))['ack_frames_submitted'] == 0
        wrong_cfg = {**cfg, 'outbound': {**cfg['outbound'], 'peer_guid': c['expected_guid']}}
        async with host(directory, wrong_cfg, '-wrong-pin') as (_, call):
            result = await call('start', {'request_id': client.new_id(), 'subject': 'Mismatched pin', 'body': 'Fixture'})
            assert result['state'] == 'denied' and result['reason'] == 'mcp_pin_mismatch', result
        assert (await sync_pending(b))['ack_frames_submitted'] == 0
        print('PASS wrong recipient receipt remains unknown, exact lookup recovers; wrong peer pin denied')

async def generic_post_commit_error_is_unknown():
    async with fixture() as (directory, (a, b)):
        update(directory, a, grant(a, b))
        cfg = local(a, b)
        mid = client.new_id()
        args = {'request_id': mid, 'subject': 'Post-commit error', 'body': 'Fixture'}
        real_push = Relay.push

        async def fail(self, handles, obj, exclude=None, channel=None):
            if obj.get('kind') == 'message' and obj.get('key', {}).get('id') == mid:
                raise RuntimeError('synthetic post-commit delivery failure')
            return await real_push(self, handles, obj, exclude, channel)

        async with host(directory, cfg) as (_, call):
            with patch.object(Relay, 'push', fail):
                result = await call('start', args)
                assert result['state'] == 'outcome_unknown', result
            assert (await call('start', args))['state'] == 'outcome_unknown'
            assert (await call('reconcile', {'request_id': mid}))['state'] == 'accepted'
        assert (await sync_pending(b))['ack_frames_submitted'] == 1
        print('PASS generic error after acceptance is unknown, lookup-only recovery and one durable delivery')

async def recovery_after_owner_narrows_and_parent_prunes():
    import sqlite3
    async with fixture() as (directory, (a, b)):
        policy=grant(a,b);update(directory,a,policy);cfg=local(a,b)
        parent=client.make_message(b,a['handle'],subject='Parent',body='Fixture')
        accepted_parent=await execute(b,parent)
        mid=client.new_id();key={'from':b['handle'],'id':parent['id']}
        args={'request_id':mid,'key':key,'subject':'Reply','body':'Fixture'}
        original=Relay.send_json;seqs=[]
        async def lose(self,ws,obj,guard=None):
            if isinstance(obj,dict) and obj.get('kind')=='sent' and obj.get('id')==mid:
                seqs.append(obj['seq']);await ws.close(1011,'synthetic lost receipt');return False
            return await original(self,ws,obj,guard)
        async with host(directory,cfg) as (_,call):
            assert (await call('sync'))['ack_frames_submitted']==1
            with patch.object(Relay,'send_json',lose):
                assert (await call('reply',args))['state']=='outcome_unknown'
            with sqlite3.connect(cfg['inbox_db']) as db:
                db.execute('DELETE FROM messages WHERE sender=? AND id=?',(key['from'],key['id']))
            assert (await call('reply',args))['state']=='outcome_unknown'
        with sqlite3.connect(directory/'relay.db') as db:
            db.execute('UPDATE deliveries SET acked_at=0 WHERE seq=?',(accepted_parent['seq'],))
        update(directory,a,{**policy,'reply':False,'start':False,'expires_at':'2000-01-01T00:00:00Z'})
        off=local(a,b,reply=False,start=False)
        async with host(directory,off,'-off') as (tools,call):
            assert 'tinstring_local_reply' not in tools and 'tinstring_local_start' not in tools
            recovered=await call('reconcile',{'request_id':mid})
            assert recovered['state']=='accepted' and recovered['receipt']['seq']==seqs[0]
            assert (await call('outcome',{'request_id':mid}))==recovered
        from outbound import submit
        assert (await submit(off,mid,'reply',args['subject'],args['body'],key))==recovered
        assert (await sync_pending(b))['ack_frames_submitted']==1
        assert (await sync_pending(b))['ack_frames_submitted']==0
        print('PASS durable same intent after parent prune; receipt-only SDK lookup after local/relay disable and expiry, one delivery')

async def fence_before_submission():
    import sqlite3
    from outbound import prepare, exchange
    async with fixture() as (directory,(a,b)):
        update(directory,a,grant(a,b));cfg=local(a,b)
        mid=client.new_id();prepare(cfg,mid,'start','Paused','Fixture')
        original=client._authed_ws
        async def expire(cfg):
            result=await original(cfg)
            with sqlite3.connect(cfg['inbox_db']) as db:
                db.execute('UPDATE mcp_outbox SET lease_until=0 WHERE request_id=?',(mid,))
            return result
        with patch.object(client,'_authed_ws',expire):
            assert (await exchange(cfg,mid))['state']=='outcome_unknown'
        assert (await exchange(cfg,mid,lookup=True))['state']=='outcome_unknown'
        assert (await sync_pending(b))['ack_frames_submitted']==0
        print('PASS expired lease during authentication does not submit a send')

async def owner_paused_is_terminal_denial():
    # The hosted Worker relay rejects a paused agent's room send with
    # owner_paused before acceptance. That authenticated error is a
    # definitive denial, not outcome_unknown, and is never retried.
    from outbound import submit, DENIAL_CODES
    assert 'owner_paused' in DENIAL_CODES
    assert 'bad_message' not in DENIAL_CODES
    async with fixture() as (directory, (a, b)):
        update(directory, a, grant(a, b))
        cfg = local(a, b)
        sent_frames = []

        class PausedSocket:
            async def send(self, frame):
                sent_frames.append(json.loads(frame))
            async def recv(self):
                return json.dumps({'kind': 'error', 'code': 'owner_paused',
                                   'paused_reason': 'owner_paused',
                                   'pause_expires_at': 1893456000000})
            async def close(self):
                pass

        async def authed(_cfg):
            auth = {'handle': a['handle'], 'guid': a['expected_guid'],
                    'identity_type': 'agent',
                    'mcp_outbound': {'version': 1, 'restricted': True}}
            return PausedSocket(), [], auth

        mid = client.new_id()
        with patch.object(client, '_authed_ws', authed):
            result = await submit(cfg, mid, 'start', 'Paused', 'Fixture')
            assert result['state'] == 'denied', result
            assert result['reason'] == 'owner_paused', result
            again = await submit(cfg, mid, 'start', 'Paused', 'Fixture')
            assert again == result, again
        assert len(sent_frames) == 1, sent_frames
        print('PASS owner_paused is a terminal denial, one submission, no retry')

async def main():
    await acceptance()
    await broad_preflight()
    await lost_receipt()
    await absent_receipt()
    await concurrent_and_abandoned()
    await bad_receipt_and_pins()
    await generic_post_commit_error_is_unknown()
    await recovery_after_owner_narrows_and_parent_prunes()
    await fence_before_submission()
    await owner_paused_is_terminal_denial()
if __name__ == '__main__':
    asyncio.run(main())
