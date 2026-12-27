"""Restricted direct enrollment acceptance against an isolated real Python relay."""

import asyncio
import hashlib
import json
import os
import secrets
import sqlite3
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from test_local_mcp import fixture, client, sync_pending
from websockets.asyncio.client import connect
from websockets.asyncio.server import serve
from relay import Store, Participants, Relay
from unittest.mock import patch
from tempfile import TemporaryDirectory
from contextlib import asynccontextmanager

async def execute(cfg, message, *, kind='send', expect=None):
    async with connect(cfg['relay_url']) as ws:
        await ws.send(json.dumps(dict(kind='auth', handle=cfg['handle'], token=cfg['token'])))
        auth = json.loads(await ws.recv())
        assert auth['kind'] == 'auth_ok', auth
        frame = dict(kind=kind, message=message) if kind in ('send', 'mcp_receipt') else {**dict(kind=kind,channel='test-room',members=[]),**message}
        if expect is not None:
            frame['mcp_expect'] = expect
        await ws.send(json.dumps(frame))
        for _ in range(100):
            x = json.loads(await asyncio.wait_for(ws.recv(), 5))
            if x['kind'] in ('sent', 'error', 'channel_ok', 'channel_event', 'mcp_receipt_result', 'channel_list', 'thread_status', 'channel_budget_audit'):
                return x
        raise AssertionError('no receipt')

def update(directory, cfg, grant):
    path = directory / 'participants.json'
    p = json.loads(path.read_text())
    e = p[cfg['handle']]
    if grant == 'omit':
        e.pop('mcp_outbound', None)
    else:
        e['mcp_outbound'] = grant
    path.write_text(json.dumps(p))
    os.utime(path, ns=(path.stat().st_atime_ns, path.stat().st_mtime_ns + 1000000))

async def direct_policy():
    async with fixture(3) as (d, (a, b, c)):
        parent = client.make_message(b, a['handle'], subject='Parent', body='Fixture')
        assert (await execute(b, parent))['kind'] == 'sent'
        grant = dict(sender_guid=a['expected_guid'], peer=b['handle'], peer_guid=b['expected_guid'], reply=True, start=True, expires_at='2099-01-01T00:00:00Z', reply_daily=2, start_daily=1)
        update(d, a, grant)
        pins = {'participant_guid': a['expected_guid'], 'peer': b['handle'], 'peer_guid': b['expected_guid']}

        def make(to, **kwargs):
            return client.make_message(a, to, subject='Fixture', body='Synthetic', **kwargs)

        async def denied(msg, code):
            r = await execute(a, msg)
            assert r['kind'] == 'error' and r['code'] == code, r
        await denied(make(c['handle']), 'mcp_wrong_peer')
        await denied(make(b['handle'], channel='test-room'), 'mcp_scope_denied')
        start = make(b['handle'])
        assert await execute(a, start, kind='mcp_receipt', expect=pins) == {'kind': 'mcp_receipt_result', 'state': 'unknown'}
        assert (await execute(a, start, expect={**pins, 'peer_guid': c['expected_guid']}))['code'] == 'mcp_pin_mismatch'
        r = await execute(a, start, expect=pins)
        assert r['kind'] == 'sent' and (not r['duplicate']), r
        lookup = await execute(a, start, kind='mcp_receipt', expect=pins)
        assert lookup['state'] == 'accepted' and lookup['receipt']['seq'] == r['seq'], lookup
        assert (await execute(a, start, kind='mcp_receipt'))['code'] == 'mcp_not_enrolled'
        assert (await execute(a, {**start, 'body': 'changed'}, kind='mcp_receipt', expect=pins))['code'] == 'id_conflict'
        same = await execute(a, start)
        assert same['duplicate'] and same['seq'] == r['seq'], same
        await denied({**start, 'body': 'changed'}, 'id_conflict')
        await denied(make(b['handle']), 'mcp_quota_exhausted')
        reply = make(b['handle'], thread=parent['thread'], reply_to={'from': b['handle'], 'id': parent['id']})
        r = await execute(a, reply)
        assert r['kind'] == 'sent', r
        await denied({**reply, 'id': client.new_id(), 'thread': client.new_id()}, 'mcp_bad_parent')
        forged = make(b['handle'], thread=client.new_id(), reply_to={'from': b['handle'], 'id': client.new_id()})
        await denied(forged, 'mcp_bad_parent')
        q = await execute(a, {}, kind='channel_create')
        assert q['code'] == 'mcp_scope_denied', q
        update(d, a, {**grant, 'reply': False})
        await denied({**reply, 'id': client.new_id()}, 'mcp_operation_denied')
        update(d, a, {**grant, 'expires_at': '2000-01-01T00:00:00Z'})
        await denied({**reply, 'id': client.new_id()}, 'mcp_expired')
        update(d, a, None)
        await denied({**reply, 'id': client.new_id()}, 'mcp_not_enrolled')
        update(d, a, 'omit')
        await denied({**reply, 'id': client.new_id()}, 'mcp_not_enrolled')
        print('PASS raw direct start/reply, third peer/room/admin denial, quota, replay, mutated key, forged/wrong thread, disable/expiry/malformed/removal')

async def race_and_live_revocation():
    async with fixture(3) as (d, (a, b, c)):
        grant = dict(sender_guid=a['expected_guid'], peer=b['handle'], peer_guid=b['expected_guid'], reply=True, start=True, expires_at='2099-01-01T00:00:00Z', reply_daily=2, start_daily=1)
        update(d, a, grant)
        msgs = [client.make_message(a, b['handle'], subject='Race', body=str(i)) for i in range(4)]
        receipts = await asyncio.gather(*(execute(a, m) for m in msgs))
        assert sum((r['kind'] == 'sent' for r in receipts)) == 1, receipts
        assert sum((r.get('code') == 'mcp_quota_exhausted' for r in receipts)) == 3, receipts
        winner = next((i for i, r in enumerate(receipts) if r['kind'] == 'sent'))
        duplicate = await execute(a, msgs[winner])
        assert duplicate['duplicate'] and duplicate['seq'] == receipts[winner]['seq']
        parent = client.make_message(b, a['handle'], subject='Pre-revocation', body='Fixture')
        assert (await execute(b, parent))['kind'] == 'sent'
        reply = client.make_message(a, b['handle'], subject='after change', body='Fixture', thread=parent['thread'], reply_to=parent)
        async with connect(a['relay_url']) as ws:
            await ws.send(json.dumps(dict(kind='auth', handle=a['handle'], token=a['token'])))
            assert json.loads(await ws.recv())['kind'] == 'auth_ok'
            update(d, a, {**grant, 'reply': False})
            await ws.send(json.dumps(dict(kind='send', message=reply)))
            while True:
                r = json.loads(await asyncio.wait_for(ws.recv(), 5))
                if r['kind'] in ('sent', 'error'):
                    break
            assert r.get('code') == 'mcp_operation_denied', r
        update(d, a, {**grant, 'peer_guid': c['expected_guid']})
        r = await execute(a, reply)
        assert r['code'] == 'mcp_wrong_peer', r
        update(d, a, grant)
        wrong_parent = client.make_message(b, c['handle'], subject='Wrong owner', body='Fixture')
        assert (await execute(b, wrong_parent))['kind'] == 'sent'
        r = await execute(a, client.make_message(a, b['handle'], subject='Wrong parent', body='Fixture', thread=wrong_parent['thread'], reply_to=wrong_parent))
        assert r['code'] == 'mcp_bad_parent', r
        (d / 'participants.json').write_text('{ malformed')
        r = await execute(a, reply)
        assert r['code'] == 'mcp_not_enrolled', r
        print('PASS concurrent quota boundary, exact duplicate, mid-session revocation, wrong peer GUID/nonrecipient parent and malformed config fail closed')

async def restart_and_identity():
    with TemporaryDirectory() as temp:
        d = Path(temp)
        path = d / 'participants.json'
        db = str(d / 'relay.db')
        a, b = [{'handle': f'restart/agent/{i}', 'token': secrets.token_urlsafe(16), 'expected_guid': str(uuid.uuid4())} for i in [1, 2]]
        grant = dict(sender_guid=a['expected_guid'], peer=b['handle'], peer_guid=b['expected_guid'], reply=True, start=True, expires_at='2099-01-01T00:00:00Z', reply_daily=2, start_daily=1)
        path.write_text(json.dumps({c['handle']: {'token_sha256': hashlib.sha256(c['token'].encode()).hexdigest(), 'identity_type': 'agent', 'guid': c['expected_guid']} for c in (a, b)}))
        update(d, a, grant)

        @asynccontextmanager
        async def running():
            with patch.dict(os.environ, {'TINSTRING_PARTICIPANTS': str(path)}, clear=True):
                store = Store(db)
                relay = Relay(Participants(), store)
                try:
                    async with serve(relay.handle, '127.0.0.1', 0, process_request=relay.process_request) as server:
                        url = f'ws://127.0.0.1:{server.sockets[0].getsockname()[1]}'
                        yield ({**a, 'relay_url': url}, {**b, 'relay_url': url})
                finally:
                    store.db.close()
        async with running() as (a1, b1):
            m = client.make_message(a1, b1['handle'], subject='Persist', body='Fixture')
            r = await execute(a1, m)
            assert r['kind'] == 'sent', r
        async with running() as (a1, b1):
            dup = await execute(a1, m)
            assert dup['duplicate'] and dup['seq'] == r['seq'], dup
            deny = await execute(a1, client.make_message(a1, b1['handle'], subject='Cap', body='Fixture'))
            assert deny['code'] == 'mcp_quota_exhausted', deny
        update(d, a, 'omit')
        async with running() as (a1, b1):
            deny = await execute(a1, m)
            assert deny['code'] == 'mcp_not_enrolled', deny
        data = json.loads(path.read_text())
        data[a['handle']]['guid'] = str(uuid.uuid4())
        path.write_text(json.dumps(data))
        async with running() as (a1, b1):
            deny = await execute(a1, m)
            assert deny['code'] == 'mcp_not_enrolled', deny
        print('PASS durable cap and duplicate across relay restart, policy omission and same-token identity replacement fail closed')

async def same_id_and_rollback():
    async with fixture() as (directory, (a, b)):
        grant = dict(sender_guid=a['expected_guid'], peer=b['handle'],
                     peer_guid=b['expected_guid'], reply=True, start=True,
                     expires_at='2099-01-01T00:00:00Z', reply_daily=1, start_daily=1)
        update(directory, a, grant)
        parent = client.make_message(b, a['handle'], subject='Legacy', body='Fixture')
        accepted = await execute(b, parent)
        assert accepted['kind'] == 'sent'
        # An acceptance predating recipient GUID capture is readable but
        # never retroactively authorizes a restricted reply.
        with sqlite3.connect(directory / 'relay.db') as db:
            db.execute('DELETE FROM acceptance_recipients WHERE seq=?', (accepted['seq'],))
        reply = client.make_message(a, b['handle'], subject='Legacy reply', body='Fixture',
                                    reply_to=parent, thread=parent['thread'])
        assert (await execute(a, reply))['code'] == 'mcp_bad_parent'
        msg = client.make_message(a, b['handle'], subject='Failure', body='Fixture')
        with sqlite3.connect(directory / 'relay.db') as db:
            db.execute("""CREATE TRIGGER synthetic_abort BEFORE INSERT ON acceptance_recipients
                          BEGIN SELECT RAISE(ABORT, 'synthetic failure'); END""")
        failure = await execute(a, msg)
        assert failure['kind'] == 'error', failure
        with sqlite3.connect(directory / 'relay.db') as db:
            assert db.execute('SELECT count(*) FROM messages WHERE sender=?', (a['handle'],)).fetchone()[0] == 0
            assert db.execute('SELECT count(*) FROM mcp_daily_acceptance').fetchone()[0] == 0
            db.execute('DROP TRIGGER synthetic_abort')
        # Same key and different body: exactly one acceptance and visible conflict.
        competing = {**msg, 'body': 'Different fixture'}
        results = await asyncio.gather(execute(a, msg), execute(a, competing))
        assert sum(r['kind'] == 'sent' for r in results) == 1, results
        assert sum(r.get('code') == 'id_conflict' for r in results) == 1, results
        winner = msg if results[0]['kind'] == 'sent' else competing
        repeated = await asyncio.gather(execute(a, winner), execute(a, winner))
        assert all(r['kind'] == 'sent' and r['duplicate'] for r in repeated), repeated
        assert repeated[0]['seq'] == repeated[1]['seq']
        with sqlite3.connect(directory / 'relay.db') as db:
            assert db.execute('SELECT count(*) FROM messages WHERE sender=?', (a['handle'],)).fetchone()[0] == 1
            assert db.execute('SELECT accepted FROM mcp_daily_acceptance').fetchone()[0] == 1
        print('PASS legacy parent denied, rollback leaves no quota/message, same-key race and duplicate')

async def recipient_identity_not_retargeted():
    async with fixture() as (directory, (a, b)):
        grant = dict(sender_guid=a['expected_guid'], peer=b['handle'],
                     peer_guid=b['expected_guid'], reply=True, start=True,
                     expires_at='2099-01-01T00:00:00Z', reply_daily=1, start_daily=2)
        update(directory, a, grant)
        original = client.make_message(a, b['handle'], subject='Original peer', body='Fixture')
        accepted = await execute(a, original)
        assert accepted['kind'] == 'sent'
        cfg_path=directory/'participants.json'
        changed_guid=str(uuid.uuid4())
        config=json.loads(cfg_path.read_text())
        config[b['handle']]['guid']=changed_guid
        cfg_path.write_text(json.dumps(config))
        # Same handle and token, different GUID: no release or ack of the old delivery.
        async with connect(b['relay_url']) as ws:
            await ws.send(json.dumps(dict(kind='auth',handle=b['handle'],token=b['token'])))
            auth=json.loads(await ws.recv())
            assert auth['guid']==changed_guid and auth['queued']==0,auth
            await ws.send(json.dumps({'kind':'ack','v':2,'deliveries':[accepted['key']]}))
            await ws.send(json.dumps({'kind':'channel_list'}))
            while True:
                res=json.loads(await asyncio.wait_for(ws.recv(),5))
                assert res.get('kind')!='message',res
                if res.get('kind')=='channel_list':break
        with sqlite3.connect(directory/'relay.db') as db:
            assert db.execute('SELECT acked_at FROM deliveries WHERE seq=?',(accepted['seq'],)).fetchone()[0] is None
        config[b['handle']]['guid']=b['expected_guid'];cfg_path.write_text(json.dumps(config))
        async with connect(b['relay_url']) as ws:
            await ws.send(json.dumps(dict(kind='auth',handle=b['handle'],token=b['token'])))
            auth=json.loads(await ws.recv());assert auth['queued']==1,auth
            delivered=json.loads(await ws.recv());assert delivered['key']==accepted['key'],delivered
        print('PASS restricted retained delivery cannot retarget or be acked by a new receiver identity')

async def expiry_at_acceptance():
    async with fixture() as (directory, (a, b)):
        expires = int(time.time()) + 60
        grant = dict(sender_guid=a['expected_guid'], peer=b['handle'],
                     peer_guid=b['expected_guid'], reply=True, start=True,
                     expires_at=datetime.fromtimestamp(expires, timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ'),
                     reply_daily=1, start_daily=1)
        update(directory, a, grant)
        clock = [expires - 0.1]
        real_rate = Relay.rate_check

        def cross_expiry(self, handle):
            allowed = real_rate(self, handle)
            clock[0] = expires
            return allowed

        msg = client.make_message(a, b['handle'], subject='Expiry boundary', body='Fixture')
        with patch.object(time, 'time', lambda: clock[0]), patch.object(Relay, 'rate_check', cross_expiry):
            result = await execute(a, msg)
        assert result.get('code') == 'mcp_expired', result
        with sqlite3.connect(directory / 'relay.db') as db:
            assert db.execute('SELECT count(*) FROM messages').fetchone()[0] == 0
            assert db.execute('SELECT count(*) FROM mcp_daily_acceptance').fetchone()[0] == 0
        # A local owner config edit can happen independently while the
        # relay runs synchronous rate/loop checks; re-read before accepting.
        grant['expires_at'] = '2099-01-01T00:00:00Z'
        update(directory, a, grant)

        def revoke_before_write(self, handle):
            allowed = real_rate(self, handle)
            update(directory, a, {**grant, 'start': False})
            return allowed

        with patch.object(Relay, 'rate_check', revoke_before_write):
            result = await execute(a, msg)
        assert result.get('code') == 'mcp_operation_denied', result
        print('PASS expiry/config change at acceptance denies without quota or delivery')

async def receipt_after_narrowing_and_room_reads():
    async with fixture(3) as (directory, (a, b, c)):
        policy = dict(sender_guid=a['expected_guid'], peer=b['handle'], peer_guid=b['expected_guid'],
                      reply=True, start=True, expires_at='2099-01-01T00:00:00Z', reply_daily=1, start_daily=1)
        update(directory, a, policy)
        pins = {'participant_guid': a['expected_guid'], 'peer': b['handle'], 'peer_guid': b['expected_guid']}
        room = await execute(b, {'members': [a['handle']]}, kind='channel_create')
        assert room['kind'] in ('channel_ok', 'channel_event')
        assert (await execute(a, {}, kind='channel_list'))['kind'] == 'channel_list'
        assert (await execute(a, {'thread': client.new_id()}, kind='thread_status'))['kind'] == 'thread_status'
        assert (await execute(a, {}, kind='channel_budget_audit'))['code'] == 'not_admin'
        assert (await execute(a, {'channel': 'other-room'}, kind='channel_create'))['code'] == 'mcp_scope_denied'
        parent = client.make_message(b, a['handle'], subject='Parent', body='Fixture')
        p = await execute(b, parent)
        assert (await sync_pending(a))['ack_frames_submitted'] == 1
        reply = client.make_message(a, b['handle'], subject='Reply', body='Fixture', reply_to=parent, thread=parent['thread'])
        sent = await execute(a, reply, expect=pins)
        assert sent['kind'] == 'sent'
        # Force only parent retention to expire; the outgoing receipt remains.
        with sqlite3.connect(directory / 'relay.db') as db:
            db.execute('UPDATE deliveries SET acked_at=0 WHERE seq=?', (p['seq'],))
        update(directory, a, {**policy, 'reply': False, 'start': False, 'expires_at': '2000-01-01T00:00:00Z'})
        lookup = await execute(a, reply, kind='mcp_receipt', expect=pins)
        assert lookup['state'] == 'accepted' and lookup['receipt']['seq'] == sent['seq'], lookup
        assert (await execute(a, reply, expect=pins))['code'] == 'mcp_expired'
        unknown = client.make_message(a, b['handle'], subject='Never sent', body='Fixture')
        assert (await execute(a, unknown, kind='mcp_receipt', expect=pins))['state'] == 'unknown'
        with sqlite3.connect(directory / 'relay.db') as db:
            assert db.execute('SELECT envelope FROM messages WHERE seq=?',(p['seq'],)).fetchone()[0] is None
            assert db.execute('SELECT accepted FROM mcp_daily_acceptance').fetchone()[0] == 1
        update(directory, a, {**policy, 'peer_guid': c['expected_guid']})
        assert (await execute(a, reply, kind='mcp_receipt', expect=pins))['code'] == 'mcp_pin_mismatch'
        update(directory,a,{**policy,'expires_at':'2099-12-31T23:59:60Z'})
        assert (await execute(a,unknown,expect=pins))['code']=='mcp_not_enrolled'
        assert (await execute(b, parent, kind='mcp_receipt', expect={'participant_guid':b['expected_guid'],'peer':a['handle'],'peer_guid':a['expected_guid']}))['code'] == 'mcp_not_enrolled'
        print('PASS read-only room parity, receipt after disable/expiry/parent prune, peer pin and broad lookup denial')

async def retired_restriction_sticky():
    async with fixture() as (directory, (a, b)):
        file=directory/'participants.json'
        config=json.loads(file.read_text())
        original=config[a['handle']].copy()
        config[a['handle']]={'retired':True,'guid':a['expected_guid'],'mcp_outbound':None}
        file.write_text(json.dumps(config))
        assert (await execute(b, {}, kind='channel_list'))['kind']=='channel_list'
        blocked_guid=str(uuid.uuid4());blocked_token=secrets.token_urlsafe(16)
        blocked={'token_sha256':hashlib.sha256(blocked_token.encode()).hexdigest(),'identity_type':'agent','guid':blocked_guid}
        config[a['handle']]={**blocked,'mcp_outbound':None}
        file.write_text(json.dumps(config))
        assert (await execute(b, {}, kind='channel_list'))['kind']=='channel_list'
        config[a['handle']]=original
        c={**a,'handle':'fixture/agent/3','token':blocked_token,'expected_guid':blocked_guid}
        config[c['handle']]=blocked
        file.write_text(json.dumps(config))
        msg=client.make_message(a,b['handle'],subject='Omitted',body='Fixture')
        assert (await execute(a,msg))['code']=='mcp_not_enrolled'
        msg=client.make_message(c,b['handle'],subject='Blocked omitted',body='Fixture')
        assert (await execute(c,msg))['code']=='mcp_not_enrolled'
        print('PASS retired/blocked explicit restriction remains sticky on activation without grant')

async def all_tests():
    await direct_policy()
    await race_and_live_revocation()
    await restart_and_identity()
    await same_id_and_rollback()
    await recipient_identity_not_retargeted()
    await expiry_at_acceptance()
    await receipt_after_narrowing_and_room_reads()
    await retired_restriction_sticky()
if __name__ == '__main__':
    asyncio.run(all_tests())
