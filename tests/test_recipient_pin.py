"""Acceptance-time recipient GUID proof, legacy denial, and retention."""

import sys, tempfile
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'relay'))
from relay import Store, validate_envelope
from datetime import datetime, timezone
A = 'test/agent/1'
B = 'test/agent/2'
G = 'a93b4b10-c204-41b8-8ee8-aa79d2bf623e'
H = 'b93b4b10-c204-41b8-8ee8-aa79d2bf623e'

def envelope(mid):
    return validate_envelope(dict(tinstring=2, id=mid, thread=mid, reply_to=None, channel=None, **{'from': A}, to=[B], type='message', created=datetime.now(timezone.utc).isoformat(), subject='test', body='synthetic'), A)
with tempfile.TemporaryDirectory() as tmp:
    path = str(Path(tmp) / 'relay.sqlite')
    store = Store(path)
    x, _ = store.insert(envelope('01MAWKD4X39Y4EW3HAX72D2MQA'), 'agent', [B], [B], [], [], sender_guid=G)
    y, _ = store.insert(envelope('01MAWKD4X39Y4EW3HAX72D2MQB'), 'agent', [B], [B], [], [], sender_guid=G, recipient_guids={B: H})
    assert not store.accepted_recipient(x, B, H)
    assert store.accepted_recipient(y, B, H)
    assert not store.accepted_recipient(y, B, G)
    assert not store.accepted_recipient(y, A, H)
    store.db.close()
    store = Store(path)
    assert store.accepted_recipient(y, B, H)
    store.ack(B, [(A, '01MAWKD4X39Y4EW3HAX72D2MQB')])
    assert store.accepted_recipient(y, B, H)
    store.db.execute('UPDATE deliveries SET acked_at=0 WHERE seq=?', (y,))
    store.db.commit()
    store.prune(1)
    assert not store.accepted_recipient(y, B, H)
    assert not store.db.execute('SELECT 1 FROM acceptance_recipients WHERE seq=?', (y,)).fetchone()
    print('PASS recipient acceptance proof, legacy denial, wrong GUID, wrong handle, reopen, ack and retention pruning')
