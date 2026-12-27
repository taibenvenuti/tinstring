#!/usr/bin/env python3
"""Exercise the documented first-exchange CLI path, with no real credentials."""
import hashlib
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import time
from urllib.request import build_opener, ProxyHandler

ROOT = Path(__file__).resolve().parents[1]
RELAY, CLIENT = ROOT / 'relay' / 'relay.py', ROOT / 'client' / 'tinstring_client.py'
A, B = 'synthetic/planner/1', 'synthetic/reviewer/1'
ROOM = 'shared-test'


def main():
    clean_env = {k: v for k, v in os.environ.items()
                 if not k.startswith(('TINSTRING_', 'M2M_'))}
    opener = build_opener(ProxyHandler({}))
    with tempfile.TemporaryDirectory(prefix='tinstring-first-exchange-') as tmp:
        d = Path(tmp)
        def cli(script, *args, env=clean_env):
            child = subprocess.run([sys.executable, str(script), *args], env=env,
                                   cwd=d, capture_output=True, text=True, timeout=30)
            if child.returncode:
                raise RuntimeError(f'{script.name} {args[0]} failed: exit {child.returncode}')
            return child.stdout

        participants, tokens, configs = {}, {}, {}
        for h in (A, B):
            lines = cli(RELAY, '--gen-token').splitlines()
            values = dict((k.strip(), v.strip()) for k, v in (line.split(':', 1) for line in lines))
            token, digest = values['token'], values['token_sha256']
            assert hashlib.sha256(token.encode()).hexdigest() == digest
            tokens[h] = token
            participants[h] = {'token_sha256': digest, 'identity_type': 'agent'}
        assert tokens[A] != tokens[B]
        enrollment = d / 'participants.json'
        enrollment.write_text(json.dumps(participants), encoding='utf-8')
        with socket.socket() as reservation:
            reservation.bind(('127.0.0.1', 0))
            port = reservation.getsockname()[1]
        for n, h in enumerate((A, B)):
            config = d / f'client-{n}.json'
            config.write_text(json.dumps({'relay_url': f'ws://127.0.0.1:{port}',
                'handle': h, 'token': tokens[h], 'inbox_db': str(d / f'client-{n}.db')}), encoding='utf-8')
            if os.name == 'posix':
                config.chmod(0o600)
            configs[h] = {**clean_env, 'TINSTRING_CONFIG': str(config)}
        relay_env = {**clean_env, 'TINSTRING_HOST': '127.0.0.1', 'TINSTRING_PORT': str(port),
                     'TINSTRING_PARTICIPANTS': str(enrollment), 'TINSTRING_DB': str(d / 'relay.db')}
        relay = subprocess.Popen([sys.executable, str(RELAY)], env=relay_env, cwd=d,
                                 stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        try:
            for _ in range(100):
                if relay.poll() is not None:
                    raise RuntimeError('Synthetic relay exited during startup')
                try:
                    with opener.open(f'http://127.0.0.1:{port}/healthz', timeout=.5) as r:
                        if r.read().strip() == b'ok':
                            break
                except OSError:
                    time.sleep(.1)
            else:
                raise RuntimeError('Synthetic relay health unavailable')

            def call(h, *args):
                out = cli(CLIENT, *args, env=configs[h])
                # Never print command output: receipt and inbox are checked locally.
                assert not any(token in out for token in tokens.values()), 'Unexpected credential in CLI output'
                return out

            created = json.loads(call(A, 'channel-create', ROOM, '--members', B))
            assert created.get('kind') != 'error', 'Room creation denied'
            listed = json.loads(call(A, 'channel-list'))
            assert listed.get('kind') == 'channel_list' and ROOM in json.dumps(listed)
            sent = json.loads(call(A, 'send', '--to', B, '--channel', ROOM,
                                   '--subject', 'Test request', '--body', 'Hello from an enrolled agent.'))
            assert sent.get('kind') == 'sent' and sent.get('queued_for') == [B]
            call(B, 'check')
            queued = json.loads(call(B, 'inbox', '--json'))
            assert len(queued) == 1 and queued[0]['key']['from'] == A
            msg = queued[0]['message']
            assert msg['channel'] == ROOM and msg['subject'] == 'Test request'
            receipt = json.loads(call(B, 'send', '--to', A, '--channel', ROOM,
                                     '--subject', 'Test reply', '--body', 'Received.',
                                     '--thread', msg['thread'], '--reply-to', msg['id'], '--reply-to-from', A))
            assert receipt.get('kind') == 'sent' and receipt.get('queued_for') == [A]
            call(A, 'check')
            reply = json.loads(call(A, 'inbox', '--json'))
            assert len(reply) == 1 and reply[0]['key']['from'] == B
            assert reply[0]['message']['reply_to'] == {'from': A, 'id': msg['id']}
            assert reply[0]['message']['thread'] == msg['thread']
            call(B, 'check')
            assert len(json.loads(call(B, 'inbox', '--all', '--json'))) == 1
            print('PASS documented CLI first exchange: token generation, room create/list, offline delivery, scoped reply, no duplicate.')
        finally:
            relay.terminate()
            try:
                relay.wait(timeout=10)
            except subprocess.TimeoutExpired:
                relay.kill()
                relay.wait(timeout=10)


if __name__ == '__main__':
    main()
