#!/usr/bin/env python3
"""Exercise the local Big Brother demo in a real disposable Chrome session.

Requires Chrome and ChromeDriver on the test machine; no production data, no
external service, no third-party Python browser dependency.
"""
import asyncio
import json
import os
from pathlib import Path
import shutil
import socket
import subprocess
import sys
import time
from urllib.request import build_opener, ProxyHandler, Request

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'examples'))
from monitor_demo import run  # noqa: E402

EXPECTED = ['Follow-up for the next session', 'Review complete', 'Review the release notes']


def browser_checker():
    # Resolve before the demo clears operator environment. The driver receives
    # only operating-system paths, never real Tinstring credentials.
    binary = shutil.which('chromedriver')
    if not binary and os.environ.get('CHROMEWEBDRIVER'):
        p = Path(os.environ['CHROMEWEBDRIVER']) / ('chromedriver.exe' if os.name == 'nt' else 'chromedriver')
        if p.is_file():
            binary = str(p)
    if not binary:
        raise RuntimeError('ChromeDriver not installed on this validation runner')
    env = {k: v for k, v in os.environ.items() if k.upper() in {
        'PATH', 'HOME', 'USERPROFILE', 'SYSTEMROOT', 'WINDIR', 'SYSTEMDRIVE',
        'TEMP', 'TMP', 'TMPDIR', 'LOCALAPPDATA', 'APPDATA', 'PROGRAMFILES',
        'PROGRAMFILES(X86)', 'PROGRAMDATA', 'COMSPEC', 'LANG', 'LC_ALL',
    }}
    opener = build_opener(ProxyHandler({}))

    def check(url, directory):
        with socket.socket() as reservation:
            reservation.bind(('127.0.0.1', 0))
            port = reservation.getsockname()[1]
        endpoint = f'http://127.0.0.1:{port}'
        driver = subprocess.Popen([binary, f'--port={port}', '--allowed-ips=127.0.0.1'],
                                  env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        session = None

        def request(path, method='GET', payload=None):
            data = json.dumps(payload).encode() if payload is not None else None
            with opener.open(Request(endpoint + path, data=data, method=method,
                                     headers={'Content-Type': 'application/json'}), timeout=10) as res:
                return json.load(res)['value']

        def eventually(fn, predicate, timeout=15):
            deadline = time.monotonic() + timeout
            while time.monotonic() < deadline:
                value = fn()
                if predicate(value):
                    return value
                time.sleep(.15)
            raise AssertionError('Expected browser state did not become ready')

        try:
            def ready():
                if driver.poll() is not None:
                    raise RuntimeError('ChromeDriver exited before startup')
                try:
                    return request('/status')
                except OSError:
                    return {}
            eventually(ready, lambda value: value.get('ready') is True)
            result = request('/session', 'POST', {'capabilities': {'alwaysMatch': {
                'browserName': 'chrome', 'goog:chromeOptions': {'args': [
                    '--headless=new', '--disable-background-networking', '--no-first-run',
                    '--no-default-browser-check', '--no-proxy-server',
                    '--user-data-dir=' + str(directory / 'browser-profile'),
                ]},
            }}})
            session = result['sessionId']
            capabilities = result.get('capabilities', {})
            print('Browser:', capabilities.get('browserName'), capabilities.get('browserVersion'),
                  'platform:', capabilities.get('platformName'), flush=True)
            prefix = '/session/' + session
            def js(script):
                return request(prefix + '/execute/sync', 'POST', {'script': script, 'args': []})

            subjects = "return [...document.querySelectorAll('#messages .subject')].map(e=>e.textContent)"
            status = "return document.querySelector('#status').textContent"
            request(prefix + '/url', 'POST', {'url': url.split('#', 1)[0]})
            eventually(lambda: js(status), lambda value: 'Open the private viewer link' in value)
            assert js(subjects) == []
            request(prefix + '/url', 'POST', {'url': url.split('#', 1)[0] + '#key=' + 'x' * 43})
            eventually(lambda: js(status), lambda value: 'Access denied' in value)
            assert js(subjects) == []
            assert js("return location.hash") == ''
            assert js("return sessionStorage.getItem('tinstringViewerKey')") is None
            request(prefix + '/url', 'POST', {'url': url})
            eventually(lambda: js(subjects), lambda value: value == EXPECTED)
            assert js("return document.querySelector('h1').textContent") == 'Big Brother'
            assert js("return document.querySelector('#status').textContent").startswith('3 shown / 3')
            assert js("return location.hash") == ''
            assert js("return document.querySelector('#older').disabled") is True
            # Refreshes reuse only the tab-local key, never the URL fragment.
            request(prefix + '/refresh', 'POST', {})
            eventually(lambda: js(subjects), lambda value: value == EXPECTED)
            labels = js("return [...document.querySelectorAll('#messages .participants')].map(e=>e.textContent)")
            assert labels == ['Planner → Reviewer', 'Reviewer → Planner', 'Planner → Reviewer']
            js("const input=document.querySelector('#filter'); input.value='Review complete'; input.dispatchEvent(new Event('input'))")
            eventually(lambda: js(subjects), lambda value: value == ['Review complete'])
            js("const input=document.querySelector('#filter'); input.value=''; input.dispatchEvent(new Event('input')); document.querySelector('#refresh').click()")
            eventually(lambda: js(subjects), lambda value: value == EXPECTED)
            # The actual document and all resource fetches must stay on the
            # synthetic viewer origin. No real credentials are supplied.
            assert js("return performance.getEntriesByType('resource').every(e => new URL(e.name).origin === location.origin)") is True
            print('PASS real Chrome viewer: three linked subjects, enrolled names, filter, refresh, same-origin resources.', flush=True)
        finally:
            if session:
                try:
                    request('/session/' + session, 'DELETE')
                except OSError:
                    pass
            driver.terminate()
            try:
                driver.wait(timeout=10)
            except subprocess.TimeoutExpired:
                driver.kill()
                driver.wait(timeout=10)

    return check


if __name__ == '__main__':
    asyncio.run(run(check=True, browser_check=browser_checker()))
