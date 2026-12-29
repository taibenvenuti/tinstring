#!/usr/bin/env python3
"""Exercise the local Tinstring Switchboard demo in a real disposable Chrome session.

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

    def version_of(argv):
        try:
            done = subprocess.run(argv, env=env, capture_output=True, text=True, timeout=10)
            return (done.stdout or done.stderr).strip().splitlines()[0][:200]
        except (OSError, subprocess.TimeoutExpired, IndexError):
            return 'unknown'

    # Print exact versions before any session exists, so a startup failure
    # log still identifies the Chrome and ChromeDriver pairing.
    print('ChromeDriver:', version_of([binary, '--version']), flush=True)
    chrome = next((shutil.which(name) for name in
                   ('google-chrome', 'google-chrome-stable', 'chromium', 'chromium-browser')
                   if shutil.which(name)), None)
    print('Chrome:', version_of([chrome, '--version']) if chrome else 'not on PATH', flush=True)

    def check(url, directory):
        started = time.monotonic()

        def stage(name):
            print(f'browser stage: {name} at {time.monotonic() - started:.1f}s', flush=True)

        with socket.socket() as reservation:
            reservation.bind(('127.0.0.1', 0))
            port = reservation.getsockname()[1]
        endpoint = f'http://127.0.0.1:{port}'
        # Keep driver output in the disposable directory instead of DEVNULL:
        # on a startup failure its tail is the only evidence of why.
        log_path = Path(directory) / 'chromedriver.log'
        log_file = open(log_path, 'wb')
        driver = subprocess.Popen([binary, f'--port={port}', '--allowed-ips=127.0.0.1'],
                                  env=env, stdout=log_file, stderr=subprocess.STDOUT)
        session = None

        def driver_log_tail():
            try:
                log_file.flush()
                return log_path.read_bytes()[-4000:].decode('utf-8', 'replace')
            except OSError:
                return '(driver log unreadable)'

        def request(path, method='GET', payload=None, timeout=10):
            data = json.dumps(payload).encode() if payload is not None else None
            with opener.open(Request(endpoint + path, data=data, method=method,
                                     headers={'Content-Type': 'application/json'}), timeout=timeout) as res:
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
                    raise RuntimeError('ChromeDriver exited before startup; log tail:\n'
                                       + driver_log_tail())
                try:
                    # Short per-poll timeout so one hung reply cannot eat
                    # most of the readiness deadline.
                    return request('/status', timeout=2)
                except OSError:
                    return {}
            stage('waiting for ChromeDriver /status')
            eventually(ready, lambda value: value.get('ready') is True)
            stage('creating Chrome session')
            try:
                # Session creation launches Chrome; on a cold hosted runner
                # that legitimately takes longer than an ordinary request.
                # Bounded separately at 60s. Viewer assertions below keep
                # their original timeouts.
                result = request('/session', 'POST', {'capabilities': {'alwaysMatch': {
                    'browserName': 'chrome', 'goog:chromeOptions': {'args': [
                        '--headless=new', '--disable-background-networking', '--no-first-run',
                        '--no-default-browser-check', '--no-proxy-server',
                        # Hosted runners give Chrome a small /dev/shm; without
                        # this the browser can hang or die during startup.
                        '--disable-dev-shm-usage', '--disable-gpu',
                        '--user-data-dir=' + str(directory / 'browser-profile'),
                    ]},
                }}}, timeout=60)
            except OSError as exc:
                raise RuntimeError(
                    f'Chrome session creation failed after '
                    f'{time.monotonic() - started:.1f}s: {exc!r}; '
                    f'ChromeDriver log tail:\n' + driver_log_tail()) from exc
            stage('Chrome session created')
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
            assert js("return document.querySelector('h1').textContent") == 'Tinstring Switchboard'
            assert js("return document.querySelector('#status').textContent").startswith('3 shown of 3')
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
            log_file.close()

    return check


if __name__ == '__main__':
    asyncio.run(run(check=True, browser_check=browser_checker()))
