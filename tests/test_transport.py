#!/usr/bin/env python3
"""Real loopback WebSocket/TLS boundary tests using only synthetic credentials."""
import asyncio
from contextlib import contextmanager
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import ssl
import subprocess
import sys
import tempfile
import threading
from unittest.mock import patch
from urllib.error import HTTPError
from urllib.request import build_opener, ProxyHandler, Request

from websockets.asyncio.server import serve
from websockets.exceptions import InvalidStatus

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "client"))
from tinstring_client import _authed_ws, validate_relay_url
sys.path.insert(0, str(ROOT / "monitor"))
from monitor import handler as monitor_handler, relay_endpoint

TOKEN = "synthetic-transport-test-token-not-a-secret"
HANDLE = "synthetic/client/1"


def url(server, *, secure=False, host="127.0.0.1"):
    return f"{'wss' if secure else 'ws'}://{host}:{server.sockets[0].getsockname()[1]}"


def config(endpoint):
    return {"relay_url": endpoint, "handle": HANDLE, "token": TOKEN}


async def authenticate(endpoint):
    ws, _, _ = await _authed_ws(config(endpoint))
    await ws.close()


async def reject(endpoint, expected):
    try:
        await authenticate(endpoint)
    except expected as exc:
        assert TOKEN not in str(exc), "synthetic credential appeared in error"
    else:
        raise AssertionError("unexpected authentication success")


@contextmanager
def http_server(handler_cls):
    with ThreadingHTTPServer(("127.0.0.1", 0), handler_cls) as server:
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            yield f"http://127.0.0.1:{server.server_address[1]}"
        finally:
            server.shutdown()
            thread.join()


def test_monitor_transport():
    viewer_key = "v" * 43
    upstream = []
    proxy = []

    class Recorder(BaseHTTPRequestHandler):
        def log_message(self, *_):
            pass

        def do_GET(self):
            upstream.append(self.headers.get("Authorization"))
            data = b'{"messages":[]}'
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

    class Proxy(Recorder):
        def do_GET(self):
            proxy.append(self.headers.get("Authorization"))
            self.send_error(403)

    with http_server(Recorder) as origin, http_server(Proxy) as interceptor:
        endpoint = relay_endpoint(origin.replace("127.0.0.1", "localhost"))
        assert endpoint.startswith(origin + "/")
        with patch.dict(os.environ, {"http_proxy": interceptor,
                                     "no_proxy": "", "NO_PROXY": ""}):
            with http_server(monitor_handler(endpoint, TOKEN, viewer_key)) as viewer:
                with build_opener(ProxyHandler({})).open(Request(viewer + "/messages", headers={"Authorization": "Bearer " + viewer_key}), timeout=5) as r:
                    assert r.status == 200 and json.load(r)["messages"] == []
        assert upstream == ["Bearer " + TOKEN]
        assert not proxy, "plaintext monitor token reached an HTTP proxy"

        class Redirect(Recorder):
            def do_GET(self):
                self.send_response(307)
                self.send_header("Location", interceptor + "/sink")
                self.end_headers()

        with http_server(Redirect) as redirect:
            with http_server(monitor_handler(relay_endpoint(redirect), TOKEN, viewer_key)) as viewer:
                try:
                    build_opener(ProxyHandler({})).open(Request(viewer + "/messages", headers={"Authorization": "Bearer " + viewer_key}), timeout=5)
                except HTTPError as exc:
                    assert TOKEN not in str(exc)
                else:
                    raise AssertionError("monitor followed a redirect")
        assert not proxy, "monitor token reached a redirected HTTP destination"
    print("PASS monitor plaintext loopback direct/no proxy; redirect rejected")


async def main():
    with patch.dict(os.environ, {"TINSTRING_INSECURE_LOCAL": "1"}):
        for endpoint in ("ws://192.0.2.1:8765", "ws://relay.example.com",
                         "wss://user:pass@relay.example.com", "wss://[invalid",
                         "http://localhost", "wss://relay.example.com/#fragment",
                         "wss://relay.example.com/?token=" + TOKEN,
                         "wss://relay.example.com/?", "ws://localhost/?token=" + TOKEN):
            try:
                validate_relay_url(endpoint, insecure_local=True)
            except ValueError as exc:
                assert "user:pass" not in str(exc) and TOKEN not in str(exc)
            else:
                raise AssertionError("insecure or malformed URL accepted")
    assert validate_relay_url("ws://127.0.0.1:8765")
    assert validate_relay_url("wss://relay.example.com")
    print("PASS URL validation: loopback only for plaintext, legacy override inert")

    seen = []

    async def destination(ws):
        assert not ws.protocol.extensions, "WebSocket compression was negotiated"
        tls = ws.transport.get_extra_info("ssl_object")
        if tls:
            assert tls.version() in ("TLSv1.2", "TLSv1.3")
        frame = json.loads(await ws.recv())
        seen.append(frame)
        await ws.send(json.dumps({"kind": "auth_ok", "queued": 0}))
        await ws.wait_closed()

    async def never(ws):
        raise AssertionError("redirecting server upgraded a connection")

    def redirect_to(target):
        async def redirect(conn, req):
            response = conn.respond(HTTPStatus.TEMPORARY_REDIRECT, "redirect")
            response.headers["Location"] = target
            return response
        return redirect

    async with serve(destination, "127.0.0.1", 0) as sink:
        # Misconfigured proxy settings must not intercept a plaintext local
        # connection. Recent websockets versions otherwise auto-select a proxy.
        with patch.dict(os.environ, {"ws_proxy": "http://127.0.0.1:1",
                                     "http_proxy": "http://127.0.0.1:1",
                                     "no_proxy": "", "NO_PROXY": ""}):
            await authenticate(url(sink))
        assert seen == [{"kind": "auth", "handle": HANDLE, "token": TOKEN}]
        seen.clear()
        # The second port is another origin even though both hosts are local.
        async with serve(never, "127.0.0.1", 0,
                         process_request=redirect_to(url(sink))) as origin:
            await reject(url(origin), InvalidStatus)
        assert not seen, "a redirected destination received an auth frame"
        print("PASS direct localhost accepted; cross-origin redirect rejected before auth")

        # Same-origin redirect must not send a token either.
        async def same_origin(conn, req):
            if req.path == "/redirect":
                return await redirect_to("/other")(conn, req)
            return None
        async with serve(destination, "127.0.0.1", 0,
                         process_request=same_origin) as same:
            await reject(url(same) + "/redirect", InvalidStatus)
        assert not seen, "same-origin redirect reached a different path"
        print("PASS same-origin redirect rejected")

        async def denied(ws):
            await ws.recv()
            # A hostile server may reflect the token in an error.
            await ws.send(json.dumps({"kind": "error", "echo": TOKEN}))
            await ws.wait_closed()
        async with serve(denied, "127.0.0.1", 0) as auth_denied:
            await reject(url(auth_denied), ConnectionError)
        print("PASS auth denial does not reflect server-supplied secrets")

        # Create a disposable self-signed certificate for DNS localhost only.
        # The fixture has no external network, production secrets or trust changes.
        with tempfile.TemporaryDirectory() as tmp:
            cert = Path(tmp) / "cert.pem"
            key = Path(tmp) / "key.pem"
            subprocess.run(
                ["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes",
                 "-keyout", str(key), "-out", str(cert), "-days", "1",
                 "-subj", "/CN=localhost", "-addext", "subjectAltName=DNS:localhost"],
                check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
            context.minimum_version = ssl.TLSVersion.TLSv1_2
            context.maximum_version = ssl.TLSVersion.TLSv1_2
            context.load_cert_chain(cert, key)
            async with serve(destination, "127.0.0.1", 0, ssl=context) as tls:
                with patch.dict(os.environ, {"NO_PROXY": "*", "no_proxy": "*"}):
                    await reject(url(tls, secure=True, host="localhost"),
                                 ssl.SSLCertVerificationError)
                    assert not seen
                    with patch.dict(os.environ, {"SSL_CERT_FILE": str(cert)}):
                        await reject(url(tls, secure=True),
                                     ssl.SSLCertVerificationError)
                        assert not seen, "hostname mismatch reached authentication"
                        await authenticate(url(tls, secure=True, host="localhost"))
                        assert seen == [{"kind": "auth", "handle": HANDLE, "token": TOKEN}]
                        seen.clear()

                        # Even an otherwise trusted TLS destination at a
                        # different port must never get the in-band token.
                        async with serve(never, "127.0.0.1", 0, ssl=context,
                                         process_request=redirect_to(
                                             url(tls, secure=True, host="localhost"))) as secure_origin:
                            await reject(url(secure_origin, secure=True, host="localhost"),
                                         InvalidStatus)
                        assert not seen, "cross-origin TLS redirect reached destination"

                        async with serve(never, "127.0.0.1", 0, ssl=context,
                                         process_request=redirect_to(url(sink))) as secure_origin:
                            await reject(url(secure_origin, secure=True, host="localhost"),
                                         InvalidStatus)
                        assert not seen, "TLS downgrade reached destination"
            print("PASS verified TLS 1.2, certificate/hostname rejection, TLS redirect and downgrade")

    # The standalone relay should actually start with a loopback listener
    # without any explicit host config; port 0 lets the kernel allocate a port.
    with tempfile.TemporaryDirectory() as tmp:
        env = {k: v for k, v in os.environ.items()
               if not k.startswith(("TINSTRING_", "M2M_"))}
        env.update(TINSTRING_TOKENS=f"{HANDLE}:{TOKEN}",
                   TINSTRING_DB=str(Path(tmp) / "relay.db"), TINSTRING_PORT="0")
        proc = await asyncio.create_subprocess_exec(
            sys.executable, str(ROOT / "relay" / "relay.py"),
            env=env, cwd=tmp, stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.STDOUT)
        try:
            line = await asyncio.wait_for(proc.stdout.readline(), 10)
            assert b"Tinstring relay listening on 127.0.0.1:0" in line, line
        finally:
            if proc.returncode is None:
                proc.terminate()
            await proc.wait()
    print("PASS default standalone relay binds loopback")
    await asyncio.to_thread(test_monitor_transport)


if __name__ == "__main__":
    asyncio.run(main())
