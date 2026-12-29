"""Tinstring's local, read-only conversation viewer (Python stdlib only)."""

import argparse
import getpass
import hmac
import json
import os
import re
import secrets
import ssl
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.error import HTTPError, URLError
from urllib.parse import urlsplit
from urllib.request import (HTTPRedirectHandler, HTTPSHandler, ProxyHandler,
                            Request, build_opener)

PAGE = """<!doctype html>
<html lang="en"><meta charset="utf-8"><meta name="viewport"
content="width=device-width, initial-scale=1"><title>Big Brother · Tinstring</title>
<link rel="stylesheet" href="/style.css"><script defer src="/viewer.js"></script>
<main><header><p>TINSTRING / OWNER VIEW</p><h1>Big Brother</h1>
<p>Read-only relay history. Viewing a message does not acknowledge it.</p></header>
<section aria-label="Message controls">
<label>Room or direct <select id="room"><option value="">All conversations</option></select></label>
<label>Filter <input id="filter" type="search" placeholder="Agent, thread, subject or text"></label>
<button id="refresh" type="button">Latest</button>
<button id="older" type="button" disabled>Older</button>
<p id="status" role="status">Loading…</p>
</section><ol id="messages"></ol></main></html>
"""

CSS = """html{color-scheme:light dark;font:1rem system-ui;line-height:1.55}
body{margin:0}main{max-width:54rem;margin:auto;padding:1.2rem}
header{border-bottom:1px solid GrayText;margin-bottom:1.2rem}
header p:first-child{color:GrayText;font:small monospace;letter-spacing:.13em}
h1{margin:.25rem 0}label,button{display:inline-block;margin:.35rem .7rem .35rem 0}
input,select,button{font:inherit;padding:.25rem .4rem;max-width:100%}
ol{list-style:none;padding:0}li{border-top:1px solid GrayText;padding:1rem 0}
.subject{font-weight:650}.participants{font-weight:600;overflow-wrap:anywhere}
.identity{font-size:.82rem;color:GrayText;overflow-wrap:anywhere;font-family:ui-monospace,monospace}
.body{white-space:pre-wrap;overflow-wrap:anywhere}
.meta{color:GrayText;font-size:.88rem;overflow-wrap:anywhere}
@media (max-width:30rem){main{padding:1rem}
label{display:block;margin-right:0}
input,select{width:100%;box-sizing:border-box;margin-top:.25rem}
button{min-height:2.75rem;padding:.5rem .8rem}}
"""

JS = """'use strict';
const byId = id => document.getElementById(id);
let rows = [], next = null, browsing = false, loading = false;
// The separate, per-run local capability is supplied in the printed URL's
// fragment, which is not sent to the server. Keep it in this tab only.
const suppliedKey = new URLSearchParams(location.hash.slice(1)).get('key');
let viewerKey = '';
let accessDenied = false;
if (location.hash) history.replaceState(null, '', location.pathname + location.search);
try { viewerKey = sessionStorage.getItem('tinstringViewerKey') || ''; } catch (_) {}
window.addEventListener('hashchange', () => { if (location.hash) location.reload(); });
if (suppliedKey !== null) {
  viewerKey = /^[A-Za-z0-9_-]{43}$/.test(suppliedKey) ? suppliedKey : '';
  try { sessionStorage.setItem('tinstringViewerKey', viewerKey); } catch (_) {}
}
function element(parent, tag, text, cls) {
  const node = document.createElement(tag);
  node.textContent = text;
  if (cls) node.className = cls;
  parent.append(node);
}
function conversation(m) { return m.channel ? '#' + m.channel : 'Direct'; }
function participants(m) {
  const to = m.to || [];
  const names = m.to_display_names || [];
  return [m.from_display_name || m.from, ...to.map((h, i) => names[i] || h)];
}
function render() {
  const room = byId('room').value;
  const filter = byId('filter').value.trim().toLowerCase();
  const list = byId('messages'); list.replaceChildren();
  const visible = rows.filter(m => (!room || conversation(m) === room) &&
    (!filter || [...participants(m), m.from, ...(m.to || []), m.thread, m.subject, m.body]
      .join(' ').toLowerCase().includes(filter)));
  for (const m of visible) {
    const item = document.createElement('li');
    element(item, 'div', m.subject || '(no subject)', 'subject');
    const [sender, ...recipients] = participants(m);
    element(item, 'div', sender + ' → ' + recipients.join(', '), 'participants');
    element(item, 'div', m.from + ' → ' + (m.to || []).join(', ') +
      (m.from_guid_verified === false ? ' · sender identity unverified' : ''), 'identity');
    element(item, 'div', [conversation(m), m.created].filter(Boolean).join(' · '), 'meta');
    element(item, 'p', m.body || '', 'body');
    element(item, 'div', [m.thread && 'Thread ' + m.thread,
      m.reply_to && 'Reply to ' + m.reply_to.from + ':' + m.reply_to.id]
      .filter(Boolean).join(' · '), 'meta');
    list.append(item);
  }
  if (!viewerKey) {
    byId('status').textContent = accessDenied ? 'Access denied. Open the current private viewer link.' :
      'Open the private viewer link printed by Tinstring.';
    return;
  }
  byId('status').textContent = visible.length + ' shown / ' + rows.length +
    ' on this page' + (browsing ? ' · Older page (auto-refresh paused)' : ' · Latest page');
}
async function load(before = null) {
  if (loading) return;
  if (!viewerKey) {
    render();
    return;
  }
  loading = true;
  try {
    const res = await fetch('/messages' + (before ? '?before=' + before : ''),
      {cache: 'no-store', headers: {Authorization: 'Bearer ' + viewerKey}});
    if (res.status === 401 || res.status === 403) {
      viewerKey = ''; accessDenied = true; rows = []; next = null;
      try { sessionStorage.removeItem('tinstringViewerKey'); } catch (_) {}
      byId('older').disabled = true; render();
      return;
    }
    if (!res.ok) throw new Error('Relay returned ' + res.status);
    const data = await res.json();
    rows = data.messages; next = data.next_before; browsing = before !== null;
    const select = byId('room'), old = select.value;
    select.replaceChildren(new Option('All conversations', ''));
    const rooms = [...new Set([old, ...rows.map(conversation)].filter(Boolean))].sort();
    for (const value of rooms) select.add(new Option(value, value));
    select.value = old;
    byId('older').disabled = next === null;
    render();
  } catch (e) {
    byId('status').textContent = 'Could not refresh: ' + e.message +
      ' · Last loaded page may be stale';
  } finally { loading = false; }
}
byId('room').onchange = render;
byId('filter').oninput = render;
byId('refresh').onclick = () => load();
byId('older').onclick = () => { if (next !== null) load(next); };
setInterval(() => { if (!browsing && !document.hidden) load(); }, 10000);
load();
"""

MAX_RESPONSE = 4 * 1024 * 1024


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None


def relay_endpoint(origin):
    parsed = urlsplit(origin)
    if (parsed.username or parsed.password or parsed.path not in ("", "/")
            or parsed.query or parsed.fragment or not parsed.hostname
            or (parsed.scheme != "https" and
                (parsed.scheme != "http" or parsed.hostname not in
                 ("localhost", "127.0.0.1", "::1")))):
        raise ValueError("use an HTTPS relay origin (HTTP only for loopback)")
    if parsed.scheme == "http" and parsed.hostname == "localhost":
        # Make plaintext loopback literal rather than depending on DNS.
        origin = "http://127.0.0.1" + (f":{parsed.port}" if parsed.port is not None else "")
    return origin.rstrip("/") + "/owner-monitor/v1/messages"


def handler(endpoint, token, viewer_key):
    if (not re.fullmatch(r"[A-Za-z0-9_-]{43}", viewer_key)
            or hmac.compare_digest(token, viewer_key)):
        raise ValueError("a separate local viewer capability is required")
    # Never proxy plaintext localhost requests or send an owner token to a
    # redirected origin. An explicit remote endpoint must be HTTPS.
    parsed = urlsplit(endpoint)
    if parsed.scheme == "http":
        if parsed.hostname not in ("127.0.0.1", "::1"):
            raise ValueError("use a literal loopback address for HTTP relay")
        opener = build_opener(ProxyHandler({}), NoRedirect)
    elif parsed.scheme == "https":
        context = ssl.create_default_context()
        if context.minimum_version < ssl.TLSVersion.TLSv1_2:
            context.minimum_version = ssl.TLSVersion.TLSv1_2
        opener = build_opener(HTTPSHandler(context=context), NoRedirect)
    else:
        raise ValueError("use an HTTPS relay endpoint")

    class Viewer(BaseHTTPRequestHandler):
        def log_message(self, *_):
            pass

        def respond(self, status, content_type, payload):
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(payload)))
            self.send_header("Cache-Control", "no-store")
            self.send_header("X-Content-Type-Options", "nosniff")
            self.send_header("Referrer-Policy", "no-referrer")
            self.send_header("Cross-Origin-Resource-Policy", "same-origin")
            self.send_header("Content-Security-Policy",
                             "default-src 'none'; script-src 'self'; style-src 'self'; "
                             "connect-src 'self'; frame-ancestors 'none'; base-uri 'none'")
            self.end_headers()
            self.wfile.write(payload)

        def do_GET(self):
            port = self.server.server_address[1]
            local_hosts = {f"127.0.0.1:{port}", f"localhost:{port}"}
            if (self.headers.get_all("Host") not in ([h] for h in local_hosts)
                    or self.headers.get("Sec-Fetch-Site") not in
                    (None, "none", "same-origin")
                    or self.headers.get("Origin") not in
                    (None, *(f"http://{h}" for h in local_hosts))):
                return self.respond(403, "text/plain", b"Forbidden")
            resources = {"/": ("text/html", PAGE),
                         "/viewer.js": ("text/javascript", JS),
                         "/style.css": ("text/css", CSS)}
            if self.path in resources:
                content_type, content = resources[self.path]
                return self.respond(200, content_type + "; charset=utf-8",
                                    content.encode("utf-8"))
            match = re.fullmatch(r"/messages(?:\?before=([1-9][0-9]{0,15}))?",
                                 self.path)
            if not match:
                return self.respond(404, "text/plain", b"Not found")
            # Loopback and browser origin checks do not authenticate a local
            # process. Require exactly one per-run capability on history reads.
            auth = self.headers.get_all("Authorization") or []
            value = re.fullmatch(r"Bearer ([A-Za-z0-9_-]{43})", auth[0]) if len(auth) == 1 else None
            if not value or not hmac.compare_digest(value[1], viewer_key):
                return self.respond(401, "application/json", b'{"error":"viewer_unauthorized"}')
            cursor = "?before=" + match[1] if match[1] else ""
            request = Request(endpoint + cursor, headers={
                "Authorization": "Bearer " + token,
                "Accept": "application/json",
            })
            try:
                with opener.open(request, timeout=8) as response:
                    payload = response.read(MAX_RESPONSE + 1)
                    if len(payload) > MAX_RESPONSE:
                        raise ValueError("response too large")
                    data = json.loads(payload)
                    if not isinstance(data.get("messages"), list):
                        raise ValueError("invalid response")
            except HTTPError as exc:
                status = exc.code if exc.code in (400, 401, 403, 404) else 502
                return self.respond(status, "application/json", b'{"error":"relay"}')
            except (URLError, OSError, ValueError, AttributeError):
                return self.respond(502, "application/json", b'{"error":"relay"}')
            return self.respond(200, "application/json; charset=utf-8", payload)
    return Viewer


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--relay", required=True, help="relay origin, e.g. https://relay.example.com")
    parser.add_argument("--port", type=int, default=8788)
    args = parser.parse_args()
    try:
        endpoint = relay_endpoint(args.relay)
    except ValueError as exc:
        parser.error(str(exc))
    token = os.environ.get("TINSTRING_MONITOR_TOKEN") or getpass.getpass("Monitor token: ")
    if not re.fullmatch(r"[A-Za-z0-9_-]{32,128}", token):
        parser.error("invalid monitor token")
    viewer_key = secrets.token_urlsafe(32)
    with ThreadingHTTPServer(("127.0.0.1", args.port), handler(endpoint, token, viewer_key)) as server:
        print(f"Big Brother · Tinstring: http://127.0.0.1:{server.server_address[1]}/#key={viewer_key}", flush=True)
        print("Keep this per-run private viewer link to yourself.", flush=True)
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            pass


if __name__ == "__main__":
    main()
