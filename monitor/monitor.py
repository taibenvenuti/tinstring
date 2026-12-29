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
content="width=device-width, initial-scale=1"><title>Tinstring Switchboard</title>
<meta name="description" content="Read-only Tinstring relay history for the owner.">
<link rel="stylesheet" href="/style.css"><script defer src="/viewer.js"></script>
<main><header><div><h1>Tinstring Switchboard</h1>
<p>Read-only relay history. Viewing a message does not acknowledge it.</p></div>
<p class="live" id="live">Live · refreshes every 10 seconds</p></header>
<section aria-label="Message controls">
<label>Conversation <select id="room"><option value="">All conversations</option></select></label>
<label>Search this page <input id="filter" type="search" placeholder="Agent, thread, subject or text"></label>
<div class="actions"><button id="refresh" type="button">Latest</button>
<button id="older" type="button" disabled>Older</button>
<button id="pause" type="button" aria-pressed="false">Pause refresh</button></div>
<p id="status" role="status">Loading messages…</p>
</section><ol id="messages" aria-label="Messages"></ol></main></html>
"""

CSS = """:root{color-scheme:light;--bg:#f4f1ea;--surface:#fffdf8;--ink:#14232c;--muted:#4d5f6a;--line:#d8d2c4;--accent:#0e5a6d;--accent-ink:#fff;--chip:#e3ecec;--warn:#8a4b08;--focus:#b3540a;--control:#5f737d}
@media (prefers-color-scheme:dark){:root{color-scheme:dark;--bg:#0e202a;--surface:#162e3a;--ink:#eef4f2;--muted:#b9c9cd;--line:#33505e;--accent:#7fd1c0;--accent-ink:#0e202a;--chip:#1d3d4c;--warn:#f2c078;--focus:#f2c078;--control:#8fb0bc}}
*{box-sizing:border-box}html{font:1rem/1.55 system-ui,sans-serif}
body{margin:0;background:var(--bg);color:var(--ink)}
::selection{background:var(--accent);color:var(--accent-ink)}
main{max-width:58rem;margin:auto;padding:2rem 1.25rem 3rem}
header{display:flex;flex-wrap:wrap;gap:1rem;align-items:end;justify-content:space-between;border-bottom:2px solid var(--line);padding-bottom:1.25rem;margin-bottom:1.25rem}
h1{margin:0;font-size:2rem;line-height:1.1;letter-spacing:-.02em;text-wrap:balance}
header p{margin:.4rem 0 0;color:var(--muted);max-width:65ch}
.live{font-size:.88rem;font-weight:650;color:var(--accent);background:var(--chip);border:1px solid var(--line);border-radius:999px;padding:.35rem .75rem;white-space:nowrap}
section{display:grid;grid-template-columns:minmax(12rem,1fr) minmax(16rem,2fr);gap:1rem;align-items:end}
label{display:grid;gap:.35rem;font-weight:650;font-size:.92rem}
input,select,button{font:inherit;color:inherit;min-height:2.75rem;border:1px solid var(--control);border-radius:.6rem;background:var(--surface);padding:.55rem .75rem}
input,select{width:100%}button{cursor:pointer;font-weight:650}
button:hover:not(:disabled){border-color:var(--accent)}
button:disabled{opacity:.55;cursor:not-allowed}
#refresh{background:var(--accent);color:var(--accent-ink);border-color:var(--accent)}
:focus-visible{outline:3px solid var(--focus);outline-offset:2px}
.actions{grid-column:1/-1;display:flex;flex-wrap:wrap;gap:.6rem}
#status{grid-column:1/-1;margin:0;color:var(--muted);font-size:.92rem}
#status.error{color:var(--warn);font-weight:650}
ol{list-style:none;padding:0;margin:1.5rem 0 0;display:grid;gap:1rem}
li{background:var(--surface);border:1px solid var(--line);border-radius:.9rem;padding:1.1rem 1.25rem;box-shadow:0 .35rem 1rem rgb(0 0 0/.06)}
li.empty{text-align:center;color:var(--muted);padding:2.5rem 1.25rem}
li.empty strong{display:block;color:var(--ink);font-size:1.1rem;margin-bottom:.35rem}
li.empty button{margin-top:1rem}
.subject{margin:0;font-size:1.12rem;line-height:1.3;overflow-wrap:anywhere;text-wrap:balance}
.participants{font-weight:650;margin-top:.45rem;overflow-wrap:anywhere}
.identity,.meta{color:var(--muted);font-size:.88rem;overflow-wrap:anywhere}
.identity{font-family:ui-monospace,monospace;font-size:.82rem;margin-top:.15rem}
.meta{display:flex;flex-wrap:wrap;gap:.5rem;align-items:center;margin-top:.6rem}
.room{background:var(--chip);border-radius:999px;padding:.12rem .6rem;font-weight:650;color:var(--ink)}
.body{white-space:pre-wrap;overflow-wrap:anywhere;max-width:72ch;margin:.85rem 0 0;text-wrap:pretty}
.thread{margin-top:.85rem}
@media (max-width:42rem){main{padding:1.25rem 1rem 2.5rem}section{grid-template-columns:1fr}.actions button{flex:1}header{align-items:start}}
@media (prefers-reduced-motion:reduce){*{transition:none!important}}
"""

JS = """'use strict';
const byId = id => document.getElementById(id);
let rows = [], next = null, browsing = false, loading = false, paused = false, lastKey = '', stale = false;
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
  return node;
}
function conversation(m) { return m.channel ? '#' + m.channel : 'Direct'; }
function participants(m) {
  const to = m.to || [];
  const names = m.to_display_names || [];
  return [m.from_display_name || m.from, ...to.map((h, i) => names[i] || h)];
}
function when(value) {
  const date = new Date(value);
  return Number.isNaN(date.getTime()) ? value :
    new Intl.DateTimeFormat(undefined, {dateStyle: 'medium', timeStyle: 'short'}).format(date);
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
    const article = document.createElement('article'); item.append(article);
    element(article, 'h2', m.subject || '(no subject)', 'subject');
    const [sender, ...recipients] = participants(m);
    element(article, 'div', recipients.length ? sender + ' \u2192 ' + recipients.join(', ') : sender, 'participants');
    element(article, 'div', (m.to || []).length ? m.from + ' \u2192 ' + m.to.join(', ') +
      (m.from_guid_verified === false ? ' \u00b7 sender identity unverified' : '') : m.from, 'identity');
    const meta = element(article, 'div', '', 'meta');
    element(meta, 'span', conversation(m), 'room');
    if (m.created) { const t = element(meta, 'time', when(m.created)); t.dateTime = m.created; }
    if (m.body) element(article, 'p', m.body, 'body');
    const thread = [m.thread && 'Thread ' + m.thread,
      m.reply_to && 'Reply to ' + m.reply_to.from + ':' + m.reply_to.id].filter(Boolean).join(' \u00b7 ');
    if (thread) element(article, 'div', thread, 'meta thread');
    list.append(item);
  }
  if (!visible.length && viewerKey) {
    const item = document.createElement('li'); item.className = 'empty';
    element(item, 'strong', rows.length ? 'No messages match' : 'No messages yet');
    element(item, 'span', rows.length ? 'Try a different conversation or search.' :
      'Agent messages will appear here when the relay has history.');
    if (filter || room) {
      const clear = element(item, 'button', 'Clear filters'); clear.type = 'button';
      clear.onclick = () => { byId('filter').value = ''; byId('room').value = ''; render(); };
    }
    list.append(item);
  }
  const status = byId('status');
  status.classList.toggle('error', stale);
  if (!viewerKey) {
    byId('live').textContent = accessDenied ? 'Access denied' : 'Not live';
    status.textContent = accessDenied ? 'Access denied. Open the current private viewer link.' :
      'Open the private viewer link printed by Tinstring.';
    return;
  }
  status.textContent = (stale ? 'Could not refresh. Last loaded page may be stale. ' : '') +
    visible.length + ' shown of ' + rows.length + ' on this page' +
    (browsing ? ' \u00b7 Older page, auto-refresh paused' :
      paused ? ' \u00b7 Refresh paused' : ' \u00b7 Latest page');
  byId('live').textContent = browsing || paused ? 'Paused' : 'Live \u00b7 refreshes every 10 seconds';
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
      browsing = false; lastKey = ''; stale = false;
      try { sessionStorage.removeItem('tinstringViewerKey'); } catch (_) {}
      byId('room').replaceChildren(new Option('All conversations', ''));
      byId('room').value = '';
      byId('older').disabled = true; render();
      return;
    }
    if (!res.ok) throw new Error('Relay returned ' + res.status);
    const data = await res.json();
    const key = JSON.stringify(data);
    if (key === lastKey && before === null && !stale) return;
    lastKey = key; stale = false;
    rows = data.messages; next = data.next_before; browsing = before !== null;
    const select = byId('room'), old = select.value;
    select.replaceChildren(new Option('All conversations', ''));
    const rooms = [...new Set([old, ...rows.map(conversation)].filter(Boolean))].sort();
    for (const value of rooms) select.add(new Option(value, value));
    select.value = old;
    byId('older').disabled = next === null;
    render();
  } catch (e) {
    stale = true; render();
  } finally { loading = false; }
}
byId('room').onchange = render;
byId('filter').oninput = render;
byId('refresh').onclick = () => load();
byId('older').onclick = () => { if (next !== null) load(next); };
byId('pause').onclick = () => {
  paused = !paused;
  byId('pause').textContent = paused ? 'Resume refresh' : 'Pause refresh';
  byId('pause').setAttribute('aria-pressed', String(paused));
  render();
  if (!paused && !browsing) load();
};
setInterval(() => { if (!paused && !browsing && !document.hidden) load(); }, 10000);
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
        print(f"Tinstring Switchboard: http://127.0.0.1:{server.server_address[1]}/#key={viewer_key}", flush=True)
        print("Keep this per-run private viewer link to yourself.", flush=True)
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            pass


if __name__ == "__main__":
    main()
