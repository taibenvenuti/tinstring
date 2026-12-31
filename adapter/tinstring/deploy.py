#!/usr/bin/env python3
"""ALTERNATIVE deploy path: auth or MCP Worker via the Hatch
Cloudflare connector. The standard self-serve path is Wrangler
(see ../README.md); this script exists for Hatch-managed accounts
where the connector, not a local wrangler login, holds access.

All deployment-specific values come from the environment; nothing
owner-specific lives in this file, and no secret is ever passed here
(GOOGLE_CLIENT_SECRET stays in Cloudflare, preserved via keep_bindings).

Usage:
  # bundle first (minified):
  npx wrangler deploy --dry-run --minify --outdir .wrangler-bundle
  npx wrangler deploy --dry-run --minify --config wrangler.auth.toml \
      --outdir .wrangler-auth-bundle
  # then:
  AUTH_HOST=auth.example.com MCP_HOST=mcp.example.com CF_ZONE_ID=... \
  DEPLOY_STAGING_KV_ID=... AUTH_MIGRATION_TAG=auth-state-v1 \
  GOOGLE_CLIENT_ID=... GOOGLE_OWNER_EMAIL=you@gmail.com \
  OWNER_SUBJECT=1234567890 PARTICIPANT_HANDLE=tai/dot/1 \
      python3 deploy.py auth
  AUTH_HOST=... MCP_HOST=... CF_ZONE_ID=... DEPLOY_STAGING_KV_ID=... \
  AUDIT_KV_ID=... OWNER_SUBJECT=... PARTICIPANT_HANDLE=tai/dot/1 \
  GRANT_ROOM=your-room GRANT_COUNTERPARTY=tai/muse/1 \
  GRANT_EXPIRES_AT=2027-01-01T00:00:00Z \
      python3 deploy.py mcp

For a multi-peer MCP deployment, instead of the legacy GRANT_ROOM and
GRANT_COUNTERPARTY example, use the alternative:
  PARTICIPANT_HANDLE=demo/dot/1 \
  GRANT_PARTICIPANT_GUID='<canonical-participant-uuid>' \
  GRANT_SCOPES='<JSON array of peer,peer_guid,room,room_epoch,reply,start tuples>' \
  GRANT_TYPES=message GRANT_EXPIRES_AT=2027-01-01T00:00:00Z \
  GRANT_MAX_REPLIES_PER_DAY='<owner-approved-shared-limit>' \
  python3 deploy.py mcp
Supply the same required auth/resource/zone/KV settings as above. Replace
illustrative placeholders with exact owner-approved values. Do not mix
GRANT_SCOPES with GRANT_ROOM, GRANT_ROOMS, GRANT_ROOM_EPOCHS,
GRANT_COUNTERPARTY, GRANT_COUNTERPARTY_GUID, GRANT_START_ROOM_EPOCH or
GRANT_START_ROOM_EPOCHS. Each tuple pins a specific peer GUID and room
epoch; a start-enabled tuple also requires reply=true.

Starts remain separately disabled unless STARTS_ENABLED=true, with
GRANT_START_ID, GRANT_START_EXPIRES_AT (at most GRANT_EXPIRES_AT),
GRANT_MAX_STARTS_PER_DAY and GRANT_START_COOLDOWN_SECONDS all explicitly
set. Legacy grants also need an appropriate start-room epoch pin;
GRANT_SCOPES already supplies it. Optional GRANT_GROUPS is a JSON object mapping a
room to a sorted explicit roster of at least two peer handles, each also pinned
in GRANT_SCOPES. It never includes new room members automatically. Preserve it
explicitly on redeploy when approved. REPLIES_ENABLED must be true before
either operation is enabled.

A redeploy reconstructs plain-text configuration from this shell:
repeat the complete approved grant shape, expiry, shared daily cap,
body/type limits, start settings and pins. Omitted values revert to
defaults or disabled; do not use the legacy example for redeploying a
multi-peer adapter. Deploy compatible reviewed code and leave live
authority unchanged until the owner explicitly approves the scope map.

Handles are <user>/<type>/<instance> (tai/dot/1 acts here,
tai/muse/1 is the counterparty in the example). Display names are
mutable chat-surface labels, never trusted identity.

Optional env: AUTH_WORKER (tinstring-auth), MCP_WORKER (tinstring-mcp),
GRANT_PARTICIPANT_GUID / GRANT_COUNTERPARTY_GUID (GUID pins: if set,
the relay-reported GUID from ping / lookup must match or the call
denies guid_mismatch; omitted from bindings when unset),
RELAY_WORKER (tinstring-relay), GRANT_MAX_REPLIES_PER_DAY (10),
GRANT_TYPES (message), REPLIES_ENABLED (false — set "true" only
after bootstrap + reconnect), FIXTURE_REVISION (synthetic-v1),
TINSTRING_TWOLT (false — set "true" to include optional TWOLT instructions),
OWNER_SUBJECT (blank for the first, read-only bootstrap deploy),
LEDGER_MIGRATION_TAG (set, e.g. "v1", only on the deploy that first
adds the ReplyLedger Durable Object class; omit afterwards),
AUTH_MIGRATION_TAG (set to auth-state-v1 only when adding OAuthState).
DEPLOY_STAGING_KV_ID is an isolated deployment scratch namespace, never
the authorization state or the live audit namespace.
For upgrading existing authority only: IMPORT_LEGACY_CLIENTS=true with
LEGACY_OAUTH_KV_ID set to the existing authorization KV namespace.
"""
import base64, gzip, json, os, subprocess, sys

def need(name):
    value = os.environ.get(name, "").strip()
    if not value:
        sys.exit(f"missing required env var {name}")
    return value

def opt(name, default):
    return os.environ.get(name, "").strip() or default

AUTH_HOST = need("AUTH_HOST")
MCP_HOST = need("MCP_HOST")
ZONE = need("CF_ZONE_ID")
ISSUER = f"https://{AUTH_HOST}"
RESOURCE = f"https://{MCP_HOST}/mcp"

def grant_bindings():
    """Only one grant shape. Keep owner-selected caps and start switches global."""
    raw_multi = os.environ.get("GRANT_SCOPES", "")
    multi = raw_multi.strip()
    groups = os.environ.get("GRANT_GROUPS", "")
    if groups and (not multi or not groups.strip()):
        sys.exit("GRANT_GROUPS requires GRANT_SCOPES and a nonblank pinned roster map")
    if raw_multi and not multi:
        sys.exit("GRANT_SCOPES must not be blank whitespace")
    legacy = ("GRANT_ROOM", "GRANT_ROOMS", "GRANT_ROOM_EPOCHS",
              "GRANT_COUNTERPARTY", "GRANT_COUNTERPARTY_GUID",
              "GRANT_START_ROOM_EPOCH", "GRANT_START_ROOM_EPOCHS")
    if multi:
        if any(os.environ.get(name, "").strip() for name in legacy):
            sys.exit("GRANT_SCOPES must not be mixed with legacy peer/room pins")
        names = {"GRANT_SCOPES": multi, "GRANT_PARTICIPANT_GUID": need("GRANT_PARTICIPANT_GUID")}
        if groups:
            names["GRANT_GROUPS"] = groups.strip()
    else:
        names = {"GRANT_ROOM": need("GRANT_ROOM"), "GRANT_COUNTERPARTY": need("GRANT_COUNTERPARTY")}
        for name in (*legacy, "GRANT_PARTICIPANT_GUID"):
            value = os.environ.get(name, "").strip()
            if value:
                names[name] = value
    for name in ("STARTS_ENABLED", "GRANT_START_ID", "GRANT_START_EXPIRES_AT",
                 "GRANT_MAX_STARTS_PER_DAY", "GRANT_START_COOLDOWN_SECONDS", "GRANT_MAX_BODY_CHARS"):
        value = os.environ.get(name, "").strip()
        if value:
            names[name] = value
    return [{"type": "plain_text", "name": name, "text": value}
            for name, value in names.items()]


def workers():
    return {
        "auth": lambda: dict(
            name=opt("AUTH_WORKER", "tinstring-auth"),
            bundle=".wrangler-auth-bundle/authority.js",
            module="authority.js",
            hostname=AUTH_HOST,
            bindings=[
                {"type": "durable_object_namespace", "name": "AUTH_STATE",
                 "class_name": "OAuthState"},
                *([
                    {"type": "kv_namespace", "name": "OAUTH_KV",
                     "namespace_id": need("LEGACY_OAUTH_KV_ID")},
                    {"type": "plain_text", "name": "IMPORT_LEGACY_CLIENTS", "text": "true"},
                ] if opt("IMPORT_LEGACY_CLIENTS", "false") == "true" else []),
                {"type": "plain_text", "name": "OAUTH_ISSUER", "text": ISSUER},
                {"type": "plain_text", "name": "MCP_RESOURCE", "text": RESOURCE},
                {"type": "plain_text", "name": "GOOGLE_CLIENT_ID",
                 "text": need("GOOGLE_CLIENT_ID")},
                {"type": "plain_text", "name": "GOOGLE_OWNER_EMAIL",
                 "text": need("GOOGLE_OWNER_EMAIL")},
                {"type": "plain_text", "name": "OWNER_SUBJECT",
                 "text": os.environ.get("OWNER_SUBJECT", "").strip()},
                {"type": "plain_text", "name": "PARTICIPANT_HANDLE",
                 "text": need("PARTICIPANT_HANDLE")},
            ],
        ),
        "mcp": lambda: dict(
            name=opt("MCP_WORKER", "tinstring-mcp"),
            bundle=".wrangler-bundle/worker.js",
            module="worker.js",
            hostname=MCP_HOST,
            bindings=[
                {"type": "service", "name": "OAUTH_AUTHORITY",
                 "service": opt("AUTH_WORKER", "tinstring-auth")},
                {"type": "service", "name": "RELAY",
                 "service": opt("RELAY_WORKER", "tinstring-relay"),
                 "entrypoint": "RelayAdapter"},
                {"type": "kv_namespace", "name": "AUDIT_KV",
                 "namespace_id": need("AUDIT_KV_ID")},
                {"type": "plain_text", "name": "MCP_RESOURCE", "text": RESOURCE},
                {"type": "plain_text", "name": "OAUTH_ISSUER", "text": ISSUER},
                {"type": "plain_text", "name": "OWNER_SUBJECT",
                 "text": os.environ.get("OWNER_SUBJECT", "").strip()},
                {"type": "durable_object_namespace", "name": "REPLY_LEDGER",
                 "class_name": "ReplyLedger"},
                {"type": "plain_text", "name": "FIXTURE_REVISION",
                 "text": opt("FIXTURE_REVISION", "synthetic-v1")},
                {"type": "plain_text", "name": "TINSTRING_TWOLT",
                 "text": opt("TINSTRING_TWOLT", "false")},
                {"type": "plain_text", "name": "PARTICIPANT_HANDLE",
                 "text": need("PARTICIPANT_HANDLE")},
                {"type": "plain_text", "name": "REPLIES_ENABLED",
                 "text": opt("REPLIES_ENABLED", "false")},
                {"type": "plain_text", "name": "GRANT_TYPES",
                 "text": opt("GRANT_TYPES", "message")},
                {"type": "plain_text", "name": "GRANT_MAX_REPLIES_PER_DAY",
                 "text": opt("GRANT_MAX_REPLIES_PER_DAY", "10")},
                {"type": "plain_text", "name": "GRANT_EXPIRES_AT",
                 "text": need("GRANT_EXPIRES_AT")},
            ] + grant_bindings(),
        ),
    }

def execute(code):
    r = subprocess.run(
        ["/opt/hatch/bin/cloudflare", "execute", "--arguments-json",
         json.dumps({"code": code})], capture_output=True, text=True)
    print(r.stdout[-3000:])
    if r.returncode != 0:
        print(r.stderr[-2000:], file=sys.stderr)
        sys.exit(r.returncode)
    return r.stdout

w = workers()[sys.argv[1]]()
raw = open(w["bundle"], "rb").read()
b64 = base64.b64encode(gzip.compress(raw, 9)).decode()
metadata = {
    "main_module": w["module"],
    "compatibility_date": "2026-12-20",
    "compatibility_flags": ["nodejs_compat"],
    "bindings": w["bindings"],
    "keep_bindings": ["secret_text"],
    "observability": {"enabled": False},
}
migration_tag = os.environ.get(
    "AUTH_MIGRATION_TAG" if sys.argv[1] == "auth" else "LEDGER_MIGRATION_TAG", ""
).strip()
if migration_tag:
    metadata["migrations"] = {
        "new_tag": migration_tag,
        "new_sqlite_classes": ["OAuthState" if sys.argv[1] == "auth" else "ReplyLedger"],
    }
print(f"{w['name']}: {len(raw)} bytes -> {len(b64)} b64 chars")

# Small bundles upload in one call. Large ones stage through temporary
# chunk keys in an isolated deployment staging KV (deleted in the final call), because one
# execute call cannot carry the whole bundle.
CHUNK = 80000
if len(b64) <= CHUNK:
    chunks = []
    unpack = f'const b64 = "{b64}";'
else:
    chunks = [b64[i:i + CHUNK] for i in range(0, len(b64), CHUNK)]
    kv = need("DEPLOY_STAGING_KV_ID")
    for i, c in enumerate(chunks):
        execute(f"""
async () => {{
  const r = await cloudflare.request({{method: "PUT",
    path: `/accounts/${{accountId}}/storage/kv/namespaces/{kv}/values/__deploy_chunk_{i}`,
    body: "{c}", contentType: "text/plain"}});
  return {{chunk: {i}, ok: r.success}};
}}""")
    keys = json.dumps([f"__deploy_chunk_{i}" for i in range(len(chunks))])
    unpack = f"""
  const keys = {keys};
  let b64 = "";
  for (const k of keys) {{
    const r = await cloudflare.request({{method: "GET",
      path: `/accounts/${{accountId}}/storage/kv/namespaces/{kv}/values/${{k}}`}});
    b64 += typeof r === "string" ? r : new TextDecoder().decode(r);
  }}"""

cleanup = ""
if chunks:
    cleanup = f"""
  for (const k of keys) await cloudflare.request({{method: "DELETE",
    path: `/accounts/${{accountId}}/storage/kv/namespaces/{kv}/values/${{k}}`}});
  const left = await cloudflare.request({{method: "GET",
    path: `/accounts/${{accountId}}/storage/kv/namespaces/{kv}/keys`}});
  result.kv_keys_left = left.result.length;"""

execute(f"""
async () => {{
  {unpack}
  const bin = Uint8Array.from(atob(b64), c => c.charCodeAt(0));
  const stream = new Blob([bin]).stream()
    .pipeThrough(new DecompressionStream("gzip"));
  const js = await new Response(stream).text();
  const metadata = {json.dumps(metadata)};
  const form = new FormData();
  form.append("metadata", new Blob([JSON.stringify(metadata)],
    {{type: "application/json"}}));
  form.append("{w['module']}",
    new Blob([js], {{type: "application/javascript+module"}}),
    "{w['module']}");
  const up = await cloudflare.request({{method: "PUT",
    path: `/accounts/${{accountId}}/workers/scripts/{w['name']}`,
    body: form}});
  const sub = await cloudflare.request({{method: "POST",
    path: `/accounts/${{accountId}}/workers/scripts/{w['name']}/subdomain`,
    body: {{enabled: false, previews_enabled: false}}}});
  const dom = await cloudflare.request({{method: "PUT",
    path: `/accounts/${{accountId}}/workers/domains`,
    body: {{zone_id: "{ZONE}", hostname: "{w['hostname']}",
            service: "{w['name']}", environment: "production"}}}});
  const settings = await cloudflare.request({{method: "GET",
    path: `/accounts/${{accountId}}/workers/scripts/{w['name']}/settings`}});
  const result = {{uploaded: up.result.id, js_bytes: js.length,
    subdomain: sub.result, domain: dom.result.hostname,
    bindings: (settings.result.bindings || []).map(
      b => b.type + ":" + b.name + (b.entrypoint ? "/" + b.entrypoint : ""))}};
  {cleanup}
  return result;
}}""")
