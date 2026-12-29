#!/usr/bin/env python3
"""Deploy the Tinstring relay Worker via the Cloudflare connector.

Uploads worker.js as a single module, preserving dashboard variables and
secrets (keep_bindings) and pinning the existing Durable Object
namespace so relay state (rooms, memberships, queued deliveries)
survives the redeploy. Domain/subdomain settings are left untouched.

Rename caution: the Worker name and Durable Object class changed in
the Tinstring rename (formerly m2m). Pointing this at the new name
creates a new script; pinning an existing namespace id does not by
itself migrate the class — preserving live state needs a planned
renamed_classes migration (see README.md). Do not redeploy over the
live relay expecting state to carry over automatically.

Env:
  RELAY_WORKER       Worker name (default tinstring-relay)
  RELAY_DO_NAMESPACE existing DO namespace id for binding RELAY
                     (required when redeploying over a live relay;
                     omit only for a first deploy)
  COMPAT_DATE        compatibility date (default 2026-12-01)
"""
import base64, gzip, json, os, subprocess, sys

NAME = os.environ.get("RELAY_WORKER", "").strip() or "tinstring-relay"
DO_NAMESPACE = os.environ.get("RELAY_DO_NAMESPACE", "").strip()
COMPAT = os.environ.get("COMPAT_DATE", "").strip() or "2026-12-01"

raw = open(os.path.join(os.path.dirname(__file__), "worker.js"), "rb").read()
b64 = base64.b64encode(gzip.compress(raw, 9)).decode()
binding = {"type": "durable_object_namespace", "name": "RELAY",
           "class_name": "TinstringRelay"}
if DO_NAMESPACE:
    binding["namespace_id"] = DO_NAMESPACE
bindings = [binding]
renames = os.environ.get("IDENTITY_RENAMES", "").strip()
if renames:
    json.loads(renames)  # validate before deploying
    bindings.append({"type": "plain_text", "name": "IDENTITY_RENAMES",
                     "text": renames})
metadata = {
    "main_module": "worker.js",
    "compatibility_date": COMPAT,
    "bindings": bindings,
    "keep_bindings": ["secret_text", "plain_text"],
    "observability": {"enabled": False},
}
print(f"{NAME}: {len(raw)} bytes -> {len(b64)} b64 chars")

code = f"""
async () => {{
  const b64 = "{b64}";
  const bin = Uint8Array.from(atob(b64), c => c.charCodeAt(0));
  const stream = new Blob([bin]).stream()
    .pipeThrough(new DecompressionStream("gzip"));
  const js = await new Response(stream).text();
  const metadata = {json.dumps(metadata)};
  const path = `/accounts/${{accountId}}/workers/scripts/{NAME}`;
  const monitorNames = [
    "BIG_BROTHER_HOST", "BIG_BROTHER_ACCESS_AUD", "BIG_BROTHER_OWNER_EMAIL",
    "TINSTRING_MONITOR_HANDLES", "TINSTRING_MONITOR_TOKEN_SHA256"
  ];
  const expected = new Set();
  if ({json.dumps(bool(DO_NAMESPACE))}) {{
    const before = await cloudflare.request({{method: "GET", path: path + "/settings"}});
    for (const binding of before.result.bindings || []) {{
      if (monitorNames.includes(binding.name)) expected.add(binding.name);
    }}
    const hosted = monitorNames.slice(0, 3);
    if (hosted.some(name => expected.has(name)) &&
        !monitorNames.slice(0, 4).every(name => expected.has(name))) {{
      throw new Error("Incomplete Tinstring Switchboard configuration; no deployment made");
    }}
    if (expected.has("TINSTRING_MONITOR_TOKEN_SHA256") &&
        !expected.has("TINSTRING_MONITOR_HANDLES")) {{
      throw new Error("Monitor token has no handle scope; no deployment made");
    }}
  }}
  const form = new FormData();
  form.append("metadata", new Blob([JSON.stringify(metadata)],
    {{type: "application/json"}}));
  form.append("worker.js",
    new Blob([js], {{type: "application/javascript+module"}}), "worker.js");
  const up = await cloudflare.request({{method: "PUT",
    path, body: form}});
  const settings = await cloudflare.request({{method: "GET",
    path: path + "/settings"}});
  const actual = new Set((settings.result.bindings || []).map(b => b.name));
  const missing = [...expected].filter(name => !actual.has(name));
  if (missing.length) {{
    throw new Error("Monitor bindings missing after deploy: " + missing.join(", "));
  }}
  return {{uploaded: up.result.id, js_bytes: js.length,
    monitor_bindings: monitorNames.filter(name => actual.has(name)),
    bindings: (settings.result.bindings || []).map(b => ({{
      type: b.type, name: b.name, class_name: b.class_name,
      namespace_id: b.namespace_id }})),
    compatibility_date: settings.result.compatibility_date}};
}}
"""
r = subprocess.run(
    ["/opt/hatch/bin/cloudflare", "execute", "--arguments-json",
     json.dumps({"code": code})], capture_output=True, text=True)
print(r.stdout[-3000:])
if r.returncode != 0:
    print(r.stderr[-2000:], file=sys.stderr)
    sys.exit(r.returncode)
