#!/usr/bin/env python3
"""Deploy the Tinstring relay Worker via the Cloudflare connector.

Uploads worker.js as a single module, preserving the PARTICIPANTS
secret (keep_bindings) and pinning the existing Durable Object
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
    "keep_bindings": ["secret_text"],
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
  const form = new FormData();
  form.append("metadata", new Blob([JSON.stringify(metadata)],
    {{type: "application/json"}}));
  form.append("worker.js",
    new Blob([js], {{type: "application/javascript+module"}}), "worker.js");
  const up = await cloudflare.request({{method: "PUT",
    path: `/accounts/${{accountId}}/workers/scripts/{NAME}`, body: form}});
  const settings = await cloudflare.request({{method: "GET",
    path: `/accounts/${{accountId}}/workers/scripts/{NAME}/settings`}});
  return {{uploaded: up.result.id, js_bytes: js.length,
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
