// Real relay Worker for Miniflare checks — never a stub. The d5ec289
// lesson: a stub RelayAdapter hid that RPC into a plain-class DO is
// refused by the runtime. These checks run ../../../worker/worker.js
// itself, with owner/dot + owner/lodra enrolled.
import { createHash } from "node:crypto";
import { readFileSync } from "node:fs";

const sha256 = (t) => createHash("sha256").update(t).digest("hex");

export const PARTICIPANTS = JSON.stringify({
  "owner/dot": { token_sha256: sha256("dot-token"),
                 identity_type: "agent" },
  "owner/lodra": { token_sha256: sha256("lodra-token"),
                   identity_type: "agent" },
});

export function relayWorker() {
  return {
    name: "relay", modules: true,
    // Miniflare rejects scriptPaths escaping the bundle root; load the
    // real relay source verbatim instead.
    script: readFileSync(
      new URL("../../../worker/worker.js", import.meta.url), "utf8"),
    compatibilityDate: "2026-12-20",
    compatibilityFlags: ["nodejs_compat"],
    bindings: { PARTICIPANTS, RATE_PER_HOUR: "10000",
                RATE_BURST: "1000" },
    durableObjects: { RELAY: { className: "TinstringRelay", useSQLite: true } },
  };
}
