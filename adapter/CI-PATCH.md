# CI patch for Tai to apply (adapter suites)

The GitHub App used by Lödra cannot push `.github/workflows/*` changes,
so this patch is prepared here instead of applied. It adds an `adapter`
job to `.github/workflows/ci.yml` running the single adapter test
entrypoint (unit tests + Miniflare worker/issuer/bootstrap/lost-receipt
checks against the real relay Worker + relay harness). Dependencies
install with `npm ci` from the committed
`adapter/tinstring/package-lock.json`. No secrets needed. (Tinstring rename note: the diff below is unchanged by the rename — it only adds `cd adapter && npm test`, and `.github/workflows/ci.yml` references no renamed paths.)

Save the diff below to a file and `git apply` it from the repo root
(verified with `git apply --check` against the current
`.github/workflows/ci.yml`), or add the `adapter` job under `jobs:`
by hand:

```diff
diff --git a/.github/workflows/ci.yml b/.github/workflows/ci.yml
--- a/.github/workflows/ci.yml
+++ b/.github/workflows/ci.yml
@@ -35,3 +35,16 @@ jobs:
       # Hosted rollout/hibernation still needs a wrangler smoke test.
       - run: node --check worker/worker.js
       - run: node tests/worker_harness.mjs
+
+  adapter:
+    runs-on: ubuntu-latest
+    steps:
+      - uses: actions/checkout@v4
+      - uses: actions/setup-node@v4
+        with:
+          node-version: "22"
+      # Grant/ledger/policy unit tests, Miniflare worker + issuer +
+      # bootstrap + lost-receipt checks (real relay worker.js, no
+      # stub, no secrets), and the relay harness. Dependencies are
+      # installed with npm ci from the committed package-lock.json.
+      - run: cd adapter && npm test
```
