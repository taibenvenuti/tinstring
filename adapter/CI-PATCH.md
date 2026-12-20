# CI patch for Tai to apply (adapter suites)

The GitHub App used by Lödra cannot push `.github/workflows/*` changes,
so this patch is prepared here instead of applied. It adds an `adapter`
job to `.github/workflows/ci.yml` running the single adapter test
entrypoint (unit tests + Miniflare worker/issuer/bootstrap checks
against the real relay Worker + relay harness). No secrets needed.

Apply by adding this job under `jobs:` in `.github/workflows/ci.yml`
(or `git apply` the diff below):

```yaml
  adapter:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - uses: actions/setup-node@v4
        with:
          node-version: "22"
      # Grant/ledger/policy unit tests, Miniflare worker + issuer +
      # bootstrap checks (real relay worker.js, no stub, no secrets),
      # and the relay harness.
      - run: cd adapter && npm test
```

Equivalent diff:

```diff
--- a/.github/workflows/ci.yml
+++ b/.github/workflows/ci.yml
@@ -35,3 +35,13 @@ jobs:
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
+      # bootstrap checks (real relay worker.js, no stub, no secrets),
+      # and the relay harness.
+      - run: cd adapter && npm test
```
