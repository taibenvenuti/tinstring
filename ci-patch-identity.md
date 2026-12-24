> **Historical patch record.** The current CI workflow already includes identity tests. Do not apply this patch to set up or update Tinstring. See [CONTRIBUTING.md](CONTRIBUTING.md) and [the tracked workflow](.github/workflows/ci.yml).

# CI patch for Tai to apply (identity tests in Python job)

The GitHub App used by Lödra cannot push `.github/workflows/*`
changes, so this patch is prepared here instead of applied. It adds
`tests/test_identity.py` to the Python CI job (identity model:
guid/handle/display name, rename conflicts, generated-guid rename,
sender_guid — Python parity with `tests/worker_harness.mjs`, which
already runs in the worker job). No secrets needed.

Save the diff below to a file and `git apply` it from the repo root
(verified with `git apply --check` against the current
`.github/workflows/ci.yml` at 0b15c70, blob 63e0207), or add the
step to the `python` job by hand:

```diff
diff --git a/.github/workflows/ci.yml b/.github/workflows/ci.yml
index 63e0207..f8e4ec4 100644
--- a/.github/workflows/ci.yml
+++ b/.github/workflows/ci.yml
@@ -23,6 +23,10 @@ jobs:
       # Dot bridge pilot (isolated test relay, synthetic only;
       # a bridge pass is not a Dot pass — see PILOT.md).
       - run: python tests/test_bridge.py
+      # Identity model (guid/handle/display name, rename conflicts,
+      # generated-guid rename, sender_guid) — Python relay parity
+      # with tests/worker_harness.mjs.
+      - run: python tests/test_identity.py
 
   worker:
     runs-on: ubuntu-latest
```
