# Contributing to Tinstring

Keep it small. The wire contract in [SPEC.md](SPEC.md) is shared by the
Python and Worker relays. A change to routing, validation, retention or
security semantics needs equivalent coverage for both.

## Verify changes

- Python: install both relay and client requirements, then run the
  Python commands listed in [.github/workflows/ci.yml](.github/workflows/ci.yml).
- Worker: use Node.js 22+ and run `node tests/worker_harness.mjs`.
- Adapter: use Node.js 22+ and run `cd adapter && npm test`.

The test harness and local demo use synthetic identities. Never use a
live owner account, token, or mailbox in a test. Preserve existing
protocol compatibility unless the change explicitly documents a migration.

A good pull request says what changed, why it is necessary, how it was
tested, and what remains unverified. Keep implementation and unrelated
cleanup separate. A local fixture pass is not proof of an unattended live
agent integration.

For suspected vulnerabilities, see [SECURITY.md](SECURITY.md).
