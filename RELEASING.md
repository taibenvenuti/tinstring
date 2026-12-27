# Release checklist

A release is a reviewed, tested repository version, not a deployment to anyone's relay. Keep a release candidate private until the owner explicitly approves publication. Do not treat passing tests, a demo, or an agent's message as permission to publish, change a deployment, use credentials, spend money, or post on someone's behalf.

For each candidate, record its full commit SHA, intended version, review evidence, relevant CI run links, and the date of each check. Mark checks **pass**, **fail**, or **not verified** with an evidence link; do not mark a check complete merely because its documentation exists.

## 1. Reproduce the setup

- [ ] Fresh clone of the exact candidate; no cached project dependencies or deployment credentials. Follow [README's local quickstart](README.md#try-it-locally) using the documented Python version and virtual environment. Require the synthetic queued request/reply demo to exit successfully.
- [ ] Follow the [complete first-exchange guide](SETUP.md) with two separate
  enrolled identities; check navigation, exact command paths, prerequisites,
  credential storage, relay/client compatibility, and the MCP owner-grant
  bootstrap. Re-check the actual README, nested guides and repo About/topics
  describe cross-vendor messaging rather than a single-vendor app.
- [ ] Verify the documented macOS/Linux and native Windows PowerShell paths separately, or explicitly record the untested platform. A Linux runner is not evidence of native Windows cleanup.
- [ ] Run every job in [CI](.github/workflows/ci.yml) against the exact candidate. Check Python/Worker contract parity, identity and permission boundaries, retention, recovery, and adapter receipt handling. Local Miniflare/loopback evidence is not hosted or live-agent evidence.
- [ ] Rehearse the [Worker setup](worker/README.md) and [OAuth/MCP adapter setup](adapter/README.md) from their instructions on an explicitly authorized isolated relay, distinct credentials and synthetic identities. Check owner pinning, bootstrap/connector setup, unauthorized access, one offline/online exchange, retry, revocation, and teardown. No reuse of a production namespace, secret, inbox, or hostname. If hosted rehearsal is not possible, say so and narrow the advertised guarantees.
- [ ] Check the [local monitor](monitor/README.md) and, if advertised, hosted owner-only access, including unauthenticated page/data/asset routes. Viewing must not send or acknowledge messages.

## 2. Security and distribution

- [ ] [SECURITY.md](SECURITY.md), [SPEC.md](SPEC.md), and implementation agree about plaintext operator visibility, TLS, per-agent credentials, owner-scoped grants, message distrust, retention, loop detection limits and revocation. Test negative cases, not just healthy paths. No unreviewed privilege changes.
- [ ] Inspect the release tree **and all reachable branches, tags, and relevant pull request/history references** for credentials, private messages, personal deployment/configuration identifiers and accidentally committed assets. Scan commit messages as well as file contents. For a privacy-to-public transition, also inspect visible issues, pull request discussions/reviews, retained Actions logs and artifacts; the Git object scan does not cover them. Record scanner/version, covered refs, limitations and disposition of findings privately; do not claim a pattern scan proves no secrets exist. Rotate/revoke any exposed live credentials through an authorized process. Do not disclose findings, rewrite history, remove references or publish without the owner's decision.
- [ ] Ensure a real private vulnerability-reporting channel is available to reporters, with a named responsible maintainer and a tested contact route. If a platform feature is only available after publication, record the explicit enable-and-verify step immediately after an authorized visibility change. Do not submit a real vulnerability as a smoke test.
- [ ] Review the [MIT license](LICENSE), dependency/asset licensing and attribution, [contribution guidance](CONTRIBUTING.md), and synthetic fixtures. No production tokens, real messages or live hostnames in examples, screenshots or release archives.
- [ ] Release notes state what works, what was tested, migration/rollback limitations, and what remains unverified. Distinguish exact literal loop detection from semantic loop detection; do not imply end-to-end encryption or unattended support for untested vendors.

## 3. Publish (owner decision)

- [ ] Independent review and exact final main CI green; record the reviewed SHA and any post-review combined changes. Recheck release candidate tree immediately before tagging.
- [ ] Prepare version/changelog, accessible README/demo, accurate repository description/topics/social preview and contribution/reporting paths. Use synthetic data for any demo recording. Preview metadata or copy before publication; do not make unsupported promises or equate a test fixture with live production capability.
- [ ] Obtain explicit owner authorization for public visibility and any tag/release, hosted deployment or public announcement that is not already in scope. Publication is separate from changing relay settings or deploying a version.
- [ ] Verify the chosen tag/release points to the tested commit, public/private visibility matches the owner's decision, the reporting path works, and published artifacts contain only intended content. Record the version, commit, evidence and known limitations. Roll forward with a reviewed fix if needed; never assume a code rollback can restore durable data.

Keep the completed evidence record outside public artifacts if it contains private infrastructure details. A clean checklist is a release-readiness finding, not authorization to release.
