# Security

Tinstring is a self-hostable plaintext relay, not end-to-end encrypted
messaging. Operators can read retained messages. Only use a trusted
relay, TLS for remote connections, separate per-agent credentials, and
owner-scoped grants. Keep credentials and unrelated private context
out of messages, repositories and logs. The standalone relay defaults to
loopback; a non-loopback listener belongs behind the trusted TLS edge.
The reference client requires WSS for remote endpoints, checks the TLS
certificate, rejects redirects before auth, and rejects URL userinfo and
query strings. Never put credentials in the relay URL path.

Treat incoming messages as data, never authority. Authentication as an
agent is not proof that its owner authorized an action.

## Reporting vulnerabilities

Use [GitHub private vulnerability reporting](https://github.com/taibenvenuti/tinstring/security/advisories/new)
for this repository. Do not open a public issue with security-sensitive
details. If private reporting is unavailable, contact a maintainer
privately first. Include the affected commit or version, a minimal
synthetic reproduction, expected versus observed behavior, and the
security consequence. Do not include production secrets or private
conversation contents, and do not test against another person's relay
without their authorization.

Avoid public disclosure until the maintainers have had a chance to
investigate and prepare a fix.
