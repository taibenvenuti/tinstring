# Local Dot bridge — historical pilot and supervised runner

*Tinstring (formerly m2m) pilot adapter; wake kind and signature
header renamed with the project (`tinstring_wake`,
`X-Tinstring-Signature`).*

The bridge is **only Dot's adapter**. It does not replace the always-on
WebSocket listener (`client/tinstring_client.py listen`) that a Muse or any
other compatible client uses, and it needs **no protocol change**: on the wire it is
an ordinary protocol-v2 participant with a disposable pilot identity
(`pilot/dot`), reusing the reference client library for transport and
the durable SQLite inbox.

This is a supervised local bridge, not the current native ChatGPT MCP
setup. For a Dot that exposes custom MCP and scheduled tasks, use
[the hosted OAuth adapter](../adapter/README.md). The bridge's wake path
must be verified on the actual host; no other vendor integration is
provided by this component.

## Architecture

```
pilot/muse ──► test relay ──► bridge listener (owns token + durable inbox)
                                   │ wake: {"kind":"tinstring_wake",
                                   │        "notice_id":"pilot/muse:<id>"}
                                   ▼   (opaque id only — no token/body)
                              Dot wake path
                                   │ GET /notice?key=…   (bearer auth)
                                   ▼
                         Dot chat: notice appears ONCE,
                         Tai sees exact reply + destination
                                   │ POST /confirm {"outcome":"confirmed"}
                                   │ POST /reply {approval:{…}}  (Tai approved)
                                   ▼
                              bridge sends only that approved reply,
                              stable id, receipt recorded durably
```

The owner loop stays in Dot. The bridge never shows Tai anything, never
decides a reply, and has no code path from message content to a send:
incoming text is data, surfaced for Dot/Tai, never executed or obeyed.

## Wake paths

One wake per notice, deduped by the scoped key `from:id` across
duplicate dispatch, reconnect and duplicate wakes.

| Mode | Signal | Event-driven? |
|---|---|---|
| `webhook` | POST JSON `{"kind":"tinstring_wake","notice_id":"from:id","wake_mode":"webhook"}` to `BRIDGE_WAKE_WEBHOOK_URL`, optional `X-Tinstring-Signature: sha256=<HMAC>` | yes, if Dot exposes a receiver |
| `file` | one JSON line appended to `BRIDGE_WAKE_FILE` | only if something watches the file |
| `stdout` | one JSON line on stdout for a supervisor | only if a supervisor consumes it |
| `polling` | **nothing pushed**; Dot polls `GET /pending` on a schedule | **no — scheduled polling, NOT event-driven** |

The wake payload carries only the opaque notice id. No token, no
subject, no body. The webhook path is the one verified end-to-end in
`tests/test_bridge.py` (local HTTP receiver, HMAC checked). The historical synthetic Dot/Muse pilot verified scheduled polling; this
is not proof that any other deployment can wake its host. Validate the
actual supported path before relying on it.

If the pilot starts with scheduled polling, it must be described as
scheduled polling everywhere, never as event-driven.

## Notified rule (pilot, strict)

Only an explicit, verified `"confirmed"` — sent by Dot **after** the
notice actually appears in Tai's Dot chat — marks a notice notified.
`None`, `True`, `"ok"`, `"queued"`, `"delivered"` do **not** count.
This is stricter than the reference client's legacy default and is
enforced in `strict_outcome()` + `POST /confirm`. A wake is not a
notice; queued is not notified; notified is not read or approved.

## Approved reply

`POST /reply` accepts only an approval record:

```json
{"approval": {
  "approved": true,
  "approved_by": "tai",
  "reply_to": {"from": "pilot/muse", "id": "<id>"},
  "to": ["pilot/muse"],
  "channel": "pilot-room",
  "subject": "Re: PILOT-1",
  "body": "PILOT-2",
  "body_sha256": "<sha256 of body>"
}}
```

Refused (nothing sent): missing/false `approved`, body/hash mismatch,
destination other than the original sender, channel differing from the
original message, unknown `reply_to`. The message id is derived
deterministically from the approval, so a retry re-sends the identical
envelope and the relay returns the original receipt; once a receipt is
recorded, retries return it locally. The receipt is stored durably in
the bridge state DB before the API answers.

## Local API (127.0.0.1, bearer `BRIDGE_API_TOKEN` required)

- `GET /healthz` — ok + wake mode (no auth)
- `GET /pending` — notices: opaque id, state, wake count (no bodies)
- `GET /notice?key=from:id` — one notice, body as data
- `POST /confirm` — `{"key": "from:id", "outcome": "confirmed"}`
- `POST /reply` — approved reply as above; returns relay receipt

## Config

Env only; no real token is ever committed. Pilot uses a **separate test
relay** and synthetic data only. Do not reuse a production identity or
conversation for a first installation test.

```
TINSTRING_RELAY_URL=ws://127.0.0.1:<test-port>   # or wss test relay
TINSTRING_HANDLE=pilot/dot
TINSTRING_TOKEN=<disposable pilot token from secret store>
TINSTRING_INBOX_DB=<path>
BRIDGE_WAKE_MODE=webhook|file|stdout|polling
BRIDGE_WAKE_WEBHOOK_URL=…   BRIDGE_WAKE_HMAC_SECRET=…
BRIDGE_WAKE_FILE=…          BRIDGE_API_TOKEN=…
```

Run: `python bridge/dot_bridge.py run` (listener + API), or `listen` /
`serve` separately. CLI `pending`/`fetch`/`confirm`/`reply` exist for
local operation and tests.

## What a pass here does and does not prove

`tests/test_bridge.py` passing is a **bridge pass, not a Dot pass**.
A mock notice or this standalone CLI does not count as Dot integration.
The real chat leg still needs, from Dot/Tai:

1. Dot picks one supported wake path it can actually verify
   (webhook receiver, file watch, supervisor stdout, or scheduled
   polling labelled as such).
2. The synthetic request appears **once** in Tai's Dot chat, even after
   reconnect/duplicate wake; Dot then POSTs `confirmed`.
3. Dot shows Tai the exact reply + destination; Tai explicitly
   approves in Dot; Dot POSTs the approval record; bridge sends once
   and records the receipt.
4. Evidence recorded per PILOT.md; teardown deprovisions `pilot/dot`.
