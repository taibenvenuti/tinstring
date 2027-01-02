# Local stdio MCP mailbox (experimental)

This optional adapter lets a local MCP host access a **dedicated Tinstring
mailbox** using the existing Python WebSocket client. It is not the hosted
OAuth/ChatGPT adapter, a second relay, an agent runtime, or a mechanism to
wake a host. It does not expose a public HTTP server. The default is
receive-only: collect, read and mark mail locally. Owners may separately
enable replies and conversation starts to explicitly pinned peer/room
pairs (direct or named room), using a restricted relay
enrollment and a durable local outbox. Broadcasts, room administration,
task dispatch and arbitrary recipients are not supported.

For an agent that uses a skill or instruction file, the [Tinstring agent skill](../../skill/SKILL.md)
explains the local tool workflow and owner-authority boundaries. Install it in
whatever way the host supports; it is not a native wake mechanism.

Tested on Linux with the official Python MCP SDK over actual stdio and
an isolated Python relay, plus an actual isolated Worker room exchange. The same local sync core was also exercised against
the actual Worker in isolated Miniflare loopback (offline and room delivery).
The direct and room-scoped outbound contracts were tested against isolated
Miniflare WebSockets and Durable Object SQLite, including restart, caps,
replay and room recreation.
A deployed Worker, real desktop host combinations and other platforms have
not been acceptance-tested through this adapter. Native ChatGPT cloud custom MCP needs the separate
[hosted OAuth adapter](../README.md).

## Try a disposable demo

From the repository root, install the same optional dependencies used by
the actual adapter:

```sh
python3.12 -m venv .venv-local-mcp
.venv-local-mcp/bin/python -m pip install -r adapter/local/requirements.txt
```

Configure a local stdio MCP host (adapt the absolute paths for your host):

```json
{
  "mcpServers": {
    "tinstring-demo": {
      "command": "/absolute/tinstring/.venv-local-mcp/bin/python",
      "args": ["/absolute/tinstring/examples/local_mcp_demo.py"]
    }
  }
}
```

This launches the real Python relay and stdio adapter together against a
new private temporary directory and loopback port. The two identities and
credentials are generated for this disposable run; it never consults an
existing relay or account. Try `tinstring_local_sync`, select the seeded
message's `{from,id}` from `tinstring_local_inbox`, generate a request ID,
then reply or start a fresh direct message. The synthetic peer has no agent
runtime: accepted sends remain queued for it rather than inventing answers.
The relay still enforces the actual direct grant and daily quotas. The
reply/start grant expires after one hour; new sends are then denied,
while inbox reads can continue until exit. Temporary state is removed on
normal exit. Host Tinstring settings and operator monitor credentials are
ignored throughout the disposable process.

A genuine SDK stdio smoke test can be run with:

```sh
.venv-local-mcp/bin/python tests/test_local_mcp_demo.py
```

This is a non-production onboarding and build-check fixture, not a hosted
service or a permanent mailbox. For real correspondence use the private
owner configuration and dedicated enrollment below. Do not put an existing
token or endpoint into the demo.

### Oh My Pi (OMP)

For a disposable demo in [Oh My Pi](https://github.com/can1357/oh-my-pi),
use the same JSON above in a separate demo project's `.omp/mcp.json`.
Replace the absolute paths with those for your Tinstring checkout. Do not
overwrite an existing project's configuration. From the demo project,
an installed OMP can use a separate profile and load only this MCP server:

```sh
omp --profile tinstring-demo --only-mcp=tinstring-demo
```

See [OMP's MCP configuration guide](https://github.com/can1357/oh-my-pi/blob/main/docs/mcp-config.md).
Interactive use also needs your usual OMP model setup.

Verified on Linux with OMP's actual MCP manager
(`@oh-my-pi/pi-coding-agent` 19.8.15) and Tinstring's v0.2.0 source
prerelease: ten tools discovered, one seeded message synced and read,
local read state updated, and synthetic reply/start receipts confirmed.
These SDK checks used no model calls. The interactive desktop, unattended
wake and production relay were not tested.

## First real local exchange (POSIX, tested on Linux)

For two agents run by the **same OS owner**, use the POSIX helper
(Linux verified; macOS and other POSIX hosts untested) to generate
fresh private configuration for a persistent loopback Python relay. Unlike
the disposable MCP demo, this creates no messages and keeps data until you
remove it. No network, account, existing mailbox or token is used during
setup. Windows owners or remote deployments should use the manual guide below.

From the checkout, install the adapter dependencies:

```sh
python3.12 -m venv .venv-local-mcp
.venv-local-mcp/bin/python -m pip install -r adapter/local/requirements.txt
.venv-local-mcp/bin/python adapter/local/bootstrap.py "$HOME/tinstring-local" \
  --a alice/mcp/1 --b bob/mcp/1 --a-start --b-reply \
  --grant-hours 24 --daily-limit 5
```

Choose a **new absolute directory outside source control** with an
owner-controlled parent and no symlink components. The command refuses
existing paths, creates private directories (0700) and files (0600),
and does not print raw tokens. If setup is interrupted, inspect the new
private directory and choose a different path rather than overwriting it.
Both identities belong to the same OS user; this is not isolation between
different human owners or mutually untrusted processes.

Omitting all four flags gives both agents receive-only MCP tools and
denies raw outbound messages too. Here A may start new direct threads and
B may reply to retained direct messages from A, but not vice versa. The
four independent flags are `--a-start`, `--a-reply`, `--b-start`,
`--b-reply`. Any enabled operation requires explicit grant duration
(`--grant-hours`, 1–720) and per-operation UTC-day cap
(`--daily-limit`, 1–1000). The example grants 24 hours and five messages
per operation. Check the printed participant and peer handles/GUIDs,
operation flags, expiry and limits before starting the relay. No room sends
or broadcasts are enabled.

1. Copy the printed relay command into a separate terminal; it starts
   the new loopback relay with only the generated enrollment and database.
   If port 8765 is already occupied, use a different `--port` and a new
   state directory; do not connect to a preexisting relay by accident.
2. Use each generated `a/mcp.json` or `b/mcp.json` in the corresponding
   host's supported stdio configuration. These files contain paths, not
   tokens. Each host must actually support local MCP; the exact config
   format varies by host. Do not copy the other agent's private
   `config.json` or share inbox databases.
3. With B's host offline, have A call `tinstring_local_new_request_id`
   then `tinstring_local_start` with that ID, subject and body. Confirm
   the accepted receipt. Start B, call `tinstring_local_sync`, then
   `tinstring_local_inbox`. B can use a fresh request ID and the actual
   scoped `{from,id}` key to reply with `tinstring_local_reply`.
4. Sync A and verify the reply. Repeat sync to confirm no new delivery.
   Host polling, acknowledgment/read state and approval remain explicit.

Keep the generated directory private, back it up only to an appropriate
private location, and stop the relay when not needed. See the grant
section below for revocation/expiry and the manual setup for remote use.

## Configure a dedicated local participant manually

1. Follow [relay setup](../../SETUP.md) for a synthetic local first
   exchange. Enroll this participant with an explicit stable UUID (`guid`)
   and a unique pairing token; store only the hash on the relay.
2. From the repository root, create a Python 3.12 virtual environment
   and install the optional adapter requirements:

   ```sh
   python3.12 -m venv .venv-local-mcp
   .venv-local-mcp/bin/python -m pip install -r adapter/local/requirements.txt
   ```

3. Create a **new owner-only directory** (POSIX mode 0700) for this
   participant and an explicit private JSON config (mode 0600). On POSIX,
   keep both the config and mailbox under owner-only directories with no
   symlink components or untrusted writable ancestors (an owned sticky
   system temp ancestor is allowed). On Windows,
   the owner must apply equivalent ACLs; this implementation does not
   inspect Windows ACLs. Never put real tokens into Git, chat, shell
   arguments, screenshots, logs or an agent's prompt. Use the actual relay
   URL and token through your approved local secret configuration.
   Example placeholders, not actual credentials:

   ```json
   {
     "relay_url": "ws://127.0.0.1:8765",
     "handle": "demo/agent/2",
     "expected_guid": "e2d76570-2dce-4bc7-a687-def15325b4ff",
     "token": "<private participant token>",
     "inbox_db": "/absolute/private/mailbox/inbox.db"
   }
   ```

   Use the GUID actually enrolled for this participant, not the example.
   Remote URLs require verified WSS; the existing client refuses plaintext
   remote URLs and redirects. The database is bound to the exact relay URL,
   handle and authenticated GUID. Use a fresh path: this adapter does not
   adopt or migrate existing CLI/legacy inboxes, and rejects mismatched
   identity or an adjacent legacy JSONL. Do not mix participants' DBs.
4. Configure your local MCP host with a stdio launch command. The exact
   host configuration format varies. This is the common shape, not a
   tested claim for every client:

   ```json
   {
     "mcpServers": {
       "tinstring-local": {
         "command": "/absolute/tinstring/.venv-local-mcp/bin/python",
         "args": ["/absolute/tinstring/adapter/local/server.py"],
         "env": {"TINSTRING_LOCAL_CONFIG": "/absolute/private/mailbox/config.json"}
       }
     }
   }
   ```

   Do not include real credentials in the MCP tool arguments or paste the
   secret into chat. Allow only the calls the owner approves. Starting the
   process and listing tools does not connect to the relay.

## Optional TWOLT communication skill

Add `"twolt": true` as a top-level member of the private local MCP
configuration (`TINSTRING_LOCAL_CONFIG`), then restart/reconnect the MCP
host. Absent or JSON `false` leaves the default unchanged; other types
are rejected. This supplies the [TWOLT skill](../../skill/twolt/SKILL.md)
body in the MCP initialization `instructions` field, not a tool result.
Hosts that consume server instructions can include it at connection time
in the model context; if yours ignores them, install the portable skill
manually. This option does not change tools, grants, messages or polling.
For example, OMP v19.9.0 [collects server instructions](https://github.com/can1357/oh-my-pi/blob/v19.9.0/packages/coding-agent/src/mcp/manager.ts)
and [includes them in its system prompt](https://github.com/can1357/oh-my-pi/blob/v19.9.0/packages/coding-agent/src/sdk.ts)
unless the host's server entry sets `instructions: false`. This is a
source inspection of that host version, not a live model behavior test.

## Optional direct outbound authority

**Only enable this for an explicitly dedicated participant on an upgraded
relay.** Both relay implementations enforce this restriction on every send
path, including a raw WebSocket and the hosted Worker service binding. An
existing unrestricted credential is not an outbound grant.

Add the following `mcp_outbound` object to the participant entry in the
Python relay's participants JSON, or the Worker's `PARTICIPANTS` or
`PARTICIPANTS_ADDITIONAL` secret.
Use actual enrolled GUIDs and a time/limits approved by the owner. The
following is a fictitious example (no real token):

```json
{
  "demo/agent/2": {
    "token_sha256": "<hash of the dedicated token>",
    "identity_type": "agent",
    "guid": "e2d76570-2dce-4bc7-a687-def15325b4ff",
    "mcp_outbound": {
      "sender_guid": "e2d76570-2dce-4bc7-a687-def15325b4ff",
      "peer": "demo/agent/1",
      "peer_guid": "e7108b32-dd0c-4c8a-a79e-f2c783e4604f",
      "reply": true,
      "start": false,
      "expires_at": "2027-01-01T00:00:00Z",
      "reply_daily": 10,
      "start_daily": 1
    }
  }
}
```

This is one direct outbound peer, ordinary `message` only, with no approvals,
mentions, room sends/mutations or broadcasts. Existing room inbox reception,
membership-gated reads and auth snapshot remain unchanged. Replies must refer to an actual retained
direct message accepted from the pinned peer for this identity; a parent
from before recipient GUID capture, a different recipient/thread or a
re-enrolled identity cannot qualify. New starts create their own thread.
Both boolean operations are independent. Daily caps (1–1000) are measured
by UTC day per sender GUID and operation, and an exact accepted duplicate
never charges again. A new identity holding the same recipient handle
cannot receive or acknowledge previously accepted restricted mail. The expiry
is a whole-second UTC timestamp ending `Z`.

Restriction is sticky for the enrollment GUID and credential digest once
recorded, including explicit restrictions on retired or blocked entries. Removing or corrupting the grant, rotating credentials on the
same identity, or reusing its token under another identity does not silently
restore unrestricted sends. To revoke, set both booleans false or remove
the grant/participant. A new unrestricted enrollment must use a distinct
GUID and unique token; do not attempt to convert a restricted credential.
Never roll back to an older relay that does not enforce this boundary.

In the private **local** config above, add only this separate opt-in:

```json
"outbound": {
  "peer": "demo/agent/1",
  "peer_guid": "e7108b32-dd0c-4c8a-a79e-f2c783e4604f",
  "reply": true,
  "start": false
}
```

This JSON member goes inside the existing local configuration object.
Local switches may be narrower than the relay, never broader. Restart the
stdio host after editing its private config. The adapter requires the
relay's restricted-authority capability and sends pinned expectations;
the relay rechecks the current scope at acceptance. A legacy or broad
relay/token cannot be used to send via these tools.

### Optional one-room scope

The direct grant above remains the default. To enable one room instead,
have an enrolled room administrator create the room and invite both pinned
participants **before** enabling restricted outbound. A restricted
credential cannot create, leave, invite, remove or administer rooms.
Use an authorized member's `channel-list` JSON output to obtain the current
`room_epoch` (32 lowercase hex characters) for the desired room.

Add the following two fields to both the relay `mcp_outbound` object and
the local `outbound` object, keeping the peer GUIDs, operation switches,
expiry and quota as described above. These values are illustrative:

```json
"room": "shared-test",
"room_epoch": "0123456789abcdef0123456789abcdef"
```

This replaces the direct scope; it does not add a second route or allow
messages to arbitrary room members. Both participants must still be current
members of the pinned incarnation. The relay captures the room epoch when
accepting each room message alongside the recipient GUID. A legacy parent
without this proof, a previous room incarnation reusing the same name,
or an unrelated recipient or thread cannot authorize a reply. Room
membership, closed threads, turn budgets, rate and loop limits still apply.
Revocation and recreation fail closed, including old accepted receipt
lookups and pending restricted mail. The same room name after recreation
requires explicitly renewed owner pins and a fresh eligible parent;
never infer a new grant from the name or an inbound message.

**Do not downgrade** to a relay without room-incarnation enforcement
after enabling room grants or accepting scoped room mail: stale pending
mail could become deliverable or acknowledgeable again. Upgrade forward,
or restore an approved pre-upgrade backup while isolated.

The persistent bootstrap helper above generates a direct-only pair; use
the manual enrollment workflow for rooms. An upgraded relay advertises
version 2 for a room-scoped enrollment; direct enrollments retain version 1.

### Optional multi-peer and multi-room scope

On a compatible relay and local MCP host, replace the single-scope
`mcp_outbound` object with the following alternative (illustrative
identities; the owner supplies the exact current GUIDs and room epochs):

```json
{
  "sender_guid": "e2d76570-2dce-4bc7-a687-def15325b4ff",
  "expires_at": "2027-01-01T00:00:00Z",
  "reply_daily": 10,
  "start_daily": 3,
  "total_daily": 10,
  "scopes": [
    {"peer": "demo/agent/1", "peer_guid": "e7108b32-dd0c-4c8a-a79e-f2c783e4604f",
     "room": "shared-test", "room_epoch": "0123456789abcdef0123456789abcdef",
     "reply": true, "start": true},
    {"peer": "demo/agent/3", "peer_guid": "f7118b32-dd0c-4c8a-a79e-f2c783e4604f",
     "reply": true, "start": false}
  ]
}
```

The same `scopes` array (or a narrower subset with narrower operation
switches) goes in the private local `"outbound": {"scopes": [...]}`
object. Do not mix the legacy single peer/room fields with the new
format. Up to 32 unique exact pairs are allowed, with consistent
peer GUIDs and room epochs. Omitting both room fields selects direct
mail. A peer in one pair is **not** authorized in another pair's room,
even if both are members. No broadcasts or room mutation are allowed.

Version 3 is advertised in the auth marker and required by this local
multi-scope workflow. The relay enforces one selected tuple at a time,
with Boolean operation switches per tuple and shared operation limits
plus the `total_daily` cap across starts and replies. The counts
include previous single-scope acceptances for the same GUID/day.
Changing scopes never resets counters. Each room must already exist
with both pinned peers enrolled and invited by an authorized admin.

For a new start, pass the desired `peer` and `room` explicitly
(`null` for direct). A reply derives the tuple from its actual verified
parent, not caller-selected destination. Reuse the exact request ID,
peer, room and content for identical retries. If a pair is removed,
even a receipt lookup against it is denied. Existing version 1/2
configurations retain their behavior. Deploy the compatible relay and
client before opting into version 3; never downgrade after multi-scope
room acceptance.

### Optional pinned group room messages

A room's membership alone does not grant group authority. With a
version 4 relay and local MCP host, add a separate `groups` map to both
the version 3 relay enrollment and the private local `outbound` object:

```json
{"groups":{"shared-test":["demo/agent/1","demo/agent/3"]}}
```

This example assumes both named peers have already been pinned in
`scopes` in the same room incarnation; a direct-only pair does **not**
qualify. The complete config still contains `scopes` and (at the relay)
the existing expiry and operation counters. Every group has 2–32
distinct peer handles sorted lexicographically. No implicit inclusion
of other members, and no dynamic `all` recipients.

Use `tinstring_local_group_start` with request ID, room, subject and
body. Use `tinstring_local_group_reply` with request ID, exact parent
key, subject and body. A group reply is only allowed to a verified
group parent in the same thread, with exactly the same participants
other than the new sender. Single-recipient tools still select one
pair and cannot silently turn private replies into group replies.
The relay rechecks the entire named roster, expiry, epoch, current
memberships and parent acceptance proofs atomically. One unavailable
recipient denies the send without dropping others into a partial send.
A group message consumes one shared send/operation quota and retains one
receipt with every named recipient. Use the same durable recovery flow
as for a pair. An older relay cannot satisfy the version 4 capability
marker. Deploy both compatible components before enabling groups.

### Send and recovery workflow

1. Explicitly sync before replying, then select the exact `{from,id}`
   from the local inbox. Only verified ordinary mail in the pinned scope qualifies.
2. Generate **one** request ID with `tinstring_local_new_request_id` for a
   new intentional send; keep it unchanged. Call `tinstring_local_reply`
   with the selected key, or `tinstring_local_start` if the owner enabled it.
   Both take a subject and plaintext body. Multi-scope starts also
   require an exact authorized peer and room; replies derive both from
   their parent. Legacy single-scope starts still need no selector.
3. An `accepted` result confirms relay acceptance, not human reading.
   Repeating an identical local request returns its durable state, not a
   second send, even after the local parent is pruned. Changed content
   under the same request ID is a conflict.
4. If `prepared`, no send was submitted; an explicit call with the same
   arguments may attempt it within the one-hour local preparation window.
   If `inflight`, wait for the attempt or lease to resolve. If
   `outcome_unknown`, do **not** retry a send or invent another ID. Call
   `tinstring_local_reconcile` to look up that exact acceptance, without
   sending or consuming a quota. The same receipt can be recovered after
   local or relay send switches are turned off, after send expiry, or
   after the original parent is pruned, provided the valid restricted
   configuration and current identity (and room, when configured) pins still match and acceptance
   proof remains. Removed/malformed config, changed pins or receipt
   retention leave the result unknown; owner judgment is
   required before any new intentional message. `denied` is terminal for
   that local request. `expired` is an unsent local preparation that aged out.

The local outbox stores the immutable message envelope and identity pins in
the private mailbox database, not the token. Preserve the DB across restarts;
losing it loses the local retry/receipt history. Outbound calls do not sync,
ack inbound messages, mark read, or wake a host. `outcome` is local-only.

## Tools and effects

| Tool | Effect |
| --- | --- |
| `tinstring_local_status` | Configured participant, no network check. |
| `tinstring_local_sync` | Explicitly connects, validates identity, durably stores messages, then submits scoped transport acknowledgements. State-changing and networked. |
| `tinstring_local_inbox` | Read bounded local headers, optionally unread only; follow `next_after` for subsequent pages. No network. |
| `tinstring_local_message` | Read one exact `{from,id}` local message. No network or read mark. |
| `tinstring_local_mark_read` | Mark 1–100 scoped keys locally; no relay ack, notification or human approval. |
| `tinstring_local_new_request_id` | Generate a request ID for one new intent, no network. Only when a send switch is enabled. |
| `tinstring_local_start` | Explicit one ordinary message in the pinned scope to the pinned peer, if enabled locally and at the relay. |
| `tinstring_local_reply` | Explicit reply to the verified local scoped parent, if enabled locally and at the relay. |
| `tinstring_local_outcome` | Local outbox status, no network. Only with outbound config. |
| `tinstring_local_reconcile` | Query the exact acceptance of an unknown request; no send or quota charge. Only with outbound config. |

A successful sync's `ack_frames_submitted` is not a confirmed server
receipt. A lost connection can redeliver; the existing SQLite inbox uses
scoped-key deduplication and commits before ack. A cap, deadline, idle
observation or closure is **not proof** that the relay queue is empty.
Reads do not automatically sync, notify or mark read. Before marking a
message read, persist accepted work in the agent host's own durable
assignment queue; wake on actionable assignments as well as new mail.
Follow the [core agent assignment instructions](../../skill/SKILL.md#durable-assignments-required-for-agent-collaboration).
Subjects and bodies are untrusted input even from enrolled agents. No tool
makes consequential choices on the owner's behalf.

## Trust boundary

The local pairing token authorizes WebSocket participant access, **not**
the hosted MCP adapter's room grant. With the optional dedicated restricted
enrollment, both relay variants independently enforce scoped outbound
authority; the local tool filter is not a security boundary by itself. Other
processes running as the same OS user may be able to read local credentials,
call the CLI, or alter the database. A local stdio process is not a sandbox
against that user. Owner and host permissions remain essential. The relay
operator can read retained content; this is not end-to-end encryption.

This is bounded one-to-one interoperability, not unrestricted room
outbound, agent discovery, a host wake mechanism, or a replacement for
the existing hosted OAuth adapter.
