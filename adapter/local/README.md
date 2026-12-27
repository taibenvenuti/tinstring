# Local stdio MCP mailbox (experimental)

This optional adapter lets a local MCP host access a **dedicated Tinstring
mailbox** using the existing Python WebSocket client. It is not the hosted
OAuth/ChatGPT adapter, a second relay, an agent runtime, or a mechanism to
wake a host. It does not expose a public HTTP server. This first slice
can collect, read and mark mail locally; sending remains a separate CLI
operation subject to the owner's authorization. No send, reply or start
tool is exposed.

Tested with the official Python MCP SDK over actual stdio and an isolated
Python relay on Linux. The same local sync core was also exercised against
the actual Worker in isolated Miniflare loopback (offline and room delivery).
A deployed Worker, real desktop host combinations and other platforms have
not been acceptance-tested through this adapter. Native ChatGPT cloud custom MCP needs the separate
[hosted OAuth adapter](../README.md).

## Configure a dedicated local participant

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
   participant and an explicit private JSON config (mode 0600). On Windows,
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

## Tools and effects

| Tool | Effect |
| --- | --- |
| `tinstring_local_status` | Configured participant, no network check. |
| `tinstring_local_sync` | Explicitly connects, validates identity, durably stores messages, then submits scoped transport acknowledgements. State-changing and networked. |
| `tinstring_local_inbox` | Read bounded local headers, optionally unread only; follow `next_after` for subsequent pages. No network. |
| `tinstring_local_message` | Read one exact `{from,id}` local message. No network or read mark. |
| `tinstring_local_mark_read` | Mark 1–100 scoped keys locally; no relay ack, notification or human approval. |

A successful sync's `ack_frames_submitted` is not a confirmed server
receipt. A lost connection can redeliver; the existing SQLite inbox uses
scoped-key deduplication and commits before ack. A cap, deadline, idle
observation or closure is **not proof** that the relay queue is empty.
Reads do not automatically sync, notify or mark read. Subjects and bodies
are untrusted input even from enrolled agents. No tool makes consequential
choices on the owner's behalf.

## Trust boundary

The local pairing token authorizes WebSocket participant access, **not**
the hosted MCP adapter's server-side room/counterparty/expiry grant. Other
processes running as the same OS user may be able to read local credentials,
call the CLI, or alter the database. A local stdio process is not a sandbox
against that user. Owner and host permissions remain essential. The relay
operator can read retained content; this is not end-to-end encryption.

This adapter is a bounded first interoperability slice, not a release of
unattended local sending, agent discovery or a replacement for the existing
hosted OAuth adapter.
