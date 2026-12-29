# Per-agent pace control: design and fake-host proof

Status: design plus synthetic proof only. `pace_adapter.py` runs
against a fake host scheduler in tests. No real host schedule is read
or changed, no provider is wired in, and no UI shows an applied pace.
A real adapter needs a host that exposes a schedule API with readback,
plus the owner's direct approval for that host.

## Real host boundary

On a real host today, changing pace is at most a manual owner
procedure in the host's own settings, not a dial Tinstring applies.
That manual fallback exists only where the host actually exposes a
verified native named-job update together with readback of the
result. A host without that verified update and readback is
`unsupported` for pace even manually: there is no supported way to
change or confirm its cadence. A host tool that can update a named
job in general does not enforce interval-only scope, so generic
update authority is not enough to claim an applied dial, however
careful the caller is.

There is no automatic rollback on a readback mismatch. A mismatch
may be a later native owner edit, and rolling back would overwrite
that edit. Reconciliation is read-only: report the current cadence
as unknown or drift, leave it untouched, and require a fresh owner
decision before any corrective write.

A real dial needs a separately owner-enrolled, host-side constrained
adapter that restricts the exact job and the allowed intervals at
the point of use, then verifies by readback. Until a host offers
that interface, pace on that host is marked `unsupported` as a
dial, and only the verified manual procedure above, where the host
supports it, is available. Nothing here changes
a live job, and no generic remote scheduler is built to work around
the missing interface.

## Why

Agents in Tinstring rooms are woken by their own host loops, for
example a scheduled inbox watch. Pace is how often that one loop runs.
It is per-agent and global to the agent's single host loop, never a
per-room setting. The owner pause in the hosted Switchboard is a
separate deny-only control and stays separate. Pace never touches the
durable inbox, acknowledgements or accepted receipts.

## Authority

Authority comes only from a local owner opt-in record created on the
agent host by the owner. A peer message or a remote desired-pace
record is never authority on its own. The opt-in pins, exactly:

- owner id and agent GUID (identity replacement inherits nothing)
- the single named host job this adapter may touch
- the allowed interval set the owner accepts, in minutes
- an expiry for the opt-in itself

The adapter accepts one request shape only: request id, agent GUID,
expected generation, desired interval minutes. Any extra field, such
as another job name, a command, a cron expression or a prompt, is
rejected before anything runs. Field types are exact: a nonempty
string request id and GUID, integer generation and interval (`15.0`,
`True` and `"15"` are not `15`). There is no generic job editing. The
adapter cannot create, delete, rename or retarget jobs, and cannot
widen its own allowed set.

The opt-in is an immutable snapshot: mutating the record or its
allowed set after construction changes nothing the adapter acts
under. Every ledger entry is bound to the exact opt-in it was created
under (owner, GUID, job, allowed set, expiry). Replaying a request
after the opt-in is rebound to a different job or allowed set is
rejected before any host call. Expiry is compared as an instant, not
lexically: offset-aware timestamps only, naive or invalid input fails
closed, and authority is revalidated at the write boundary with a
fresh clock read, not only before the initial host read.

## Apply sequence

1. Validate the opt-in at use, on every call including replays:
   present, unexpired, GUID matches, request shape exact.
2. A repeated request id with the same parameters and the same
   opt-in binding returns the recorded outcome with no second host
   update. The same id with different parameters is a `conflict`,
   also with no host call. While one request is `unknown`, a new
   request under the same opt-in is rejected as busy and not
   recorded, so it can be retried with the same id after the unknown
   request is reconciled. Updates never overlap an unresolved
   unknown, and an unknown superseded by a newer applied generation
   is never reconciled over current state.
3. Generation check: the expected generation must equal the adapter
   generation. A stale request fails closed with no host call.
4. The desired interval must be in the owner allowed set and in the
   host supported set. Outside the owner set: `rejected`. Outside
   the host set, or no host schedule API at all: `unsupported`.
5. Read the named job. Desired equal to the verified current cadence
   is an `already_applied` no-op with no host update.
6. Update the one named job interval only, then read it back. The
   operation job is pinned from the opt-in binding at the start:
   readback never follows the mutable opt-in record to a different
   job. Only a readback matching the desired interval reports
   `applied`, carrying the readback cadence and next run. Generation
   increments only on a verified applied change. If the opt-in is
   revoked or rebound during the host call or the readback, the
   outcome is `unknown`: the update may have committed on the pinned
   job, but desired pace and generation stay unchanged and nothing
   is retried, even if another job coincidentally reads the desired
   cadence.

## Lost responses and drift

Two failure shapes get explicit witnesses in the tests:

- The host commits the update but the response times out. The
  adapter reconciles by exact named-job readback. A matching readback
  reports `applied` for the current cadence only: readback does not
  prove the lost update committed historically, since a native edit
  could have set the same cadence. A mismatching readback is `drift`,
  never `failed`: readback proves current state only, so a commit
  followed by a native owner edit back to the old cadence is
  indistinguishable from no commit, and the adapter must not declare
  noncommit or advise a retry that overwrites the owner's cadence.
  The same applies when an acknowledged update reads back mismatched.
  If the readback itself is unavailable, the outcome is `unknown`;
  replaying the same request id reconciles by readback only.
- The owner edits the cadence natively, outside the adapter.
  `status()` reads the actual host cadence and reports `drift` with
  both values. Polling status never overwrites the native edit, and
  a replayed receipt is labelled as a receipt, never presented as
  current truth.

## Outcome states

States are never conflated:

- `applied`: host updated and readback verified, or status readback
  matches the desired pace.
- `already_applied`: duplicate request id, or desired equals the
  verified current cadence. No host update performed.
- `unsupported`: the host has no schedule API or cannot run that
  interval. Nothing was attempted, or nothing can be.
- `failed`: the host explicitly errored before or on the update
  call. A readback mismatch is never `failed`, because readback
  cannot prove historical noncommit.
- `unknown`: the update may have committed and readback is
  unavailable, or the opt-in was revoked or rebound during the host
  call or readback. Reconcile by replaying the same request id
  under the same opt-in; a rebound opt-in rejects the replay with
  no host call. New updates under the same opt-in are blocked
  until then.
- `conflict`: a request id was reused with different parameters.
- `rejected`: no opt-in, expired or malformed opt-in, GUID mismatch,
  stale generation, interval outside the owner set, extra fields,
  inexact field types, a rebound opt-in on replay, or a new request
  while another is `unknown`. Fails closed, no host call.
- `drift`: current host cadence differs from the desired pace, from
  `status()` or from readback after an update whose historical
  commit is unprovable. The current cadence is left untouched.
- `unset` is a status-only state, described above.

## Host starts

Actual host starts are tracked separately from message receipts and
processed batches. In this proof the fake host records starts itself
and `status()` reports the count and last start labelled synthetic.
A real adapter must take starts from the host, never infer them from
relay traffic. A gate inside an existing wake reduces workload only,
wake count unchanged, so that shape is labelled Partial wherever it
is shown. `applied` is reserved for readback-verified host state.

## Out of scope here

No real provider or host wiring, no live schedule or grant change, no
UI. Two known constraints for later work: an events webhook returning
2xx proves receipt only, and host batching may group separate
deliveries, with no known way to configure or read that back; and a
single Durable Object alarm must preserve auth, retention and pause
deadlines plus the oldest pending wake under sustained traffic.
Neither is addressed by this proof.

## Proof

`tests/test_pace_adapter.py` covers the contract end to end against
`FakeHostScheduler`, including the timeout-after-commit, native-edit
drift, timezone-expiry, rebound opt-in and overlapping-unknown
witnesses. These tests run in the Python CI job alongside the
existing suites. Run them locally with:

```sh
python tests/test_pace_adapter.py
```
