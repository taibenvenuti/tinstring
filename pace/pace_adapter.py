"""Per-agent pace: named-job schedule adapter contract, fake host only.

Design proof for pace/README.md. No real host scheduler is touched and
nothing here can change a live schedule. A future real adapter must
keep the same outcome states and readback rules.
"""
from dataclasses import dataclass, field
from datetime import datetime


class HostError(Exception):
    pass


class HostTimeout(HostError):
    """The host may or may not have committed the update."""


class FakeHostScheduler:
    """One named job, interval only, synthetic.

    Counts adapter updates separately from native owner edits and from
    actual host starts, so tests can prove the adapter never duplicates
    an update, never overwrites a native edit, and never fabricates a
    start from a message receipt.
    """

    def __init__(self, job_name, interval_minutes, supported_intervals,
                 api_available=True, fail_update=False,
                 readback_interval=None, timeout_after_commit=False,
                 timeout_without_commit=False,
                 read_failures_after_update=0):
        self.job_name = job_name
        self.interval_minutes = interval_minutes
        self.supported_intervals = set(supported_intervals)
        self.api_available = api_available
        self.fail_update = fail_update
        self.readback_interval = readback_interval
        self.timeout_after_commit = timeout_after_commit
        self.timeout_without_commit = timeout_without_commit
        self.read_failures_after_update = read_failures_after_update
        self.read_failures = 0
        self.read_count = 0
        self.update_count = 0
        self.owner_edit_count = 0
        self.starts = []
        self.next_run = "2026-12-29T15:00:00+02:00"

    def read_job(self, job_name):
        self.read_count += 1
        if not self.api_available:
            raise HostError("no schedule API")
        if job_name != self.job_name:
            raise HostError("unknown job")
        if self.read_failures > 0:
            self.read_failures -= 1
            raise HostError("readback unavailable")
        interval = (self.readback_interval
                    if self.readback_interval is not None
                    else self.interval_minutes)
        return {"job_name": self.job_name,
                "interval_minutes": interval,
                "next_run": self.next_run,
                "starts": list(self.starts)}

    def set_interval(self, job_name, interval_minutes):
        if not self.api_available:
            raise HostError("no schedule API")
        if job_name != self.job_name:
            raise HostError("unknown job")
        if self.fail_update:
            raise HostError("host update failed")
        if self.timeout_without_commit:
            raise HostTimeout("response timed out, nothing committed")
        self.update_count += 1
        self.interval_minutes = interval_minutes
        self.read_failures += self.read_failures_after_update
        if self.timeout_after_commit:
            raise HostTimeout("response timed out after commit")

    def owner_edit(self, interval_minutes):
        """Native cadence edit outside the adapter."""
        self.owner_edit_count += 1
        self.interval_minutes = interval_minutes

    def record_start(self, started_at):
        """An actual host start, recorded by the host itself."""
        self.starts.append(started_at)


def _parse_instant(value):
    """ISO string to an aware datetime, or None. Naive or invalid
    input is None so callers fail closed. Lexical string comparison
    is never used: offsets make it wrong."""
    if not isinstance(value, str):
        return None
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError:
        return None
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        return None
    return parsed


@dataclass(frozen=True)
class OptIn:
    owner_id: str
    agent_guid: str
    job_name: str
    allowed_intervals: frozenset
    expires_at: str  # ISO string with offset, compared as an instant

    def __post_init__(self):
        # Immutable snapshot: later mutation of the caller's set must
        # not widen or shrink what the owner granted.
        object.__setattr__(
            self, "allowed_intervals",
            frozenset(self.allowed_intervals))

    def binding(self):
        """The exact authority a ledger entry was created under."""
        return (self.owner_id, self.agent_guid, self.job_name,
                self.allowed_intervals, self.expires_at)


@dataclass
class PaceAdapter:
    host: FakeHostScheduler
    opt_in: OptIn = None
    generation: int = 0
    desired_interval: int = None
    _ledger: dict = field(default_factory=dict)
    _desired_binding: tuple = None

    def __post_init__(self):
        if self.opt_in is not None:
            # Snapshot copy, so mutating the object the caller passed
            # in cannot change the authority this adapter acts under.
            self.opt_in = OptIn(
                self.opt_in.owner_id, self.opt_in.agent_guid,
                self.opt_in.job_name, self.opt_in.allowed_intervals,
                self.opt_in.expires_at)

    def apply(self, request, now):
        """request: exactly {request_id, agent_guid, expected_generation,
        desired_interval_minutes}. now: an ISO string with offset, or a
        zero-argument callable returning one (the synthetic clock seam;
        it is re-read at the write boundary). Returns an outcome dict."""
        allowed_keys = {"request_id", "agent_guid",
                        "expected_generation", "desired_interval_minutes"}
        if not isinstance(request, dict) or set(request) != allowed_keys:
            return self._out("rejected", "request shape not exact")
        if not self._types_ok(request):
            return self._out(
                "rejected",
                "request field types not exact: nonempty string "
                "request_id and agent_guid, integer generation and "
                "interval")
        blocked = self._opt_in_block(request["agent_guid"], now)
        if blocked:
            return blocked
        rid = request["request_id"]
        fingerprint = (request["agent_guid"],
                       request["expected_generation"],
                       request["desired_interval_minutes"])
        if rid in self._ledger:
            return self._replay(rid, fingerprint)
        busy = self._busy_unknown()
        if busy is not None:
            # Not recorded: the same request id may be retried once
            # the unknown request is reconciled.
            return self._out(
                "rejected",
                "unresolved unknown request %s under this opt-in; "
                "reconcile it by replay before any new update" % busy)
        if request["expected_generation"] != self.generation:
            return self._record(rid, fingerprint, self._out(
                "rejected", "stale generation, fail closed"))
        desired = request["desired_interval_minutes"]
        if desired not in self.opt_in.allowed_intervals:
            return self._record(rid, fingerprint, self._out(
                "rejected", "interval outside owner allowed set"))
        if not self.host.api_available:
            return self._record(rid, fingerprint, self._out(
                "unsupported", "host exposes no schedule API"))
        if desired not in self.host.supported_intervals:
            return self._record(rid, fingerprint, self._out(
                "unsupported", "host cannot run that interval"))
        binding = self.opt_in.binding()
        # Pin the exact operation job from the binding. The opt-in
        # record on the adapter is mutable owner state: it can be
        # revoked or rebound while a host call is in flight, and
        # readback must never follow it to a different job.
        job_name = binding[2]
        try:
            current = self.host.read_job(job_name)
        except HostError as exc:
            return self._record(rid, fingerprint,
                                self._out("failed", str(exc)))
        if current["interval_minutes"] == desired:
            blocked = self._boundary_block(request, binding, now)
            if blocked:
                return self._record(rid, fingerprint, blocked, binding)
            self._set_desired(desired, binding)
            return self._record(rid, fingerprint, self._out(
                "already_applied", "desired equals verified current",
                cadence=current["interval_minutes"],
                next_run=current["next_run"]), binding)
        # Side-effect boundary: authority is revalidated here, with a
        # fresh clock read, not only before the host read above.
        blocked = self._boundary_block(request, binding, now)
        if blocked:
            return self._record(rid, fingerprint, blocked, binding)
        try:
            self.host.set_interval(job_name, desired)
        except HostTimeout:
            return self._record(rid, fingerprint,
                                self._reconcile(desired, binding),
                                binding)
        except HostError as exc:
            return self._record(rid, fingerprint,
                                self._out("failed", str(exc)), binding)
        try:
            readback = self.host.read_job(job_name)
        except HostError as exc:
            return self._record(rid, fingerprint, self._out(
                "unknown",
                "update sent, readback unavailable: %s" % exc), binding)
        if readback["interval_minutes"] != desired:
            return self._record(rid, fingerprint,
                                self._drift(desired, readback, binding),
                                binding)
        return self._record(rid, fingerprint,
                            self._applied(desired, readback, binding),
                            binding)

    def status(self, now):
        """Read-only truth from the host. Never writes, never replays a
        receipt as current state, never overwrites a native edit."""
        blocked = self._opt_in_block(
            self.opt_in.agent_guid if self.opt_in else None, now)
        if blocked:
            return blocked
        if not self.host.api_available:
            return self._out("unsupported",
                             "host exposes no schedule API")
        try:
            actual = self.host.read_job(self.opt_in.job_name)
        except HostError as exc:
            return self._out("unknown", "host read failed: %s" % exc)
        desired = self.desired_interval
        if self._desired_binding != self.opt_in.binding():
            # Desired pace recorded under a different opt-in says
            # nothing about this job.
            desired = None
        starts = actual["starts"]
        extra = {"desired_interval_minutes": desired,
                 "host_starts": len(starts),
                 "last_host_start": starts[-1] if starts else None,
                 "starts_source": "synthetic fake host"}
        if desired is None:
            return self._out("unset", "no pace applied through adapter",
                             cadence=actual["interval_minutes"],
                             next_run=actual["next_run"], **extra)
        if actual["interval_minutes"] != desired:
            return self._out(
                "drift",
                "host cadence differs from adapter desired pace; "
                "native edit left untouched",
                cadence=actual["interval_minutes"],
                next_run=actual["next_run"], **extra)
        return self._out("applied", "host cadence matches desired pace",
                         cadence=actual["interval_minutes"],
                         next_run=actual["next_run"], **extra)

    @staticmethod
    def _types_ok(request):
        # Exact types: 15.0, True and "15" are not the integer 15,
        # and an unhashable or empty request id is not an id.
        return (type(request["request_id"]) is str
                and request["request_id"] != ""
                and type(request["agent_guid"]) is str
                and request["agent_guid"] != ""
                and type(request["expected_generation"]) is int
                and type(request["desired_interval_minutes"]) is int)

    def _resolve_now(self, now):
        return now() if callable(now) else now

    def _opt_in_block(self, agent_guid, now):
        """Checked at use, on every call, including replays."""
        if self.opt_in is None:
            return self._out("rejected", "no local owner opt-in")
        opt = self.opt_in
        if not (type(opt.owner_id) is str and opt.owner_id != ""
                and type(opt.agent_guid) is str and opt.agent_guid != ""
                and type(opt.job_name) is str and opt.job_name != ""
                and all(type(i) is int
                        for i in opt.allowed_intervals)):
            return self._out("rejected", "opt-in record not exact")
        expires = _parse_instant(opt.expires_at)
        if expires is None:
            return self._out(
                "rejected",
                "opt-in expiry is not an offset-aware instant")
        instant = _parse_instant(self._resolve_now(now))
        if instant is None:
            return self._out(
                "rejected", "now is not an offset-aware instant")
        if instant >= expires:
            return self._out("rejected", "opt-in expired")
        if agent_guid != opt.agent_guid:
            return self._out("rejected",
                             "agent GUID mismatch, identity replacement "
                             "inherits no pace")
        return None

    def _boundary_block(self, request, binding, now):
        """Revalidate authority immediately before the side effect:
        same opt-in binding, still unexpired at a fresh clock read,
        generation and allowed set unchanged."""
        if self.opt_in is None or self.opt_in.binding() != binding:
            return self._out(
                "rejected",
                "opt-in changed during apply, fail closed")
        blocked = self._opt_in_block(request["agent_guid"], now)
        if blocked:
            return blocked
        if request["expected_generation"] != self.generation:
            return self._out(
                "rejected",
                "generation changed during apply, fail closed")
        if (request["desired_interval_minutes"]
                not in self.opt_in.allowed_intervals):
            return self._out(
                "rejected", "interval outside owner allowed set")
        return None

    def _busy_unknown(self):
        """Request id of an unresolved unknown under the current
        opt-in binding, if any. A new update must not overlap it."""
        binding = self.opt_in.binding()
        for rid, recorded in self._ledger.items():
            if (recorded["outcome"]["state"] == "unknown"
                    and recorded["binding"] == binding):
                return rid
        return None

    def _replay(self, rid, fingerprint):
        recorded = self._ledger[rid]
        if recorded["fingerprint"] != fingerprint:
            return self._out(
                "conflict",
                "request id already used with different parameters")
        # The ledger entry is bound to the exact opt-in it was created
        # under. A rebound opt-in (different owner, GUID, job, allowed
        # set or expiry) rejects the replay before any host call.
        if recorded["binding"] != self.opt_in.binding():
            outcome = self._out(
                "rejected",
                "opt-in changed since this request was recorded; "
                "replay rejected with no host call")
            if recorded["outcome"]["state"] == "unknown":
                # Terminal: the old authority is gone, so this unknown
                # can never reconcile and must not wedge the new one.
                recorded["outcome"] = outcome
            return outcome
        outcome = recorded["outcome"]
        if outcome["state"] == "unknown":
            if fingerprint[1] != self.generation:
                # A newer applied change superseded this request.
                # Reconciling it now would overwrite current desired
                # pace and generation, so it ends here, no host call.
                resolved = self._out(
                    "rejected",
                    "unknown request superseded by a newer applied "
                    "generation; not reconciled")
                recorded["outcome"] = resolved
                return resolved
            # Readback only. A replay never sends a second update.
            resolved = self._reconcile(fingerprint[2],
                                       recorded["binding"])
            recorded["outcome"] = resolved
            return resolved
        replay = dict(outcome)
        if replay["state"] == "applied":
            replay["state"] = "already_applied"
            replay["detail"] = ("recorded receipt; use status() for "
                                "current host truth")
        return replay

    def _reconcile(self, desired, binding):
        """Resolve an update whose response was lost, by exact named-job
        readback only. No duplicate update is ever sent. Readback
        proves current cadence only, never whether the lost update
        committed historically."""
        try:
            # Pinned operation job from the binding, never the
            # mutable current opt-in, which may have been rebound
            # to another job while the update was in flight.
            readback = self.host.read_job(binding[2])
        except HostError as exc:
            return self._out(
                "unknown",
                "update outcome unknown, readback unavailable: %s; "
                "replay the same request id to reconcile" % exc)
        if readback["interval_minutes"] == desired:
            return self._applied(
                desired, readback, binding,
                detail="current cadence matches desired after lost "
                       "response, verified by readback; readback does "
                       "not prove the lost update committed, and no "
                       "duplicate update was sent")
        return self._drift(desired, readback, binding)

    def _opt_in_changed(self, binding):
        return (self.opt_in is None
                or self.opt_in.binding() != binding)

    def _changed_during_operation(self, readback):
        """Opt-in revoked or rebound during the host call or the
        readback. The update may have committed on the pinned job,
        but it was not completed under current authority, so desired
        pace and generation stay untouched and nothing is retried.
        A coincidental cadence match on any job proves nothing."""
        return self._out(
            "unknown",
            "opt-in revoked or rebound during the host update or "
            "readback; the update may have committed on the pinned "
            "job, current desired pace and generation left "
            "unchanged, no retry sent",
            cadence=readback["interval_minutes"],
            next_run=readback["next_run"])

    def _drift(self, desired, readback, binding):
        """Current cadence differs from desired after an update whose
        historical commit cannot be proven or disproven from readback
        (a native owner edit may have intervened). Never a false
        failure, never advice to retry over the owner's cadence."""
        if self._opt_in_changed(binding):
            return self._changed_during_operation(readback)
        self._set_desired(desired, binding)
        return self._out(
            "drift",
            "current cadence %s differs from desired %s; readback "
            "proves current state only, so whether the update "
            "committed is unknown and a native owner edit may have "
            "intervened; current cadence left untouched, no duplicate "
            "update sent"
            % (readback["interval_minutes"], desired),
            cadence=readback["interval_minutes"],
            next_run=readback["next_run"])

    def _applied(self, desired, readback, binding, detail=None):
        if self._opt_in_changed(binding):
            return self._changed_during_operation(readback)
        self.generation += 1
        self._set_desired(desired, binding)
        return self._out(
            "applied",
            detail or "host updated and readback verified",
            cadence=readback["interval_minutes"],
            next_run=readback["next_run"])

    def _set_desired(self, desired, binding):
        self.desired_interval = desired
        self._desired_binding = binding

    def _out(self, state, detail, cadence=None, next_run=None, **extra):
        outcome = {"state": state, "detail": detail,
                   "generation": self.generation,
                   "cadence_minutes": cadence, "next_run": next_run}
        outcome.update(extra)
        return outcome

    def _record(self, rid, fingerprint, outcome, binding=None):
        self._ledger[rid] = {
            "fingerprint": fingerprint,
            "binding": binding if binding is not None
            else self.opt_in.binding(),
            "outcome": outcome}
        return outcome
