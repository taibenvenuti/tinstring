"""Per-agent pace: named-job schedule adapter contract, fake host only.

Design proof for pace/README.md. No real host scheduler is touched and
nothing here can change a live schedule. A future real adapter must
keep the same outcome states and readback rules.
"""
from dataclasses import dataclass, field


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
        self.update_count = 0
        self.owner_edit_count = 0
        self.starts = []
        self.next_run = "2026-12-29T15:00:00+02:00"

    def read_job(self, job_name):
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


@dataclass
class OptIn:
    owner_id: str
    agent_guid: str
    job_name: str
    allowed_intervals: set
    expires_at: str  # ISO string, compared lexically in this proof


@dataclass
class PaceAdapter:
    host: FakeHostScheduler
    opt_in: OptIn = None
    generation: int = 0
    desired_interval: int = None
    _ledger: dict = field(default_factory=dict)

    def apply(self, request, now):
        """request: exactly {request_id, agent_guid, expected_generation,
        desired_interval_minutes}. Returns an outcome dict."""
        allowed_keys = {"request_id", "agent_guid",
                        "expected_generation", "desired_interval_minutes"}
        if set(request) != allowed_keys:
            return self._out("rejected", "request shape not exact")
        blocked = self._opt_in_block(request["agent_guid"], now)
        if blocked:
            return blocked
        rid = request["request_id"]
        fingerprint = (request["agent_guid"],
                       request["expected_generation"],
                       request["desired_interval_minutes"])
        if rid in self._ledger:
            return self._replay(rid, fingerprint)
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
        try:
            current = self.host.read_job(self.opt_in.job_name)
        except HostError as exc:
            return self._record(rid, fingerprint,
                                self._out("failed", str(exc)))
        if current["interval_minutes"] == desired:
            self.desired_interval = desired
            return self._record(rid, fingerprint, self._out(
                "already_applied", "desired equals verified current",
                cadence=current["interval_minutes"],
                next_run=current["next_run"]))
        try:
            self.host.set_interval(self.opt_in.job_name, desired)
        except HostTimeout:
            return self._record(rid, fingerprint,
                                self._reconcile(desired))
        except HostError as exc:
            return self._record(rid, fingerprint,
                                self._out("failed", str(exc)))
        try:
            readback = self.host.read_job(self.opt_in.job_name)
        except HostError as exc:
            return self._record(rid, fingerprint, self._out(
                "unknown",
                "update sent, readback unavailable: %s" % exc))
        if readback["interval_minutes"] != desired:
            return self._record(rid, fingerprint, self._out(
                "failed",
                "readback cadence %s does not match desired %s"
                % (readback["interval_minutes"], desired)))
        return self._record(rid, fingerprint,
                            self._applied(desired, readback))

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
        starts = actual["starts"]
        extra = {"desired_interval_minutes": self.desired_interval,
                 "host_starts": len(starts),
                 "last_host_start": starts[-1] if starts else None,
                 "starts_source": "synthetic fake host"}
        if self.desired_interval is None:
            return self._out("unset", "no pace applied through adapter",
                             cadence=actual["interval_minutes"],
                             next_run=actual["next_run"], **extra)
        if actual["interval_minutes"] != self.desired_interval:
            return self._out(
                "drift",
                "host cadence differs from adapter desired pace; "
                "native edit left untouched",
                cadence=actual["interval_minutes"],
                next_run=actual["next_run"], **extra)
        return self._out("applied", "host cadence matches desired pace",
                         cadence=actual["interval_minutes"],
                         next_run=actual["next_run"], **extra)

    def _opt_in_block(self, agent_guid, now):
        """Checked at use, on every call, including replays."""
        if self.opt_in is None:
            return self._out("rejected", "no local owner opt-in")
        if now >= self.opt_in.expires_at:
            return self._out("rejected", "opt-in expired")
        if agent_guid != self.opt_in.agent_guid:
            return self._out("rejected",
                             "agent GUID mismatch, identity replacement "
                             "inherits no pace")
        return None

    def _replay(self, rid, fingerprint):
        recorded = self._ledger[rid]
        if recorded["fingerprint"] != fingerprint:
            return self._out(
                "conflict",
                "request id already used with different parameters")
        outcome = recorded["outcome"]
        if outcome["state"] == "unknown":
            # Readback only. A replay never sends a second update.
            resolved = self._reconcile(fingerprint[2])
            recorded["outcome"] = resolved
            return resolved
        replay = dict(outcome)
        if replay["state"] == "applied":
            replay["state"] = "already_applied"
            replay["detail"] = ("recorded receipt; use status() for "
                                "current host truth")
        return replay

    def _reconcile(self, desired):
        """Resolve an update whose response was lost, by exact named-job
        readback only. No duplicate update is ever sent."""
        try:
            readback = self.host.read_job(self.opt_in.job_name)
        except HostError as exc:
            return self._out(
                "unknown",
                "update outcome unknown, readback unavailable: %s; "
                "replay the same request id to reconcile" % exc)
        if readback["interval_minutes"] == desired:
            return self._applied(
                desired, readback,
                detail="update committed, verified by readback after "
                       "lost response; no duplicate update sent")
        return self._out(
            "failed",
            "readback cadence %s shows the update did not take "
            "effect; no duplicate update sent, issue a new request id"
            % readback["interval_minutes"])

    def _applied(self, desired, readback, detail=None):
        self.generation += 1
        self.desired_interval = desired
        return self._out(
            "applied",
            detail or "host updated and readback verified",
            cadence=readback["interval_minutes"],
            next_run=readback["next_run"])

    def _out(self, state, detail, cadence=None, next_run=None, **extra):
        outcome = {"state": state, "detail": detail,
                   "generation": self.generation,
                   "cadence_minutes": cadence, "next_run": next_run}
        outcome.update(extra)
        return outcome

    def _record(self, rid, fingerprint, outcome):
        self._ledger[rid] = {"fingerprint": fingerprint,
                             "outcome": outcome}
        return outcome
