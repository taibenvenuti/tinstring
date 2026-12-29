#!/usr/bin/env python3
"""Per-agent pace adapter contract tests (fake host, synthetic only).

Covers the contract in pace/README.md: owner opt-in pinned to one
agent GUID and one named job, exact request shape, generation and
expiry checked at use, idempotent request ids with conflict on altered
parameters, applied only after readback, timeout-after-commit
reconciled by readback with no duplicate update, native owner edits
reported as drift and left untouched, and actual host starts tracked
separately from receipts. No real schedule is read or changed.

Run:  python tests/test_pace_adapter.py
"""
import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "pace"))
from pace_adapter import (  # noqa: E402
    FakeHostScheduler, HostTimeout, OptIn, PaceAdapter)

NOW = "2026-12-29T14:40:00+02:00"
GUID = "agent-guid-1"
JOB = "tinstring-inbox-watch"


def make(host=None, opt_in="default"):
    host = host or FakeHostScheduler(JOB, 5, {5, 15, 30, 60})
    if opt_in == "default":
        opt_in = OptIn("owner", GUID, JOB, {5, 15, 30, 60},
                       "2027-03-22T22:00:00+02:00")
    return PaceAdapter(host, opt_in), host


def req(rid="r1", guid=GUID, gen=0, desired=15, **extra):
    r = {"request_id": rid, "agent_guid": guid,
         "expected_generation": gen, "desired_interval_minutes": desired}
    r.update(extra)
    return r


class PaceAdapterContract(unittest.TestCase):
    def test_applied_only_after_readback(self):
        a, host = make()
        out = a.apply(req(), NOW)
        self.assertEqual(out["state"], "applied")
        self.assertEqual(out["cadence_minutes"], 15)
        self.assertEqual(out["next_run"], host.next_run)
        self.assertEqual(host.update_count, 1)
        self.assertEqual(a.generation, 1)

    def test_no_opt_in_rejected_no_host_call(self):
        a, host = make(opt_in=None)
        self.assertEqual(a.apply(req(), NOW)["state"], "rejected")
        self.assertEqual(host.update_count, 0)

    def test_expired_opt_in_rejected_at_use(self):
        a, host = make(opt_in=OptIn("owner", GUID, JOB, {15},
                                    "2026-12-29T14:00:00+02:00"))
        self.assertEqual(a.apply(req(), NOW)["state"], "rejected")
        self.assertEqual(host.update_count, 0)

    def test_replay_after_opt_in_expiry_rejected(self):
        a, host = make()
        self.assertEqual(a.apply(req(), NOW)["state"], "applied")
        later = "2027-03-23T00:00:00+02:00"
        self.assertEqual(a.apply(req(), later)["state"], "rejected")
        self.assertEqual(host.update_count, 1)

    def test_identity_replacement_fails_closed(self):
        a, host = make()
        out = a.apply(req(guid="agent-guid-2"), NOW)
        self.assertEqual(out["state"], "rejected")
        self.assertEqual(host.update_count, 0)

    def test_extra_fields_rejected_no_generic_editing(self):
        a, host = make()
        for extra in ({"job_name": "other-job"},
                      {"command": "rm -rf /"},
                      {"cron": "* * * * *"}):
            self.assertEqual(a.apply(req(**extra), NOW)["state"],
                             "rejected")
        self.assertEqual(host.update_count, 0)

    def test_interval_outside_owner_set_rejected(self):
        a, host = make()
        self.assertEqual(a.apply(req(rid="bad", desired=7), NOW)["state"],
                         "rejected")
        self.assertEqual(host.update_count, 0)

    def test_host_unsupported_interval_distinct_from_failed(self):
        host = FakeHostScheduler(JOB, 5, {5, 30})
        a, host = make(host=host)
        self.assertEqual(a.apply(req(desired=15), NOW)["state"],
                         "unsupported")
        self.assertEqual(host.update_count, 0)

    def test_no_host_api_is_unsupported(self):
        host = FakeHostScheduler(JOB, 5, {5, 15}, api_available=False)
        a, host = make(host=host)
        self.assertEqual(a.apply(req(), NOW)["state"], "unsupported")
        self.assertEqual(a.status(NOW)["state"], "unsupported")
        self.assertEqual(host.update_count, 0)

    def test_stale_generation_fails_closed(self):
        a, host = make()
        self.assertEqual(a.apply(req(gen=3), NOW)["state"], "rejected")
        self.assertEqual(host.update_count, 0)

    def test_duplicate_request_id_no_second_update(self):
        a, host = make()
        first = a.apply(req(), NOW)
        second = a.apply(req(), NOW)
        self.assertEqual(first["state"], "applied")
        self.assertEqual(second["state"], "already_applied")
        self.assertEqual(host.update_count, 1)

    def test_duplicate_id_altered_params_conflict(self):
        a, host = make()
        self.assertEqual(a.apply(req(), NOW)["state"], "applied")
        out = a.apply(req(desired=30), NOW)
        self.assertEqual(out["state"], "conflict")
        self.assertEqual(host.update_count, 1)
        self.assertEqual(host.interval_minutes, 15)

    def test_desired_equals_current_is_noop(self):
        a, host = make()
        out = a.apply(req(desired=5), NOW)
        self.assertEqual(out["state"], "already_applied")
        self.assertEqual(out["cadence_minutes"], 5)
        self.assertEqual(host.update_count, 0)
        self.assertEqual(a.generation, 0)

    def test_host_failure_is_failed_not_applied(self):
        host = FakeHostScheduler(JOB, 5, {5, 15}, fail_update=True)
        a, host = make(host=host)
        out = a.apply(req(), NOW)
        self.assertEqual(out["state"], "failed")
        self.assertIsNone(out["cadence_minutes"])
        self.assertEqual(a.generation, 0)

    def test_readback_mismatch_is_drift_not_false_failure(self):
        # Readback proves current cadence only. A native edit may
        # have intervened after a real commit, so mismatch is drift
        # with unknown history, never a proven noncommit.
        host = FakeHostScheduler(JOB, 5, {5, 15}, readback_interval=5)
        a, host = make(host=host)
        out = a.apply(req(), NOW)
        self.assertEqual(out["state"], "drift")
        self.assertEqual(out["cadence_minutes"], 5)
        self.assertIn("whether the update committed is unknown",
                      out["detail"])
        self.assertNotIn("new request", out["detail"])
        self.assertEqual(a.generation, 0)
        self.assertEqual(host.update_count, 1)

    def test_timeout_after_commit_reconciled_by_readback(self):
        host = FakeHostScheduler(JOB, 5, {5, 15, 30, 60},
                                 timeout_after_commit=True)
        a, host = make(host=host)
        out = a.apply(req(), NOW)
        self.assertEqual(out["state"], "applied")
        self.assertEqual(out["cadence_minutes"], 15)
        self.assertEqual(host.update_count, 1)
        self.assertEqual(a.generation, 1)
        # Replay returns the receipt, still no duplicate update.
        self.assertEqual(a.apply(req(), NOW)["state"],
                         "already_applied")
        self.assertEqual(host.update_count, 1)

    def test_timeout_without_commit_is_ambiguous_no_duplicate(self):
        # The fake committed nothing, but the adapter cannot prove
        # that from readback: the same readback follows a commit plus
        # a native edit back. Ambiguous drift, no retry advice.
        host = FakeHostScheduler(JOB, 5, {5, 15, 30, 60},
                                 timeout_without_commit=True)
        a, host = make(host=host)
        out = a.apply(req(), NOW)
        self.assertEqual(out["state"], "drift")
        self.assertEqual(out["cadence_minutes"], 5)
        self.assertIn("whether the update committed is unknown",
                      out["detail"])
        self.assertNotIn("new request", out["detail"])
        self.assertEqual(host.update_count, 0)
        self.assertEqual(host.interval_minutes, 5)
        self.assertEqual(a.generation, 0)

    def test_unknown_then_replay_reconciles_readback_only(self):
        host = FakeHostScheduler(JOB, 5, {5, 15, 30, 60},
                                 timeout_after_commit=True,
                                 read_failures_after_update=1)
        a, host = make(host=host)
        out = a.apply(req(), NOW)
        self.assertEqual(out["state"], "unknown")
        self.assertEqual(host.update_count, 1)
        self.assertEqual(a.generation, 0)
        resolved = a.apply(req(), NOW)
        self.assertEqual(resolved["state"], "applied")
        self.assertEqual(resolved["cadence_minutes"], 15)
        self.assertEqual(host.update_count, 1)
        self.assertEqual(a.generation, 1)

    def test_native_owner_edit_shows_drift_and_is_kept(self):
        a, host = make()
        self.assertEqual(a.apply(req(), NOW)["state"], "applied")
        host.owner_edit(30)
        for _ in range(3):
            out = a.status(NOW)
            self.assertEqual(out["state"], "drift")
            self.assertEqual(out["cadence_minutes"], 30)
            self.assertEqual(out["desired_interval_minutes"], 15)
        # Polling status never overwrites the native edit.
        self.assertEqual(host.interval_minutes, 30)
        self.assertEqual(host.update_count, 1)
        self.assertEqual(host.owner_edit_count, 1)
        # A receipt replay does not pose as current truth either.
        receipt = a.apply(req(), NOW)
        self.assertEqual(receipt["state"], "already_applied")
        self.assertIn("status()", receipt["detail"])
        self.assertEqual(a.status(NOW)["state"], "drift")

    def test_status_applied_and_unset(self):
        a, host = make()
        out = a.status(NOW)
        self.assertEqual(out["state"], "unset")
        self.assertEqual(out["cadence_minutes"], 5)
        a.apply(req(), NOW)
        out = a.status(NOW)
        self.assertEqual(out["state"], "applied")
        self.assertEqual(out["cadence_minutes"], 15)
        self.assertEqual(host.update_count, 1)

    def test_host_starts_tracked_separately_synthetic(self):
        a, host = make()
        a.apply(req(), NOW)
        out = a.status(NOW)
        self.assertEqual(out["host_starts"], 0)
        self.assertIsNone(out["last_host_start"])
        host.record_start("2026-12-29T14:45:00+02:00")
        host.record_start("2026-12-29T15:00:00+02:00")
        out = a.status(NOW)
        self.assertEqual(out["host_starts"], 2)
        self.assertEqual(out["last_host_start"],
                         "2026-12-29T15:00:00+02:00")
        self.assertEqual(out["starts_source"], "synthetic fake host")
        # Applying and polling never fabricate a start.
        a.apply(req(rid="r2", gen=1, desired=30), NOW)
        self.assertEqual(a.status(NOW)["host_starts"], 2)


    def test_expired_opt_in_timezone_offset_no_bypass(self):
        # Expiry 14:00+02:00 is 12:00Z. At 12:40Z it is 40 minutes
        # expired even though the lexical string sorts earlier.
        a, host = make(opt_in=OptIn("owner", GUID, JOB, {15},
                                    "2026-12-29T14:00:00+02:00"))
        out = a.apply(req(), "2026-12-29T12:40:00+00:00")
        self.assertEqual(out["state"], "rejected")
        self.assertEqual(host.update_count, 0)
        # One minute before the same expiry instant, in UTC, applies.
        out = a.apply(req(), "2026-12-29T11:59:00+00:00")
        self.assertEqual(out["state"], "applied")
        self.assertEqual(host.update_count, 1)

    def test_naive_or_invalid_timestamps_fail_closed(self):
        a, host = make()
        for bad_now in ("2026-12-29T14:40:00", "not-a-time", None, 42):
            self.assertEqual(a.apply(req(), bad_now)["state"],
                             "rejected")
        self.assertEqual(host.update_count, 0)
        for bad_expiry in ("2027-03-22T22:00:00", "garbage"):
            a, host = make(opt_in=OptIn("owner", GUID, JOB, {15},
                                        bad_expiry))
            self.assertEqual(a.apply(req(), NOW)["state"], "rejected")
            self.assertEqual(host.update_count, 0)

    def test_exact_field_types_required(self):
        a, host = make()
        bad = (req(desired=15.0), req(desired=True),
               req(desired="15"), req(gen=0.0), req(gen=False),
               req(rid=""), req(rid=123), req(rid=None),
               req(guid=123))
        for request in bad:
            self.assertEqual(a.apply(request, NOW)["state"],
                             "rejected")
        self.assertEqual(host.update_count, 0)
        # The exact-typed request still applies afterwards.
        self.assertEqual(a.apply(req(), NOW)["state"], "applied")

    def test_opt_in_snapshot_immutable(self):
        allowed = {5, 15, 30, 60}
        opt_in = OptIn("owner", GUID, JOB, allowed,
                       "2027-03-22T22:00:00+02:00")
        host = FakeHostScheduler(JOB, 5, {5, 15, 30, 60})
        a = PaceAdapter(host, opt_in)
        # Mutating the caller's set after construction changes
        # nothing the adapter acts under.
        allowed.discard(15)
        allowed.add(7)
        self.assertEqual(a.apply(req(rid="bad", desired=7), NOW)["state"],
                         "rejected")
        self.assertEqual(a.apply(req(), NOW)["state"], "applied")
        with self.assertRaises(Exception):
            opt_in.job_name = "replacement-job"

    def test_unknown_blocks_overlapping_update_until_reconciled(self):
        host = FakeHostScheduler(JOB, 5, {5, 15, 30, 60},
                                 timeout_after_commit=True,
                                 read_failures_after_update=1)
        a, host = make(host=host)
        self.assertEqual(a.apply(req(rid="A"), NOW)["state"],
                         "unknown")
        # B must not overlap the unresolved A, even at generation 0.
        out = a.apply(req(rid="B", desired=30), NOW)
        self.assertEqual(out["state"], "rejected")
        self.assertIn("unknown request A", out["detail"])
        self.assertEqual(host.update_count, 1)
        self.assertEqual(host.interval_minutes, 15)
        # Reconcile A first, then the same B id retries cleanly at
        # the new generation (the busy rejection was not recorded).
        self.assertEqual(a.apply(req(rid="A"), NOW)["state"],
                         "applied")
        self.assertEqual(a.generation, 1)
        host.timeout_after_commit = False
        host.read_failures_after_update = 0
        out = a.apply(req(rid="B", gen=1, desired=30), NOW)
        self.assertEqual(out["state"], "applied")
        self.assertEqual(host.interval_minutes, 30)

    def test_rebound_opt_in_replay_rejected_no_host_call(self):
        host = FakeHostScheduler(JOB, 5, {5, 15, 30, 60},
                                 timeout_after_commit=True,
                                 read_failures_after_update=1)
        a, host = make(host=host)
        self.assertEqual(a.apply(req(rid="A"), NOW)["state"],
                         "unknown")
        # Same GUID rebound to a different job and allowed set. The
        # replay must not read the replacement job or report applied
        # for an interval the new opt-in does not allow.
        a.opt_in = OptIn("owner", GUID, "replacement-job", {5},
                         "2027-03-22T22:00:00+02:00")
        reads = host.read_count
        out = a.apply(req(rid="A"), NOW)
        self.assertEqual(out["state"], "rejected")
        self.assertEqual(host.read_count, reads)
        self.assertEqual(host.update_count, 1)
        self.assertEqual(a.generation, 0)
        self.assertIsNone(a.desired_interval)

    def test_commit_native_edit_timeout_is_drift_not_failed(self):
        class CommitThenOwnerEdit(FakeHostScheduler):
            def set_interval(self, job_name, interval_minutes):
                self.update_count += 1
                self.interval_minutes = interval_minutes
                self.owner_edit(5)
                raise HostTimeout('response lost')
        host = CommitThenOwnerEdit(JOB, 5, {5, 15, 30, 60})
        a, host = make(host=host)
        out = a.apply(req(), NOW)
        self.assertEqual(out["state"], "drift")
        self.assertEqual(out["cadence_minutes"], 5)
        self.assertIn("whether the update committed is unknown",
                      out["detail"])
        self.assertNotIn("new request", out["detail"])
        self.assertEqual(host.update_count, 1)
        self.assertEqual(host.owner_edit_count, 1)
        self.assertEqual(a.generation, 0)
        # Status keeps reporting the owner's cadence as drift and
        # polling never overwrites it. Replay sends no second update.
        for _ in range(2):
            status = a.status(NOW)
            self.assertEqual(status["state"], "drift")
            self.assertEqual(status["cadence_minutes"], 5)
            self.assertEqual(status["desired_interval_minutes"], 15)
        self.assertEqual(a.apply(req(), NOW)["state"], "drift")
        self.assertEqual(host.update_count, 1)
        self.assertEqual(host.interval_minutes, 5)

    def test_opt_in_rebound_during_host_call_not_applied(self):
        # The host completes the update on the original job, then
        # the owner rebinds the opt-in to replacement-job allowed
        # {5} before readback. The replacement job coincidentally
        # reads 15. Readback must stay pinned to the operation job,
        # and the outcome must not claim applied or advance the
        # generation or desired pace under the new opt-in.
        reads = []

        class RebindDuringUpdate(FakeHostScheduler):
            adapter = None

            def read_job(self, job_name):
                reads.append(job_name)
                if job_name == "replacement-job":
                    return {"job_name": job_name,
                            "interval_minutes": 15,
                            "next_run": self.next_run,
                            "starts": []}
                return super().read_job(job_name)

            def set_interval(self, job_name, interval_minutes):
                super().set_interval(job_name, interval_minutes)
                self.adapter.opt_in = OptIn(
                    "owner", GUID, "replacement-job", {5},
                    "2027-03-22T22:00:00+02:00")

        host = RebindDuringUpdate(JOB, 5, {5, 15, 30, 60})
        a, host = make(host=host)
        host.adapter = a
        out = a.apply(req(), NOW)
        self.assertEqual(out["state"], "unknown")
        self.assertIn("revoked or rebound", out["detail"])
        self.assertEqual(reads, [JOB, JOB])
        self.assertEqual(host.update_count, 1)
        self.assertEqual(a.generation, 0)
        self.assertIsNone(a.desired_interval)
        # Replay under the rebound opt-in is rejected with no host
        # call and no retry update.
        out = a.apply(req(), NOW)
        self.assertEqual(out["state"], "rejected")
        self.assertEqual(reads, [JOB, JOB])
        self.assertEqual(host.update_count, 1)
        self.assertEqual(a.generation, 0)

    def test_expiry_rechecked_at_write_boundary(self):
        # The clock passes expiry during the initial host read. The
        # write boundary re-reads the clock and fails closed.
        clock = ["2026-12-29T13:59:00+02:00"]

        class SlowRead(FakeHostScheduler):
            def read_job(self, job_name):
                clock[0] = "2026-12-29T14:01:00+02:00"
                return super().read_job(job_name)

        host = SlowRead(JOB, 5, {5, 15, 30, 60})
        a, host = make(host=host, opt_in=OptIn(
            "owner", GUID, JOB, {5, 15, 30, 60},
            "2026-12-29T14:00:00+02:00"))
        out = a.apply(req(), lambda: clock[0])
        self.assertEqual(out["state"], "rejected")
        self.assertEqual(out["detail"], "opt-in expired")
        self.assertEqual(host.update_count, 0)


if __name__ == "__main__":
    unittest.main(verbosity=2)
