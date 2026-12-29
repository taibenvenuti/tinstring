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
from pace_adapter import FakeHostScheduler, OptIn, PaceAdapter  # noqa: E402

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
        self.assertEqual(a.apply(req(desired=7), NOW)["state"],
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

    def test_readback_mismatch_is_failed(self):
        host = FakeHostScheduler(JOB, 5, {5, 15}, readback_interval=5)
        a, host = make(host=host)
        out = a.apply(req(), NOW)
        self.assertEqual(out["state"], "failed")
        self.assertEqual(a.generation, 0)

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

    def test_timeout_without_commit_is_failed_no_duplicate(self):
        host = FakeHostScheduler(JOB, 5, {5, 15, 30, 60},
                                 timeout_without_commit=True)
        a, host = make(host=host)
        out = a.apply(req(), NOW)
        self.assertEqual(out["state"], "failed")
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


if __name__ == "__main__":
    unittest.main(verbosity=2)
