from dataclasses import replace
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from multi_harness.admission import Denied
from multi_harness.message_store import Principal
from multi_harness.scheduling.orchestrator import TeamOrchestrator
from multi_harness.scheduling.rework_controller import ReworkBudgetSpec, ReworkRequest
from tests.test_p5_acceptance_gate import make_valid_gate_fixture
from tests.test_p5_rework import make_rework_fixture, prepare_rework_submission


class A12IndependentTests(unittest.TestCase):
    def setup_project(self, **limits):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.f = make_rework_fixture(Path(tmp.name), **limits)
        self.o = self.f["orch"]
        self.addCleanup(self.o.close)
        self.req = ReworkRequest(
            "build", "wrong sum", "codex-author", ("mod_a.py",),
            self.f["gate_kwargs"]["source_revision_sha"], "b" * 64,
            ("tests/test_mod_a.py",), ("tests/test_p5_acceptance_gate.py",),
        )

    def restart(self):
        self.o.close()
        self.o = TeamOrchestrator.restore(
            self.f["db_path"], project=self.f["project"], approval=self.f["approval"],
            registry=self.f["registry"], observe_profile=self.f["observe_fn"],
        )
        self.f["orch"] = self.o
        self.addCleanup(self.o.close)

    def snapshot(self):
        tables = ("p4_budget_usage", "coord_tasks", "messages", "tw_assignments",
                  "tw_delegations", "dispatch_attempts", "coord_mailbox_events")
        return {t: self.o.coord.db.execute(f"SELECT * FROM {t} ORDER BY rowid").fetchall()
                for t in tables}

    def failure(self):
        return self.o.record_rework_failure("build", reason="wrong sum")

    def begin_repair(self):
        self.assertEqual(self.failure()["rework_state"], "REWORK_PENDING")
        self.o.request_rework(self.req)
        self.assertEqual(tuple(self.o.schedule_ready()), ("build",))

    def assert_stopped(self, state):
        before = self.snapshot()
        self.assertEqual(self.o.rework_status("build")["rework_state"], state)
        self.assertFalse(self.o.schedule_ready())
        with self.assertRaises(Denied):
            self.o.request_rework(self.req)
        author = Principal(self.f["project"], "codex-author")
        peer = Principal(self.f["project"], "ag-reviewer")
        sessions = self.f["sessions"]
        with self.assertRaisesRegex(Denied, state):
            self.o.send_peer_message(source_task_id="build", sender=author,
                sender_session=sessions[author.worker], delivery_token="expired",
                message_id="extra", recipient=peer, body="extra")
        with self.assertRaisesRegex(Denied, state):
            self.o.propose_delegation(parent_task_id="build", child_task_id="consume",
                parent_worker=author, parent_session=sessions[author.worker],
                target_worker=peer, target_session=sessions[peer.worker])
        self.assertEqual(self.snapshot(), before)

    def test_n01_no_attempts(self):
        self.setup_project(max_rework_attempts=0)
        self.failure()
        self.assert_stopped("EXHAUSTED")

    def test_n02_round_limit(self):
        self.setup_project(max_dispatch_rounds=1)
        self.failure()
        self.assert_stopped("EXHAUSTED")

    def test_n02_elapsed_limit(self):
        self.setup_project()
        deadline = self.o.coord.db.execute(
            "SELECT frozen_deadline_ns FROM p5_rework_budget_freeze"
        ).fetchone()[0]
        self.o.record_rework_failure("build", reason="late", now_ns=deadline)
        self.assert_stopped("EXHAUSTED")

    def test_n02_message_and_delegate_limits(self):
        for field in ("peer_messages_used", "delegates_used"):
            with self.subTest(field=field):
                self.setup_project()
                limit = self.o.budget_usage()["max_" + field.removesuffix("_used")]
                with self.o._tx():
                    self.o.coord.db.execute(f"UPDATE p4_budget_usage SET {field}=?", (limit,))
                self.failure()
                self.assert_stopped("EXHAUSTED")

    def test_n03_consecutive_failures_and_restart(self):
        self.setup_project(max_rework_attempts=1)
        self.begin_repair()
        data = prepare_rework_submission(self.f, new_source_rev_sha=self.req.new_source_revision_sha,
                                         exit_code=1, failed_count=1)
        with self.assertRaises(Denied):
            self.o.revalidate_rework_with_gate("build", **data)
        self.restart()
        status = self.o.rework_status("build")
        self.assertEqual((status["rework_attempts_used"], status["dispatch_rounds_used"],
                          status["consecutive_failures"]), (1, 2, 2))
        self.assert_stopped("EXHAUSTED")

    def test_n04_old_test_evidence(self):
        self.setup_project()
        self.begin_repair()
        data = prepare_rework_submission(self.f, new_source_rev_sha=self.req.new_source_revision_sha)
        data["test_bundle"] = self.f["gate_kwargs"]["test_bundle"]
        with self.assertRaises(Denied):
            self.o.revalidate_rework_with_gate("build", **data)
        self.assertNotEqual(self.o.task_state("build")["acceptance_state"], "approved")
        self.assertFalse(self.o.schedule_ready())

    def test_n05_skipped_regression(self):
        self.setup_project()
        self.begin_repair()
        data = prepare_rework_submission(self.f, new_source_rev_sha=self.req.new_source_revision_sha,
                                         executed_suites=())
        data["executed_suites"] = self.req.required_regression_suites
        with self.assertRaises(Denied):
            self.o.revalidate_rework_with_gate("build", **data)
        self.assertFalse(self.o.schedule_ready())

    def test_n05_direct_gate_cannot_skip_revalidation(self):
        self.setup_project()
        self.begin_repair()
        data = prepare_rework_submission(self.f, new_source_rev_sha=self.req.new_source_revision_sha,
                                         executed_tests=())
        data.pop("executed_tests")
        data.pop("executed_suites")
        with self.assertRaises(Denied):
            self.o.accept_task_with_gate("build", **data)
        self.assertFalse(self.o.schedule_ready())

    def test_n05_no_rework_without_failure(self):
        self.setup_project()
        with self.assertRaises(Denied):
            self.o.request_rework(self.req)

    def test_n05_no_parallel_rework_for_one_failure(self):
        self.setup_project()
        self.failure()
        self.o.request_rework(self.req)
        with self.assertRaises(Denied):
            self.o.request_rework(replace(self.req, old_source_revision_sha="b"*64,
                                          new_source_revision_sha="c"*64))
        self.assertEqual(self.o.rework_status("build")["rework_attempts_used"], 1)

    def test_n05_previous_receipts_are_preserved(self):
        self.setup_project()
        def receipts():
            return set(self.o.coord.db.execute(
                "SELECT receipt_key,expected_sha256 FROM p5_host_trusted_receipts"
            ))
        before = receipts()
        self.begin_repair()
        prepare_rework_submission(self.f, new_source_rev_sha=self.req.new_source_revision_sha)
        self.assertTrue(before <= receipts())

    def test_n06_reservation(self):
        self.setup_project(reserved_turns_for_review_and_regression=9)
        self.failure()
        self.assert_stopped("EXHAUSTED")

    def test_n06_late_freeze(self):
        with tempfile.TemporaryDirectory() as root:
            with make_valid_gate_fixture(Path(root))["orch"] as orch:
                with self.assertRaises(Denied):
                    orch.freeze_rework_budget(ReworkBudgetSpec(2, 4, 300, 1, 2, 1))

    def test_n07_unknown_after_restart(self):
        self.setup_project()
        with self.o._tx():
            self.o.coord.db.execute("UPDATE coord_tasks SET phase='unknown' WHERE message_id=?",
                                    (self.o.task_state("build")["active_coord_msg_id"],))
        self.restart()
        self.failure()
        self.assert_stopped("BLOCKED")

    def test_n07_no_budget_reset(self):
        self.setup_project()
        self.begin_repair()
        before = self.o.rework_status("build")
        self.restart()
        with self.assertRaises(Denied):
            self.o.freeze_rework_budget(replace(self.f["rework_spec"], max_rework_attempts=99))
        self.assertEqual(self.o.rework_status("build"), before)

    def test_n07_handoff_keeps_counters(self):
        self.setup_project()
        before = self.o.rework_status("build")
        author, peer = "codex-author", "codex-peer"
        self.o.handoff_task(
            "build", from_worker=Principal(self.f["project"], author),
            from_session=self.f["sessions"][author], to_worker=Principal(self.f["project"], peer),
            to_session=self.f["sessions"][peer], prior_exited_verified=True,
            prior_exit_evidence="test terminal", artifact_ids=["art_mod_a"], requeue=False,
        )
        self.restart()
        self.assertEqual(self.o.task_state("build")["active_worker"], peer)
        self.assertEqual(self.o.rework_status("build"), before)

    def test_n05_cannot_reduce_frozen_tests(self):
        self.setup_project()
        self.failure()
        for req in (replace(self.req, required_affected_tests=("other",)),
                    replace(self.req, required_regression_suites=())):
            with self.assertRaises(Denied):
                self.o.request_rework(req)
        self.assertEqual(self.o.rework_status("build")["rework_attempts_used"], 0)

    def test_n02_expired_queue_cannot_dispatch(self):
        self.setup_project()
        self.begin_repair()
        worker = self.o.task_state("build")["active_worker"]
        lane, = self.o.make_lanes({worker: None}, self.fail)
        self.assertTrue(lane.ready())
        deadline = self.o.coord.db.execute(
            "SELECT frozen_deadline_ns FROM p5_rework_budget_freeze"
        ).fetchone()[0]
        before = self.snapshot()
        with patch("time.time_ns", return_value=deadline):
            self.assertFalse(lane.ready())
        self.assertEqual(self.snapshot(), before)

    def test_n01_exhausted_cannot_approve_original(self):
        self.setup_project(max_rework_attempts=0)
        self.failure()
        with self.assertRaises(Denied):
            self.o.accept_task_with_gate("build", **self.f["gate_kwargs"])
        self.assert_stopped("EXHAUSTED")

    def test_n03_pending_is_not_a_failed_execution(self):
        self.setup_project()
        self.begin_repair()
        before = self.o.rework_status("build")
        with self.assertRaises(Denied):
            self.failure()
        self.assertEqual(self.o.rework_status("build"), before)

    def test_n01_terminal_failure_cannot_change_state(self):
        self.setup_project(max_rework_attempts=0)
        self.failure()
        try:
            self.failure()
        except Denied:
            pass
        self.assert_stopped("EXHAUSTED")
