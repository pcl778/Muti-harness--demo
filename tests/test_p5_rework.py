"""P5-2 (A12) bounded rework positive tests and reusable fixture factory."""
from __future__ import annotations

from contextlib import closing
from dataclasses import replace
import hashlib
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
import uuid

from multi_harness.admission import Denied
from multi_harness.message_store import Principal
from multi_harness.scheduling.acceptance_gate import (
    CriterionResult,
    ReviewAttestation,
    TestEvidenceBundle,
)
from multi_harness.scheduling.orchestrator import TeamOrchestrator, goal_fingerprint
from multi_harness.scheduling.rework_controller import (
    ReworkBudgetSpec,
    ReworkRequest,
)
from tests.test_p5_acceptance_gate import make_valid_gate_fixture


def _write_json(path: Path, payload: dict) -> str:
    path.parent.mkdir(parents=True, exist_ok=True)
    raw = (json.dumps(payload, sort_keys=True, ensure_ascii=False, indent=2) + "\n").encode("utf-8")
    path.write_bytes(raw)
    return hashlib.sha256(raw).hexdigest()


def make_rework_fixture(
    root: Path,
    *,
    max_rework_attempts: int = 2,
    max_dispatch_rounds: int = 4,
    max_turns: int = 10,
    reserved_turns_for_review_and_regression: int = 1,
) -> dict:
    """Build an isolated A12 rework fixture freezing rework budget prior to first dispatch."""
    spec = ReworkBudgetSpec(
        max_rework_attempts=max_rework_attempts,
        max_dispatch_rounds=max_dispatch_rounds,
        max_elapsed_seconds=300,
        max_parallel_sessions=2,
        max_peer_messages=4,
        max_delegates=2,
        reserved_turns_for_review_and_regression=reserved_turns_for_review_and_regression,
    )
    orig_init = TeamOrchestrator.__init__
    orig_install = TeamOrchestrator.install_goal

    def _init_with_rework_plan(self_orch: TeamOrchestrator, db_path, *, plan, approval, registry, observe_profile):
        new_tasks = tuple(
            replace(t, max_attempts=1 + max_rework_attempts) if t.task_id == "build" and t.max_attempts == 1 else t
            for t in plan.tasks
        )
        new_budget = (
            replace(plan.budget, max_turns=max_turns)
            if max_turns != plan.budget.max_turns
            else plan.budget
        )
        new_plan = replace(plan, budget=new_budget, tasks=new_tasks)
        new_approval = goal_fingerprint(new_plan)
        orig_init(self_orch, db_path, plan=new_plan, approval=new_approval, registry=registry, observe_profile=observe_profile)

    def _install_and_freeze(self_orch: TeamOrchestrator, workspace_root: Path, host_session):
        orig_install(self_orch, workspace_root, host_session)
        self_orch.freeze_rework_budget(
            spec,
            frozen_by_host=self_orch.plan.host_worker,
            required_tests_by_task={"build": (("tests/test_mod_a.py",), ("tests/test_p5_acceptance_gate.py",))},
        )

    with patch.object(TeamOrchestrator, "__init__", _init_with_rework_plan), patch.object(
        TeamOrchestrator, "install_goal", _install_and_freeze
    ):
        fix = make_valid_gate_fixture(root)

    fix["plan"] = fix["orch"].plan
    fix["approval"] = fix["orch"].approval
    fix["rework_spec"] = spec
    return fix


def prepare_rework_submission(
    fix: dict,
    *,
    new_source_rev_sha: str,
    new_content: str = "def add(a, b):\n    return int(a) + int(b)\n",
    executed_tests: tuple[str, ...] = ("tests/test_mod_a.py",),
    executed_suites: tuple[str, ...] = ("tests/test_p5_acceptance_gate.py",),
    exit_code: int = 0,
    passed_count: int = 4,
    failed_count: int = 0,
) -> dict:
    """Simulate completed rework execution on new revision + host trusted receipts + independent review."""
    orch: TeamOrchestrator = fix["orch"]
    project = fix["project"]
    workspace: Path = fix["workspace"]
    sessions = fix["sessions"]
    b_state = orch.task_state("build")
    msg_id = b_state["active_coord_msg_id"]
    with orch._tx():
        orch.coord.db.execute(
            "UPDATE coord_tasks SET phase='completed' WHERE project=? AND message_id=?",
            (project, msg_id),
        )
        orch.coord.db.execute(
            "UPDATE messages SET state='acknowledged' WHERE project=? AND message_id=?",
            (project, msg_id),
        )
    orch._sync_from_coord()

    author_p = Principal(project, "codex-author")
    author_s = sessions["codex-author"]
    reviewer_p = Principal(project, "ag-reviewer")
    reviewer_s = sessions["ag-reviewer"]

    cur_snap = orch.team.sm._row_to_snapshot(orch.team.sm._artifact_row(project, "art_mod_a"))
    snap = orch.team.scoped_write_artifact(
        author_p,
        author_s,
        task_id="build",
        expected_assignment_id=b_state["active_assignment_id"],
        expected_epoch=b_state["active_epoch"],
        project_scope=orch.plan.project_scope,
        task_scope=orch._task_spec("build").task_scope,
        native_scope=orch.observe_profile(None, author_s).scope,
        artifact_id="art_mod_a",
        content=new_content,
        expected_version=cur_snap.version,
        expected_epoch_sm=cur_snap.ownership_epoch,
        required_tool="write_artifact",
        summary=f"rework revision {new_source_rev_sha[:8]}",
    )
    rev_rec = orch.team.record_independent_review(
        reviewer_p,
        reviewer_s,
        task_id="build",
        artifact_id="art_mod_a",
        expected_version=snap.version,
        verdict="approved",
        summary="reworked revision independent review passed",
    )

    base_kw = fix["gate_kwargs"]
    contract_version = base_kw["contract_version"]
    config_sha = base_kw["config_sha256"]
    test_plan_sha = base_kw["test_bundle"].test_plan_sha256
    submission_id = f"sub-rwk-{uuid.uuid4().hex[:8]}"
    test_run_id = f"trun-rwk-{uuid.uuid4().hex[:8]}"
    test_cmd = "python3 -m unittest tests/test_mod_a.py tests/test_p5_acceptance_gate.py"

    test_report_rel = "reports/test_report.json"
    test_report_sha = _write_json(
        workspace / test_report_rel,
        {
            "test_run_id": test_run_id,
            "test_plan_sha256": test_plan_sha,
            "command": test_cmd,
            "exit_code": exit_code,
            "passed_count": passed_count,
            "failed_count": failed_count,
            "source_revision_sha": new_source_rev_sha,
            "config_sha256": config_sha,
            "executed_tests": list(executed_tests),
            "executed_suites": list(executed_suites),
        },
    )

    review_report_rel = "reports/review_report.json"
    review_report_sha = _write_json(
        workspace / review_report_rel,
        {
            "review_id": rev_rec.review_id,
            "artifact_id": "art_mod_a",
            "artifact_version": snap.version,
            "reviewed_artifact_sha256": snap.content_sha256,
            "reviewed_source_revision": new_source_rev_sha,
            "reviewer_worker": "ag-reviewer",
            "reviewer_harness": reviewer_s.harness,
            "reviewer_native_session": reviewer_s.native_id,
            "verdict": "approved",
        },
    )

    crit_ev_rel = "reports/crit_1.txt"
    crit_bytes = f"functional check ok {new_source_rev_sha[:8]}\n".encode("utf-8")
    (workspace / crit_ev_rel).write_bytes(crit_bytes)
    crit_ev_sha = hashlib.sha256(crit_bytes).hexdigest()

    criteria_specs_sha = orch.coord.db.execute(
        "SELECT criteria_specs_sha256 FROM p5_gate_requirements WHERE project=? AND task_id='build'",
        (project,),
    ).fetchone()[0]
    common_binding = {
        "contract_version": contract_version,
        "criteria_specs_sha256": criteria_specs_sha,
        "require_independent_review": True,
        "submission_id": submission_id,
        "artifact_id": "art_mod_a",
        "artifact_version": snap.version,
        "artifact_sha256": snap.content_sha256,
    }
    orch.record_trusted_gate_receipt(
        "build",
        receipt_kind="test_run",
        receipt_key=test_run_id,
        expected_sha256=test_report_sha,
        detail={
            **common_binding,
            "command": test_cmd,
            "report_rel_path": test_report_rel,
            "test_plan_sha256": test_plan_sha,
            "source_revision_sha": new_source_rev_sha,
            "config_sha256": config_sha,
        },
    )
    orch.record_trusted_gate_receipt(
        "build",
        receipt_kind="criterion_evidence",
        receipt_key="C-FUNC",
        expected_sha256=crit_ev_sha,
        detail={**common_binding, "evidence_ref": crit_ev_rel},
    )
    orch.record_trusted_gate_receipt(
        "build",
        receipt_kind="criterion_evidence",
        receipt_key="C-TEST",
        expected_sha256=test_report_sha,
        detail={**common_binding, "evidence_ref": test_report_rel},
    )
    orch.record_trusted_gate_receipt(
        "build",
        receipt_kind="review_report",
        receipt_key=rev_rec.review_id,
        expected_sha256=review_report_sha,
        detail={
            **common_binding,
            "report_rel_path": review_report_rel,
            "reviewed_artifact_sha256": snap.content_sha256,
            "reviewed_source_revision": new_source_rev_sha,
        },
    )

    return {
        "submission_id": submission_id,
        "contract_version": contract_version,
        "source_revision_sha": new_source_rev_sha,
        "config_sha256": config_sha,
        "criteria_results": (
            CriterionResult("C-FUNC", "passed", crit_ev_rel, crit_ev_sha),
            CriterionResult("C-TEST", "passed", test_report_rel, test_report_sha),
        ),
        "test_bundle": TestEvidenceBundle(
            test_run_id=test_run_id,
            test_plan_sha256=test_plan_sha,
            command=test_cmd,
            exit_code=exit_code,
            report_rel_path=test_report_rel,
            report_sha256=test_report_sha,
            source_revision_sha=new_source_rev_sha,
            config_sha256=config_sha,
            passed_count=passed_count,
            failed_count=failed_count,
        ),
        "review_attestation": ReviewAttestation(
            review_id=rev_rec.review_id,
            reviewer_worker="ag-reviewer",
            reviewer_harness=reviewer_s.harness,
            reviewer_native_session=reviewer_s.native_id,
            review_report_rel_path=review_report_rel,
            review_report_sha256=review_report_sha,
            reviewed_artifact_sha256=snap.content_sha256,
            reviewed_source_revision=new_source_rev_sha,
            verdict="approved",
        ),
        "artifact_id": "art_mod_a",
        "executed_tests": executed_tests,
        "executed_suites": executed_suites,
        "evidence_refs": (crit_ev_rel, test_report_rel, review_report_rel),
    }


class P5ReworkTests(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.fix = make_rework_fixture(Path(self._tmp.name))
        self.addCleanup(self.fix["orch"].close)

    def test_a12_p01_p02_bounded_rework_reruns_affected_tests_and_passes(self):
        orch: TeamOrchestrator = self.fix["orch"]
        old_sha = self.fix["gate_kwargs"]["source_revision_sha"]
        new_sha = hashlib.sha256(b"src-rev-2-fixed").hexdigest()

        # 1. Initial failure transitions task to REWORK_PENDING.
        st1 = orch.record_rework_failure("build", reason="initial unit test failed", gate_id="gate-init")
        self.assertEqual(st1["rework_state"], "REWORK_PENDING")
        self.assertEqual(st1["consecutive_failures"], 1)

        # 2. Request bounded rework with affected test + regression bindings.
        rwk = orch.request_rework(
            ReworkRequest(
                task_id="build",
                reason="fix integer addition edge case",
                responsible_worker="codex-author",
                modified_files=("mod_a.py",),
                old_source_revision_sha=old_sha,
                new_source_revision_sha=new_sha,
                required_affected_tests=("tests/test_mod_a.py",),
                required_regression_suites=("tests/test_p5_acceptance_gate.py",),
                old_gate_id="gate-init",
            )
        )
        self.assertEqual(rwk.attempt_no, 1)

        # 3. Scheduler dispatches rework round build__a2 (attempt_index=2, no double increment).
        dispatched = orch.schedule_ready()
        self.assertEqual(list(dispatched), ["build"])
        b_state = orch.task_state("build")
        self.assertEqual(b_state["active_coord_msg_id"], "build__a2")
        self.assertEqual(b_state["attempt_index"], 2)
        self.assertEqual(orch.rework_status("build")["rework_state"], "REWORK_RUNNING")
        self.assertEqual(orch.rework_status("build")["dispatch_rounds_used"], 2)

        # 4. Complete rework on new revision and revalidate via A11 AcceptanceGate.
        rwk_kwargs = prepare_rework_submission(self.fix, new_source_rev_sha=new_sha)
        accepted, gate_rec = orch.revalidate_rework_with_gate("build", **rwk_kwargs)
        self.assertEqual(accepted["acceptance_state"], "approved")
        self.assertEqual(gate_rec.decision, "ACCEPTED")
        self.assertEqual(orch.rework_status("build")["rework_state"], "ACCEPTED")
        rwk_gate = orch.coord.db.execute(
            "SELECT outcome, revalidation_gate_id FROM p5_rework_ledger WHERE rework_id=?",
            (rwk.rework_id,),
        ).fetchone()
        self.assertEqual((rwk_gate["outcome"], rwk_gate["revalidation_gate_id"]), ("PASSED", gate_rec.gate_id))

        # 5. Downstream task 'consume' can now be scheduled.
        self.assertEqual(list(orch.schedule_ready()), ["consume"])

    def test_initial_gate_approval_syncs_accepted_and_blocks_failure_or_substitute(self):
        with tempfile.TemporaryDirectory() as tmp3:
            fix3 = make_rework_fixture(Path(tmp3))
            orch3: TeamOrchestrator = fix3["orch"]
            try:
                with self.assertRaisesRegex(Denied, "must use record_rework_failure"):
                    orch3.substitute_local_approach("build", failure_reason="bypass")
                accepted, _ = orch3.accept_task_with_gate("build", **fix3["gate_kwargs"])
                self.assertEqual(accepted["acceptance_state"], "approved")
                self.assertEqual(orch3.rework_status("build")["rework_state"], "ACCEPTED")
                with self.assertRaises(Denied):
                    orch3.record_rework_failure("build", reason="post-approval failure")
                self.assertEqual(orch3.rework_status("build")["rework_state"], "ACCEPTED")
                with self.assertRaisesRegex(Denied, "terminal state ACCEPTED"):
                    from multi_harness.scheduling.rework_controller import ReworkController

                    ReworkController.cancel_task(orch3, "build", reason="cannot cancel accepted")
            finally:
                orch3.close()

    def test_r4_revalidation_handoff_requeue_and_cancel_guards(self):
        with tempfile.TemporaryDirectory() as tmp4:
            fix4 = make_rework_fixture(Path(tmp4))
            orch4: TeamOrchestrator = fix4["orch"]
            try:
                orch4.record_rework_failure("build", reason="bad")
                with self.assertRaisesRegex(Denied, "active rework attempt"):
                    orch4.revalidate_rework_with_gate("build", **fix4["gate_kwargs"], executed_tests=())
                with self.assertRaisesRegex(Denied, "handoff\\(requeue=True\\) forbidden"):
                    orch4.handoff_task(
                        "build",
                        from_worker=Principal(fix4["project"], "codex-author"),
                        from_session=fix4["sessions"]["codex-author"],
                        to_worker=Principal(fix4["project"], "codex-peer"),
                        to_session=fix4["sessions"]["codex-peer"],
                        prior_exited_verified=True,
                        prior_exit_evidence="term",
                        artifact_ids=["art_mod_a"],
                        requeue=True,
                    )
                self.assertEqual(orch4.rework_status("build")["rework_state"], "REWORK_PENDING")
                self.assertEqual(orch4.rework_status("build")["rework_attempts_used"], 0)
            finally:
                orch4.close()

    def test_a12_p03_exhaustion_stops_cleanly_and_persists_across_restart(self):
        with tempfile.TemporaryDirectory() as tmp2:
            fix2 = make_rework_fixture(Path(tmp2), max_rework_attempts=1, max_dispatch_rounds=2)
            orch2: TeamOrchestrator = fix2["orch"]
            try:
                old_sha = fix2["gate_kwargs"]["source_revision_sha"]
                new_sha = hashlib.sha256(b"src-rev-2-still-bad").hexdigest()
                orch2.record_rework_failure("build", reason="attempt 1 failed")
                orch2.request_rework(
                    ReworkRequest(
                        task_id="build",
                        reason="attempt 1 rework",
                        responsible_worker="codex-author",
                        modified_files=("mod_a.py",),
                        old_source_revision_sha=old_sha,
                        new_source_revision_sha=new_sha,
                        required_affected_tests=("tests/test_mod_a.py",),
                        required_regression_suites=("tests/test_p5_acceptance_gate.py",),
                    )
                )
                self.assertEqual(list(orch2.schedule_ready()), ["build"])
                bad_rwk = prepare_rework_submission(
                    fix2, new_source_rev_sha=new_sha, exit_code=1, failed_count=1
                )
                with self.assertRaises(Denied):
                    orch2.revalidate_rework_with_gate("build", **bad_rwk)
                st_ex = orch2.rework_status("build")
                self.assertEqual(st_ex["rework_state"], "EXHAUSTED")
                self.assertEqual(orch2.task_state("build")["dispatch_state"], "frozen")
                self.assertEqual(list(orch2.schedule_ready()), [])

                # Restart orchestrator: counts and EXHAUSTED state persist and budget cannot be reset.
                orch2.close()
                with closing(
                    TeamOrchestrator.restore(
                        fix2["db_path"],
                        project=fix2["project"],
                        approval=fix2["approval"],
                        registry=fix2["registry"],
                        observe_profile=fix2["observe_fn"],
                    )
                ) as restored:
                    fix2["orch"] = restored
                    self.assertEqual(restored.rework_status("build")["rework_state"], "EXHAUSTED")
                    self.assertEqual(restored.rework_status("build")["rework_attempts_used"], 1)
                    self.assertEqual(list(restored.schedule_ready()), [])
                    with self.assertRaisesRegex(Denied, "already frozen"):
                        restored.freeze_rework_budget(
                            ReworkBudgetSpec(5, 10, 600, 2, 4, 2, 1),
                            frozen_by_host=restored.plan.host_worker,
                        )
            finally:
                fix2["orch"].close()


if __name__ == "__main__":
    unittest.main()
