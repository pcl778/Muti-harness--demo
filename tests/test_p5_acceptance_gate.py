"""P5-1 (A11) deterministic acceptance gate positive tests and reusable fixture factory."""
from __future__ import annotations

from contextlib import closing
from dataclasses import replace
import hashlib
import json
from pathlib import Path
import tempfile
import time
import unittest
import uuid

from multi_harness.adapter import Outcome, Receipt, SessionRef
from multi_harness.admission import Denied
from multi_harness.message_store import Principal
from multi_harness.permission_boundary import NativePermissionProfile, PermissionScope
from multi_harness.registry import AdapterRegistry, Scope
from multi_harness.scheduling.acceptance_gate import (
    CriterionResult,
    CriterionSpec,
    ReviewAttestation,
    TestEvidenceBundle,
)
from multi_harness.scheduling.orchestrator import (
    BudgetPolicy,
    GoalPlan,
    LocalApproach,
    TaskSpec,
    TeamOrchestrator,
    goal_fingerprint,
)
from multi_harness.session_guard import SessionGuard
from multi_harness.team_workspace import RoleSpec


class _MockAdapter:
    def __init__(self):
        self.calls = []

    def send(self, session, prompt, *, request_id=None):
        rid = request_id or uuid.uuid4().hex
        self.calls.append((session, rid))
        return Receipt(rid, Outcome.ACCEPTED, "turn-" + rid)


def _write_json_file(path: Path, payload: dict) -> str:
    path.parent.mkdir(parents=True, exist_ok=True)
    raw = (json.dumps(payload, sort_keys=True, ensure_ascii=False, indent=2) + "\n").encode("utf-8")
    path.write_bytes(raw)
    return hashlib.sha256(raw).hexdigest()


def make_valid_gate_fixture(root: Path) -> dict:
    """Create an isolated, fully valid A11 gate fixture with completed build task, artifact, review, and downstream task."""
    root = Path(root).resolve()
    workspace = root / "workspace"
    workspace.mkdir(parents=True, exist_ok=True)
    db_path = root / "p5_a11.sqlite"
    project = "p5-a11-proj"
    tools = frozenset(
        {"get_message", "list_workers", "send_message", "claim_artifact", "write_artifact", "read_artifact"}
    )
    paths = frozenset({"mod_a.py", "reports/test_report.json", "reports/review_report.json", "reports/crit_1.txt"})
    project_scope = PermissionScope(project, tools, paths, True)
    deadline = time.time_ns() + 600 * 10**9

    adapter = _MockAdapter()
    registry = AdapterRegistry()
    profiles = {}
    guards = {}
    host_session = SessionRef("operator", "local", project, f"host-{uuid.uuid4().hex}")
    sessions = {
        "codex-author": SessionRef("codex", "local", project, f"codex-sess-{uuid.uuid4().hex}"),
        "ag-reviewer": SessionRef("antigravity", "local", project, f"ag-sess-{uuid.uuid4().hex}"),
        "codex-peer": SessionRef("codex", "local", project, f"codex-peer-{uuid.uuid4().hex}"),
    }
    installed = set()
    for w, s in sessions.items():
        sk = Scope.of(s)
        if sk not in installed:
            registry.install(sk, adapter)
            installed.add(sk)
        registry.bind(s)
        g = SessionGuard(adapter, s)
        g.activate(native_idle=True, history_reconciled=True)
        guards[w] = g
        profiles[s] = NativePermissionProfile(
            harness=s.harness,
            session=s,
            version="v1",
            config_sha256="a" * 64,
            proof_sha256="b" * 64,
            expires_ns=deadline,
            scope=project_scope,
            enforced_limits=frozenset(),
            capabilities=(),
            unmanaged_boundaries=("test",),
        )

    roles = (
        RoleSpec(project, "builder", "implement module", tools, frozenset({"mod_a.py"}), True, True),
        RoleSpec(project, "consumer", "consume verified module", tools, frozenset({"mod_a.py"}), False, False),
    )
    tasks = (
        TaskSpec(
            task_id="build",
            role_id="builder",
            objective="implement mod_a",
            task_scope=PermissionScope(project, tools, frozenset({"mod_a.py"}), True, role="builder", task_id="build"),
            required_limits=frozenset(),
            required_tools=frozenset({"claim_artifact", "write_artifact"}),
            dependencies=(),
            require_independent_review=True,
            expected_artifact_id="art_mod_a",
            approaches=(LocalApproach("a1", "impl", "write mod_a"),),
            preferred_worker="codex-author",
        ),
        TaskSpec(
            task_id="consume",
            role_id="consumer",
            objective="consume mod_a",
            task_scope=PermissionScope(project, tools, frozenset({"mod_a.py"}), False, role="consumer", task_id="consume"),
            required_limits=frozenset(),
            required_tools=frozenset({"read_artifact"}),
            dependencies=("build",),
            require_independent_review=False,
            expected_artifact_id=None,
            approaches=(LocalApproach("c1", "consume", "read mod_a"),),
            preferred_worker="ag-reviewer",
        ),
    )
    plan = GoalPlan(
        project=project,
        host_worker="host",
        goal_summary="A11 gate verification",
        project_scope=project_scope,
        budget=BudgetPolicy(2, 10, 4, 2, 2, 1, deadline),
        roles=roles,
        tasks=tasks,
    )
    approval = goal_fingerprint(plan)
    observe_fn = lambda _ad, sess: profiles[sess]
    orch = TeamOrchestrator(db_path, plan=plan, approval=approval, registry=registry, observe_profile=observe_fn)
    orch.install_goal(workspace, host_session)
    for w, s in sessions.items():
        orch.register_member(Principal(project, w), s, peers=tuple(k for k in sessions if k != w))

    # Schedule and simulate completed execution on build task by codex-author.
    orch.schedule_ready()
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

    # Claim and write managed artifact via TeamWorkspace scoped path.
    orch.team.scoped_claim_artifact(
        author_p,
        author_s,
        task_id="build",
        expected_assignment_id=b_state["active_assignment_id"],
        expected_epoch=b_state["active_epoch"],
        project_scope=project_scope,
        task_scope=tasks[0].task_scope,
        native_scope=profiles[author_s].scope,
        artifact_id="art_mod_a",
        rel_path="mod_a.py",
        required_tool="claim_artifact",
        summary="claim mod_a",
    )
    snap = orch.team.scoped_write_artifact(
        author_p,
        author_s,
        task_id="build",
        expected_assignment_id=b_state["active_assignment_id"],
        expected_epoch=b_state["active_epoch"],
        project_scope=project_scope,
        task_scope=tasks[0].task_scope,
        native_scope=profiles[author_s].scope,
        artifact_id="art_mod_a",
        content="def add(a, b):\n    return a + b\n",
        expected_version=0,
        expected_epoch_sm=1,
        required_tool="write_artifact",
        summary="v1 implementation",
    )

    rev_rec = orch.team.record_independent_review(
        reviewer_p,
        reviewer_s,
        task_id="build",
        artifact_id="art_mod_a",
        expected_version=snap.version,
        verdict="approved",
        summary="independent review passed",
    )

    contract_version = "1.1"
    source_rev_sha = hashlib.sha256(b"src-rev-1").hexdigest()
    config_sha = hashlib.sha256(b"cfg-v1").hexdigest()
    test_plan_sha = hashlib.sha256(b"test-plan-v1").hexdigest()
    criteria_specs = (
        CriterionSpec("C-FUNC", "add() returns sum of two numbers", required=True),
        CriterionSpec("C-TEST", "unit tests execute and pass", required=True),
    )

    orch.freeze_gate_requirements(
        "build",
        contract_version=contract_version,
        expected_source_revision_sha=source_rev_sha,
        expected_config_sha256=config_sha,
        test_plan_sha256=test_plan_sha,
        criteria_specs=criteria_specs,
        require_independent_review=True,
        frozen_by_host="host",
    )

    test_report_rel = "reports/test_report.json"
    test_report_path = workspace / test_report_rel
    test_run_id = f"trun-{uuid.uuid4().hex[:8]}"
    test_cmd = "python3 -m unittest tests/test_mod_a.py"
    test_report_sha = _write_json_file(
        test_report_path,
        {
            "test_run_id": test_run_id,
            "test_plan_sha256": test_plan_sha,
            "command": test_cmd,
            "exit_code": 0,
            "passed_count": 3,
            "failed_count": 0,
            "source_revision_sha": source_rev_sha,
            "config_sha256": config_sha,
        },
    )

    review_report_rel = "reports/review_report.json"
    review_report_path = workspace / review_report_rel
    review_report_sha = _write_json_file(
        review_report_path,
        {
            "review_id": rev_rec.review_id,
            "artifact_id": "art_mod_a",
            "artifact_version": snap.version,
            "reviewed_artifact_sha256": snap.content_sha256,
            "reviewed_source_revision": source_rev_sha,
            "reviewer_worker": "ag-reviewer",
            "reviewer_harness": reviewer_s.harness,
            "reviewer_native_session": reviewer_s.native_id,
            "verdict": "approved",
        },
    )

    crit_ev_rel = "reports/crit_1.txt"
    crit_ev_path = workspace / crit_ev_rel
    crit_ev_path.parent.mkdir(parents=True, exist_ok=True)
    crit_ev_bytes = b"functional check ok\n"
    crit_ev_path.write_bytes(crit_ev_bytes)
    crit_ev_sha = hashlib.sha256(crit_ev_bytes).hexdigest()

    submission_id = f"sub-{uuid.uuid4().hex[:8]}"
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

    # Host records independent trusted receipts prior to task submission.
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
            "source_revision_sha": source_rev_sha,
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
            "reviewed_source_revision": source_rev_sha,
        },
    )

    gate_kwargs = {
        "submission_id": submission_id,
        "contract_version": contract_version,
        "source_revision_sha": source_rev_sha,
        "config_sha256": config_sha,
        "criteria_results": (
            CriterionResult("C-FUNC", "passed", crit_ev_rel, crit_ev_sha),
            CriterionResult("C-TEST", "passed", test_report_rel, test_report_sha),
        ),
        "test_bundle": TestEvidenceBundle(
            test_run_id=test_run_id,
            test_plan_sha256=test_plan_sha,
            command=test_cmd,
            exit_code=0,
            report_rel_path=test_report_rel,
            report_sha256=test_report_sha,
            source_revision_sha=source_rev_sha,
            config_sha256=config_sha,
            passed_count=3,
            failed_count=0,
        ),
        "review_attestation": ReviewAttestation(
            review_id=rev_rec.review_id,
            reviewer_worker="ag-reviewer",
            reviewer_harness=reviewer_s.harness,
            reviewer_native_session=reviewer_s.native_id,
            review_report_rel_path=review_report_rel,
            review_report_sha256=review_report_sha,
            reviewed_artifact_sha256=snap.content_sha256,
            reviewed_source_revision=source_rev_sha,
            verdict="approved",
        ),
        "artifact_id": "art_mod_a",
        "evidence_refs": (crit_ev_rel, test_report_rel, review_report_rel),
    }

    return {
        "root": root,
        "workspace": workspace,
        "db_path": db_path,
        "project": project,
        "plan": plan,
        "approval": approval,
        "registry": registry,
        "observe_fn": observe_fn,
        "orch": orch,
        "sessions": sessions,
        "task_id": "build",
        "downstream_task_id": "consume",
        "artifact_id": "art_mod_a",
        "artifact_path": workspace / "mod_a.py",
        "snapshot": snap,
        "review_record": rev_rec,
        "test_report_path": test_report_path,
        "review_report_path": review_report_path,
        "crit_evidence_path": crit_ev_path,
        "gate_kwargs": gate_kwargs,
    }


class P5AcceptanceGateTests(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.fix = make_valid_gate_fixture(Path(self._tmp.name))
        self.addCleanup(self.fix["orch"].close)

    def test_a11_p01_valid_gate_passes_and_unlocks_downstream(self):
        orch = self.fix["orch"]
        self.assertEqual(list(orch.schedule_ready()), [])
        accepted, gate_rec = orch.accept_task_with_gate("build", **self.fix["gate_kwargs"])
        self.assertEqual(accepted["acceptance_state"], "approved")
        self.assertEqual(gate_rec.decision, "ACCEPTED")
        self.assertEqual(accepted["accepted_sha256"], self.fix["snapshot"].content_sha256)

        dispatched = orch.schedule_ready()
        self.assertEqual(list(dispatched), ["consume"])

    def test_direct_accept_task_bypass_forbidden_even_after_restart(self):
        orch = self.fix["orch"]
        with self.assertRaisesRegex(Denied, "direct accept_task bypass forbidden"):
            orch.accept_task("build", test_evidence_sha256="c" * 64)
        self.assertEqual(orch.task_state("build")["acceptance_state"], "not_run")

        orch.close()
        with closing(
            TeamOrchestrator.restore(
                self.fix["db_path"],
                project=self.fix["project"],
                approval=self.fix["approval"],
                registry=self.fix["registry"],
                observe_profile=self.fix["observe_fn"],
            )
        ) as restored:
            self.fix["orch"] = restored
            with self.assertRaisesRegex(Denied, "direct accept_task bypass forbidden"):
                restored.accept_task("build", test_evidence_sha256="c" * 64)
            self.assertEqual(restored.task_state("build")["acceptance_state"], "not_run")

    def test_atomic_approval_and_gate_commit_rollback_on_internal_denied(self):
        from unittest.mock import patch
        from multi_harness.scheduling.acceptance_gate import AcceptanceGate

        orch = self.fix["orch"]
        rec = AcceptanceGate.evaluate_and_record(orch, task_id="build", **self.fix["gate_kwargs"])
        self.assertEqual(rec.decision, "ACCEPTED")
        self.assertEqual(
            orch.coord.db.execute(
                "SELECT count(*) FROM p5_gate_evaluations WHERE project=? AND task_id='build' AND decision='ACCEPTED'",
                (self.fix["project"],),
            ).fetchone()[0],
            0,
        )
        self.assertEqual(orch.task_state("build")["acceptance_state"], "not_run")

        with patch.object(orch, "_accept_task_internal", side_effect=Denied("simulated internal failure")):
            with self.assertRaisesRegex(Denied, "simulated internal failure"):
                orch.accept_task_with_gate("build", **self.fix["gate_kwargs"])
        self.assertEqual(orch.task_state("build")["acceptance_state"], "not_run")
        self.assertEqual(
            orch.coord.db.execute(
                "SELECT count(*) FROM p5_gate_evaluations WHERE project=? AND task_id='build' AND decision='ACCEPTED'",
                (self.fix["project"],),
            ).fetchone()[0],
            0,
        )

    def test_frozen_requirements_immutable_against_version_criteria_and_review_changes(self):
        orch = self.fix["orch"]
        base_kwargs = self.fix["gate_kwargs"]
        orig_specs = (
            CriterionSpec("C-FUNC", "add() returns sum of two numbers", required=True),
            CriterionSpec("C-TEST", "unit tests execute and pass", required=True),
        )
        # Idempotent re-freeze with identical values is allowed.
        orch.freeze_gate_requirements(
            "build",
            contract_version=base_kwargs["contract_version"],
            expected_source_revision_sha=base_kwargs["source_revision_sha"],
            expected_config_sha256=base_kwargs["config_sha256"],
            test_plan_sha256=base_kwargs["test_bundle"].test_plan_sha256,
            criteria_specs=orig_specs,
            require_independent_review=True,
        )
        # Changing contract_version, require_independent_review, or criteria_specs must all be rejected.
        for patch_args in (
            {"contract_version": "contract-changed"},
            {"require_independent_review": False},
            {"criteria_specs": (CriterionSpec("C-FUNC", "multiply() returns product", required=True), orig_specs[1])},
            {"criteria_specs": (CriterionSpec("NEW", "Additional mandatory check", required=True),)},
        ):
            params = {
                "contract_version": base_kwargs["contract_version"],
                "expected_source_revision_sha": base_kwargs["source_revision_sha"],
                "expected_config_sha256": base_kwargs["config_sha256"],
                "test_plan_sha256": base_kwargs["test_bundle"].test_plan_sha256,
                "criteria_specs": orig_specs,
                "require_independent_review": True,
                **patch_args,
            }
            with self.assertRaisesRegex(Denied, "frozen gate requirements are immutable|A11 requires independent review"):
                orch.freeze_gate_requirements("build", **params)

        # Even after valid acceptance, trying to downgrade review requirement is rejected.
        orch.accept_task_with_gate("build", **base_kwargs)
        with self.assertRaisesRegex(Denied, "A11 requires independent review"):
            orch.freeze_gate_requirements(
                "build",
                contract_version=base_kwargs["contract_version"],
                expected_source_revision_sha=base_kwargs["source_revision_sha"],
                expected_config_sha256=base_kwargs["config_sha256"],
                test_plan_sha256=base_kwargs["test_bundle"].test_plan_sha256,
                criteria_specs=orig_specs,
                require_independent_review=False,
            )

        # Initial freeze on a task with require_independent_review=False must also be rejected.
        with self.assertRaisesRegex(Denied, "A11 requires independent review"):
            orch.freeze_gate_requirements(
                "consume",
                contract_version=base_kwargs["contract_version"],
                expected_source_revision_sha=base_kwargs["source_revision_sha"],
                expected_config_sha256=base_kwargs["config_sha256"],
                test_plan_sha256=base_kwargs["test_bundle"].test_plan_sha256,
                criteria_specs=orig_specs,
                require_independent_review=False,
            )

        # Passing an artifact_id different from expected_artifact_id must be rejected.
        with self.assertRaisesRegex(Denied, "artifact_id mismatch"):
            orch.accept_task_with_gate("build", **{**base_kwargs, "artifact_id": "wrong_art"})

    def test_r2_hardening_invariants(self):
        from multi_harness.scheduling.acceptance_gate import AcceptanceGate

        orch = self.fix["orch"]
        with self.assertRaisesRegex(Denied, "commit_in_tx did not approve task"):
            AcceptanceGate.evaluate_and_record(
                orch, task_id="build", commit_in_tx=lambda: None, **self.fix["gate_kwargs"]
            )
        self.assertEqual(
            orch.coord.db.execute(
                "SELECT count(*) FROM p5_gate_evaluations WHERE project=? AND task_id='build' AND decision='ACCEPTED'",
                (self.fix["project"],),
            ).fetchone()[0],
            0,
        )

        with self.assertRaisesRegex(Denied, "only real host_worker"):
            orch.record_trusted_gate_receipt(
                "build",
                receipt_kind="criterion_evidence",
                receipt_key="C-FUNC",
                expected_sha256="f" * 64,
                detail={"evidence_ref": "reports/crit_1.txt"},
                recorded_by_host="codex-author",
            )
        with self.assertRaisesRegex(Denied, "overwrite forbidden"):
            orch.record_trusted_gate_receipt(
                "build",
                receipt_kind="criterion_evidence",
                receipt_key="C-FUNC",
                expected_sha256="f" * 64,
                detail={"evidence_ref": "reports/crit_1.txt"},
            )

        bad_bundle = replace(self.fix["gate_kwargs"]["test_bundle"], command=None)
        with self.assertRaises(Denied):
            orch.accept_task_with_gate("build", **{**self.fix["gate_kwargs"], "test_bundle": bad_bundle})
        bad_rev = replace(self.fix["gate_kwargs"]["review_attestation"], reviewer_native_session=None)
        with self.assertRaises(Denied):
            orch.accept_task_with_gate("build", **{**self.fix["gate_kwargs"], "review_attestation": bad_rev})
        self.assertEqual(
            orch.coord.db.execute(
                "SELECT count(*) FROM p5_gate_evaluations WHERE project=? AND task_id='build' AND decision='REJECTED'",
                (self.fix["project"],),
            ).fetchone()[0],
            2,
        )


if __name__ == "__main__":
    unittest.main()
