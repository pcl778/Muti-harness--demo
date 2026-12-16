from dataclasses import replace
from hashlib import sha256
import json
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
import unittest

from multi_harness.admission import Denied
from multi_harness.scheduling.acceptance_gate import AcceptanceGate, CriterionSpec
from tests.test_p5_acceptance_gate import make_valid_gate_fixture


class A11IndependentTests(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.fix = make_valid_gate_fixture(Path(tmp.name))
        self.orch = self.fix["orch"]
        self.addCleanup(self.orch.close)
        self.db = self.orch.coord.db
        self.args = self.fix["gate_kwargs"].copy()
        self.bundle = self.args["test_bundle"]
        self.review = self.args["review_attestation"]
        self.criteria = self.args["criteria_results"]

    def managed_state(self):
        tables = ("tw_assignments", "tw_delegations", "coord_tasks", "messages",
                  "dispatch_attempts", "sm_artifacts", "sm_revisions", "p4_budget_usage")
        return {table: [tuple(r) for r in self.db.execute(f"SELECT * FROM {table} ORDER BY rowid")]
                for table in tables}

    def reject(self, **changes):
        before = self.managed_state()
        with self.assertRaises(Denied):
            self.orch.accept_task_with_gate("build", **{**self.args, **changes})
        self.assertEqual(self.orch.task_state("build")["acceptance_state"], "not_run")
        self.assertFalse(self.orch.schedule_ready())
        self.assertIsNone(self.orch.task_state("consume")["active_coord_msg_id"])
        self.assertEqual(self.managed_state(), before)
        decision, reason = self.db.execute(
            "SELECT decision, reason FROM p5_gate_evaluations WHERE project=? AND task_id='build' "
            "ORDER BY rowid DESC LIMIT 1", (self.fix["project"],)
        ).fetchone()
        self.assertEqual(decision, "REJECTED")
        self.assertTrue(reason.strip())

    def change_report(self, **changes):
        path = self.fix["test_report_path"]
        report = json.loads(path.read_bytes())
        report.update(changes)
        path.write_text(json.dumps(report), encoding="utf-8")
        digest = sha256(path.read_bytes()).hexdigest()
        self.args["test_bundle"] = replace(self.bundle, report_sha256=digest, **changes)
        self.args["criteria_results"] = tuple(
            replace(c, evidence_sha256=digest) if c.evidence_ref == self.bundle.report_rel_path else c
            for c in self.criteria
        )

    def test_n01_wrong_implementation(self):
        self.fix["artifact_path"].write_text("def add(a, b): return a - b\n")
        self.reject()

    def test_n02_missing_requirement(self):
        self.reject(criteria_results=self.criteria[1:])

    def test_n03_missing_report(self):
        self.fix["test_report_path"].unlink()
        self.reject()

    def test_n03_missing_bundle(self):
        self.reject(test_bundle=None)

    def test_n03_missing_command(self):
        self.reject(test_bundle=replace(self.bundle, command=""))

    def test_n03_null_command(self):
        self.reject(test_bundle=replace(self.bundle, command=None))

    def test_n03_missing_exit_code(self):
        self.reject(test_bundle=replace(self.bundle, exit_code=None))

    def test_n04_stale_source(self):
        self.change_report(source_revision_sha="d" * 64)
        self.reject()

    def test_n05_wrong_config(self):
        self.change_report(config_sha256="d" * 64)
        self.reject()

    def test_n06_wrong_revision(self):
        self.reject(review_attestation=replace(self.review, reviewed_artifact_sha256="d" * 64))

    def test_n07_self_review(self):
        author = self.orch.task_state("build")["active_worker"]
        self.reject(review_attestation=replace(self.review, reviewer_worker=author))

    def test_n08_shared_session(self):
        author = self.fix["sessions"][self.orch.task_state("build")["active_worker"]]
        self.reject(review_attestation=replace(self.review, reviewer_native_session=author.native_id))

    def test_n08_shared_harness(self):
        author = self.fix["sessions"][self.orch.task_state("build")["active_worker"]]
        self.reject(review_attestation=replace(self.review, reviewer_harness=author.harness))

    def test_n09_text_only_review(self):
        self.reject(review_attestation=replace(self.review, reviewer_worker="", reviewer_native_session=""))

    def test_n09_absent_review(self):
        self.reject(review_attestation=None)

    def test_n09_missing_session(self):
        self.reject(review_attestation=replace(self.review, reviewer_native_session=None))

    def test_n10_approval_cannot_override_failure(self):
        self.assertEqual(self.review.verdict, "approved")
        self.change_report(exit_code=1, failed_count=1)
        self.reject()

    def test_n11_missing_criterion_evidence(self):
        self.fix["crit_evidence_path"].unlink()
        self.reject()

    def test_n11_duplicate_criterion(self):
        self.reject(criteria_results=(*self.criteria, self.criteria[0]))

    def test_n12_unbacked_digest(self):
        self.reject(test_bundle=replace(self.bundle, report_sha256="e" * 64))

    def test_n12_unrelated_submission(self):
        self.reject(submission_id="other-submission")

    def test_n12_rehashed_review(self):
        path = self.fix["review_report_path"]
        review = json.loads(path.read_bytes())
        review["summary"] = "Review not performed"
        path.write_text(json.dumps(review), encoding="utf-8")
        self.reject(review_attestation=replace(
            self.review, review_report_sha256=sha256(path.read_bytes()).hexdigest()
        ))

    def test_n12_rehashed_unapproved_command(self):
        self.change_report(command="echo success")
        self.reject()

    def test_n12_rehashed_failed_criterion(self):
        path = self.fix["crit_evidence_path"]
        path.write_bytes(b"functional check FAILED")
        bad = replace(self.criteria[0], evidence_sha256=sha256(path.read_bytes()).hexdigest())
        self.reject(criteria_results=(bad, *self.criteria[1:]))

    def test_n12_worker_cannot_replace_host_evidence(self):
        snapshot = "SELECT * FROM p5_host_trusted_receipts ORDER BY rowid"
        before = self.db.execute(snapshot).fetchall()
        with self.assertRaises(Denied):
            self.orch.record_trusted_gate_receipt(
                "build", receipt_kind="criterion_evidence", receipt_key="C-FUNC",
                expected_sha256="d" * 64, detail={"evidence_ref": self.criteria[0].evidence_ref},
                recorded_by_host=self.orch.task_state("build")["active_worker"],
            )
        self.assertEqual(self.db.execute(snapshot).fetchall(), before)

    def test_n02_changed_meaning_with_same_ids(self):
        try:
            self.orch.freeze_gate_requirements(
                "build", contract_version=self.args["contract_version"],
                expected_source_revision_sha=self.args["source_revision_sha"],
                expected_config_sha256=self.args["config_sha256"],
                test_plan_sha256=self.bundle.test_plan_sha256,
                criteria_specs=(CriterionSpec("C-FUNC", "multiply the two inputs"),
                                CriterionSpec("C-TEST", "unit tests execute and pass")),
            )
        except Denied:
            self.assertNotIn("multiply", self.db.execute(
                "SELECT criteria_specs_json FROM p5_gate_requirements WHERE task_id='build'"
            ).fetchone()[0])
        else:
            self.reject()

    def test_noop_callback_cannot_persist_approval(self):
        with self.assertRaises(Denied):
            AcceptanceGate.evaluate_and_record(
                self.orch, task_id="build", commit_in_tx=lambda: None, **self.args
            )
        self.assertIsNone(self.db.execute(
            "SELECT 1 FROM p5_gate_evaluations WHERE decision='ACCEPTED'"
        ).fetchone())
        self.assertEqual(self.orch.task_state("build")["acceptance_state"], "not_run")

    def test_n02_changed_criteria_cannot_reuse_approval(self):
        self.orch.accept_task_with_gate("build", **self.args)
        try:
            self.orch.freeze_gate_requirements(
                "build", contract_version=self.args["contract_version"],
                expected_source_revision_sha=self.args["source_revision_sha"],
                expected_config_sha256=self.args["config_sha256"],
                test_plan_sha256=self.bundle.test_plan_sha256,
                criteria_specs=(CriterionSpec("NEW", "Additional mandatory check"),),
            )
        except Denied:
            self.assertNotIn("NEW", self.db.execute(
                "SELECT criteria_specs_json FROM p5_gate_requirements WHERE task_id='build'"
            ).fetchone()[0])
        else:
            self.assertFalse(self.orch.schedule_ready())

    def test_approval_and_decision_commit_together(self):
        self.db.execute("""
            CREATE TEMP TRIGGER fail_approval BEFORE UPDATE OF acceptance_state ON p4_tasks
            WHEN NEW.task_id='build' AND NEW.acceptance_state='approved'
            BEGIN SELECT RAISE(ABORT, 'approval interrupted'); END
        """)
        with self.assertRaisesRegex((sqlite3.IntegrityError, Denied), "approval interrupted"):
            self.orch.accept_task_with_gate("build", **self.args)
        self.assertFalse(self.db.in_transaction)
        self.assertEqual(self.orch.task_state("build")["acceptance_state"], "not_run")
        self.assertIsNone(self.db.execute(
            "SELECT 1 FROM p5_gate_evaluations WHERE decision='ACCEPTED'"
        ).fetchone())
        self.assertFalse(self.orch.schedule_ready())
