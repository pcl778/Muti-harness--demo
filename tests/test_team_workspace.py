"""Tests for P4 non-overlapping team workspace: dynamic roles, handoffs, and independent review."""
from pathlib import Path
import tempfile
import unittest
import uuid

from multi_harness.adapter import SessionRef
from multi_harness.message_store import Principal
from multi_harness.permission_boundary import PermissionScope
from multi_harness.shared_memory import SharedMemoryStore
from multi_harness.team_workspace import RoleSpec, TeamWorkspace


class TeamWorkspaceTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name).resolve()
        self.ws = self.root / "ws"
        self.ws.mkdir()
        self.db = self.root / "team.sqlite"
        self.sm = SharedMemoryStore(self.db)
        self.tw = TeamWorkspace(self.db, self.sm)

        self.project = "Multi-Harness"
        self.codex = Principal(self.project, "codex")
        self.ag = Principal(self.project, "antigravity")
        self.codex_session = SessionRef("codex", "local", self.project, str(uuid.uuid4()))
        self.ag_session = SessionRef("antigravity", "local", self.project, str(uuid.uuid4()))

        self.sm.register_project(self.project, self.ws)
        self.sm.register_member(self.codex, self.codex_session)
        self.sm.register_member(self.ag, self.ag_session)

        self.author_role = RoleSpec(
            project=self.project,
            role_id="module-author",
            responsibilities="Implement assigned module and unit tests",
            allowed_tools=frozenset({"get_message", "send_message", "write_file"}),
            allowed_paths=frozenset({"src/mod.py", "tests/test_mod.py"}),
            allow_write=True,
            requires_independent_review=True,
        )
        self.reviewer_role = RoleSpec(
            project=self.project,
            role_id="independent-reviewer",
            responsibilities="Read-only independent code and evidence review",
            allowed_tools=frozenset({"get_message", "read_file"}),
            allowed_paths=frozenset({"src/mod.py"}),
            allow_write=False,
            requires_independent_review=False,
        )
        self.tw.define_role(self.author_role)
        self.tw.define_role(self.reviewer_role)

    def tearDown(self):
        self.tw.close()
        self.sm.close()
        self.tmp.cleanup()

    def test_dynamic_role_assignment_handoff_and_independent_review(self):
        # Assign module-author to codex first.
        a1 = self.tw.assign_role(
            project=self.project,
            task_id="task-mod",
            role_id="module-author",
            target=self.codex,
            target_session=self.codex_session,
        )
        self.assertEqual(a1.epoch, 1)

        proj_scope = PermissionScope(
            project=self.project,
            allowed_tools=frozenset({"get_message", "send_message", "write_file", "run_command"}),
            allowed_rel_paths=frozenset({"src/mod.py", "tests/test_mod.py", "README.md"}),
            allow_write=True,
        )
        task_scope = PermissionScope(
            project=self.project,
            allowed_tools=frozenset({"get_message", "write_file"}),
            allowed_rel_paths=frozenset({"src/mod.py"}),
            allow_write=True,
        )
        native_scope = PermissionScope(
            project=self.project,
            allowed_tools=frozenset({"get_message", "send_message", "write_file"}),
            allowed_rel_paths=frozenset({"src/mod.py", "tests/test_mod.py"}),
            allow_write=True,
        )
        eff = self.tw.effective_permissions(
            self.project,
            "task-mod",
            project_scope=proj_scope,
            task_scope=task_scope,
            native_scope=native_scope,
        )
        self.assertEqual(eff.allowed_tools, frozenset({"get_message", "write_file"}))
        self.assertEqual(eff.allowed_rel_paths, frozenset({"src/mod.py"}))
        self.assertTrue(eff.allow_write)

        # Codex writes v1 artifact.
        self.sm.claim_artifact(self.codex, self.codex_session, "mod-code", "src/mod.py", task_id="task-mod")
        self.sm.write_artifact(
            self.codex,
            self.codex_session,
            "mod-code",
            "def f(): return 1\n",
            expected_version=0,
            expected_epoch=1,
            task_id="task-mod",
        )

        # Self-review by author is strictly forbidden.
        with self.assertRaises(PermissionError):
            self.tw.record_independent_review(
                self.codex,
                self.codex_session,
                task_id="task-mod",
                artifact_id="mod-code",
                expected_version=1,
                verdict="approved",
                summary="self approve",
            )

        # Antigravity independently reviews codex's v1.
        rev = self.tw.record_independent_review(
            self.ag,
            self.ag_session,
            task_id="task-mod",
            artifact_id="mod-code",
            expected_version=1,
            verdict="approved",
            summary="verified v1 cleanly",
        )
        self.assertEqual(rev.author_worker, "codex")
        self.assertEqual(rev.reviewer_worker, "antigravity")

        # Handoff requires verified prior exit.
        with self.assertRaises(RuntimeError):
            self.tw.handoff_assignment(
                project=self.project,
                task_id="task-mod",
                from_worker=self.codex,
                from_session=self.codex_session,
                to_worker=self.ag,
                to_session=self.ag_session,
                artifact_ids=("mod-code",),
                prior_exited_verified=False,
                prior_exit_evidence="",
            )

        # Handoff same role to Antigravity (decoupled from harness type).
        a2 = self.tw.handoff_assignment(
            project=self.project,
            task_id="task-mod",
            from_worker=self.codex,
            from_session=self.codex_session,
            to_worker=self.ag,
            to_session=self.ag_session,
            artifact_ids=("mod-code",),
            prior_exited_verified=True,
            prior_exit_evidence="codex turn completed and idle",
            note="reassigned to antigravity",
        )
        self.assertEqual(a2.worker, "antigravity")
        self.assertEqual(a2.role_id, "module-author")
        self.assertEqual(a2.epoch, 2)

        # Old assignee (codex) can no longer write.
        with self.assertRaises(PermissionError):
            self.sm.write_artifact(
                self.codex,
                self.codex_session,
                "mod-code",
                "stale write",
                expected_version=1,
                expected_epoch=1,
            )

        # Restart persistence check: close and reopen TeamWorkspace.
        self.tw.close()
        self.tw = TeamWorkspace(self.db, self.sm)
        persisted = self.tw.active_assignment(self.project, "task-mod")
        self.assertEqual(persisted.assignment_id, a2.assignment_id)
        self.assertEqual(persisted.worker, "antigravity")

        # Reassigning to read-only reviewer role narrows allow_write via intersection.
        self.tw.handoff_assignment(
            project=self.project,
            task_id="task-mod",
            from_worker=self.ag,
            from_session=self.ag_session,
            to_worker=self.codex,
            to_session=self.codex_session,
            new_role_id="independent-reviewer",
            prior_exited_verified=True,
            prior_exit_evidence="ag idle",
        )
        narrowed = self.tw.effective_permissions(
            self.project,
            "task-mod",
            project_scope=proj_scope,
            task_scope=task_scope,
            native_scope=native_scope,
        )
        self.assertFalse(narrowed.allow_write)
        self.assertEqual(narrowed.allowed_tools, frozenset({"get_message"}))

    def test_same_harness_multi_session_epoch_fencing_review_gate_and_child_scope(self):
        # Register a second independent Codex session on the same project (no fixed harness<->role binding).
        codex_2 = Principal(self.project, "codex_reviewer")
        codex_2_session = SessionRef("codex", "local", self.project, str(uuid.uuid4()))
        self.sm.register_member(codex_2, codex_2_session)

        proj_scope = PermissionScope(
            project=self.project,
            allowed_tools=frozenset({"get_message", "send_message", "write_file", "read_file"}),
            allowed_rel_paths=frozenset({"src/mod.py", "tests/test_mod.py"}),
            allow_write=True,
        )
        task_scope = PermissionScope(
            project=self.project,
            allowed_tools=frozenset({"get_message", "write_file", "read_file"}),
            allowed_rel_paths=frozenset({"src/mod.py"}),
            allow_write=True,
        )
        native_scope = PermissionScope(
            project=self.project,
            allowed_tools=frozenset({"get_message", "send_message", "write_file", "read_file"}),
            allowed_rel_paths=frozenset({"src/mod.py", "tests/test_mod.py"}),
            allow_write=True,
        )

        a1 = self.tw.assign_role(
            project=self.project,
            task_id="task-p4",
            role_id="module-author",
            target=self.codex,
            target_session=self.codex_session,
        )
        self.tw.scoped_claim_artifact(
            self.codex,
            self.codex_session,
            task_id="task-p4",
            expected_assignment_id=a1.assignment_id,
            expected_epoch=a1.epoch,
            project_scope=proj_scope,
            task_scope=task_scope,
            native_scope=native_scope,
            artifact_id="p4-mod",
            rel_path="src/mod.py",
            required_tool="write_file",
        )
        self.tw.scoped_write_artifact(
            self.codex,
            self.codex_session,
            task_id="task-p4",
            expected_assignment_id=a1.assignment_id,
            expected_epoch=a1.epoch,
            project_scope=proj_scope,
            task_scope=task_scope,
            native_scope=native_scope,
            artifact_id="p4-mod",
            content="v1\n",
            expected_version=0,
            expected_epoch_sm=1,
            required_tool="write_file",
        )

        # Completion blocked before independent review of v1.
        with self.assertRaises(PermissionError):
            self.tw.complete_assignment(
                self.project,
                "task-p4",
                worker=self.codex,
                session=self.codex_session,
                expected_epoch=a1.epoch,
                artifact_ids=("p4-mod",),
            )

        # Second Codex session independently reviews v1, then author writes v2.
        self.tw.record_independent_review(
            codex_2,
            codex_2_session,
            task_id="task-p4",
            artifact_id="p4-mod",
            expected_version=1,
            verdict="approved",
            summary="v1 ok",
        )
        self.tw.scoped_write_artifact(
            self.codex,
            self.codex_session,
            task_id="task-p4",
            expected_assignment_id=a1.assignment_id,
            expected_epoch=a1.epoch,
            project_scope=proj_scope,
            task_scope=task_scope,
            native_scope=native_scope,
            artifact_id="p4-mod",
            content="v2\n",
            expected_version=1,
            expected_epoch_sm=1,
            required_tool="write_file",
        )
        # Stale review of v1 cannot satisfy v2 completion!
        with self.assertRaises(PermissionError):
            self.tw.complete_assignment(
                self.project,
                "task-p4",
                worker=self.codex,
                session=self.codex_session,
                expected_epoch=a1.epoch,
                artifact_ids=("p4-mod",),
            )

        # Derive child scope: escalation rejected, narrowing persisted.
        with self.assertRaises(PermissionError):
            self.tw.derive_child_scope(
                self.project,
                "task-p4",
                parent_scope=task_scope,
                requested_scope=proj_scope,  # expands paths & tools
                parent_required_limits=frozenset({"codex.sandbox.read_only"}),
                child_required_limits=frozenset({"codex.sandbox.read_only"}),
                child_task_id="task-p4-sub",
                child_worker=self.ag.worker,
                parent_worker=self.codex,
                parent_session=self.codex_session,
            )
        child_scope, child_reqs = self.tw.derive_child_scope(
            self.project,
            "task-p4",
            parent_scope=task_scope,
            requested_scope=PermissionScope(
                project=self.project,
                allowed_tools=frozenset({"get_message", "read_file"}),
                allowed_rel_paths=frozenset({"src/mod.py"}),
                allow_write=False,
            ),
            parent_required_limits=frozenset({"codex.sandbox.read_only"}),
            child_required_limits=frozenset({"codex.sandbox.read_only", "managed.artifact.ownership"}),
            child_task_id="task-p4-sub",
            child_worker=self.ag.worker,
            parent_worker=self.codex,
            parent_session=self.codex_session,
        )
        self.assertFalse(child_scope.allow_write)
        self.assertIn("codex.sandbox.read_only", child_reqs)

        # Handoff to Antigravity; old epoch/assignment_id from Codex is rejected & audited.
        a2 = self.tw.handoff_assignment(
            project=self.project,
            task_id="task-p4",
            from_worker=self.codex,
            from_session=self.codex_session,
            to_worker=self.ag,
            to_session=self.ag_session,
            artifact_ids=("p4-mod",),
            prior_exited_verified=True,
            prior_exit_evidence="codex idle",
        )
        with self.assertRaises(PermissionError):
            self.tw.scoped_write_artifact(
                self.codex,
                self.codex_session,
                task_id="task-p4",
                expected_assignment_id=a1.assignment_id,
                expected_epoch=a1.epoch,
                project_scope=proj_scope,
                task_scope=task_scope,
                native_scope=native_scope,
                artifact_id="p4-mod",
                content="stale-epoch",
                expected_version=2,
                expected_epoch_sm=2,
                required_tool="write_file",
            )

        # Antigravity gets independent review of v2 from codex_2 and completes assignment.
        self.tw.record_independent_review(
            codex_2,
            codex_2_session,
            task_id="task-p4",
            artifact_id="p4-mod",
            expected_version=2,
            verdict="approved",
            summary="v2 approved",
        )
        done = self.tw.complete_assignment(
            self.project,
            "task-p4",
            worker=self.ag,
            session=self.ag_session,
            expected_epoch=a2.epoch,
            artifact_ids=("p4-mod",),
        )
        self.assertEqual(done.state, "completed")

        # Restart persistence & revoke audit check on a fresh task.
        a3 = self.tw.assign_role(
            project=self.project,
            task_id="task-rev",
            role_id="module-author",
            target=self.ag,
            target_session=self.ag_session,
        )
        revoked = self.tw.revoke_assignment(
            self.project,
            "task-rev",
            actor="host",
            reason="budget cap reached",
            prior_exited_verified=True,
            prior_exit_evidence="ag stop verified",
        )
        self.assertEqual(revoked.state, "revoked")
        with self.assertRaises(PermissionError):
            self.tw.verify_assignment_epoch(
                self.project,
                "task-rev",
                expected_assignment_id=a3.assignment_id,
                expected_epoch=a3.epoch,
                worker=self.ag,
                session=self.ag_session,
            )

        self.tw.close()
        self.tw = TeamWorkspace(self.db, self.sm)
        events = self.tw.audit_events(self.project)
        event_types = [e["event_type"] for e in events]
        self.assertIn("stale_epoch_rejected", event_types)
        self.assertIn("permission_escalation_rejected", event_types)
        self.assertIn("completion_blocked_unreviewed", event_types)
        self.assertIn("assignment_revoked", event_types)
        revoke_ev = [e for e in events if e["event_type"] == "assignment_revoked"][0]
        self.assertEqual(revoke_ev["native_write_revoked"], 0)

    def test_cross_project_handoff_is_rejected_without_mutating_assignment(self):
        other_ws = self.root / "other_ws"
        other_ws.mkdir()
        other_proj = "Other-Project"
        other_worker = Principal(other_proj, "b")
        other_session = SessionRef("antigravity", "local", other_proj, str(uuid.uuid4()))
        self.sm.register_project(other_proj, other_ws)
        self.sm.register_member(other_worker, other_session)

        a1 = self.tw.assign_role(
            project=self.project,
            task_id="task-xproj",
            role_id="module-author",
            target=self.codex,
            target_session=self.codex_session,
        )
        with self.assertRaises(PermissionError):
            self.tw.handoff_assignment(
                project=self.project,
                task_id="task-xproj",
                from_worker=self.codex,
                from_session=self.codex_session,
                to_worker=other_worker,
                to_session=other_session,
                prior_exited_verified=True,
                prior_exit_evidence="fixture",
            )
        self.assertEqual(self.tw.active_assignment(self.project, "task-xproj"), a1)

    def test_scoped_entries_require_explicit_tool_and_support_scoped_reconcile(self):
        proj_scope = PermissionScope(
            project=self.project,
            allowed_tools=frozenset({"claim_artifact", "write_artifact", "read_artifact"}),
            allowed_rel_paths=frozenset({"src/mod.py"}),
            allow_write=True,
        )
        task_scope = PermissionScope(
            project=self.project,
            allowed_tools=frozenset({"claim_artifact", "write_artifact", "read_artifact"}),
            allowed_rel_paths=frozenset({"src/mod.py"}),
            allow_write=True,
        )
        native_scope = PermissionScope(
            project=self.project,
            allowed_tools=frozenset({"claim_artifact", "write_artifact", "read_artifact", "reconcile_artifact"}),
            allowed_rel_paths=frozenset({"src/mod.py"}),
            allow_write=True,
        )
        # Define role allowing claim/write/read/reconcile
        self.tw.define_role(
            RoleSpec(
                project=self.project,
                role_id="full-author",
                responsibilities="Author with reconcile",
                allowed_tools=frozenset({"claim_artifact", "write_artifact", "read_artifact", "reconcile_artifact"}),
                allowed_paths=frozenset({"src/mod.py"}),
                allow_write=True,
                requires_independent_review=False,
            )
        )
        a1 = self.tw.assign_role(
            project=self.project,
            task_id="task-scoped",
            role_id="full-author",
            target=self.codex,
            target_session=self.codex_session,
        )
        # Explicit None or empty required_tool is rejected and audited.
        with self.assertRaises(PermissionError):
            self.tw.scoped_claim_artifact(
                self.codex,
                self.codex_session,
                task_id="task-scoped",
                expected_assignment_id=a1.assignment_id,
                expected_epoch=a1.epoch,
                project_scope=proj_scope,
                task_scope=task_scope,
                native_scope=native_scope,
                artifact_id="mod-scoped",
                rel_path="src/mod.py",
                required_tool="",
            )
        # Default required_tool="claim_artifact" / "write_artifact" / "read_artifact" works,
        # while scoped_reconcile_artifact rejects when "reconcile_artifact" is outside proj_scope.
        self.tw.scoped_claim_artifact(
            self.codex,
            self.codex_session,
            task_id="task-scoped",
            expected_assignment_id=a1.assignment_id,
            expected_epoch=a1.epoch,
            project_scope=proj_scope,
            task_scope=task_scope,
            native_scope=native_scope,
            artifact_id="mod-scoped",
            rel_path="src/mod.py",
        )
        self.tw.scoped_write_artifact(
            self.codex,
            self.codex_session,
            task_id="task-scoped",
            expected_assignment_id=a1.assignment_id,
            expected_epoch=a1.epoch,
            project_scope=proj_scope,
            task_scope=task_scope,
            native_scope=native_scope,
            artifact_id="mod-scoped",
            content="scoped-v1",
            expected_version=0,
            expected_epoch_sm=1,
        )
        with self.assertRaises(PermissionError):
            self.tw.scoped_reconcile_artifact(
                self.codex,
                self.codex_session,
                task_id="task-scoped",
                expected_assignment_id=a1.assignment_id,
                expected_epoch=a1.epoch,
                project_scope=proj_scope,
                task_scope=task_scope,
                native_scope=native_scope,
                artifact_id="mod-scoped",
                policy="inspect_only",
                evidence="probe",
                prior_writer_fenced=True,
            )
        # Including reconcile_artifact in all scopes permits scoped_reconcile_artifact.
        proj_with_rec = PermissionScope(
            project=self.project,
            allowed_tools=frozenset({"claim_artifact", "write_artifact", "read_artifact", "reconcile_artifact"}),
            allowed_rel_paths=frozenset({"src/mod.py"}),
            allow_write=True,
        )
        rec = self.tw.scoped_reconcile_artifact(
            self.codex,
            self.codex_session,
            task_id="task-scoped",
            expected_assignment_id=a1.assignment_id,
            expected_epoch=a1.epoch,
            project_scope=proj_with_rec,
            task_scope=native_scope,
            native_scope=native_scope,
            artifact_id="mod-scoped",
            policy="inspect_only",
            evidence="probe",
            prior_writer_fenced=True,
        )
        self.assertEqual(rec.status, "already_consistent")
        events = [e["event_type"] for e in self.tw.audit_events(self.project, "task-scoped")]
        self.assertIn("missing_required_tool_rejected", events)


if __name__ == "__main__":
    unittest.main()
