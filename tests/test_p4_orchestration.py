"""P4.1-P4.4 (A07-A10) tests: dynamic roles, parallel DAG, delegation, substitution, budgets, and detached service."""
from __future__ import annotations

from contextlib import closing
from dataclasses import replace
import hashlib
import json
import sqlite3
from pathlib import Path
import subprocess
import sys
import tempfile
import threading
import time
import unittest
import uuid

from multi_harness.adapter import Outcome, Receipt, SessionRef
from multi_harness.message_store import Principal
from multi_harness.permission_boundary import NativePermissionProfile, PermissionScope
from multi_harness.registry import AdapterRegistry, Scope
from multi_harness.runtime import HostLock
from multi_harness.scheduling import p4_engineering as eng
from multi_harness.scheduling.local_service import (
    LocalTeamService,
    build_live_window_proposal,
    read_status,
    write_control,
)
from multi_harness.scheduling.orchestrator import (
    BudgetPolicy,
    GoalPlan,
    LocalApproach,
    TaskSpec,
    TeamOrchestrator,
    goal_fingerprint,
)
from multi_harness.session_guard import SessionGuard, TerminalEvidence
from multi_harness.team_workspace import RoleSpec


class _MockAdapter:
    def __init__(self):
        self.calls = []

    def send(self, session, prompt, *, request_id=None):
        rid = request_id or uuid.uuid4().hex
        self.calls.append((session, rid))
        return Receipt(rid, Outcome.ACCEPTED, "turn-" + rid)


class P4OrchestrationTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name).resolve()
        self.db = self.root / "p4_orch.sqlite"
        self.project = "p4-proj"
        self.tools = frozenset(
            {"get_message", "list_workers", "send_message", "claim_artifact", "write_artifact", "read_artifact"}
        )
        self.paths = frozenset({"mod_a.py", "mod_b.py", "integrate.py", "sub.txt"})
        self.project_scope = PermissionScope(self.project, self.tools, self.paths, True)
        self.deadline = time.time_ns() + 600 * 10**9

        self.adapter = _MockAdapter()
        self.registry = AdapterRegistry()
        self.profiles = {}
        self.guards = {}

        self.host_session = SessionRef("operator", "local", self.project, str(uuid.uuid4()))
        self.workers = {
            "ag-1": SessionRef("antigravity", "local", self.project, str(uuid.uuid4())),
            "ag-2": SessionRef("antigravity", "local", self.project, str(uuid.uuid4())),
            "codex-1": SessionRef("codex", "local", self.project, str(uuid.uuid4())),
        }
        installed_scopes = set()
        for w, s in self.workers.items():
            scope_key = Scope.of(s)
            if scope_key not in installed_scopes:
                self.registry.install(scope_key, self.adapter)
                installed_scopes.add(scope_key)
            self.registry.bind(s)
            g = SessionGuard(self.adapter, s)
            g.activate(native_idle=True, history_reconciled=True)
            self.guards[w] = g
            self.profiles[s] = NativePermissionProfile(
                harness=s.harness,
                session=s,
                version="v1",
                config_sha256="a" * 64,
                proof_sha256="b" * 64,
                expires_ns=self.deadline,
                scope=self.project_scope,
                enforced_limits=frozenset(),
                capabilities=(),
                unmanaged_boundaries=("test",),
            )

    def _build_plan(
        self,
        *,
        parallel: int = 2,
        max_turns: int = 12,
        max_peer_messages: int = 4,
        max_delegates: int = 2,
        max_hops: int = 3,
        max_substitutions: int = 2,
        include_delegate: bool = True,
    ) -> GoalPlan:
        roles = (
            RoleSpec(self.project, "builder_a", "Build mod_a", self.tools, frozenset({"mod_a.py", "sub.txt"}), True, True),
            RoleSpec(self.project, "builder_b", "Build mod_b", self.tools, frozenset({"mod_b.py", "sub.txt"}), True, True),
            RoleSpec(
                self.project,
                "integrator",
                "Integrate modules",
                self.tools,
                frozenset({"mod_a.py", "mod_b.py", "integrate.py"}),
                True,
                True,
            ),
            RoleSpec(
                self.project,
                "sub_helper",
                "Bounded helper",
                frozenset({"get_message", "read_artifact", "claim_artifact", "write_artifact"}),
                frozenset({"sub.txt"}),
                True,
                False,
            ),
        )
        tasks = [
            TaskSpec(
                task_id="task_a",
                role_id="builder_a",
                objective="Implement mod_a",
                task_scope=PermissionScope(self.project, self.tools, frozenset({"mod_a.py", "sub.txt"}), True, role="builder_a", task_id="task_a"),
                required_limits=frozenset(),
                required_tools=frozenset({"claim_artifact", "write_artifact"}),
                expected_artifact_id="art_a",
                approaches=(LocalApproach("ap1", "implement add_one", "write mod_a.py"),),
                max_attempts=2,
            ),
            TaskSpec(
                task_id="task_b",
                role_id="builder_b",
                objective="Implement mod_b",
                task_scope=PermissionScope(self.project, self.tools, frozenset({"mod_b.py", "sub.txt"}), True, role="builder_b", task_id="task_b"),
                required_limits=frozenset(),
                required_tools=frozenset({"claim_artifact", "write_artifact"}),
                expected_artifact_id="art_b",
                approaches=(
                    LocalApproach("bad_ap", "failing approach", "bad mod_b"),
                    LocalApproach("good_ap", "working approach", "good mod_b"),
                ),
                max_attempts=2,
            ),
            TaskSpec(
                task_id="task_int",
                role_id="integrator",
                objective="Integrate mod_a and mod_b",
                task_scope=PermissionScope(self.project, self.tools, frozenset({"integrate.py"}), True, role="integrator", task_id="task_int"),
                required_limits=frozenset(),
                required_tools=frozenset({"claim_artifact", "write_artifact"}),
                dependencies=("task_a", "task_b"),
                expected_artifact_id="art_int",
                approaches=(LocalApproach("int_ap", "integrate", "write integrate.py"),),
                max_attempts=1,
            ),
        ]
        if include_delegate:
            tasks.append(
                TaskSpec(
                    task_id="task_sub",
                    role_id="sub_helper",
                    objective="Bounded sub-task",
                    task_scope=PermissionScope(
                        self.project,
                        frozenset({"get_message", "claim_artifact", "write_artifact"}),
                        frozenset({"sub.txt"}),
                        True,
                        role="sub_helper",
                        task_id="task_sub",
                    ),
                    required_limits=frozenset(),
                    required_tools=frozenset({"write_artifact"}),
                    require_independent_review=False,
                    expected_artifact_id="art_sub",
                    approaches=(LocalApproach("sub_ap", "write sub", "write sub.txt"),),
                    max_attempts=1,
                    kind="delegate",
                    parent_task_id="task_a",
                )
            )
        return GoalPlan(
            project=self.project,
            host_worker="host",
            goal_summary="Build and verify modular Python pipeline",
            project_scope=self.project_scope,
            budget=BudgetPolicy(
                parallel=parallel,
                max_turns=max_turns,
                max_peer_messages=max_peer_messages,
                max_delegates=max_delegates,
                max_hops=max_hops,
                max_substitutions=max_substitutions,
                deadline_ns=self.deadline,
            ),
            roles=roles,
            tasks=tuple(tasks),
        )

    def _start_orch(self, plan: GoalPlan) -> TeamOrchestrator:
        orch = TeamOrchestrator(
            self.db,
            plan=plan,
            approval=goal_fingerprint(plan),
            registry=self.registry,
            observe_profile=lambda adp, s: self.profiles[s],
        )
        self.addCleanup(orch.close)
        orch.install_goal(self.root, self.host_session)
        peers = list(self.workers.keys())
        orch.register_member(
            Principal(self.project, "ag-1"),
            self.workers["ag-1"],
            peers=[w for w in peers if w != "ag-1"],
            quota_status="abundant",
            quota_source="operator_manual",
            priority=100,
            dispatch_role_tag="lead",
        )
        orch.register_member(
            Principal(self.project, "ag-2"),
            self.workers["ag-2"],
            peers=[w for w in peers if w != "ag-2"],
            quota_status="normal",
            quota_source="operator_manual",
            priority=80,
            dispatch_role_tag="peer",
        )
        orch.register_member(
            Principal(self.project, "codex-1"),
            self.workers["codex-1"],
            peers=[w for w in peers if w != "codex-1"],
            quota_status="normal",
            quota_source="operator_manual",
            priority=20,
            dispatch_role_tag="support",
        )
        return orch

    def _engineering(self):
        plan = eng.engineering_plan(self.project, self.deadline)
        workspace = self.db.parent / "workspace"
        workspace.mkdir(mode=0o700)
        orch = TeamOrchestrator(self.db, plan=plan, approval=goal_fingerprint(plan), registry=self.registry,
                                observe_profile=lambda _, s: self.profiles[s])
        self.addCleanup(orch.close)
        orch.install_goal(workspace, self.host_session)
        for w, peer, is_author in (("codex-1", "ag-1", True), ("ag-1", "codex-1", False)):
            session = self.workers[w]
            scope = plan.project_scope if is_author else plan.tasks[1].task_scope
            self.profiles[session] = replace(self.profiles[session], scope=scope)
            orch.register_member(Principal(self.project, w), session, peers=[peer],
                                 priority=100 if is_author else 20,
                                 dispatch_role_tag="lead" if is_author else "support")
        return orch

    def _engineering_wave(self, orch, operation):
        observed = []
        def prepare(worker, guard, row):
            def start(lease):
                def observe(l, receipt):
                    with TeamOrchestrator.restore(self.db, project=self.project, approval=orch.approval,
                                                  registry=self.registry, observe_profile=orch.observe_profile) as local:
                        local.coord.read_from_active(l.member, guard.session, l.request_id, l.task)
                        args = (worker, guard.session, l.request_id)
                        observed.append((args, operation(local, *args)))
                    return TerminalEvidence(guard.session, l.request_id, receipt.native_turn_id, "completed", "surrogate")
                return observe
            return start
        guards = {k: self.guards[k] for k in ("codex-1", "ag-1")}
        self.assertEqual(orch.run_wave(guards, prepare, max_seconds=5, single_wave=True), 1)
        self.assertEqual(len(observed), 1)
        return observed[0]

    def _build_and_delegate(self, orch):
        source = "def normalize(values):\n    return sorted(set(values))\n"
        def write(local, *args):
            eng.claim_module(local, *args)
            snap = eng.write_module(local, *args, source, expected_version=0)
            with self.assertRaises(PermissionError):
                eng.write_module(local, *args, source, expected_version=0)
            return snap
        author, snap = self._engineering_wave(orch, write)
        self.assertEqual(snap.version, 1)
        self.assertEqual(author[0], "codex-1")
        self.assertEqual(orch.schedule_ready(), ())
        with self.assertRaisesRegex(PermissionError, "missing approved independent review"):
            orch.accept_task("build", test_evidence_sha256="a"*64)
        with self.assertRaises(PermissionError):
            eng.delegate_review(orch, *author, *author[:2])
        self.assertEqual(orch.budget_usage()["delegates_used"], 0)
        eng.delegate_review(orch, *author, "ag-1", self.workers["ag-1"])
        return source, snap

    def test_w2b2_scoped_module_review_and_dependency(self):
        orch = self._engineering()
        source, snap = self._build_and_delegate(orch)
        def review(local, *args):
            with self.assertRaises(PermissionError):
                eng.write_module(local, *args, source, expected_version=0)
            return eng.read_module(local, "review", *args)
        reviewer, read = self._engineering_wave(orch, review)
        self.assertEqual(reviewer[0], "ag-1")
        self.assertEqual(read.content, source)
        self.assertEqual(orch.schedule_ready(), ())
        reply = dict(version=1, sha256=snap.content_sha256, verdict="approved", summary="Handles duplicates and empty lists")
        with self.assertRaisesRegex(PermissionError, "revision mismatch"):
            eng.accept_reader(orch, "review", *reviewer, dict(reply, sha256="b"*64))
        eng.accept_reader(orch, "review", *reviewer, reply)
        self.assertEqual(orch.task_state("build")["accepted_sha256"], snap.content_sha256)
        self.assertEqual(orch.schedule_ready(), ("consume",))
        consumer, revision = self._engineering_wave(orch, lambda o, *args: eng.read_module(o, "consume", *args))
        self.assertEqual(revision.version, orch.task_state("build")["accepted_version"])
        result = dict(version=1, sha256=snap.content_sha256, result=[-3, 1, 2, 9])
        with self.assertRaisesRegex(PermissionError, "incorrect downstream"):
            eng.accept_reader(orch, "consume", *consumer, dict(result, result=[9]))
        eng.accept_reader(orch, "consume", *consumer, result)
        self.assertTrue(all(r["acceptance_state"] == "approved" and r["test_evidence_sha256"]
                            for r in orch.all_task_states().values()))
        self.assertEqual(orch.budget_usage()["turns_used"], 3)
        self.assertEqual(orch.budget_usage()["delegates_used"], 1)
        self.assertEqual(orch.budget_usage()["peer_messages_used"], 0)

    def test_w2b2_rejects_missing_read_and_late_access(self):
        orch = self._engineering()
        _, snap = self._build_and_delegate(orch)
        reviewer, _ = self._engineering_wave(orch, lambda *_: None)
        reply = dict(version=1, sha256=snap.content_sha256, verdict="approved", summary="not actually read")
        with self.assertRaisesRegex(PermissionError, "missing scoped read"):
            eng.accept_reader(orch, "review", *reviewer, reply)
        with self.assertRaises(PermissionError):
            eng.read_module(orch, "review", *reviewer)
        self.assertEqual(orch.schedule_ready(), ())

    def test_w2b2_rejected_revision_cannot_be_approved_by_replaying_reply(self):
        orch = self._engineering()
        _, snap = self._build_and_delegate(orch)
        reviewer, _ = self._engineering_wave(orch, lambda o, *args: eng.read_module(o, "review", *args))
        reply = dict(version=1, sha256=snap.content_sha256, verdict="changes_requested", summary="needs revision")
        with self.assertRaisesRegex(PermissionError, "review not approved"):
            eng.accept_reader(orch, "review", *reviewer, reply)
        with self.assertRaisesRegex(PermissionError, "not ready"):
            eng.accept_reader(orch, "review", *reviewer, dict(reply, verdict="approved"))
        self.assertEqual(orch.task_state("build")["acceptance_state"], "changes_requested")
        self.assertEqual(orch.schedule_ready(), ())
        self.assertEqual(orch.team.db.execute("SELECT count(*) FROM tw_reviews").fetchone()[0], 1)

    def test_w2b2_queued_review_rechecks_parent_before_dispatch(self):
        orch = self._engineering()
        source, _ = self._build_and_delegate(orch)
        (self.root / "workspace" / eng.MODULE).write_text(source + "# drift\n")
        reserved = orch.budget_usage()
        with self.assertRaisesRegex(RuntimeError, "runtime halted") as failure:
            self._engineering_wave(orch, lambda *_: self.fail("submitted stale review"))
        self.assertIn("dependency changed", str(failure.exception.__cause__))
        self.assertEqual(orch.budget_usage(), reserved)
        self.assertEqual(len(self.adapter.calls), 1)
        self.assertEqual(orch.coord.db.execute("SELECT count(*) FROM dispatch_attempts").fetchone()[0], 1)

    def test_w2b2_joint_acceptance_rollback_and_unapproved_dependency(self):
        orch = self._engineering()
        _, snap = self._build_and_delegate(orch)
        reviewer, _ = self._engineering_wave(orch, lambda o, *args: eng.read_module(o, "review", *args))
        orch.coord.db.execute(
            "CREATE TEMP TRIGGER interrupt_build BEFORE UPDATE OF acceptance_state ON p4_tasks "
            "WHEN NEW.task_id='build' AND NEW.acceptance_state='approved' "
            "BEGIN SELECT RAISE(ABORT, 'simulated failure'); END"
        )
        with self.assertRaisesRegex(sqlite3.IntegrityError, "simulated failure"):
            eng.accept_reader(orch, "review", *reviewer,
                              dict(version=1, sha256=snap.content_sha256, verdict="approved", summary="checked"))
        for tid in ("review", "build"):
            self.assertEqual(orch.task_state(tid)["acceptance_state"], "not_run")
        orch.coord.db.execute("DROP TRIGGER interrupt_build")
        orch.accept_task("build", test_evidence_sha256="b"*64)
        self.assertEqual(orch.task_state("review")["exec_state"], "completed")
        self.assertEqual(orch.schedule_ready(), ())
        self.assertEqual(len(self.adapter.calls), 2)

    def test_w2b2_disk_change_blocks_consumer(self):
        orch = self._engineering()
        source, snap = self._build_and_delegate(orch)
        reviewer, _ = self._engineering_wave(orch, lambda o, *args: eng.read_module(o, "review", *args))
        eng.accept_reader(orch, "review", *reviewer,
                          dict(version=1, sha256=snap.content_sha256, verdict="approved", summary="checked"))
        (self.root / "workspace" / eng.MODULE).write_text(source + "# changed\n")
        before = orch.budget_usage()
        self.assertEqual(orch.schedule_ready(), ())
        self.assertEqual(orch.budget_usage(), before)
        self.assertEqual(len(self.adapter.calls), 2)
        path = self.root / "workspace" / eng.MODULE
        path.write_text(source)
        self.assertEqual(orch.schedule_ready(), ("consume",))
        reserved = orch.budget_usage()

        def mutate_during_prepare(worker, guard, row):
            def prepare(lease):
                path.write_text(source + "# changed after queueing\n")
                return lambda *_: None
            return prepare

        with self.assertRaisesRegex(RuntimeError, "runtime halted") as failure:
            orch.run_wave({"codex-1": self.guards["codex-1"]}, mutate_during_prepare,
                          max_seconds=3, single_wave=True)
        self.assertIn("dependency changed", str(failure.exception.__cause__))
        self.assertEqual(orch.budget_usage(), reserved)
        self.assertEqual(len(self.adapter.calls), 2)
        msg = orch.task_state("consume")["active_coord_msg_id"]
        self.assertEqual(orch.coord.inspect(self.project, msg)["phase"], "pending")
        self.assertEqual(orch.coord.db.execute("SELECT count(*) FROM dispatch_attempts").fetchone()[0], 2)

    def test_w2b2_local_service_binds_terminal_replies(self):
        orch = self._engineering()
        sessions = {w: self.workers[w] for w in ("codex-1", "ag-1")}
        replies = {}

        def prepare(worker, guard, row):
            tid = row["task_id"]
            def observe(lease, receipt):
                with TeamOrchestrator.restore(self.db, project=self.project, approval=orch.approval,
                                              registry=self.registry, observe_profile=orch.observe_profile) as local:
                    session, rid = guard.session, lease.request_id
                    local.coord.read_from_active(lease.member, session, rid, lease.task)
                    if tid == "build":
                        eng.claim_module(local, worker, session, rid)
                        eng.write_module(local, worker, session, rid, "def normalize(values): return sorted(set(values))", expected_version=0)
                    else:
                        snap = eng.read_module(local, tid, worker, session, rid)
                        reply = dict(version=snap.version, sha256=snap.content_sha256)
                        if tid == "review":
                            reply.update(verdict="approved", summary="distinct sorted integers")
                        else:
                            reply.update(result=[-3, 1, 2, 9])
                        replies[session, rid, receipt.native_turn_id] = reply
                    return TerminalEvidence(session, rid, receipt.native_turn_id, "completed", "surrogate")
            return lambda _: observe

        service = LocalTeamService(self.db, project=self.project, approval=orch.approval,
                                   registry=self.registry, observe_profile=orch.observe_profile,
                                   guards={w: self.guards[w] for w in sessions}, prepare_factory=prepare)
        callback = eng.completion_handler(sessions, lambda *key: replies.pop(key))
        result = service.run(max_seconds=5, on_task_completed=callback)
        self.assertEqual(result.state, "completed")
        self.assertEqual(result.waves, 3)
        self.assertEqual(result.turns_dispatched, 3)
        self.assertEqual(replies, {})

    def test_w2b2_restricted_module_checks(self):
        for source in ("import os\ndef normalize(values): return sorted(set(values))",
                       "def normalize(values): return sorted(values)",
                       "def normalize(values): return open('file')",
                       "@print\ndef normalize(values): return sorted(set(values))"):
            with self.subTest(source=source), self.assertRaises(PermissionError):
                eng.check_normalizer(source)

    def test_a07_dynamic_handoff_stale_epoch_rejection_and_single_member_takeover(self):
        plan = self._build_plan(include_delegate=False)
        orch = self._start_orch(plan)

        # Schedule initial wave: task_a -> ag-1, task_b -> ag-2 (or both assigned to available members;
        # force ag-2 onto task_b via resource priority or preferred_worker).
        orch.resources.update_member(self.project, "ag-2", operator="op", role_affinity={"builder_b": 200})
        scheduled = orch.schedule_ready()
        self.assertEqual(set(scheduled), {"task_a", "task_b"})
        self.assertEqual(orch.task_state("task_a")["active_worker"], "ag-1")
        self.assertEqual(orch.task_state("task_b")["active_worker"], "ag-2")

        # Put ag-1 under human takeover; ag-2 must STILL run and complete task_b!
        orch.coord.takeover(Principal(self.project, "ag-1"), self.guards["ag-1"])

        def prepare_factory(worker, guard, t_row):
            tid = t_row["task_id"]

            def _prepare(lease):
                def _observe(l, receipt):
                    if tid == "task_b":
                        from multi_harness.team_workspace import TeamWorkspace
                        with TeamWorkspace(self.db) as tw:
                            tw.scoped_claim_artifact(
                                Principal(self.project, worker),
                                guard.session,
                                task_id="task_b",
                                expected_assignment_id=t_row["active_assignment_id"],
                                expected_epoch=t_row["active_epoch"],
                                project_scope=plan.project_scope,
                                task_scope=orch.tasks["task_b"].task_scope,
                                native_scope=self.profiles[guard.session].scope,
                                artifact_id="art_b",
                                rel_path="mod_b.py",
                            )
                            tw.scoped_write_artifact(
                                Principal(self.project, worker),
                                guard.session,
                                task_id="task_b",
                                expected_assignment_id=t_row["active_assignment_id"],
                                expected_epoch=t_row["active_epoch"],
                                project_scope=plan.project_scope,
                                task_scope=orch.tasks["task_b"].task_scope,
                                native_scope=self.profiles[guard.session].scope,
                                artifact_id="art_b",
                                content="def mul_two(x):\n    return x * 2\n",
                                expected_version=0,
                                expected_epoch_sm=1,
                            )
                    return TerminalEvidence(guard.session, l.request_id, receipt.native_turn_id, "completed", "test")

                return _observe

            return _prepare

        completed = orch.run_wave(self.guards, prepare_factory, max_seconds=3)
        self.assertEqual(completed, 1)
        self.assertEqual(orch.task_state("task_b")["exec_state"], "completed")
        self.assertEqual(orch.task_state("task_a")["exec_state"], "not_started")

        # Independent review of task_b: self-review by ag-2 must be rejected; codex-1 approves.
        with self.assertRaises(PermissionError):
            orch.team.record_independent_review(
                Principal(self.project, "ag-2"),
                self.workers["ag-2"],
                task_id="task_b",
                artifact_id="art_b",
                expected_version=1,
                verdict="approved",
                summary="self review",
            )
        orch.team.record_independent_review(
            Principal(self.project, "codex-1"),
            self.workers["codex-1"],
            task_id="task_b",
            artifact_id="art_b",
            expected_version=1,
            verdict="approved",
            summary="verified by codex",
        )
        orch.accept_task("task_b", test_evidence_sha256="e" * 64)

        # Hand off task_b from ag-2 (epoch 1) to codex-1 (epoch 2) with artifact ownership transfer.
        orch.handoff_task(
            "task_b",
            from_worker=Principal(self.project, "ag-2"),
            from_session=self.workers["ag-2"],
            to_worker=Principal(self.project, "codex-1"),
            to_session=self.workers["codex-1"],
            artifact_ids=("art_b",),
            prior_exited_verified=True,
            prior_exit_evidence="turn completed",
            note="handoff to codex",
        )
        self.assertEqual(orch.task_state("task_b")["active_epoch"], 2)
        # Old worker ag-2 at epoch 1 is strictly rejected on scoped_write_artifact.
        with self.assertRaisesRegex(PermissionError, "stale"):
            orch.team.scoped_write_artifact(
                Principal(self.project, "ag-2"),
                self.workers["ag-2"],
                task_id="task_b",
                expected_assignment_id=orch.task_state("task_b")["active_assignment_id"],
                expected_epoch=1,
                project_scope=plan.project_scope,
                task_scope=orch.tasks["task_b"].task_scope,
                native_scope=self.profiles[self.workers["ag-2"]].scope,
                artifact_id="art_b",
                content="stale write",
                expected_version=1,
                expected_epoch_sm=1,
            )

        # Release ag-1 and finish task_a.
        orch.coord.release(
            Principal(self.project, "ag-1"),
            self.guards["ag-1"],
            native_idle=True,
            history_reconciled=True,
        )
        self.assertEqual(orch.run_wave(self.guards, prepare_factory, max_seconds=3), 1)
        self.assertEqual(orch.task_state("task_a")["exec_state"], "completed")

    def test_a08_parallel_engineering_dag_delegation_substitution_and_real_unittest(self):
        plan = self._build_plan(parallel=2, include_delegate=True)
        orch = self._start_orch(plan)
        barrier = threading.Barrier(2)

        def prepare_factory(worker, guard, t_row):
            tid = t_row["task_id"]
            ap_idx = t_row["approach_index"]

            def _prepare(lease):
                if tid in ("task_a", "task_b") and ap_idx == 0 and t_row["attempt_index"] == 1:
                    # Prove true parallel execution of task_a and task_b!
                    barrier.wait(timeout=3)

                def _observe(l, receipt):
                    if tid == "task_b" and ap_idx == 0:
                        return TerminalEvidence(guard.session, l.request_id, receipt.native_turn_id, "failed", "test")
                    with closing(
                        TeamOrchestrator.restore(
                            self.db,
                            project=self.project,
                            approval=orch.approval,
                            registry=self.registry,
                            observe_profile=lambda adp, s: self.profiles[s],
                        )
                    ) as local_orch:
                        art_map = {
                            "task_a": ("art_a", "mod_a.py", "def add_one(x: int) -> int:\n    return x + 1\n"),
                            "task_b": ("art_b", "mod_b.py", "def mul_two(x: int) -> int:\n    return x * 2\n"),
                            "task_int": (
                                "art_int",
                                "integrate.py",
                                "from mod_a import add_one\nfrom mod_b import mul_two\n\ndef pipeline(x: int) -> int:\n    return mul_two(add_one(x))\n",
                            ),
                            "task_sub": ("art_sub", "sub.txt", "helper ok\n"),
                        }
                        art_id, rel, code = art_map[tid]
                        p_w = Principal(self.project, worker)
                        try:
                            local_orch.team.sm.claim_artifact(p_w, guard.session, art_id, rel, task_id=tid)
                        except Exception:
                            pass
                        snap = local_orch.team.sm._row_to_snapshot(local_orch.team.sm._artifact_row(self.project, art_id))
                        local_orch.team.sm.write_artifact(
                            p_w,
                            guard.session,
                            art_id,
                            code,
                            expected_version=snap.version,
                            expected_epoch=snap.ownership_epoch,
                            task_id=tid,
                        )
                    return TerminalEvidence(guard.session, l.request_id, receipt.native_turn_id, "completed", "test")

                return _observe

            return _prepare

        # Wave 1: task_a & task_b run in parallel (Barrier(2) proves concurrency). task_b fails on bad_ap.
        self.assertEqual(orch.run_wave(self.guards, prepare_factory, max_seconds=5), 2)
        self.assertEqual(orch.task_state("task_a")["exec_state"], "completed")
        self.assertEqual(orch.task_state("task_b")["exec_state"], "failed")
        # task_int cannot schedule before task_a & task_b are both independently accepted.
        self.assertEqual(orch.schedule_ready(), ())

        # Substitute local approach for task_b within original bounds.
        next_ap = orch.substitute_local_approach("task_b", failure_reason="initial approach failed")
        self.assertEqual(next_ap.approach_id, "good_ap")
        self.assertEqual(orch.run_wave(self.guards, prepare_factory, max_seconds=5), 1)
        self.assertEqual(orch.task_state("task_b")["exec_state"], "completed")

        # Independent review + acceptance of task_a and task_b.
        for tid, art_id in (("task_a", "art_a"), ("task_b", "art_b")):
            author = orch.task_state(tid)["active_worker"]
            reviewer = next(w for w in self.workers if w != author)
            orch.team.record_independent_review(
                Principal(self.project, reviewer),
                self.workers[reviewer],
                task_id=tid,
                artifact_id=art_id,
                expected_version=1,
                verdict="approved",
                summary=f"approved {tid}",
            )
            orch.accept_task(tid, test_evidence_sha256=hashlib.sha256(tid.encode()).hexdigest())

        # Controlled delegation from task_a -> task_sub (to codex-1).
        a_worker = orch.task_state("task_a")["active_worker"]
        orch.propose_delegation(
            parent_task_id="task_a",
            child_task_id="task_sub",
            parent_worker=Principal(self.project, a_worker),
            parent_session=self.workers[a_worker],
            target_worker=Principal(self.project, "codex-1"),
            target_session=self.workers["codex-1"],
        )

        # Wave 3: task_int (now deps satisfied) + task_sub run.
        self.assertEqual(orch.run_wave(self.guards, prepare_factory, max_seconds=5), 2)
        int_author = orch.task_state("task_int")["active_worker"]
        int_reviewer = next(w for w in self.workers if w != int_author)
        orch.team.record_independent_review(
            Principal(self.project, int_reviewer),
            self.workers[int_reviewer],
            task_id="task_int",
            artifact_id="art_int",
            expected_version=1,
            verdict="approved",
            summary="approved integration",
        )

        # Run real Python unittest against the generated workspace modules!
        test_file = self.root / "test_pipeline_verify.py"
        test_file.write_text(
            "import unittest\n"
            "from integrate import pipeline\n"
            "class Verify(unittest.TestCase):\n"
            "    def test_pipe(self):\n"
            "        self.assertEqual(pipeline(4), 10)\n",
            encoding="utf-8",
        )
        proc = subprocess.run(
            [sys.executable, "-m", "unittest", "test_pipeline_verify.py", "-q"],
            cwd=str(self.root),
            capture_output=True,
            text=True,
            timeout=10,
        )
        self.assertEqual(proc.returncode, 0, proc.stderr)
        ev_sha = hashlib.sha256((proc.stdout + proc.stderr).encode()).hexdigest()
        orch.accept_task("task_int", test_evidence_sha256=ev_sha)
        orch.accept_task("task_sub", test_evidence_sha256=ev_sha)
        self.assertEqual(orch.coord._one("SELECT state FROM p4_goals WHERE project=?", self.project)[0], "completed")

    def test_a09_budget_caps_recursive_delegation_and_unverifiable_provider_metrics(self):
        plan = self._build_plan(max_turns=2, max_delegates=0, max_substitutions=0, include_delegate=True)
        orch = self._start_orch(plan)
        usage = orch.budget_usage()
        self.assertFalse(usage["unverifiable_metrics"]["provider_cost_usd"]["observable"])
        self.assertFalse(usage["unverifiable_metrics"]["provider_cost_usd"]["enforced"])

        # Schedule consumes all 2 turns (task_a, task_b).
        self.assertEqual(len(orch.schedule_ready()), 2)
        self.assertEqual(orch.budget_usage()["turns_used"], 2)
        # Additional schedule returns empty because turns exhausted.
        self.assertEqual(orch.schedule_ready(), ())

        # Delegation with max_delegates=0 must fail before any side effect.
        with self.assertRaisesRegex(PermissionError, "delegate budget exhausted|completed"):
            orch.propose_delegation(
                parent_task_id="task_a",
                child_task_id="task_sub",
                parent_worker=Principal(self.project, "ag-1"),
                parent_session=self.workers["ag-1"],
                target_worker=Principal(self.project, "codex-1"),
                target_session=self.workers["codex-1"],
            )

    def test_a10_detached_local_service_completion_lock_pause_and_unknown_recovery(self):
        plan = self._build_plan(parallel=2, include_delegate=False)
        orch = self._start_orch(plan)
        orch.close()

        # 1. Run LocalTeamService in a truly detached subprocess (stdin=DEVNULL, start_new_session=True).
        proc = subprocess.Popen(
            [
                sys.executable,
                "-m",
                "multi_harness.scheduling.local_service",
                "run-detached-demo",
                "--db",
                str(self.db),
                "--approval",
                goal_fingerprint(plan),
                "--workspace",
                str(self.root),
                "--max-seconds",
                "15",
            ],
            cwd=str(Path(__file__).resolve().parents[1]),
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            start_new_session=True,
        )
        out, err = proc.communicate(timeout=20)
        self.assertEqual(proc.returncode, 0, f"stderr={err}\nstdout={out}")
        summary = json.loads(out.strip().splitlines()[-1])
        self.assertEqual(summary["state"], "completed")
        status_doc = read_status(self.db)
        self.assertEqual(status_doc["state"], "completed")
        self.assertFalse(status_doc["unverifiable_metrics"]["provider_cost_usd"]["enforced"])

        # Verify generated files execute cleanly under real python unittest.
        verify = subprocess.run(
            [sys.executable, "-c", "from integrate import pipeline; assert pipeline(5) == 12"],
            cwd=str(self.root),
            capture_output=True,
            text=True,
            timeout=5,
        )
        self.assertEqual(verify.returncode, 0, verify.stderr)

    def test_a10_service_host_lock_pause_resume_and_unknown_freeze(self):
        plan = self._build_plan(parallel=1, include_delegate=False)
        orch = self._start_orch(plan)
        approval = orch.approval

        # 1. Exclusive HostLock rejects second concurrent service.
        svc = LocalTeamService(
            self.db,
            project=self.project,
            approval=approval,
            registry=self.registry,
            observe_profile=lambda adp, s: self.profiles[s],
            guards=self.guards,
            prepare_factory=lambda w, g, r: (lambda l: (lambda *_: TerminalEvidence(g.session, l.request_id, "t", "completed", "x"))),
        )
        with HostLock(self.db), self.assertRaises(BlockingIOError):
            svc.run(max_seconds=2)

        # 2. Control pause stops before dispatch; resume allows execution.
        write_control(self.db, "pause", actor="operator", reason="inspect")
        paused_ckpt = svc.run(max_seconds=2)
        self.assertEqual(paused_ckpt.state, "paused")
        self.assertEqual(paused_ckpt.turns_dispatched, 0)

        # 3. Unknown task freezes service cleanly without replay until authoritative reconcile.
        orch.schedule_ready()
        lease = orch.coord.claim(Principal(self.project, "ag-1"), self.guards["ag-1"])
        orch.coord.submit(lease, self.guards["ag-1"])
        write_control(self.db, "resume", actor="operator", reason="resume after pause")
        blocked_ckpt = svc.run(max_seconds=2, recover_fenced_host=True)
        self.assertEqual(blocked_ckpt.state, "blocked_unknown")
        self.assertEqual(len(self.adapter.calls), 1)

        # While task_a is unknown, substitution, handoff, and re-enqueue with new ID are strictly denied.
        with self.assertRaisesRegex(PermissionError, "failed execution|unknown"):
            orch.substitute_local_approach("task_a", failure_reason="forbidden while unknown")
        with self.assertRaisesRegex(PermissionError, "unknown"):
            orch.handoff_task(
                "task_a",
                from_worker=Principal(self.project, "ag-1"),
                from_session=self.workers["ag-1"],
                to_worker=Principal(self.project, "codex-1"),
                to_session=self.workers["codex-1"],
                prior_exited_verified=True,
                prior_exit_evidence="invalid",
            )

        # Authoritative reconcile of unknown -> completed after verifying native turn succeeded.
        orch.team.sm.claim_artifact(
            Principal(self.project, "ag-1"),
            self.workers["ag-1"],
            "art_a",
            "mod_a.py",
            task_id="task_a",
        )
        orch.team.sm.write_artifact(
            Principal(self.project, "ag-1"),
            self.workers["ag-1"],
            "art_a",
            "def add_one(x):\n    return x + 1\n",
            expected_version=0,
            expected_epoch=1,
            task_id="task_a",
        )
        orch.team.record_independent_review(
            Principal(self.project, "codex-1"),
            self.workers["codex-1"],
            task_id="task_a",
            artifact_id="art_a",
            expected_version=1,
            verdict="approved",
            summary="verified reconciled output",
        )
        orch.coord.reconcile(
            Principal(self.project, "ag-1"),
            self.workers["ag-1"],
            lease.task,
            lease.request_id,
            result="completed",
            evidence="verified completed on native session",
            authoritative=True,
            prior_executor_fenced=True,
        )
        orch.accept_task("task_a", test_evidence_sha256="a" * 64)
        # Next run sees task_a accepted and executes task_b (including fallback) to completion.
        def ok_factory(w, g, r):
            tid = r["task_id"]
            def _prep(l):
                def _obs(l2, rec):
                    if tid in ("task_b", "task_int"):
                        from multi_harness.team_workspace import TeamWorkspace
                        art_id = "art_b" if tid == "task_b" else "art_int"
                        rel = "mod_b.py" if tid == "task_b" else "integrate.py"
                        with TeamWorkspace(self.db) as tw:
                            tw.sm.claim_artifact(Principal(self.project, w), g.session, art_id, rel, task_id=tid)
                            tw.sm.write_artifact(
                                Principal(self.project, w),
                                g.session,
                                art_id,
                                f"# {tid}\n",
                                expected_version=0,
                                expected_epoch=1,
                                task_id=tid,
                            )
                            reviewer = next(k for k in self.workers if k != w)
                            tw.record_independent_review(
                                Principal(self.project, reviewer),
                                self.workers[reviewer],
                                task_id=tid,
                                artifact_id=art_id,
                                expected_version=1,
                                verdict="approved",
                                summary="ok",
                            )
                    return TerminalEvidence(g.session, l2.request_id, rec.native_turn_id, "completed", "ok")
                return _obs
            return _prep

        # Re-bind a fresh SessionGuard for ag-1 after verifying native session idle & reconciled history.
        fresh_ag1 = SessionGuard(self.adapter, self.workers["ag-1"])
        fresh_ag1.activate(native_idle=True, history_reconciled=True)
        resumed_guards = dict(self.guards)
        resumed_guards["ag-1"] = fresh_ag1

        svc2 = LocalTeamService(
            self.db,
            project=self.project,
            approval=approval,
            registry=self.registry,
            observe_profile=lambda adp, s: self.profiles[s],
            guards=resumed_guards,
            prepare_factory=ok_factory,
        )
        ckpt2 = svc2.run(
            max_seconds=5,
            on_task_completed=lambda o, tid, r: o.accept_task(tid, test_evidence_sha256="f" * 64),
            auto_substitute_failed=True,
        )
        self.assertEqual(ckpt2.state, "completed")
        self.assertEqual(orch.task_state("task_a")["acceptance_state"], "approved")
        self.assertEqual(orch.task_state("task_b")["acceptance_state"], "approved")

    def test_codex_handoff_in_flight_immutability_late_receipt_and_peer_message_budget(self):
        plan = self._build_plan(parallel=2, max_turns=6, max_peer_messages=1, include_delegate=True)
        orch = self._start_orch(plan)
        orch.schedule_ready()
        lease_a = orch.coord.claim(Principal(self.project, "ag-1"), self.guards["ag-1"])
        receipt_a = orch.coord.submit(lease_a, self.guards["ag-1"])
        orch.coord.read_from_active(Principal(self.project, "ag-1"), self.workers["ag-1"], lease_a.request_id, lease_a.task)

        # Switch lead from ag-1 to codex-1 while task_a is busy on ag-1.
        orch.resources.set_lead_support(
            self.project,
            lead_workers=["codex-1"],
            support_workers=["ag-1", "ag-2"],
            operator="op",
        )
        # In-flight task_a remains bound to ag-1; attempting to re-seed or duplicate-submit is denied.
        with self.assertRaises((PermissionError, ValueError)):
            orch.coord.seed(Principal(self.project, "host"), lease_a.task, "codex-1", "hijack")
        # Late/mismatched terminal observation for wrong request_id is rejected and does not touch task_a.
        with self.assertRaises(RuntimeError):
            orch.coord.finish(
                lease_a,
                self.guards["ag-1"],
                TerminalEvidence(self.workers["ag-1"], "wrong-req-id", receipt_a.native_turn_id, "completed", "late"),
            )
        self.assertEqual(orch.coord.inspect(self.project, lease_a.task)["phase"], "busy")

        # Send 1 bounded peer message within budget, then 2nd peer message is denied by budget.
        orch.send_peer_message(
            source_task_id="task_a",
            sender=Principal(self.project, "ag-1"),
            sender_session=self.workers["ag-1"],
            delivery_token=lease_a.request_id,
            message_id="peer_msg_1",
            recipient=Principal(self.project, "codex-1"),
            body="please check mod_a",
        )
        self.assertEqual(orch.budget_usage()["peer_messages_used"], 1)
        with self.assertRaisesRegex(PermissionError, "peer message budget exhausted"):
            orch.send_peer_message(
                source_task_id="task_a",
                sender=Principal(self.project, "ag-1"),
                sender_session=self.workers["ag-1"],
                delivery_token=lease_a.request_id,
                message_id="peer_msg_2",
                recipient=Principal(self.project, "codex-1"),
                body="over budget",
            )
        self.assertEqual(len(orch.coord.mailbox_events(self.project, "peer_msg_1")), 1)
        self.assertEqual(len(orch.coord.mailbox_events(self.project, "peer_msg_2")), 0)

        # Finish task_a, then verify recursive delegation (delegate -> delegate) and permission widening fail.
        orch.coord.finish(
            lease_a,
            self.guards["ag-1"],
            TerminalEvidence(self.workers["ag-1"], lease_a.request_id, receipt_a.native_turn_id, "completed", "ok"),
        )
        orch._sync_from_coord()
        with self.assertRaises(PermissionError):
            orch.team.derive_child_scope(
                self.project,
                "task_a",
                parent_scope=orch.tasks["task_a"].task_scope,
                requested_scope=PermissionScope(
                    self.project,
                    self.tools,
                    frozenset({"integrate.py"}),  # outside parent mod_a.py
                    True,
                    role="sub_helper",
                    task_id="task_sub",
                ),
                child_task_id="task_sub",
                child_worker="codex-1",
                parent_worker=Principal(self.project, "ag-1"),
                parent_session=self.workers["ag-1"],
            )

    def test_live_window_proposal_does_not_inherit_closed_grant(self):
        prop = build_live_window_proposal(project=self.project, goal_summary="P4 live check")
        self.assertTrue(prop["requires_operator_approval"])
        self.assertFalse(prop["inherits_closed_grant"])
        self.assertEqual(prop["bounds"]["allowed_tools"], ["get_message", "list_workers", "send_message"])

    def test_blocker1_concurrent_peer_message_delegation_and_substitution_budgets(self):
        from concurrent.futures import ThreadPoolExecutor
        from unittest.mock import patch

        # 1a. Concurrent peer messages with max_peer_messages=1 under Barrier(2)
        plan = self._build_plan(parallel=2, max_turns=12, max_peer_messages=1, max_delegates=1, max_substitutions=1, include_delegate=False)
        orch = self._start_orch(plan)
        orch.schedule_ready()
        la = orch.coord.claim(Principal(self.project, "ag-1"), self.guards["ag-1"])
        lb = orch.coord.claim(Principal(self.project, "ag-2"), self.guards["ag-2"])
        ra = orch.coord.submit(la, self.guards["ag-1"])
        rb = orch.coord.submit(lb, self.guards["ag-2"])
        orch.coord.read_from_active(Principal(self.project, "ag-1"), self.workers["ag-1"], la.request_id, la.task)
        orch.coord.read_from_active(Principal(self.project, "ag-2"), self.workers["ag-2"], lb.request_id, lb.task)

        barrier = threading.Barrier(2)
        orig_budget = TeamOrchestrator.budget_usage

        def synced_budget(self_o):
            res = orig_budget(self_o)
            barrier.wait(timeout=3)
            return res

        def send_one(tid, worker, lease, mid):
            with closing(
                TeamOrchestrator.restore(
                    self.db,
                    project=self.project,
                    approval=orch.approval,
                    registry=self.registry,
                    observe_profile=lambda adp, s: self.profiles[s],
                )
            ) as o2:
                try:
                    return o2.send_peer_message(
                        source_task_id=tid,
                        sender=Principal(self.project, worker),
                        sender_session=self.workers[worker],
                        delivery_token=lease.request_id,
                        message_id=mid,
                        recipient=Principal(self.project, "codex-1"),
                        body="concurrent msg " + mid,
                    )
                except PermissionError as exc:
                    return f"DENIED:{exc}"

        with patch.object(TeamOrchestrator, "budget_usage", synced_budget):
            with ThreadPoolExecutor(max_workers=2) as pool:
                f0 = pool.submit(send_one, "task_a", "ag-1", la, "peer0")
                f1 = pool.submit(send_one, "task_b", "ag-2", lb, "peer1")
                results = [f0.result(timeout=5), f1.result(timeout=5)]
        ok_msgs = [r for r in results if not str(r).startswith("DENIED:")]
        denied_msgs = [r for r in results if str(r).startswith("DENIED:")]
        self.assertEqual(len(ok_msgs), 1, results)
        self.assertEqual(len(denied_msgs), 1, results)
        self.assertEqual(orch.budget_usage()["peer_messages_used"], 1)
        self.assertEqual(
            orch.coord.db.execute("SELECT count(*) FROM coord_mailbox_events WHERE operation='send'").fetchone()[0],
            1,
        )

        # Finish task_a and task_b with failed status to test concurrent substitution budget=1.
        orch.coord.finish(la, self.guards["ag-1"], TerminalEvidence(self.workers["ag-1"], la.request_id, ra.native_turn_id, "failed", "t"))
        orch.coord.finish(lb, self.guards["ag-2"], TerminalEvidence(self.workers["ag-2"], lb.request_id, rb.native_turn_id, "failed", "t"))
        # Add a second approach to task_a dynamically in spec_json for concurrent substitution test
        with orch._tx():
            spec_a = json.loads(orch.task_state("task_a")["spec_json"])
            spec_a["approaches"].append({"approach_id": "ap2", "summary": "alt", "body": "alt a", "instruction": None})
            orch.coord.db.execute("UPDATE p4_tasks SET spec_json=? WHERE project=? AND task_id='task_a'", (json.dumps(spec_a), self.project))

        sub_barrier = threading.Barrier(2)

        def synced_sub_budget(self_o):
            res = orig_budget(self_o)
            sub_barrier.wait(timeout=3)
            return res

        def sub_one(tid):
            with closing(
                TeamOrchestrator.restore(
                    self.db,
                    project=self.project,
                    approval=orch.approval,
                    registry=self.registry,
                    observe_profile=lambda adp, s: self.profiles[s],
                )
            ) as o2:
                try:
                    return o2.substitute_local_approach(tid, failure_reason="concurrent sub").approach_id
                except PermissionError as exc:
                    return f"DENIED:{exc}"

        with patch.object(TeamOrchestrator, "budget_usage", synced_sub_budget):
            with ThreadPoolExecutor(max_workers=2) as pool:
                s0 = pool.submit(sub_one, "task_a")
                s1 = pool.submit(sub_one, "task_b")
                sub_res = [s0.result(timeout=5), s1.result(timeout=5)]
        self.assertEqual(sum(not str(r).startswith("DENIED:") for r in sub_res), 1, sub_res)
        self.assertEqual(orch.budget_usage()["substitutions_used"], 1)

        # 1b. Concurrent delegation with max_delegates=1 under Barrier(2)
        tmp2 = tempfile.TemporaryDirectory()
        self.addCleanup(tmp2.cleanup)
        db2 = Path(tmp2.name).resolve() / "deleg.sqlite"
        base_plan = self._build_plan(parallel=2, max_turns=10, max_delegates=1, include_delegate=True)
        extra_del = TaskSpec(
            task_id="task_sub2",
            role_id="sub_helper",
            objective="Second bounded sub-task",
            task_scope=PermissionScope(
                self.project,
                frozenset({"get_message", "claim_artifact", "write_artifact"}),
                frozenset({"sub.txt"}),
                True,
                role="sub_helper",
                task_id="task_sub2",
            ),
            required_limits=frozenset(),
            required_tools=frozenset({"write_artifact"}),
            require_independent_review=False,
            expected_artifact_id="art_sub2",
            approaches=(LocalApproach("sub_ap2", "write sub2", "write sub.txt"),),
            max_attempts=1,
            kind="delegate",
            parent_task_id="task_b",
        )
        # Allow task_b to delegate as well
        plan2 = replace(base_plan, tasks=base_plan.tasks + (extra_del,))
        o_del = TeamOrchestrator(
            db2,
            plan=plan2,
            approval=goal_fingerprint(plan2),
            registry=self.registry,
            observe_profile=lambda adp, s: self.profiles[s],
        )
        self.addCleanup(o_del.close)
        o_del.install_goal(Path(tmp2.name).resolve(), self.host_session)
        for w in ("ag-1", "ag-2", "codex-1"):
            o_del.register_member(
                Principal(self.project, w),
                self.workers[w],
                peers=[k for k in ("ag-1", "ag-2", "codex-1") if k != w],
                priority=100 if w == "ag-1" else (80 if w == "ag-2" else 20),
            )
        o_del.schedule_ready()
        g_a = SessionGuard(self.adapter, self.workers["ag-1"])
        g_a.activate(native_idle=True, history_reconciled=True)
        g_b = SessionGuard(self.adapter, self.workers["ag-2"])
        g_b.activate(native_idle=True, history_reconciled=True)
        l_a = o_del.coord.claim(Principal(self.project, "ag-1"), g_a)
        l_b = o_del.coord.claim(Principal(self.project, "ag-2"), g_b)
        r_a = o_del.coord.submit(l_a, g_a)
        r_b = o_del.coord.submit(l_b, g_b)
        o_del.coord.finish(l_a, g_a, TerminalEvidence(self.workers["ag-1"], l_a.request_id, r_a.native_turn_id, "completed", "ok"))
        o_del.coord.finish(l_b, g_b, TerminalEvidence(self.workers["ag-2"], l_b.request_id, r_b.native_turn_id, "completed", "ok"))

        del_barrier = threading.Barrier(2)

        def synced_del_budget(self_o):
            res = orig_budget(self_o)
            del_barrier.wait(timeout=3)
            return res

        def del_one(parent_tid, child_tid, pw):
            with closing(
                TeamOrchestrator.restore(
                    db2,
                    project=self.project,
                    approval=o_del.approval,
                    registry=self.registry,
                    observe_profile=lambda adp, s: self.profiles[s],
                )
            ) as o2:
                try:
                    return o2.propose_delegation(
                        parent_task_id=parent_tid,
                        child_task_id=child_tid,
                        parent_worker=Principal(self.project, pw),
                        parent_session=self.workers[pw],
                        target_worker=Principal(self.project, "codex-1"),
                        target_session=self.workers["codex-1"],
                    )
                except PermissionError as exc:
                    return f"DENIED:{exc}"

        with patch.object(TeamOrchestrator, "budget_usage", synced_del_budget):
            with ThreadPoolExecutor(max_workers=2) as pool:
                d0 = pool.submit(del_one, "task_a", "task_sub", "ag-1")
                d1 = pool.submit(del_one, "task_b", "task_sub2", "ag-2")
                del_res = [d0.result(timeout=5), d1.result(timeout=5)]
        self.assertEqual(sum(not str(r).startswith("DENIED:") for r in del_res), 1, del_res)
        self.assertEqual(o_del.budget_usage()["delegates_used"], 1)

    def test_blocker2_mid_wave_pause_stops_second_task_and_resumes_once(self):
        plan = self._build_plan(parallel=1, include_delegate=False)
        orch = self._start_orch(plan)
        orch.close()
        approval = goal_fingerprint(plan)

        def prepare_factory(worker, guard, t_row):
            tid = t_row["task_id"]

            def _prep(lease):
                def _obs(l, receipt):
                    if len(self.adapter.calls) == 1:
                        write_control(self.db, "pause", actor="operator", reason="pause after first")
                    return TerminalEvidence(guard.session, l.request_id, receipt.native_turn_id, "completed", "ok")

                return _obs

            return _prep

        svc = LocalTeamService(
            self.db,
            project=self.project,
            approval=approval,
            registry=self.registry,
            observe_profile=lambda adp, s: self.profiles[s],
            guards=self.guards,
            prepare_factory=prepare_factory,
        )
        ckpt = svc.run(max_seconds=2, auto_substitute_failed=False)
        self.assertEqual(ckpt.state, "paused")
        self.assertEqual(len(self.adapter.calls), 1)

        with closing(
            TeamOrchestrator.restore(
                self.db,
                project=self.project,
                approval=approval,
                registry=self.registry,
                observe_profile=lambda adp, s: self.profiles[s],
            )
        ) as check_orch:
            self.assertEqual(check_orch.task_state("task_a")["exec_state"], "completed")
            self.assertEqual(check_orch.task_state("task_b")["exec_state"], "not_started")
            self.assertEqual(check_orch.coord.inspect(self.project, "task_b__a1")["phase"], "pending")

        # Resume -> second task runs once and completes (no duplicate first task).
        write_control(self.db, "resume", actor="operator", reason="resume")
        fresh_guards = {}
        for w, s in self.workers.items():
            g = SessionGuard(self.adapter, s)
            g.activate(native_idle=True, history_reconciled=True)
            fresh_guards[w] = g
        svc2 = LocalTeamService(
            self.db,
            project=self.project,
            approval=approval,
            registry=self.registry,
            observe_profile=lambda adp, s: self.profiles[s],
            guards=fresh_guards,
            prepare_factory=prepare_factory,
        )
        ckpt2 = svc2.run(
            max_seconds=2,
            on_task_completed=lambda o, tid, r: None,
            auto_substitute_failed=False,
        )
        self.assertEqual(len(self.adapter.calls), 2)
        with closing(
            TeamOrchestrator.restore(
                self.db,
                project=self.project,
                approval=approval,
                registry=self.registry,
                observe_profile=lambda adp, s: self.profiles[s],
            )
        ) as check_orch2:
            self.assertEqual(check_orch2.task_state("task_b")["exec_state"], "completed")

    def test_blocker3_expired_deadline_blocks_already_queued_run_wave_and_mid_wave(self):
        short_deadline = time.time_ns() + 300_000_000  # 300ms
        base = self._build_plan(parallel=1, include_delegate=False)
        plan = replace(base, budget=replace(base.budget, deadline_ns=short_deadline))
        orch = self._start_orch(plan)
        scheduled = orch.schedule_ready()
        self.assertEqual(set(scheduled), {"task_a", "task_b"})
        time.sleep(0.35)

        def prepare_factory(worker, guard, t_row):
            return lambda lease: (
                lambda l, rec: TerminalEvidence(guard.session, l.request_id, rec.native_turn_id, "completed", "ok")
            )

        res = orch.run_wave(self.guards, prepare_factory, max_seconds=1)
        self.assertEqual(res, 0)
        self.assertEqual(len(self.adapter.calls), 0)
        self.assertEqual(orch.coord.db.execute("SELECT count(*) FROM dispatch_attempts").fetchone()[0], 0)

    def test_blocker4_peer_message_end_to_end_delivery_read_receipt_and_terminal(self):
        plan = self._build_plan(parallel=1, max_turns=6, max_peer_messages=2, include_delegate=False)
        orch = self._start_orch(plan)
        orch.schedule_ready()
        lease_a = orch.coord.claim(Principal(self.project, "ag-1"), self.guards["ag-1"])
        receipt_a = orch.coord.submit(lease_a, self.guards["ag-1"])
        orch.coord.read_from_active(Principal(self.project, "ag-1"), self.workers["ag-1"], lease_a.request_id, lease_a.task)

        orch.send_peer_message(
            source_task_id="task_a",
            sender=Principal(self.project, "ag-1"),
            sender_session=self.workers["ag-1"],
            delivery_token=lease_a.request_id,
            message_id="peer_msg_1",
            recipient=Principal(self.project, "codex-1"),
            body="please inspect mod_a",
        )
        orch.coord.finish(
            lease_a,
            self.guards["ag-1"],
            TerminalEvidence(self.workers["ag-1"], lease_a.request_id, receipt_a.native_turn_id, "completed", "ok"),
        )

        # Deliver peer_msg_1 to codex-1 via run_wave; codex-1 reads it via read_from_active.
        def prepare_factory(worker, guard, t_row):
            tid = t_row["task_id"]

            def _prep(lease):
                def _obs(l, rec):
                    if tid == "peer_msg_1":
                        with closing(
                            TeamOrchestrator.restore(
                                self.db,
                                project=self.project,
                                approval=orch.approval,
                                registry=self.registry,
                                observe_profile=lambda adp, s: self.profiles[s],
                            )
                        ) as o2:
                            o2.coord.read_from_active(
                                Principal(self.project, worker),
                                guard.session,
                                l.request_id,
                                l.task,
                            )
                    return TerminalEvidence(guard.session, l.request_id, rec.native_turn_id, "completed", "ok")

                return _obs

            return _prep

        completed = orch.run_wave(self.guards, prepare_factory, max_seconds=3)
        self.assertGreaterEqual(completed, 1)
        self.assertEqual(orch.coord.inspect(self.project, "peer_msg_1")["phase"], "completed")
        p4_msg = orch.task_state("peer_msg_1")
        self.assertEqual(p4_msg["exec_state"], "completed")
        self.assertEqual(p4_msg["comm_state"], "read_verified")
        read_evs = [e for e in orch.coord.mailbox_events(self.project, "peer_msg_1") if e["operation"] == "read"]
        self.assertEqual(len(read_evs), 1)
        self.assertEqual(read_evs[0]["actor"], "codex-1")
        orch.accept_task("peer_msg_1", test_evidence_sha256="d" * 64)
        self.assertEqual(orch.task_state("peer_msg_1")["acceptance_state"], "approved")

    def test_blocker5_pending_queue_handoff_rejected_without_stale_lease_or_double_charge(self):
        plan = self._build_plan(parallel=1, include_delegate=False)
        orch = self._start_orch(plan)
        orch.schedule_ready()
        before_usage = orch.budget_usage()
        before_asg = orch.team.active_assignment(self.project, "task_a")
        self.assertEqual(before_asg.worker, "ag-1")
        self.assertEqual(orch.coord.inspect(self.project, "task_a__a1")["phase"], "pending")

        with self.assertRaisesRegex(PermissionError, "pending"):
            orch.handoff_task(
                "task_a",
                from_worker=Principal(self.project, "ag-1"),
                from_session=self.workers["ag-1"],
                to_worker=Principal(self.project, "codex-1"),
                to_session=self.workers["codex-1"],
                artifact_ids=(),
                prior_exited_verified=True,
                prior_exit_evidence="fixture",
            )
        self.assertEqual(orch.team.active_assignment(self.project, "task_a"), before_asg)
        self.assertEqual(orch.budget_usage(), before_usage)

        def ok_prep(worker, guard, t_row):
            return lambda lease: (
                lambda l, rec: TerminalEvidence(guard.session, l.request_id, rec.native_turn_id, "completed", "ok")
            )

        self.assertEqual(orch.run_wave(self.guards, ok_prep, max_seconds=3), 2)
        self.assertEqual(orch.task_state("task_a")["exec_state"], "completed")
        self.assertEqual(orch.task_state("task_b")["exec_state"], "completed")

    def test_recheck1_pause_inside_prepare_factory_blocks_first_submit_and_resumes_both(self):
        plan = self._build_plan(parallel=1, include_delegate=False)
        orch = self._start_orch(plan)
        orch.close()
        approval = goal_fingerprint(plan)

        paused_once = {"done": False}

        def prepare_factory(worker, guard, t_row):
            if not paused_once["done"]:
                paused_once["done"] = True
                write_control(self.db, "pause", actor="operator", reason="pause inside prepare_factory")

            def _prep(lease):
                return lambda l, rec: TerminalEvidence(guard.session, l.request_id, rec.native_turn_id, "completed", "ok")

            return _prep

        svc = LocalTeamService(
            self.db,
            project=self.project,
            approval=approval,
            registry=self.registry,
            observe_profile=lambda adp, s: self.profiles[s],
            guards=self.guards,
            prepare_factory=prepare_factory,
        )
        ckpt = svc.run(max_seconds=2, auto_substitute_failed=False)
        self.assertEqual(ckpt.state, "paused")
        self.assertEqual(len(self.adapter.calls), 0)
        with closing(
            TeamOrchestrator.restore(
                self.db,
                project=self.project,
                approval=approval,
                registry=self.registry,
                observe_profile=lambda adp, s: self.profiles[s],
            )
        ) as check_orch:
            self.assertEqual(check_orch.coord.db.execute("SELECT count(*) FROM dispatch_attempts").fetchone()[0], 0)
            self.assertEqual(check_orch.coord.inspect(self.project, "task_a__a1")["phase"], "pending")
            self.assertEqual(check_orch.coord.inspect(self.project, "task_b__a1")["phase"], "pending")

        write_control(self.db, "resume", actor="operator", reason="resume after prepare pause")
        fresh_guards = {}
        for w, s in self.workers.items():
            g = SessionGuard(self.adapter, s)
            g.activate(native_idle=True, history_reconciled=True)
            fresh_guards[w] = g
        svc2 = LocalTeamService(
            self.db,
            project=self.project,
            approval=approval,
            registry=self.registry,
            observe_profile=lambda adp, s: self.profiles[s],
            guards=fresh_guards,
            prepare_factory=prepare_factory,
        )
        ckpt2 = svc2.run(max_seconds=3, on_task_completed=lambda o, tid, r: None, auto_substitute_failed=False)
        self.assertEqual(len(self.adapter.calls), 2)
        with closing(
            TeamOrchestrator.restore(
                self.db,
                project=self.project,
                approval=approval,
                registry=self.registry,
                observe_profile=lambda adp, s: self.profiles[s],
            )
        ) as check_orch2:
            self.assertEqual(check_orch2.task_state("task_a")["exec_state"], "completed")
            self.assertEqual(check_orch2.task_state("task_b")["exec_state"], "completed")

    def test_recheck2_handoff_requeue_budget_exhausted_preserves_assignment_and_concurrency(self):
        from concurrent.futures import ThreadPoolExecutor
        from unittest.mock import patch

        plan = self._build_plan(parallel=1, max_turns=2, include_delegate=False)
        orch = self._start_orch(plan)

        def ok_prep(worker, guard, t_row):
            return lambda lease: (
                lambda l, rec: TerminalEvidence(guard.session, l.request_id, rec.native_turn_id, "completed", "ok")
            )

        self.assertEqual(orch.run_wave(self.guards, ok_prep, max_seconds=3), 2)
        before_asg = orch.team.active_assignment(self.project, "task_a")
        before_state = orch.task_state("task_a")
        self.assertEqual(before_asg.worker, "ag-1")
        self.assertEqual(before_asg.epoch, 1)

        with self.assertRaisesRegex(PermissionError, "turn budget exhausted"):
            orch.handoff_task(
                "task_a",
                from_worker=Principal(self.project, "ag-1"),
                from_session=self.workers["ag-1"],
                to_worker=Principal(self.project, "codex-1"),
                to_session=self.workers["codex-1"],
                artifact_ids=(),
                prior_exited_verified=True,
                prior_exit_evidence="turn completed",
                requeue=True,
            )
        self.assertEqual(orch.team.active_assignment(self.project, "task_a"), before_asg)
        self.assertEqual(orch.task_state("task_a")["active_worker"], "ag-1")
        self.assertEqual(orch.task_state("task_a")["active_epoch"], 1)
        self.assertEqual(orch.budget_usage()["turns_used"], 2)

        # Concurrent handoff(requeue=True) with 1 remaining turn: only 1 succeeds, the other preserves original owner/epoch.
        tmp2 = tempfile.TemporaryDirectory()
        self.addCleanup(tmp2.cleanup)
        db2 = Path(tmp2.name).resolve() / "handoff_conc.sqlite"
        plan2 = self._build_plan(parallel=2, max_turns=3, include_delegate=False)
        orch2 = TeamOrchestrator(
            db2,
            plan=plan2,
            approval=goal_fingerprint(plan2),
            registry=self.registry,
            observe_profile=lambda adp, s: self.profiles[s],
        )
        self.addCleanup(orch2.close)
        orch2.install_goal(Path(tmp2.name).resolve(), self.host_session)
        g2 = {}
        for w in ("ag-1", "ag-2", "codex-1"):
            orch2.register_member(
                Principal(self.project, w),
                self.workers[w],
                peers=[k for k in ("ag-1", "ag-2", "codex-1") if k != w],
                priority=100 if w == "ag-1" else (80 if w == "ag-2" else 20),
            )
            sg = SessionGuard(self.adapter, self.workers[w])
            sg.activate(native_idle=True, history_reconciled=True)
            g2[w] = sg
        self.assertEqual(orch2.run_wave(g2, ok_prep, max_seconds=3), 2)

        barrier = threading.Barrier(2)
        orig_budget = TeamOrchestrator.budget_usage

        def synced_budget(self_o):
            res = orig_budget(self_o)
            barrier.wait(timeout=3)
            return res

        def do_handoff(tid, from_w, to_w):
            with closing(
                TeamOrchestrator.restore(
                    db2,
                    project=self.project,
                    approval=orch2.approval,
                    registry=self.registry,
                    observe_profile=lambda adp, s: self.profiles[s],
                )
            ) as o2:
                try:
                    o2.handoff_task(
                        tid,
                        from_worker=Principal(self.project, from_w),
                        from_session=self.workers[from_w],
                        to_worker=Principal(self.project, to_w),
                        to_session=self.workers[to_w],
                        artifact_ids=(),
                        prior_exited_verified=True,
                        prior_exit_evidence="turn completed",
                        requeue=True,
                    )
                    return "OK"
                except PermissionError as exc:
                    return f"DENIED:{exc}"

        w_a = orch2.task_state("task_a")["active_worker"]
        w_b = orch2.task_state("task_b")["active_worker"]
        with patch.object(TeamOrchestrator, "budget_usage", synced_budget):
            with ThreadPoolExecutor(max_workers=2) as pool:
                fa = pool.submit(do_handoff, "task_a", w_a, "codex-1")
                fb = pool.submit(do_handoff, "task_b", w_b, "codex-1")
                res = [fa.result(timeout=5), fb.result(timeout=5)]
        self.assertEqual(sum(r == "OK" for r in res), 1, res)
        self.assertEqual(sum(r.startswith("DENIED:") for r in res), 1, res)
        self.assertEqual(orch2.budget_usage()["turns_used"], 3)

    def test_recheck3_peer_message_assign_role_failure_leaves_no_pending_or_budget_leak(self):
        from unittest.mock import patch

        plan = self._build_plan(parallel=1, max_turns=6, max_peer_messages=2, include_delegate=False)
        orch = self._start_orch(plan)
        orch.schedule_ready()
        lease_a = orch.coord.claim(Principal(self.project, "ag-1"), self.guards["ag-1"])
        receipt_a = orch.coord.submit(lease_a, self.guards["ag-1"])
        orch.coord.read_from_active(Principal(self.project, "ag-1"), self.workers["ag-1"], lease_a.request_id, lease_a.task)

        before_turns = orch.budget_usage()["turns_used"]
        with patch.object(orch.team, "assign_role", side_effect=PermissionError("injected assign_role failure")):
            with self.assertRaisesRegex(PermissionError, "injected assign_role failure"):
                orch.send_peer_message(
                    source_task_id="task_a",
                    sender=Principal(self.project, "ag-1"),
                    sender_session=self.workers["ag-1"],
                    delivery_token=lease_a.request_id,
                    message_id="peer_msg_1",
                    recipient=Principal(self.project, "codex-1"),
                    body="should rollback cleanly",
                )
        # Zero budget leak, zero pending message, zero coord_tasks, zero events, zero p4_tasks, zero assignments.
        self.assertEqual(orch.budget_usage()["peer_messages_used"], 0)
        self.assertEqual(orch.budget_usage()["turns_used"], before_turns)
        self.assertIsNone(orch.coord._one("SELECT 1 FROM messages WHERE project=? AND message_id='peer_msg_1'", self.project))
        self.assertIsNone(orch.coord._one("SELECT 1 FROM coord_tasks WHERE project=? AND message_id='peer_msg_1'", self.project))
        self.assertIsNone(orch.coord._one("SELECT 1 FROM p4_tasks WHERE project=? AND task_id='peer_msg_1'", self.project))
        self.assertEqual(len(orch.coord.mailbox_events(self.project, "peer_msg_1")), 0)

        # Retry without injected error succeeds cleanly with no duplicate messages or extra charges.
        orch.send_peer_message(
            source_task_id="task_a",
            sender=Principal(self.project, "ag-1"),
            sender_session=self.workers["ag-1"],
            delivery_token=lease_a.request_id,
            message_id="peer_msg_1",
            recipient=Principal(self.project, "codex-1"),
            body="please inspect mod_a",
        )
        self.assertEqual(orch.budget_usage()["peer_messages_used"], 1)
        self.assertEqual(orch.budget_usage()["turns_used"], before_turns + 1)
        orch.coord.finish(
            lease_a,
            self.guards["ag-1"],
            TerminalEvidence(self.workers["ag-1"], lease_a.request_id, receipt_a.native_turn_id, "completed", "ok"),
        )
        # Deliver peer_msg_1 & task_b cleanly via run_wave.
        def prep(worker, guard, t_row):
            tid = t_row["task_id"]
            def _p(lease):
                def _obs(l, rec):
                    if tid == "peer_msg_1":
                        with closing(
                            TeamOrchestrator.restore(
                                self.db,
                                project=self.project,
                                approval=orch.approval,
                                registry=self.registry,
                                observe_profile=lambda adp, s: self.profiles[s],
                            )
                        ) as o2:
                            o2.coord.read_from_active(Principal(self.project, worker), guard.session, l.request_id, l.task)
                    return TerminalEvidence(guard.session, l.request_id, rec.native_turn_id, "completed", "ok")
                return _obs
            return _p

        orch.run_wave(self.guards, prep, max_seconds=3)
        self.assertEqual(orch.task_state("peer_msg_1")["comm_state"], "read_verified")
        self.assertEqual(orch.task_state("peer_msg_1")["exec_state"], "completed")

    def _run_crash_child(self, approval: str, code_body: str) -> int:
        script = (
            "import os, sys, uuid\n"
            "from pathlib import Path\n"
            "from unittest.mock import patch\n"
            "from multi_harness.adapter import SessionRef\n"
            "from multi_harness.message_store import Principal\n"
            "from multi_harness.permission_boundary import NativePermissionProfile, PermissionScope\n"
            "from multi_harness.registry import AdapterRegistry, Scope\n"
            "from multi_harness.scheduling.orchestrator import TeamOrchestrator\n"
            f"db = Path({str(self.db)!r})\n"
            f"proj = {self.project!r}\n"
            f"approval = {approval!r}\n"
            f"deadline = {self.deadline!r}\n"
            f"tools = frozenset({sorted(self.tools)!r})\n"
            f"paths = frozenset({sorted(self.paths)!r})\n"
            "pscope = PermissionScope(proj, tools, paths, True)\n"
            "class Dummy:\n"
            "    def send(self, s, p, *, request_id=None):\n"
            "        raise RuntimeError('no send expected')\n"
            "reg = AdapterRegistry()\n"
            "adp = Dummy()\n"
            "profs = {}\n"
            "workers = {}\n"
            f"raw_w = { {w: (s.harness, s.runner, s.native_id) for w, s in self.workers.items()}!r}\n"
            "seen = set()\n"
            "for w, (h, r, nid) in raw_w.items():\n"
            "    s = SessionRef(h, r, proj, nid)\n"
            "    workers[w] = s\n"
            "    sk = Scope.of(s)\n"
            "    if sk not in seen:\n"
            "        reg.install(sk, adp)\n"
            "        seen.add(sk)\n"
            "    reg.bind(s)\n"
            "    profs[s] = NativePermissionProfile(h, s, 'v1', 'a'*64, 'b'*64, deadline, pscope, frozenset(), (), ('test',))\n"
            "orch = TeamOrchestrator.restore(db, project=proj, approval=approval, registry=reg, observe_profile=lambda a, s: profs[s])\n"
            + code_body
        )
        proc = subprocess.run(
            [sys.executable, "-c", script],
            cwd=str(Path(__file__).resolve().parents[1]),
            capture_output=True,
            text=True,
            timeout=15,
        )
        return proc.returncode

    def test_crash_recovery1_handoff_requeue_exit_after_handoff_assignment(self):
        plan = self._build_plan(parallel=1, max_turns=6, include_delegate=False)
        orch = self._start_orch(plan)

        def ok_prep(worker, guard, t_row):
            return lambda lease: (
                lambda l, rec: TerminalEvidence(guard.session, l.request_id, rec.native_turn_id, "completed", "ok")
            )

        self.assertEqual(orch.run_wave(self.guards, ok_prep, max_seconds=3), 2)
        self.assertEqual(orch.budget_usage()["turns_used"], 2)
        from_w = orch.task_state("task_a")["active_worker"]
        to_w = "codex-1" if from_w != "codex-1" else "ag-2"
        orch.close()

        rc = self._run_crash_child(
            goal_fingerprint(plan),
            f"""
orig = orch.team.handoff_assignment
def crash_after(*a, **kw):
    res = orig(*a, **kw)
    os._exit(71)
with patch.object(orch.team, 'handoff_assignment', side_effect=crash_after):
    orch.handoff_task(
        'task_a',
        from_worker=Principal(proj, {from_w!r}),
        from_session=workers[{from_w!r}],
        to_worker=Principal(proj, {to_w!r}),
        to_session=workers[{to_w!r}],
        artifact_ids=(),
        prior_exited_verified=True,
        prior_exit_evidence='turn completed',
        requeue=True,
    )
""",
        )
        self.assertEqual(rc, 71)

        with closing(
            TeamOrchestrator.restore(
                self.db,
                project=self.project,
                approval=goal_fingerprint(plan),
                registry=self.registry,
                observe_profile=lambda adp, s: self.profiles[s],
            )
        ) as rec:
            # Run recovery twice consecutively with should_stop=lambda: True (no new dispatches).
            self.assertEqual(rec.run_wave(self.guards, ok_prep, max_seconds=2, recover_fenced_host=True, should_stop=lambda: True), 0)
            self.assertEqual(rec.run_wave(self.guards, ok_prep, max_seconds=2, recover_fenced_host=True, should_stop=lambda: True), 0)
            asg = rec.team.active_assignment(self.project, "task_a")
            st = rec.task_state("task_a")
            self.assertEqual(asg.worker, to_w)
            self.assertEqual(asg.epoch, 2)
            self.assertEqual(st["active_worker"], to_w)
            self.assertEqual(st["active_epoch"], 2)
            self.assertEqual(st["active_assignment_id"], asg.assignment_id)
            self.assertEqual(st["dispatch_state"], "completed")
            self.assertEqual(rec.budget_usage()["turns_used"], 2)
            self.assertEqual(rec.coord.db.execute("SELECT count(*) FROM coord_tasks WHERE project=?", (self.project,)).fetchone()[0], 2)

            # Ambiguous crash state (no active assignment in tw_assignments) freezes safely without refund.
            with rec._tx():
                rec.coord.db.execute(
                    "UPDATE tw_assignments SET state='revoked' WHERE project=? AND task_id='task_a' AND state='active'",
                    (self.project,),
                )
                rec.coord.db.execute(
                    "INSERT INTO p4_reservations VALUES ('ambig1',?,?, 'handoff', 'active', ?, 1, 0, 0, 1, 1, 1)",
                    (
                        self.project,
                        "task_a",
                        json.dumps({"prev_dispatch_state": "completed", "requeue": True, "before_assignment_id": "x", "before_epoch": 1}),
                    ),
                )
            self.assertEqual(rec.cleanup_aborted_reservations(prior_executor_fenced=True), 1)
            self.assertEqual(rec.task_state("task_a")["dispatch_state"], "frozen")
            self.assertEqual(rec.task_state("task_a")["exec_state"], "unknown")
            self.assertEqual(rec.budget_usage()["turns_used"], 2)

    def test_crash_recovery2_peer_message_exit_after_assign_role_revokes_orphan_assignment(self):
        plan = self._build_plan(parallel=1, max_turns=6, max_peer_messages=2, include_delegate=False)
        orch = self._start_orch(plan)
        orch.schedule_ready()
        lease_a = orch.coord.claim(Principal(self.project, "ag-1"), self.guards["ag-1"])
        receipt_a = orch.coord.submit(lease_a, self.guards["ag-1"])
        orch.coord.read_from_active(Principal(self.project, "ag-1"), self.workers["ag-1"], lease_a.request_id, lease_a.task)
        orch.close()

        rc = self._run_crash_child(
            goal_fingerprint(plan),
            f"""
orig = orch.team.assign_role
def crash_after(*a, **kw):
    res = orig(*a, **kw)
    os._exit(71)
with patch.object(orch.team, 'assign_role', side_effect=crash_after):
    orch.send_peer_message(
        source_task_id='task_a',
        sender=Principal(proj, 'ag-1'),
        sender_session=workers['ag-1'],
        delivery_token={lease_a.request_id!r},
        message_id='peer_msg_1',
        recipient=Principal(proj, 'codex-1'),
        body='hello',
    )
""",
        )
        self.assertEqual(rc, 71)

        def prep(worker, guard, t_row):
            tid = t_row["task_id"]
            def _p(lease):
                def _obs(l, rec):
                    if tid == "peer_msg_1":
                        with closing(
                            TeamOrchestrator.restore(
                                self.db,
                                project=self.project,
                                approval=goal_fingerprint(plan),
                                registry=self.registry,
                                observe_profile=lambda adp, s: self.profiles[s],
                            )
                        ) as o2:
                            o2.coord.read_from_active(Principal(self.project, worker), guard.session, l.request_id, l.task)
                    return TerminalEvidence(guard.session, l.request_id, rec.native_turn_id, "completed", "ok")
                return _obs
            return _p

        with closing(
            TeamOrchestrator.restore(
                self.db,
                project=self.project,
                approval=goal_fingerprint(plan),
                registry=self.registry,
                observe_profile=lambda adp, s: self.profiles[s],
            )
        ) as rec:
            rec.run_wave(self.guards, prep, max_seconds=2, recover_fenced_host=True, should_stop=lambda: True)
            rec.run_wave(self.guards, prep, max_seconds=2, recover_fenced_host=True, should_stop=lambda: True)
            self.assertEqual(rec.budget_usage()["turns_used"], 2)
            self.assertEqual(rec.budget_usage()["peer_messages_used"], 0)
            with self.assertRaises(KeyError):
                rec.team.active_assignment(self.project, "peer_msg_1")
            # Re-sending with the exact same message_id='peer_msg_1' succeeds cleanly!
            rec.send_peer_message(
                source_task_id="task_a",
                sender=Principal(self.project, "ag-1"),
                sender_session=self.workers["ag-1"],
                delivery_token=lease_a.request_id,
                message_id="peer_msg_1",
                recipient=Principal(self.project, "codex-1"),
                body="hello retry after recovery",
            )
            rec.coord.finish(
                lease_a,
                self.guards["ag-1"],
                TerminalEvidence(self.workers["ag-1"], lease_a.request_id, receipt_a.native_turn_id, "completed", "ok"),
            )
            rec.run_wave(self.guards, prep, max_seconds=3)
            self.assertEqual(rec.task_state("peer_msg_1")["comm_state"], "read_verified")
            self.assertEqual(rec.task_state("peer_msg_1")["exec_state"], "completed")

    def test_crash_recovery3_live_writer_fenced_and_interleaved_abort_no_phantom_or_double_refund(self):
        from unittest.mock import patch

        plan = self._build_plan(parallel=1, max_turns=6, max_peer_messages=2, include_delegate=False)
        orch = self._start_orch(plan)
        orch.schedule_ready()
        lease_a = orch.coord.claim(Principal(self.project, "ag-1"), self.guards["ag-1"])
        receipt_a = orch.coord.submit(lease_a, self.guards["ag-1"])
        orch.coord.read_from_active(Principal(self.project, "ag-1"), self.workers["ag-1"], lease_a.request_id, lease_a.task)

        # (a) Live writer paused after assign_role must block recovery from a second connection.
        entered = threading.Event()
        proceed = threading.Event()
        err_box = []

        def sender_fn():
            try:
                with closing(
                    TeamOrchestrator.restore(
                        self.db,
                        project=self.project,
                        approval=orch.approval,
                        registry=self.registry,
                        observe_profile=lambda adp, s: self.profiles[s],
                    )
                ) as o_sender:
                    orig_assign = o_sender.team.assign_role

                    def paused_assign(*a, **kw):
                        res = orig_assign(*a, **kw)
                        entered.set()
                        proceed.wait(timeout=5)
                        return res

                    with patch.object(o_sender.team, "assign_role", side_effect=paused_assign):
                        o_sender.send_peer_message(
                            source_task_id="task_a",
                            sender=Principal(self.project, "ag-1"),
                            sender_session=self.workers["ag-1"],
                            delivery_token=lease_a.request_id,
                            message_id="peer_msg_1",
                            recipient=Principal(self.project, "codex-1"),
                            body="live writer msg",
                        )
            except BaseException as exc:
                err_box.append(exc)
                entered.set()

        t = threading.Thread(target=sender_fn)
        t.start()
        self.assertTrue(entered.wait(timeout=5))
        with closing(
            TeamOrchestrator.restore(
                self.db,
                project=self.project,
                approval=orch.approval,
                registry=self.registry,
                observe_profile=lambda adp, s: self.profiles[s],
            )
        ) as second:
            with self.assertRaisesRegex(RuntimeError, "active reservation writer still live"):
                second.run_wave(self.guards, lambda *_: (lambda l: (lambda *__: None)), max_seconds=1, recover_fenced_host=True, should_stop=lambda: True)
        proceed.set()
        t.join(timeout=5)
        self.assertEqual(err_box, [])
        self.assertEqual(orch.budget_usage()["peer_messages_used"], 1)
        self.assertEqual(orch.budget_usage()["turns_used"], 3)
        self.assertIsNotNone(orch.coord._task(self.project, "peer_msg_1"))

        # (b) Interleaved abort before Stage 3: if reservation is marked aborted + refunded externally,
        # send_peer_message fails Stage 3 with zero phantom coord_tasks and zero double-refund.
        def abort_before_stage3(p, s, rid, mid, rec, body):
            with orch._tx():
                orch.coord.db.execute(
                    "UPDATE p4_reservations SET status='aborted' WHERE project=? AND task_id='peer_msg_2'",
                    (self.project,),
                )
                orch.coord.db.execute(
                    "DELETE FROM p4_tasks WHERE project=? AND task_id='peer_msg_2'",
                    (self.project,),
                )
                orch.coord.db.execute(
                    "UPDATE p4_budget_usage SET turns_used=turns_used-1, peer_messages_used=peer_messages_used-1 WHERE project=?",
                    (self.project,),
                )
            raise PermissionError("simulated send_from_active failure after external abort")

        with patch.object(orch.coord, "send_from_active", side_effect=abort_before_stage3):
            with self.assertRaisesRegex(PermissionError, "reservation aborted|simulated"):
                orch.send_peer_message(
                    source_task_id="task_a",
                    sender=Principal(self.project, "ag-1"),
                    sender_session=self.workers["ag-1"],
                    delivery_token=lease_a.request_id,
                    message_id="peer_msg_2",
                    recipient=Principal(self.project, "codex-1"),
                    body="should not double refund",
                )
        self.assertEqual(orch.budget_usage()["turns_used"], 3)
        self.assertEqual(orch.budget_usage()["peer_messages_used"], 1)
        self.assertIsNone(orch.coord._task(self.project, "peer_msg_2"))

    def test_crash_recovery4_local_service_recover_fenced_host_runs_reservation_cleanup(self):
        plan = self._build_plan(parallel=1, max_turns=6, max_peer_messages=2, include_delegate=False)
        orch = self._start_orch(plan)
        orch.schedule_ready()
        lease_a = orch.coord.claim(Principal(self.project, "ag-1"), self.guards["ag-1"])
        receipt_a = orch.coord.submit(lease_a, self.guards["ag-1"])
        orch.coord.read_from_active(Principal(self.project, "ag-1"), self.workers["ag-1"], lease_a.request_id, lease_a.task)
        orch.close()

        rc = self._run_crash_child(
            goal_fingerprint(plan),
            f"""
orig = orch.team.assign_role
def crash_after(*a, **kw):
    res = orig(*a, **kw)
    os._exit(71)
with patch.object(orch.team, 'assign_role', side_effect=crash_after):
    orch.send_peer_message(
        source_task_id='task_a',
        sender=Principal(proj, 'ag-1'),
        sender_session=workers['ag-1'],
        delivery_token={lease_a.request_id!r},
        message_id='peer_msg_1',
        recipient=Principal(proj, 'codex-1'),
        body='hello',
    )
""",
        )
        self.assertEqual(rc, 71)

        with closing(
            TeamOrchestrator.restore(
                self.db,
                project=self.project,
                approval=goal_fingerprint(plan),
                registry=self.registry,
                observe_profile=lambda adp, s: self.profiles[s],
            )
        ) as o_fin:
            o_fin.coord.finish(
                lease_a,
                self.guards["ag-1"],
                TerminalEvidence(self.workers["ag-1"], lease_a.request_id, receipt_a.native_turn_id, "completed", "ok"),
            )
        write_control(self.db, "pause", actor="operator", reason="inspect recovery")
        svc = LocalTeamService(
            self.db,
            project=self.project,
            approval=goal_fingerprint(plan),
            registry=self.registry,
            observe_profile=lambda adp, s: self.profiles[s],
            guards=self.guards,
            prepare_factory=lambda *_: (lambda l: (lambda *__: None)),
        )
        ckpt = svc.run(max_seconds=2, recover_fenced_host=True)
        self.assertEqual(ckpt.state, "paused")
        self.assertEqual(ckpt.budget_usage["turns_used"], 2)
        self.assertEqual(ckpt.budget_usage["peer_messages_used"], 0)
        with closing(
            TeamOrchestrator.restore(
                self.db,
                project=self.project,
                approval=goal_fingerprint(plan),
                registry=self.registry,
                observe_profile=lambda adp, s: self.profiles[s],
            )
        ) as check_o:
            with self.assertRaises(KeyError):
                check_o.team.active_assignment(self.project, "peer_msg_1")

    def test_w2_single_wave_parallel_and_independent_observation_windows(self):
        base_plan = self._build_plan(parallel=2, max_turns=6, max_peer_messages=1, include_delegate=False)
        plan = replace(
            base_plan,
            tasks=tuple(replace(t, expected_artifact_id=None, require_independent_review=False) for t in base_plan.tasks),
        )
        orch = self._start_orch(plan)
        orch.close()
        approval = goal_fingerprint(plan)

        root_barrier = threading.Barrier(2)
        wave_log = []
        accepted_before_peer = []

        def prepare_factory(worker, guard, t_row):
            tid = t_row["task_id"]

            def _prep(lease):
                started_at = time.monotonic()
                if tid in ("task_a", "task_b"):
                    root_barrier.wait(timeout=3)

                def _obs(l, rec):
                    elapsed = time.monotonic() - started_at
                    if tid in ("task_a", "task_b"):
                        if elapsed < 0.7:
                            return None
                        if tid == "task_a":
                            with closing(
                                TeamOrchestrator.restore(
                                    self.db,
                                    project=self.project,
                                    approval=approval,
                                    registry=self.registry,
                                    observe_profile=lambda adp, s: self.profiles[s],
                                )
                            ) as o2:
                                o2.coord.read_from_active(
                                    Principal(self.project, worker),
                                    guard.session,
                                    l.request_id,
                                    l.task,
                                )
                                if "peer_w2" not in o2.tasks:
                                    o2.send_peer_message(
                                        source_task_id="task_a",
                                        sender=Principal(self.project, worker),
                                        sender_session=guard.session,
                                        delivery_token=l.request_id,
                                        message_id="peer_w2",
                                        recipient=Principal(self.project, "codex-1"),
                                        body="check mod_a",
                                    )
                        wave_log.append((tid, elapsed))
                        return TerminalEvidence(guard.session, l.request_id, rec.native_turn_id, "completed", "ok")
                    # peer_w2 runs in wave 2 with its own full 1s window; needs 0.6s and reads inbound message
                    if elapsed < 0.6:
                        return None
                    with closing(
                        TeamOrchestrator.restore(
                            self.db,
                            project=self.project,
                            approval=approval,
                            registry=self.registry,
                            observe_profile=lambda adp, s: self.profiles[s],
                        )
                    ) as o2:
                        o2.coord.read_from_active(
                            Principal(self.project, worker),
                            guard.session,
                            l.request_id,
                            l.task,
                        )
                    wave_log.append((tid, elapsed))
                    return TerminalEvidence(guard.session, l.request_id, rec.native_turn_id, "completed", "ok")

                return _obs

            return _prep

        def on_done(o, tid, row):
            if tid in ("task_a", "task_b") and "peer_w2" in o.all_task_states():
                accepted_before_peer.append((tid, o.task_state("peer_w2")["exec_state"]))
            o.accept_task(tid, test_evidence_sha256="ab" * 32)

        svc = LocalTeamService(
            self.db,
            project=self.project,
            approval=approval,
            registry=self.registry,
            observe_profile=lambda adp, s: self.profiles[s],
            guards=self.guards,
            prepare_factory=prepare_factory,
        )
        ckpt = svc.run(max_seconds=6, poll_seconds=0.05, lease_seconds=2, task_seconds=1, on_task_completed=on_done)
        self.assertEqual(ckpt.state, "completed")
        self.assertGreaterEqual(ckpt.waves, 2)
        self.assertEqual(len(accepted_before_peer), 2)
        self.assertTrue(all(st == "not_started" for _, st in accepted_before_peer), accepted_before_peer)
        self.assertEqual({t for t, _ in wave_log}, {"task_a", "task_b", "peer_w2", "task_int"})

    def test_w2_single_wave_fairness_critical_deadline_freeze_and_late_receipt(self):
        # 1. Round-robin fairness under parallel=1 across two lanes with independent windows.
        plan = self._build_plan(parallel=1, max_turns=6, max_peer_messages=0, include_delegate=False)
        orch = self._start_orch(plan)
        orch.schedule_ready()
        order = []

        def fair_factory(worker, guard, t_row):
            tid = t_row["task_id"]

            def _prep(lease):
                t0 = time.monotonic()

                def _obs(l, rec):
                    if time.monotonic() - t0 < 0.55:
                        return None
                    order.append((worker, tid))
                    return TerminalEvidence(guard.session, l.request_id, rec.native_turn_id, "completed", "ok")

                return _obs

            return _prep

        # Two single waves with task_seconds=1, max_seconds=1.5: each gets a fresh 1s window.
        self.assertEqual(orch.run_wave(self.guards, fair_factory, max_seconds=1.5, lease_seconds=2, task_seconds=1, single_wave=True), 1)
        self.assertEqual(orch.run_wave(self.guards, fair_factory, max_seconds=1.5, lease_seconds=2, task_seconds=1, single_wave=True), 1)
        self.assertEqual(len({w for w, _ in order}), 2, order)
        orch.close()

        # 2. Critical task window -> unresolved freeze -> recover_fenced_host=True -> blocked_unknown & late receipt rejected.
        tmp2 = tempfile.TemporaryDirectory()
        self.addCleanup(tmp2.cleanup)
        db2 = Path(tmp2.name).resolve() / "crit.sqlite"
        base = self._build_plan(parallel=1, max_turns=4, max_peer_messages=0, include_delegate=False)
        crit_plan = replace(base, budget=replace(base.budget, deadline_ns=time.time_ns() + 30_000_000_000))
        crit_approval = goal_fingerprint(crit_plan)
        o2 = TeamOrchestrator(
            db2,
            plan=crit_plan,
            approval=crit_approval,
            registry=self.registry,
            observe_profile=lambda adp, s: self.profiles[s],
        )
        o2.install_goal(Path(tmp2.name).resolve(), self.host_session)
        for w, s in self.workers.items():
            o2.register_member(Principal(self.project, w), s, peers=[k for k in self.workers if k != w])
        o2.close()

        svc2 = LocalTeamService(
            db2,
            project=self.project,
            approval=crit_approval,
            registry=self.registry,
            observe_profile=lambda adp, s: self.profiles[s],
            guards=self.guards,
            prepare_factory=lambda w, g, r: (lambda l: (lambda *_: None)),
        )
        with self.assertRaisesRegex(RuntimeError, "runtime halted"):
            svc2.run(max_seconds=0.3, poll_seconds=0.05, lease_seconds=2, task_seconds=1)

        with closing(
            TeamOrchestrator.restore(
                db2,
                project=self.project,
                approval=crit_approval,
                registry=self.registry,
                observe_profile=lambda adp, s: self.profiles[s],
            )
        ) as check_o:
            first_tid = next(t for t, r in check_o.all_task_states().items() if r["active_coord_msg_id"])
            ct = check_o.coord._task(self.project, check_o.task_state(first_tid)["active_coord_msg_id"])
            self.assertEqual(ct["phase"], "busy")
            attempts_before = check_o.coord.db.execute("SELECT count(*) FROM dispatch_attempts").fetchone()[0]
            self.assertEqual(attempts_before, 1)

        # Recover with fresh deadline/guards -> freezes busy turn to unknown, blocks replay, rejects late finish.
        fresh_guards = {}
        for w, s in self.workers.items():
            g = SessionGuard(self.adapter, s)
            g.activate(native_idle=True, history_reconciled=True)
            fresh_guards[w] = g
        svc_rec = LocalTeamService(
            db2,
            project=self.project,
            approval=crit_approval,
            registry=self.registry,
            observe_profile=lambda adp, s: self.profiles[s],
            guards=fresh_guards,
            prepare_factory=lambda *_: (lambda l: (lambda *__: None)),
        )
        ckpt_rec = svc_rec.run(max_seconds=2, recover_fenced_host=True)
        self.assertEqual(ckpt_rec.state, "blocked_unknown")
        with closing(
            TeamOrchestrator.restore(
                db2,
                project=self.project,
                approval=crit_approval,
                registry=self.registry,
                observe_profile=lambda adp, s: self.profiles[s],
            )
        ) as check_o2:
            from multi_harness.coordination import Lease

            self.assertEqual(check_o2.coord.db.execute("SELECT count(*) FROM dispatch_attempts").fetchone()[0], 1)
            with self.assertRaises(RuntimeError):
                check_o2.coord.finish(
                    Lease(Principal(self.project, ct["worker"]), ct["message_id"], ct["request_id"], "fake-tok", time.time_ns() + 10**9),
                    fresh_guards[ct["worker"]],
                    TerminalEvidence(self.workers[ct["worker"]], ct["request_id"], "late-turn", "completed", "late"),
                )

    def test_w2_pause_preserves_in_flight_turns_and_blocks_new_submit_on_resume_no_duplicate(self):
        base_plan = self._build_plan(parallel=2, max_turns=6, max_peer_messages=0, include_delegate=False)
        plan = replace(
            base_plan,
            tasks=tuple(replace(t, expected_artifact_id=None, require_independent_review=False) for t in base_plan.tasks),
        )
        orch = self._start_orch(plan)
        orch.close()
        approval = goal_fingerprint(plan)

        barrier = threading.Barrier(2)
        b_polls = {"n": 0}

        def prepare_factory(worker, guard, t_row):
            tid = t_row["task_id"]

            def _prep(lease):
                def _obs(l, rec):
                    if tid in ("task_a", "task_b"):
                        if tid == "task_a":
                            barrier.wait(timeout=3)
                            write_control(self.db, "pause", actor="operator", reason="pause mid-parallel")
                            return TerminalEvidence(guard.session, l.request_id, rec.native_turn_id, "completed", "ok")
                        if b_polls["n"] == 0:
                            b_polls["n"] += 1
                            barrier.wait(timeout=3)
                            time.sleep(0.08)
                            return None
                        return TerminalEvidence(guard.session, l.request_id, rec.native_turn_id, "completed", "ok")
                    return TerminalEvidence(guard.session, l.request_id, rec.native_turn_id, "completed", "ok")

                return _obs

            return _prep

        svc = LocalTeamService(
            self.db,
            project=self.project,
            approval=approval,
            registry=self.registry,
            observe_profile=lambda adp, s: self.profiles[s],
            guards=self.guards,
            prepare_factory=prepare_factory,
        )
        ckpt = svc.run(
            max_seconds=2.5,
            lease_seconds=2,
            task_seconds=1,
            poll_seconds=0.02,
            on_task_completed=lambda o, tid, r: o.accept_task(tid, test_evidence_sha256="cd" * 32),
        )
        self.assertEqual(ckpt.state, "paused")
        self.assertEqual(ckpt.task_states["task_a"]["exec_state"], "completed")
        self.assertEqual(ckpt.task_states["task_b"]["exec_state"], "completed")
        self.assertEqual(ckpt.task_states["task_int"]["exec_state"], "not_started")

        # Resume completes task_int without replaying task_a or task_b.
        write_control(self.db, "resume", actor="operator", reason="resume remaining")
        fresh_guards = {}
        for w, s in self.workers.items():
            g = SessionGuard(self.adapter, s)
            g.activate(native_idle=True, history_reconciled=True)
            fresh_guards[w] = g
        svc2 = LocalTeamService(
            self.db,
            project=self.project,
            approval=approval,
            registry=self.registry,
            observe_profile=lambda adp, s: self.profiles[s],
            guards=fresh_guards,
            prepare_factory=prepare_factory,
        )
        ckpt2 = svc2.run(
            max_seconds=2.5,
            lease_seconds=2,
            task_seconds=1,
            poll_seconds=0.02,
            on_task_completed=lambda o, tid, r: o.accept_task(tid, test_evidence_sha256="cd" * 32),
        )
        self.assertEqual(ckpt2.state, "completed")
        with closing(
            TeamOrchestrator.restore(
                self.db,
                project=self.project,
                approval=approval,
                registry=self.registry,
                observe_profile=lambda adp, s: self.profiles[s],
            )
        ) as check_o:
            self.assertEqual(check_o.coord.db.execute("SELECT count(*) FROM dispatch_attempts").fetchone()[0], 3)

    def test_w2_observe_blocking_past_task_or_wave_deadline_freezes_without_replay(self):
        # 2a. Observe blocks 1.18s past task_seconds=1 -> must NOT complete; freezes & preserves evidence.
        plan = self._build_plan(parallel=2, max_turns=6, max_peer_messages=0, include_delegate=False)
        orch = self._start_orch(plan)
        orch.close()
        approval = goal_fingerprint(plan)
        barrier = threading.Barrier(2)

        def slow_task_factory(worker, guard, t_row):
            def _prep(lease):
                def _obs(l, rec):
                    barrier.wait(timeout=3)
                    time.sleep(1.18)
                    return TerminalEvidence(guard.session, l.request_id, rec.native_turn_id, "completed", "late")

                return _obs

            return _prep

        svc = LocalTeamService(
            self.db,
            project=self.project,
            approval=approval,
            registry=self.registry,
            observe_profile=lambda adp, s: self.profiles[s],
            guards=self.guards,
            prepare_factory=slow_task_factory,
        )
        with self.assertRaisesRegex(RuntimeError, "runtime halted"):
            svc.run(max_seconds=2.5, lease_seconds=2, task_seconds=1, poll_seconds=0.02)

        with closing(
            TeamOrchestrator.restore(
                self.db,
                project=self.project,
                approval=approval,
                registry=self.registry,
                observe_profile=lambda adp, s: self.profiles[s],
            )
        ) as check_o:
            for tid in ("task_a", "task_b"):
                self.assertNotEqual(check_o.task_state(tid)["exec_state"], "completed")
            obs_kinds = {
                r[0]
                for r in check_o.coord.db.execute("SELECT kind FROM coord_observations WHERE project=?", (self.project,))
            }
            self.assertIn("late_terminal_ignored", obs_kinds)
            self.assertIn("observer_stopped", obs_kinds)

        fresh_guards = {}
        for w, s in self.workers.items():
            g = SessionGuard(self.adapter, s)
            g.activate(native_idle=True, history_reconciled=True)
            fresh_guards[w] = g
        svc_rec = LocalTeamService(
            self.db,
            project=self.project,
            approval=approval,
            registry=self.registry,
            observe_profile=lambda adp, s: self.profiles[s],
            guards=fresh_guards,
            prepare_factory=slow_task_factory,
        )
        ckpt_rec = svc_rec.run(max_seconds=2, recover_fenced_host=True)
        self.assertEqual(ckpt_rec.state, "blocked_unknown")

        # 2b. Single wave max_seconds=0.25 with observe blocking 0.4s -> must NOT complete; freezes.
        tmp2 = tempfile.TemporaryDirectory()
        self.addCleanup(tmp2.cleanup)
        db2 = Path(tmp2.name).resolve() / "wave_ov.sqlite"
        plan2 = self._build_plan(parallel=1, max_turns=4, max_peer_messages=0, include_delegate=False)
        app2 = goal_fingerprint(plan2)
        o2 = TeamOrchestrator(
            db2,
            plan=plan2,
            approval=app2,
            registry=self.registry,
            observe_profile=lambda adp, s: self.profiles[s],
        )
        o2.install_goal(Path(tmp2.name).resolve(), self.host_session)
        for w, s in self.workers.items():
            o2.register_member(Principal(self.project, w), s, peers=[k for k in self.workers if k != w])
        o2.schedule_ready()

        def wave_slow_factory(worker, guard, t_row):
            def _prep(lease):
                def _obs(l, rec):
                    time.sleep(0.4)
                    return TerminalEvidence(guard.session, l.request_id, rec.native_turn_id, "completed", "late")

                return _obs

            return _prep

        fresh_guards2 = {}
        for w, s in self.workers.items():
            g = SessionGuard(self.adapter, s)
            g.activate(native_idle=True, history_reconciled=True)
            fresh_guards2[w] = g

        with self.assertRaisesRegex(RuntimeError, "runtime halted"):
            o2.run_wave(fresh_guards2, wave_slow_factory, max_seconds=0.25, lease_seconds=2, task_seconds=1, single_wave=True)
        obs2 = {
            r[0]
            for r in o2.coord.db.execute("SELECT kind FROM coord_observations WHERE project=?", (self.project,))
        }
        self.assertIn("late_terminal_ignored", obs2)
        self.assertIn("observer_stopped", obs2)
        self.assertEqual(o2.coord.db.execute("SELECT count(*) FROM coord_tasks WHERE phase='completed'").fetchone()[0], 0)
        o2.close()

    def test_w2_late_correlated_stop_and_project_absolute_deadline_after_make_lanes(self):
        from multi_harness.ag_completion import CorrelatedStop
        from unittest.mock import patch

        # 1. Late CorrelatedStop (> task_seconds=1) records event_id/input_sha256 without native_turn_id and freezes.
        tmp1 = tempfile.TemporaryDirectory()
        self.addCleanup(tmp1.cleanup)
        db1 = Path(tmp1.name).resolve() / "ag_late.sqlite"
        plan1 = self._build_plan(parallel=2, max_turns=6, max_peer_messages=0, include_delegate=False)
        app1 = goal_fingerprint(plan1)
        o1 = TeamOrchestrator(
            db1,
            plan=plan1,
            approval=app1,
            registry=self.registry,
            observe_profile=lambda adp, s: self.profiles[s],
        )
        o1.install_goal(Path(tmp1.name).resolve(), self.host_session)
        for w, s in self.workers.items():
            o1.register_member(Principal(self.project, w), s, peers=[k for k in self.workers if k != w])
        o1.close()

        b1 = threading.Barrier(2)

        def ag_late_factory(worker, guard, t_row):
            def _prep(lease):
                def _obs(l, rec):
                    b1.wait(timeout=3)
                    time.sleep(1.18)
                    return CorrelatedStop(guard.session, l.request_id, "completed", "a" * 32, "b" * 64)

                return _obs

            return _prep

        svc1 = LocalTeamService(
            db1,
            project=self.project,
            approval=app1,
            registry=self.registry,
            observe_profile=lambda adp, s: self.profiles[s],
            guards=self.guards,
            prepare_factory=ag_late_factory,
        )
        with self.assertRaisesRegex(RuntimeError, "runtime halted"):
            svc1.run(max_seconds=2.5, lease_seconds=2, task_seconds=1, poll_seconds=0.02)

        with closing(
            TeamOrchestrator.restore(
                db1,
                project=self.project,
                approval=app1,
                registry=self.registry,
                observe_profile=lambda adp, s: self.profiles[s],
            )
        ) as c1:
            late_rows = [
                json.loads(r[0])
                for r in c1.coord.db.execute(
                    "SELECT payload FROM coord_observations WHERE project=? AND kind='late_terminal_ignored'",
                    (self.project,),
                )
            ]
            self.assertEqual(len(late_rows), 2)
            for p in late_rows:
                self.assertEqual(p.get("event_id"), "a" * 32)
                self.assertEqual(p.get("input_sha256"), "b" * 64)
                self.assertNotIn("native_turn_id", p)
            self.assertEqual(c1.coord.db.execute("SELECT count(*) FROM coord_tasks WHERE phase='completed'").fetchone()[0], 0)

        # 2. Project absolute deadline (650ms) with 0.30s make_lanes overhead + 0.47s observe -> refuses late completion.
        tmp2 = tempfile.TemporaryDirectory()
        self.addCleanup(tmp2.cleanup)
        db2 = Path(tmp2.name).resolve() / "abs_dl.sqlite"
        base2 = self._build_plan(parallel=2, max_turns=6, max_peer_messages=0, include_delegate=False)
        plan2 = replace(base2, budget=replace(base2.budget, deadline_ns=time.time_ns() + 650_000_000))
        app2 = goal_fingerprint(plan2)
        o2 = TeamOrchestrator(
            db2,
            plan=plan2,
            approval=app2,
            registry=self.registry,
            observe_profile=lambda adp, s: self.profiles[s],
        )
        o2.install_goal(Path(tmp2.name).resolve(), self.host_session)
        for w, s in self.workers.items():
            o2.register_member(Principal(self.project, w), s, peers=[k for k in self.workers if k != w])
        o2.close()

        g2 = {}
        for w, s in self.workers.items():
            g = SessionGuard(self.adapter, s)
            g.activate(native_idle=True, history_reconciled=True)
            g2[w] = g
        b2 = threading.Barrier(2)

        def dl_factory(worker, guard, t_row):
            def _prep(lease):
                def _obs(l, rec):
                    b2.wait(timeout=3)
                    time.sleep(0.47)
                    return TerminalEvidence(guard.session, l.request_id, rec.native_turn_id, "completed", "ok")

                return _obs

            return _prep

        orig_make_lanes = TeamOrchestrator.make_lanes

        def slow_make_lanes(self_o, *args, **kwargs):
            lanes = orig_make_lanes(self_o, *args, **kwargs)
            time.sleep(0.30)
            return lanes

        svc2 = LocalTeamService(
            db2,
            project=self.project,
            approval=app2,
            registry=self.registry,
            observe_profile=lambda adp, s: self.profiles[s],
            guards=g2,
            prepare_factory=dl_factory,
        )
        with patch.object(TeamOrchestrator, "make_lanes", slow_make_lanes):
            with self.assertRaisesRegex(RuntimeError, "runtime halted"):
                svc2.run(max_seconds=2.5, lease_seconds=2, task_seconds=1, poll_seconds=0.02)

        with closing(
            TeamOrchestrator.restore(
                db2,
                project=self.project,
                approval=app2,
                registry=self.registry,
                observe_profile=lambda adp, s: self.profiles[s],
            )
        ) as c2:
            self.assertEqual(c2.coord.db.execute("SELECT count(*) FROM coord_tasks WHERE phase='completed'").fetchone()[0], 0)
            obs2 = {
                r[0]
                for r in c2.coord.db.execute("SELECT kind FROM coord_observations WHERE project=?", (self.project,))
            }
            self.assertIn("late_terminal_ignored", obs2)
            self.assertIn("observer_stopped", obs2)

        # 3. Service max_seconds=0.65 (with project deadline +30s), make_lanes 0.30s + observe 0.47s -> refuses late completion.
        tmp3 = tempfile.TemporaryDirectory()
        self.addCleanup(tmp3.cleanup)
        db3 = Path(tmp3.name).resolve() / "svc_dl.sqlite"
        base3 = self._build_plan(parallel=2, max_turns=6, max_peer_messages=0, include_delegate=False)
        plan3 = replace(base3, budget=replace(base3.budget, deadline_ns=time.time_ns() + 30_000_000_000))
        app3 = goal_fingerprint(plan3)
        o3 = TeamOrchestrator(
            db3,
            plan=plan3,
            approval=app3,
            registry=self.registry,
            observe_profile=lambda adp, s: self.profiles[s],
        )
        o3.install_goal(Path(tmp3.name).resolve(), self.host_session)
        for w, s in self.workers.items():
            o3.register_member(Principal(self.project, w), s, peers=[k for k in self.workers if k != w])
        o3.close()

        g3 = {}
        for w, s in self.workers.items():
            g = SessionGuard(self.adapter, s)
            g.activate(native_idle=True, history_reconciled=True)
            g3[w] = g
        b3 = threading.Barrier(2)

        def svc_dl_factory(worker, guard, t_row):
            def _prep(lease):
                def _obs(l, rec):
                    b3.wait(timeout=3)
                    time.sleep(0.47)
                    return TerminalEvidence(guard.session, l.request_id, rec.native_turn_id, "completed", "ok")

                return _obs

            return _prep

        svc3 = LocalTeamService(
            db3,
            project=self.project,
            approval=app3,
            registry=self.registry,
            observe_profile=lambda adp, s: self.profiles[s],
            guards=g3,
            prepare_factory=svc_dl_factory,
        )
        with patch.object(TeamOrchestrator, "make_lanes", slow_make_lanes):
            with self.assertRaisesRegex(RuntimeError, "runtime halted"):
                svc3.run(max_seconds=0.65, lease_seconds=2, task_seconds=1, poll_seconds=0.02)

        with closing(
            TeamOrchestrator.restore(
                db3,
                project=self.project,
                approval=app3,
                registry=self.registry,
                observe_profile=lambda adp, s: self.profiles[s],
            )
        ) as c3:
            self.assertEqual(c3.coord.db.execute("SELECT count(*) FROM coord_tasks WHERE phase='completed'").fetchone()[0], 0)
            obs3 = {
                r[0]
                for r in c3.coord.db.execute("SELECT kind FROM coord_observations WHERE project=?", (self.project,))
            }
            self.assertIn("late_terminal_ignored", obs3)
            self.assertIn("observer_stopped", obs3)

    def test_w2c_concurrency_slot_guard_blocks_extra_dispatch_with_zero_side_effects(self):
        from multi_harness.admission import Denied
        from multi_harness.coordination import Coordination

        plan = self._build_plan(parallel=1, max_turns=4, max_peer_messages=0, include_delegate=False)
        orch = self._start_orch(plan)
        db = self.db
        guards = self.guards
        with orch:
            scheduled = orch.schedule_ready()
            self.assertEqual(scheduled, ("task_a", "task_b"))
            w_a = orch.task_state("task_a")["active_worker"]
            w_b = orch.task_state("task_b")["active_worker"]
            with closing(Coordination(db)) as c:
                lease_a = c.claim(Principal(self.project, w_a), guards[w_a], seconds=30)
                self.assertIsNotNone(lease_a)
            self.assertEqual(orch.active_concurrency_count(), 1)
            before_budget = orch.budget_usage()
            before_tasks = orch.all_task_states()
            with self.assertRaisesRegex(Denied, "concurrency budget exhausted"):
                orch.require_concurrency_slot(task_id="task_b", actor="test")
            self.assertEqual(orch.budget_usage(), before_budget)
            self.assertEqual(orch.all_task_states(), before_tasks)
            lanes = {l.principal.worker: l for l in orch.make_lanes(guards, lambda w, g, r: (lambda l, rec: None))}
            self.assertFalse(lanes[w_b].ready())
            with closing(Coordination(db)) as c:
                c.db.execute(
                    "UPDATE coord_tasks SET phase='leased', token='fake-tok', until_ns=? "
                    "WHERE project=? AND message_id='task_b__a1'",
                    (time.time_ns() + 30 * 10**9, self.project),
                )
                c.db.commit()
                lease_b = c.inspect(self.project, "task_b__a1")
            from multi_harness.coordination import Lease
            fake_lease = Lease(
                Principal(self.project, w_b),
                "task_b__a1",
                lease_b["request_id"],
                "fake-tok",
                lease_b["until_ns"],
            )
            with self.assertRaisesRegex(Denied, "concurrency budget exhausted"):
                lanes[w_b].prepare(fake_lease)
            with closing(Coordination(db)) as c:
                self.assertEqual(c.inspect(self.project, "task_b__a1")["phase"], "pending")
                self.assertEqual(c.inspect(self.project, "task_a__a1")["phase"], "leased")
                self.assertEqual(c.inspect(self.project, "task_a__a1")["token"], lease_a.token)

    def test_w2c_handoff_stale_epoch_rejection_preserves_inflight_and_zero_delta(self):
        from multi_harness.admission import Denied
        from multi_harness.coordination import Coordination

        base = self._build_plan(parallel=1, max_turns=4, max_peer_messages=0, include_delegate=False)
        t_a = replace(base.tasks[0], max_attempts=2)
        plan = replace(base, tasks=(t_a,))
        orch = self._start_orch(plan)
        db = self.db
        guards = self.guards
        with orch:
            orch.schedule_ready()
            with closing(Coordination(db)) as c:
                lease1 = c.claim(Principal(self.project, "ag-1"), guards["ag-1"], seconds=30)
                rec1 = c.submit(lease1, guards["ag-1"])
            with self.assertRaisesRegex(Denied, "cannot handoff task"):
                orch.handoff_task(
                    "task_a",
                    from_worker=Principal(self.project, "ag-1"),
                    from_session=self.workers["ag-1"],
                    to_worker=Principal(self.project, "codex-1"),
                    to_session=self.workers["codex-1"],
                    prior_exited_verified=False,
                    requeue=True,
                )
            with closing(Coordination(db)) as c:
                c.finish(lease1, guards["ag-1"], TerminalEvidence(self.workers["ag-1"], lease1.request_id, rec1.native_turn_id, "completed", "ok"))
            orch._sync_from_coord()
            old_row = orch.task_state("task_a")
            orch.resources.set_lead_support(
                self.project,
                lead_workers=["codex-1"],
                support_workers=["ag-1"],
                operator="operator",
                note="rebalance",
            )
            orch.handoff_task(
                "task_a",
                from_worker=Principal(self.project, "ag-1"),
                from_session=self.workers["ag-1"],
                to_worker=Principal(self.project, "codex-1"),
                to_session=self.workers["codex-1"],
                prior_exited_verified=True,
                prior_exit_evidence="terminal:ag-t1",
                requeue=True,
            )
            before_budget = orch.budget_usage()
            with self.assertRaisesRegex(PermissionError, "stale or mismatched assignment epoch"):
                orch.team.verify_assignment_epoch(
                    self.project,
                    "task_a",
                    expected_assignment_id=old_row["active_assignment_id"],
                    expected_epoch=1,
                    worker=Principal(self.project, "ag-1"),
                    session=self.workers["ag-1"],
                )
            self.assertEqual(orch.budget_usage(), before_budget)
            done = orch.run_wave(
                guards,
                lambda w, g, r: (lambda lease: (lambda l, rec: TerminalEvidence(g.session, l.request_id, rec.native_turn_id, "completed", "ok"))),
                max_seconds=5,
                lease_seconds=10,
                task_seconds=5,
                poll_seconds=0.02,
                single_wave=True,
            )
            self.assertEqual(done, 1)
            row2 = orch.task_state("task_a")
            self.assertEqual((row2["active_worker"], row2["active_epoch"], row2["exec_state"]), ("codex-1", 2, "completed"))

            # Same-worker re-appointment (epoch 3 back to ag-1): old epoch 1 / assignment_id for ag-1 must still be rejected!
            orch.resources.set_lead_support(
                self.project,
                lead_workers=["ag-1"],
                support_workers=["codex-1"],
                operator="operator",
                note="re-appoint ag-1",
            )
            orch.handoff_task(
                "task_a",
                from_worker=Principal(self.project, "codex-1"),
                from_session=self.workers["codex-1"],
                to_worker=Principal(self.project, "ag-1"),
                to_session=self.workers["ag-1"],
                prior_exited_verified=True,
                prior_exit_evidence="terminal:codex-t2",
                requeue=False,
            )
            with self.assertRaisesRegex(PermissionError, "stale or mismatched assignment epoch"):
                orch.team.verify_assignment_epoch(
                    self.project,
                    "task_a",
                    expected_assignment_id=old_row["active_assignment_id"],
                    expected_epoch=1,
                    worker=Principal(self.project, "ag-1"),
                    session=self.workers["ag-1"],
                )

    def test_w2c_a08_gate_negatives_and_second_substitution_exhaustion(self):
        from multi_harness.admission import Denied

        base = self._build_plan(parallel=1, max_turns=6, max_substitutions=1, include_delegate=False)
        t_a = replace(
            base.tasks[0],
            max_attempts=3,
            approaches=(
                LocalApproach("ap1", "ap1", "body1"),
                LocalApproach("ap2", "ap2", "body2"),
                LocalApproach("ap3", "ap3", "body3"),
            ),
        )
        t_b = replace(base.tasks[1], dependencies=("task_a",))
        plan = replace(base, tasks=(t_a, t_b))
        orch = self._start_orch(plan)
        with orch:
            orch.run_wave(
                self.guards,
                lambda w, g, r: (lambda lease: (lambda l, rec: TerminalEvidence(g.session, l.request_id, rec.native_turn_id, "completed", "ok"))),
                max_seconds=5,
                lease_seconds=10,
                task_seconds=5,
                poll_seconds=0.02,
                single_wave=True,
            )
            # 1. Invalid test_evidence_sha256 rejected, task_b stays unscheduled.
            with self.assertRaises(Exception):
                orch.accept_task("task_a", test_evidence_sha256="not-a-sha")
            self.assertEqual(orch.schedule_ready(), ())
            # 2. First substitution allowed (0 -> 1); second substitution must fail with zero side effects!
            orch.mark_review_rejected("task_a", verdict="blocked", reason="first rejection", actor="reviewer")
            orch.substitute_local_approach("task_a", actor="host", failure_reason="first fallback")
            self.assertEqual(orch.budget_usage()["substitutions_used"], 1)
            orch.mark_review_rejected("task_a", verdict="blocked", reason="second rejection", actor="reviewer")
            before_budget = orch.budget_usage()
            before_tasks = orch.all_task_states()
            with self.assertRaisesRegex(Denied, "substitution budget exhausted"):
                orch.substitute_local_approach("task_a", actor="host", failure_reason="over limit")
            self.assertEqual(orch.budget_usage(), before_budget)
            self.assertEqual(orch.all_task_states(), before_tasks)

    def test_w2c_a09_pure_turn_budget_exhaustion_zero_delta(self):
        base = self._build_plan(parallel=2, max_turns=1, max_peer_messages=4, max_delegates=1, include_delegate=False)
        orch = self._start_orch(base)
        with orch:
            scheduled = orch.schedule_ready()
            self.assertEqual(scheduled, ("task_a",))
            before_budget = orch.budget_usage()
            before_tasks = orch.all_task_states()
            self.assertEqual(orch.schedule_ready(), ())
            self.assertEqual(orch.budget_usage(), before_budget)
            strip_ts = lambda d: {k: {fk: fv for fk, fv in r.items() if fk != "updated_ns"} for k, r in d.items()}
            self.assertEqual(strip_ts(orch.all_task_states()), strip_ts(before_tasks))


if __name__ == "__main__":
    unittest.main()
