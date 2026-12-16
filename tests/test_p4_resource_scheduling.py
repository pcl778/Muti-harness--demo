"""P4 resource-aware scheduling tests: manual quota, availability, hard gates, and lead/support switching."""
from __future__ import annotations

from dataclasses import replace
from pathlib import Path
import tempfile
import time
import unittest
import uuid

from multi_harness.adapter import Outcome, Receipt, SessionRef
from multi_harness.coordination import Coordination
from multi_harness.message_store import Principal
from multi_harness.permission_boundary import NativePermissionProfile, PermissionScope
from multi_harness.registry import AdapterRegistry, Scope
from multi_harness.scheduling.resources import ResourceRegistry
from multi_harness.team_workspace import RoleSpec, TeamWorkspace


class _MockAdapter:
    def send(self, session, prompt, *, request_id=None):
        return Receipt(request_id or "r", Outcome.ACCEPTED, "t-" + (request_id or "r"))


class P4ResourceSchedulingTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name).resolve()
        self.db = self.root / "p4_resources.sqlite"
        self.project = "p4-res"
        self.tools = frozenset({"get_message", "list_workers", "send_message", "read_artifact", "write_artifact"})
        self.project_scope = PermissionScope(self.project, self.tools, frozenset({"a.py", "b.py"}), True)
        self.expires = time.time_ns() + 600 * 10**9

        self.coord = Coordination(self.db)
        self.addCleanup(self.coord.close)
        self.team = TeamWorkspace(self.db)
        self.addCleanup(self.team.close)
        self.res = ResourceRegistry(self.db)
        self.addCleanup(self.res.close)

        self.coord.configure(self.project, parallel=2, budget=10, delegates=2, hops=3)
        self.team.sm.register_project(self.project, self.root)
        self.team.define_role(
            RoleSpec(self.project, "dev", "Develop modules", self.tools, frozenset({"a.py", "b.py"}), True, True)
        )
        self.team.define_role(
            RoleSpec(self.project, "auditor", "Read-only audit", frozenset({"get_message", "read_artifact"}), frozenset({"a.py", "b.py"}), False, False)
        )

        self.adapter = _MockAdapter()
        self.registry = AdapterRegistry()
        self.profiles = {}

        self.ag1 = Principal(self.project, "ag-1")
        self.ag2 = Principal(self.project, "ag-2")
        self.codex = Principal(self.project, "codex-1")
        self.s_ag1 = SessionRef("antigravity", "local", self.project, str(uuid.uuid4()))
        self.s_ag2 = SessionRef("antigravity", "local", self.project, str(uuid.uuid4()))
        self.s_codex = SessionRef("codex", "local", self.project, str(uuid.uuid4()))

        installed_scopes = set()
        for p, s, enforced in (
            (self.ag1, self.s_ag1, frozenset()),
            (self.ag2, self.s_ag2, frozenset()),
            (self.codex, self.s_codex, frozenset({"codex.sandbox.read_only"})),
        ):
            scope_key = Scope.of(s)
            if scope_key not in installed_scopes:
                self.registry.install(scope_key, self.adapter)
                installed_scopes.add(scope_key)
            self.registry.bind(s)
            self.coord.register(p, s, peers=["ag-1", "ag-2", "codex-1"] if p.worker == "host" else [w for w in ("ag-1", "ag-2", "codex-1") if w != p.worker])
            self.team.sm.register_member(p, s)
            self.profiles[s] = NativePermissionProfile(
                harness=s.harness,
                session=s,
                version="v1",
                config_sha256="a" * 64,
                proof_sha256="b" * 64,
                expires_ns=self.expires,
                scope=self.project_scope,
                enforced_limits=enforced,
                capabilities=(),
                unmanaged_boundaries=("test",),
            )

        self.res.register_member(
            self.ag1,
            self.s_ag1,
            operator="op",
            availability="available",
            quota_status="abundant",
            quota_source="operator_manual",
            priority=100,
            dispatch_role_tag="lead",
        )
        self.res.register_member(
            self.ag2,
            self.s_ag2,
            operator="op",
            availability="available",
            quota_status="normal",
            quota_source="operator_manual",
            priority=80,
            dispatch_role_tag="peer",
        )
        self.res.register_member(
            self.codex,
            self.s_codex,
            operator="op",
            availability="available",
            quota_status="low",
            quota_source="operator_manual",
            priority=20,
            dispatch_role_tag="support",
        )

    def test_rejects_fabricated_provider_quota_source(self):
        with self.assertRaisesRegex(ValueError, "quota_source"):
            self.res.update_member(
                self.project,
                "ag-1",
                operator="op",
                quota_status="abundant",
                quota_source="provider_api",
            )
        with self.assertRaisesRegex(ValueError, "operator_manual"):
            self.res.update_member(
                self.project,
                "ag-1",
                operator="op",
                quota_status="low",
                quota_source="unknown",
            )
        self.assertFalse(self.res.get_member(self.project, "ag-1").provider_quota_observable)

    def test_hard_capability_gate_beats_lead_priority_and_blocks_when_none_verified(self):
        ro_scope = PermissionScope(
            self.project,
            frozenset({"get_message", "read_artifact"}),
            frozenset({"a.py"}),
            False,
            role="auditor",
            task_id="t-ro",
        )
        # AG-1 has priority=100 (lead), but lacks codex.sandbox.read_only.
        # Hard gate must filter out AG-1 & AG-2 and pick Codex-1 (priority=20).
        dec = self.res.select_candidate(
            project=self.project,
            task_id="t-ro",
            role_id="auditor",
            project_scope=self.project_scope,
            task_scope=ro_scope,
            required_limits=frozenset({"codex.sandbox.read_only"}),
            required_tools=frozenset({"read_artifact"}),
            registry=self.registry,
            observe_profile=lambda adp, s: self.profiles[s],
        )
        self.assertEqual(dec.selected_worker, "codex-1")
        self.assertEqual(dec.eligible_workers, ("codex-1",))
        rej = {r.worker: r.category for r in dec.rejections}
        self.assertEqual(rej["ag-1"], "permission_boundary")
        self.assertEqual(rej["ag-2"], "permission_boundary")

        # If Codex loses verified limit, selection must BLOCK instead of falling back to AG!
        self.profiles[self.s_codex] = replace(self.profiles[self.s_codex], enforced_limits=frozenset())
        blocked = self.res.select_candidate(
            project=self.project,
            task_id="t-ro",
            role_id="auditor",
            project_scope=self.project_scope,
            task_scope=ro_scope,
            required_limits=frozenset({"codex.sandbox.read_only"}),
            required_tools=frozenset({"read_artifact"}),
            registry=self.registry,
            observe_profile=lambda adp, s: self.profiles[s],
        )
        self.assertIsNone(blocked.selected_worker)
        self.assertEqual(blocked.eligible_workers, ())

    def test_ag_lead_to_codex_lead_and_back_preserves_in_flight_assignment_and_lease(self):
        task_scope = PermissionScope(self.project, self.tools, frozenset({"a.py"}), True, role="dev", task_id="t1")
        # 1. Initially AG-1 is lead (priority=100) -> selected for t1.
        d1 = self.res.select_candidate(
            project=self.project,
            task_id="t1",
            role_id="dev",
            project_scope=self.project_scope,
            task_scope=task_scope,
            required_limits=frozenset(),
            required_tools=frozenset({"write_artifact"}),
            registry=self.registry,
            observe_profile=lambda adp, s: self.profiles[s],
        )
        self.assertEqual(d1.selected_worker, "ag-1")
        asg = self.team.assign_role(
            project=self.project,
            task_id="t1",
            role_id="dev",
            target=self.ag1,
            target_session=self.s_ag1,
        )
        host = Principal(self.project, "host")
        self.coord.register(host, SessionRef("operator", "local", self.project, "host"), peers=["ag-1", "ag-2", "codex-1"])
        self.coord.seed(host, "t1", "ag-1", "implement a.py")
        from multi_harness.session_guard import SessionGuard
        g_ag1 = SessionGuard(self.adapter, self.s_ag1)
        g_ag1.activate(native_idle=True, history_reconciled=True)
        lease = self.coord.claim(self.ag1, g_ag1)
        self.assertIsNotNone(lease)

        # 2. Switch lead from AG-1 to Codex-1 while t1 is leased to AG-1.
        self.res.set_lead_support(
            self.project,
            lead_workers=["codex-1"],
            support_workers=["ag-1", "ag-2"],
            operator="op",
            note="codex quota replenished",
        )
        self.res.update_member(self.project, "codex-1", operator="op", quota_status="abundant")

        # In-flight assignment & lease on t1 must remain untouched and locked to ag-1!
        self.assertEqual(self.team.active_assignment(self.project, "t1"), asg)
        self.assertEqual(self.coord.inspect(self.project, "t1")["phase"], "leased")
        # Re-evaluating t1 cannot reassign it to codex-1 while t1 has active assignment + busy/leased worker.
        d_t1_locked = self.res.select_candidate(
            project=self.project,
            task_id="t1",
            role_id="dev",
            project_scope=self.project_scope,
            task_scope=task_scope,
            required_limits=frozenset(),
            required_tools=frozenset({"write_artifact"}),
            registry=self.registry,
            observe_profile=lambda adp, s: self.profiles[s],
        )
        self.assertIsNone(d_t1_locked.selected_worker)

        # New ready task t2 picks Codex-1 (new lead).
        t2_scope = PermissionScope(self.project, self.tools, frozenset({"b.py"}), True, role="dev", task_id="t2")
        d2 = self.res.select_candidate(
            project=self.project,
            task_id="t2",
            role_id="dev",
            project_scope=self.project_scope,
            task_scope=t2_scope,
            required_limits=frozenset(),
            required_tools=frozenset({"write_artifact"}),
            registry=self.registry,
            observe_profile=lambda adp, s: self.profiles[s],
        )
        self.assertEqual(d2.selected_worker, "codex-1")

        # 3. Switch back: AG-2 (idle) becomes lead, Codex-1 becomes support -> t3 picks AG-2.
        self.res.set_lead_support(
            self.project,
            lead_workers=["ag-2"],
            support_workers=["codex-1"],
            operator="op",
            note="switch back to AG",
        )
        t3_scope = PermissionScope(self.project, self.tools, frozenset({"b.py"}), True, role="dev", task_id="t3")
        d3 = self.res.select_candidate(
            project=self.project,
            task_id="t3",
            role_id="dev",
            project_scope=self.project_scope,
            task_scope=t3_scope,
            required_limits=frozenset(),
            required_tools=frozenset({"write_artifact"}),
            registry=self.registry,
            observe_profile=lambda adp, s: self.profiles[s],
        )
        self.assertEqual(d3.selected_worker, "ag-2")

        # Audit preserves untouched-lease invariants.
        audits = self.res.audit_events(self.project)
        self.assertTrue(all(a["in_flight_leases_untouched"] == 1 and a["permissions_unchanged"] == 1 for a in audits))

    def test_exhausted_paused_human_and_author_exclusion(self):
        scope = PermissionScope(self.project, self.tools, frozenset({"a.py"}), True, role="dev", task_id="t4")
        self.res.update_member(self.project, "ag-1", operator="op", quota_status="exhausted")
        self.res.update_member(self.project, "ag-2", operator="op", availability="paused")
        # Only codex-1 left; excluding codex-1 (e.g., author of artifact) blocks selection.
        dec = self.res.select_candidate(
            project=self.project,
            task_id="t4",
            role_id="dev",
            project_scope=self.project_scope,
            task_scope=scope,
            required_limits=frozenset(),
            required_tools=frozenset({"write_artifact"}),
            registry=self.registry,
            observe_profile=lambda adp, s: self.profiles[s],
            exclude_workers=("codex-1",),
        )
        self.assertIsNone(dec.selected_worker)
        reasons = {r.worker: r.category for r in dec.rejections}
        self.assertEqual(reasons, {"ag-1": "quota", "ag-2": "availability", "codex-1": "excluded"})


if __name__ == "__main__":
    unittest.main()
