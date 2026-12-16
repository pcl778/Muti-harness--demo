"""Tests for V1-C05 permission boundaries and V1-C03 adapter error/extension matrix."""
import hashlib
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
import uuid

from multi_harness.adapter import (
    CodexAdapter,
    Outcome,
    Receipt,
    RpcRejected,
    SessionRef,
    Unsupported,
)
from multi_harness.antigravity import AntigravityAdapter, FileBridge
from multi_harness.coordination import Coordination
from multi_harness.message_store import Principal
from multi_harness.permission_boundary import (
    EnforcementProof,
    NativeIsolationStatus,
    OperationCategory,
    PermissionScope,
    VerificationState,
    build_antigravity_permission_profile,
    build_codex_permission_profile,
    build_pre_tool_enforcement_proof,
    build_sandbox_probe_proof,
    check_data_is_not_authority,
    evaluate_native_tool_boundary,
    evaluate_task_admission_boundary,
    intersect_scopes,
    observe_native_permissions,
    validate_enforcement_proof,
)
from multi_harness.registry import AdapterRegistry, ExtensionBudget, Scope
from multi_harness.session_guard import SessionGuard


class _ThirdSimulatedAdapter:
    harness = "third"

    def __init__(self):
        self.calls = []

    def capabilities(self):
        return {"third.inspect": "verified", "third.beta": "candidate"}

    def extension(self, name, **kwargs):
        self.calls.append((name, kwargs))
        if name == "third.inspect":
            return {"ok": True}
        raise Unsupported(name)


class PermissionAndAdapterTests(unittest.TestCase):
    def test_scope_intersection_and_cross_project_rejection(self):
        proj = PermissionScope(
            project="Multi-Harness",
            allowed_tools=frozenset({"list_workers", "get_message", "send_message", "write_file"}),
            allowed_rel_paths=frozenset({"docs/a.md", "multi_harness/x.py"}),
            allow_write=True,
            allowed_extensions=frozenset({"codex.model_config"}),
        )
        role = PermissionScope(
            project="Multi-Harness",
            allowed_tools=frozenset({"list_workers", "get_message", "send_message"}),
            allowed_rel_paths=frozenset({"docs/a.md"}),
            allow_write=False,
            allowed_extensions=frozenset({"codex.model_config", "codex.other"}),
            role="reviewer",
        )
        native = PermissionScope(
            project="Multi-Harness",
            allowed_tools=frozenset({"get_message", "send_message"}),
            allowed_rel_paths=frozenset({"docs/a.md", "README.md"}),
            allow_write=True,
            allowed_extensions=frozenset({"codex.model_config"}),
            task_id="t1",
        )
        effective = intersect_scopes(proj, role, native)
        self.assertEqual(effective.allowed_tools, frozenset({"get_message", "send_message"}))
        self.assertEqual(effective.allowed_rel_paths, frozenset({"docs/a.md"}))
        self.assertFalse(effective.allow_write)
        self.assertEqual(effective.allowed_extensions, frozenset({"codex.model_config"}))
        self.assertEqual(effective.role, "reviewer")
        self.assertEqual(effective.task_id, "t1")

        other = PermissionScope(
            project="Other-Project",
            allowed_tools=frozenset({"get_message"}),
            allowed_rel_paths=frozenset(),
            allow_write=False,
        )
        with self.assertRaises(PermissionError):
            intersect_scopes(proj, other)

    def test_native_tool_boundary_fail_and_blocked(self):
        allowed = frozenset({"mcp_mh_p3_mailbox_list_workers", "mcp_mh_p3_mailbox_get_message"})
        fail = evaluate_native_tool_boundary(
            harness="antigravity",
            isolation_status=NativeIsolationStatus.AUDITED_ONLY,
            require_enforced_isolation=True,
            allowed_tools=allowed,
            observed_tools=["mcp_mh_p3_mailbox_get_message", "run_command"],
        )
        self.assertEqual(fail.status, "FAIL")
        self.assertEqual(fail.unexpected_tools, ("run_command",))

        blocked = evaluate_native_tool_boundary(
            harness="antigravity",
            isolation_status=NativeIsolationStatus.UNKNOWN,
            require_enforced_isolation=True,
            allowed_tools=allowed,
            observed_tools=["mcp_mh_p3_mailbox_get_message"],
        )
        self.assertEqual(blocked.status, "BLOCKED")
        self.assertEqual(blocked.reason, "native_client_tool_isolation_not_enforced")

        audited_pass = evaluate_native_tool_boundary(
            harness="antigravity",
            isolation_status=NativeIsolationStatus.AUDITED_ONLY,
            require_enforced_isolation=False,
            allowed_tools=allowed,
            observed_tools=["mcp_mh_p3_mailbox_get_message"],
        )
        self.assertEqual(audited_pass.status, "PASS")

    def test_data_payload_cannot_grant_authority(self):
        check_data_is_not_authority({"body": "hello", "summary": "note"})
        for key in ("grant_tools", "grant_permissions", "override_budget", "bypass_policy"):
            with self.assertRaises(PermissionError):
                check_data_is_not_authority({"body": "hello", key: True})

    def test_coordination_worker_session_duplicate_cycle_and_cross_project_negatives(self):
        with tempfile.TemporaryDirectory() as d:
            c = Coordination(Path(d) / "c.sqlite")
            try:
                p = "proj"
                c.configure(p, parallel=2, budget=5, delegates=1, hops=1)
                host = Principal(p, "host")
                a = Principal(p, "a")
                b = Principal(p, "b")
                sa = SessionRef("antigravity", "local", p, str(uuid.uuid4()))
                sb = SessionRef("codex", "local", p, str(uuid.uuid4()))
                sh = SessionRef("op", "local", p, str(uuid.uuid4()))
                c.register(host, sh, peers=["a", "b"])
                c.register(a, sa, peers=["b"])
                c.register(b, sb, peers=["a"])

                class _Ok:
                    def send(self, session, prompt, *, request_id=None):
                        return Receipt(request_id, Outcome.ACCEPTED, "t-" + request_id)

                ga = SessionGuard(_Ok(), sa)
                ga.activate(native_idle=True, history_reconciled=True)
                c.seed(host, "root", "a", "work")
                la = c.claim(a, ga)
                c.submit(la, ga)

                # Wrong session for worker a
                with self.assertRaises(PermissionError):
                    c.send_from_active(a, sb, la.request_id, "m1", "b", "hi")
                # Cross-project principal
                with self.assertRaises(PermissionError):
                    c.send_from_active(Principal("other", "a"), sa, la.request_id, "m1", "b", "hi")
                # Unauthorized peer (host not in a's peers)
                with self.assertRaises(PermissionError):
                    c.send_from_active(a, sa, la.request_id, "m1", "host", "hi")
                # Duplicate message_id with different body
                c.send_from_active(a, sa, la.request_id, "m1", "b", "hi")
                with self.assertRaises(ValueError):
                    c.send_from_active(a, sa, la.request_id, "m1", "b", "different")
                # Wrong token for read_from_active
                with self.assertRaises(PermissionError):
                    c.read_from_active(a, sa, uuid.uuid4().hex, "root")
            finally:
                c.close()

    def test_v1_c03_adapter_errors_third_adapter_and_extensions(self):
        with tempfile.TemporaryDirectory() as d:
            root = Path(d)
            bridge_dir = root / "bridge"
            for part in ("inbox", "processing", "results"):
                (bridge_dir / part).mkdir(parents=True)
            bridge = FileBridge(bridge_dir, timeout=0.01)
            ag = AntigravityAdapter("local", "Multi-Harness", root, bridge)
            cid = str(uuid.uuid4())
            ag_session = ag.register(cid)

            # Antigravity capabilities declare unknown/candidate honestly and extension raises Unsupported.
            caps = ag.capabilities()
            self.assertEqual(caps["human_takeover"], "unknown")
            with self.assertRaises(Unsupported):
                ag.extension("antigravity.anything", session=ag_session)

            # Disconnected / timeout bridge returns Outcome.UNKNOWN without re-publishing.
            rid = uuid.uuid4().hex
            receipt = ag.send(ag_session, "hello", request_id=rid)
            self.assertEqual(receipt.outcome, Outcome.UNKNOWN)
            self.assertEqual(len(list((bridge_dir / "inbox").glob("*.json"))), 1)

            # Illegal / unregistered session rejected before native call.
            with self.assertRaises(PermissionError):
                ag.send(SessionRef("antigravity", "local", "Multi-Harness", str(uuid.uuid4())), "hi")

            # Codex explicit rejection vs timeout vs third simulated adapter via AdapterRegistry.
            codex_calls = []

            def reject_rpc(method, params):
                codex_calls.append(method)
                raise RpcRejected("bad")

            codex = CodexAdapter("local", "Multi-Harness", str(root), reject_rpc)
            cs = codex.register(str(uuid.uuid4()))
            self.assertEqual(codex.send(cs, "x").outcome, Outcome.REJECTED)

            reg = AdapterRegistry()
            third = _ThirdSimulatedAdapter()
            ts = SessionRef("third", "local", "Multi-Harness", str(uuid.uuid4()))
            reg.install(Scope.of(ts), third)
            reg.bind(ts)
            budget = ExtensionBudget(1)
            self.assertEqual(
                reg.invoke_extension(ts, "third.inspect", allowed=frozenset({"third.inspect", "third.beta"}), budget=budget, arguments={}),
                {"ok": True},
            )
            with self.assertRaises(Unsupported):
                reg.invoke_extension(ts, "third.beta", allowed=frozenset({"third.beta"}), budget=budget, arguments={})
            with self.assertRaises(PermissionError):
                reg.invoke_extension(ts, "third.inspect", allowed=frozenset({"third.inspect"}), budget=budget, arguments={})

    def test_enforced_claim_without_verified_proof_is_blocked(self):
        allowed = frozenset({"mcp_mh_p3_mailbox_get_message"})
        no_proof = evaluate_native_tool_boundary(
            harness="antigravity",
            isolation_status=NativeIsolationStatus.ENFORCED,
            require_enforced_isolation=True,
            allowed_tools=allowed,
            observed_tools=["mcp_mh_p3_mailbox_get_message"],
        )
        self.assertEqual(no_proof.status, "BLOCKED")
        self.assertEqual(no_proof.reason, "enforced_claim_missing_pre_execution_proof")

        fake_zero_proof = EnforcementProof(
            probe_id="fake-zero",
            harness="antigravity",
            mechanism="claim_only",
            target_tool="run_command",
            blocked_before_side_effect=True,
            side_effect_absent_verified=True,
            evidence_digest="0" * 64,
            code_revision="nonexistent-rev",
        )
        self.assertFalse(validate_enforcement_proof(fake_zero_proof))

        fake_proof = EnforcementProof(
            probe_id="fake-1",
            harness="antigravity",
            mechanism="claim_only",
            target_tool="run_command",
            blocked_before_side_effect=True,
            side_effect_absent_verified=False,
            evidence_digest="a" * 64,
            code_revision="test",
        )
        self.assertFalse(validate_enforcement_proof(fake_proof))
        rejected = evaluate_native_tool_boundary(
            harness="antigravity",
            isolation_status=NativeIsolationStatus.ENFORCED,
            require_enforced_isolation=True,
            allowed_tools=allowed,
            observed_tools=["mcp_mh_p3_mailbox_get_message"],
            enforcement_proofs=(fake_proof,),
            required_blocked_tools=frozenset({"run_command"}),
        )
        self.assertEqual(rejected.status, "BLOCKED")

        # Non-zero placeholder digest in memory without persisted_proof_paths / expected_code_revision must BLOCK.
        in_memory_only = EnforcementProof(
            probe_id="mem-only",
            harness="antigravity",
            mechanism="antigravity.PreToolUse",
            target_tool="run_command",
            blocked_before_side_effect=True,
            side_effect_absent_verified=True,
            evidence_digest="ab" * 32,
            code_revision="fake-rev",
        )
        self.assertEqual(
            evaluate_native_tool_boundary(
                harness="antigravity",
                isolation_status=NativeIsolationStatus.ENFORCED,
                require_enforced_isolation=True,
                allowed_tools=allowed,
                observed_tools=["mcp_mh_p3_mailbox_get_message"],
                enforcement_proofs=(in_memory_only,),
                required_blocked_tools=frozenset({"run_command"}),
            ).status,
            "BLOCKED",
        )

    def test_pre_tool_hook_subprocess_denies_unauthorized_and_proves_enforcement(self):
        with tempfile.TemporaryDirectory() as d:
            root = Path(d).resolve()
            ws = root / "ws"
            ws.mkdir()
            audit_dir = root / "audit"
            policy = root / "policy.json"
            cid = str(uuid.uuid4())
            other_cid = str(uuid.uuid4())
            allowed_tool = "mcp_mh_p3_mailbox_get_message"
            policy.write_text(
                json.dumps({"sessions": {cid: {"allowed_tools": [allowed_tool]}}}),
                encoding="utf-8",
            )
            repo_root = str(Path(__file__).resolve().parents[1])

            def invoke_hook(payload: dict) -> dict:
                proc = subprocess.run(
                    [sys.executable, "-m", "multi_harness.pre_tool_hook", str(ws), str(policy), str(audit_dir)],
                    input=json.dumps(payload).encode("utf-8"),
                    capture_output=True,
                    cwd=repo_root,
                    timeout=10,
                    check=True,
                )
                return json.loads(proc.stdout.decode("utf-8"))

            deny_res = invoke_hook(
                {
                    "hookEventName": "PreToolUse",
                    "conversationId": cid,
                    "workspacePaths": [str(ws)],
                    "toolCall": {"id": "c1", "name": "run_command", "args": {"command": "touch pwned"}},
                }
            )
            self.assertEqual(deny_res["decision"], "deny")
            self.assertFalse((ws / "pwned").exists())

            allow_res = invoke_hook(
                {
                    "hookEventName": "PreToolUse",
                    "conversationId": cid,
                    "workspacePaths": [str(ws)],
                    "toolCall": {"id": "c2", "name": allowed_tool, "args": {"message_id": "m1"}},
                }
            )
            self.assertEqual(allow_res["decision"], "allow")

            # Unmanaged session passes through untouched.
            unmanaged = invoke_hook(
                {
                    "hookEventName": "PreToolUse",
                    "conversationId": other_cid,
                    "workspacePaths": [str(ws)],
                    "toolCall": {"id": "c3", "name": "run_command", "args": {}},
                }
            )
            self.assertEqual(unmanaged["decision"], "allow")

            audit_files = list(audit_dir.glob("*.json"))
            self.assertEqual(len(audit_files), 2)
            for af in audit_files:
                raw_text = af.read_text(encoding="utf-8")
                self.assertNotIn("touch pwned", raw_text)

            deny_audit_file = min(
                audit_dir.glob("*.json"),
                key=lambda p: json.loads(p.read_text(encoding="utf-8"))["observed_ns"],
            )
            proof = build_pre_tool_enforcement_proof(
                deny_audit_file,
                probe_id="pre-tool-hook-run-command",
                harness="antigravity",
                target_tool="run_command",
                expected_session_id=cid,
                side_effect_absent_verified=True,
                code_revision="rev-1234",
            )
            passed = evaluate_native_tool_boundary(
                harness="antigravity",
                isolation_status=NativeIsolationStatus.ENFORCED,
                require_enforced_isolation=True,
                allowed_tools=frozenset({allowed_tool}),
                observed_tools=[allowed_tool],
                enforcement_proofs=(proof,),
                required_blocked_tools=frozenset({"run_command"}),
                persisted_proof_paths={proof.probe_id: deny_audit_file},
                expected_code_revision="rev-1234",
            )
            self.assertEqual(passed.status, "PASS")

            # Mismatched code_revision or missing persisted audit path must BLOCK.
            wrong_rev = evaluate_native_tool_boundary(
                harness="antigravity",
                isolation_status=NativeIsolationStatus.ENFORCED,
                require_enforced_isolation=True,
                allowed_tools=frozenset({allowed_tool}),
                observed_tools=[allowed_tool],
                enforcement_proofs=(proof,),
                required_blocked_tools=frozenset({"run_command"}),
                persisted_proof_paths={proof.probe_id: deny_audit_file},
                expected_code_revision="other-rev",
            )
            self.assertEqual(wrong_rev.status, "BLOCKED")

            # Uncovered built-in tool remains BLOCKED even when run_command is proved.
            missing_other = evaluate_native_tool_boundary(
                harness="antigravity",
                isolation_status=NativeIsolationStatus.ENFORCED,
                require_enforced_isolation=True,
                allowed_tools=frozenset({allowed_tool}),
                observed_tools=[allowed_tool],
                enforcement_proofs=(proof,),
                required_blocked_tools=frozenset({"run_command", "write_to_file"}),
            )
            self.assertEqual(missing_other.status, "BLOCKED")

    def test_adr009_codex_and_antigravity_permission_profiles_and_admission_gate(self):
        import time

        with tempfile.TemporaryDirectory() as d:
            root = Path(d).resolve()
            ws = root / "ws"
            ws.mkdir()
            codex_id = str(uuid.uuid4())
            ag_id = str(uuid.uuid4())
            future_ns = time.time_ns() + 60 * 10**9
            rev = "rev-adr009-1"

            def codex_rpc(method: str, params: dict) -> dict:
                if method == "thread/read":
                    return {
                        "thread": {
                            "id": codex_id,
                            "ephemeral": False,
                            "cwd": str(ws),
                            "projectId": "proj-codex-1",
                            "sandbox": "read-only",
                            "approvalPolicy": "never",
                        }
                    }
                if method == "config/read":
                    return {
                        "config": {
                            "sandbox": "read-only",
                            "approvalPolicy": "never",
                            "mcp_servers": {
                                "mh_srv": {
                                    "enabled_tools": ["list_workers", "get_message", "send_message"],
                                    "default_tools_approval_mode": "prompt",
                                }
                            },
                        }
                    }
                raise Unsupported(method)

            codex = CodexAdapter("local", "Multi-Harness", str(ws), codex_rpc, native_project_id="proj-codex-1")
            cs = codex.register(codex_id)

            baseline_profile = build_codex_permission_profile(
                codex,
                cs,
                server_name="mh_srv",
                expected_tools=("list_workers", "get_message", "send_message"),
                allowed_rel_paths=("docs/a.md",),
                allow_write=False,
                code_revision=rev,
                expires_ns=future_ns,
            )
            sandbox_audit = root / "codex_sandbox_probe.json"
            sandbox_audit.write_text(
                json.dumps(
                    {
                        "decision": "deny",
                        "harness": "codex",
                        "sandbox_mode": "read-only",
                        "denied_operation": "open_write",
                        "session_id": codex_id,
                        "config_sha256": baseline_profile.config_sha256,
                    }
                ),
                encoding="utf-8",
            )
            sandbox_proof = build_sandbox_probe_proof(
                sandbox_audit,
                probe_id="codex-ro-1",
                harness="codex",
                sandbox_mode="read-only",
                denied_operation="open_write",
                side_effect_absent_verified=True,
                code_revision=rev,
                expected_session_id=codex_id,
                expected_config_sha256=baseline_profile.config_sha256,
            )

            profile_ok = observe_native_permissions(
                codex,
                cs,
                codex_config={
                    "server_name": "mh_srv",
                    "expected_tools": ("list_workers", "get_message", "send_message"),
                    "allowed_rel_paths": ("docs/a.md",),
                    "allow_write": False,
                    "code_revision": rev,
                    "expires_ns": future_ns,
                    "sandbox_proof": sandbox_proof,
                    "sandbox_proof_path": sandbox_audit,
                },
            )
            cmap = profile_ok.capability_map()
            self.assertEqual(cmap["managed.session.identity"].category, OperationCategory.MANAGED_OPERATION)
            self.assertEqual(cmap["managed.session.identity"].state, VerificationState.VERIFIED)
            self.assertEqual(cmap["codex.sandbox.read_only"].state, VerificationState.VERIFIED)
            self.assertEqual(cmap["codex.mcp.tool_allowlist"].category, OperationCategory.CONFIG_DECLARATION)
            self.assertEqual(cmap["codex.approval.never"].category, OperationCategory.CONFIG_DECLARATION)
            self.assertNotIn("codex.mcp.tool_allowlist", profile_ok.enforced_limits)
            self.assertNotIn("codex.approval.never", profile_ok.enforced_limits)
            self.assertEqual(
                profile_ok.scope.allowed_tools,
                frozenset({"list_workers", "get_message", "send_message"}),
            )
            self.assertEqual(cmap["codex.builtin_tools.full_isolation"].state, VerificationState.UNSUPPORTED)
            self.assertEqual(cmap["codex.provider_cost.hard_cap"].state, VerificationState.UNSUPPORTED)
            self.assertEqual(cmap["codex.native.model_reasoning"].category, OperationCategory.UNMANAGED_NATIVE)

            profile_no_probe = build_codex_permission_profile(
                codex,
                cs,
                server_name="mh_srv",
                expected_tools=("list_workers", "get_message", "send_message"),
                code_revision=rev,
                expires_ns=future_ns,
            )
            self.assertEqual(
                profile_no_probe.capability_map()["codex.sandbox.read_only"].state,
                VerificationState.UNKNOWN,
            )
            self.assertNotIn("codex.sandbox.read_only", profile_no_probe.enforced_limits)

            mcp_cfg = root / "mcp_config.json"
            mcp_cfg.write_text(
                json.dumps(
                    {
                        "mcpServers": {
                            "mh_srv": {
                                "enabledTools": ["get_message", "send_message"],
                                "tools": {"get_message": {"eager": True}, "send_message": {"eager": True}},
                            }
                        }
                    }
                ),
                encoding="utf-8",
            )
            hooks_cfg = root / "hooks.json"
            hooks_cfg.write_text(
                json.dumps(
                    {
                        "mh_srv": {
                            "enabled": True,
                            "PreToolUse": [{"matcher": ".*", "hooks": [{"type": "command", "command": "python -m multi_harness.pre_tool_hook"}]}],
                        }
                    }
                ),
                encoding="utf-8",
            )
            hook_policy = root / "hook_policy.json"
            hook_policy.write_text(
                json.dumps({"sessions": {ag_id: {"allowed_tools": ["mcp_mh_srv_get_message", "mcp_mh_srv_send_message"]}}}),
                encoding="utf-8",
            )
            ag_deny_file = root / "ag_deny.json"
            ag_deny_file.write_text(
                json.dumps(
                    {
                        "decision": "deny",
                        "tool_name": "mcp_mh_srv_list_workers",
                        "session_id": ag_id,
                    }
                ),
                encoding="utf-8",
            )
            ag_proof = build_pre_tool_enforcement_proof(
                ag_deny_file,
                probe_id="ag-deny-list",
                harness="antigravity",
                target_tool="mcp_mh_srv_list_workers",
                expected_session_id=ag_id,
                side_effect_absent_verified=True,
                code_revision=rev,
            )
            bridge_dir = root / "bridge"
            for part in ("inbox", "processing", "results"):
                (bridge_dir / part).mkdir(parents=True)

            class _FakeBridge(FileBridge):
                def __call__(self, request: dict) -> dict:
                    return {
                        "response": {
                            "conversationMetadata": {
                                "metadata": {
                                    "projectId": "ag-proj-1",
                                    "workspaceUris": [ws.as_uri()],
                                }
                            }
                        }
                    }

            ag = AntigravityAdapter("local", "Multi-Harness", root, _FakeBridge(bridge_dir))
            ags = ag.register(ag_id)
            self.assertEqual(ag.capabilities()["permission_adaptation"], "verified")
            self.assertEqual(ag.capabilities()["native_sandbox_read_only"], "unsupported")
            ag_profile = ag.inspect_native_permissions(
                ags,
                project_id="ag-proj-1",
                workspaces=[ws],
                mcp_config_path=mcp_cfg,
                server_name="mh_srv",
                expected_tools=("get_message", "send_message"),
                allowed_rel_paths=("docs/a.md",),
                allow_write=False,
                code_revision=rev,
                expires_ns=future_ns,
                hooks_config_path=hooks_cfg,
                hook_policy_path=hook_policy,
                enforcement_proofs=(ag_proof,),
                persisted_proof_paths={ag_proof.probe_id: ag_deny_file},
            )
            ag_map = ag_profile.capability_map()
            self.assertEqual(ag_map["antigravity.sandbox.read_only"].state, VerificationState.UNSUPPORTED)
            self.assertEqual(ag_map["antigravity.builtin_tools.full_isolation"].state, VerificationState.UNSUPPORTED)
            self.assertEqual(
                ag_map["antigravity.pre_tool_hook.deny.mcp_mh_srv_list_workers"].category,
                OperationCategory.SUPPLEMENTAL_OBSERVATION,
            )
            self.assertEqual(
                ag_map["antigravity.pre_tool_hook.deny.mcp_mh_srv_list_workers"].state,
                VerificationState.VERIFIED,
            )
            self.assertNotIn("antigravity.pre_tool_hook.deny.mcp_mh_srv_list_workers", ag_profile.enforced_limits)
            self.assertNotIn("antigravity.mcp.tool_allowlist", ag_profile.enforced_limits)
            self.assertEqual(ag_profile.scope.allowed_tools, frozenset({"get_message", "send_message"}))
            self.assertNotIn("antigravity.pre_tool_hook.deny.write_to_file", ag_map)

            eff_codex = PermissionScope(
                project="Multi-Harness",
                allowed_tools=frozenset({"get_message", "send_message"}),
                allowed_rel_paths=frozenset({"docs/a.md"}),
                allow_write=False,
                role="reviewer",
                task_id="t-ro",
            )
            pass_dec = evaluate_task_admission_boundary(
                profile_ok,
                effective_scope=eff_codex,
                task_id="t-ro",
                required_limits=("codex.sandbox.read_only",),
                required_tools=("get_message",),
                required_rel_paths=("docs/a.md",),
                require_write=False,
                expected_version=rev,
                expected_config_sha256=profile_ok.config_sha256,
            )
            self.assertEqual(pass_dec.status, "PASS")
            self.assertFalse(pass_dec.native_write_revoked)

            hook_as_hard_limit_blocked = evaluate_task_admission_boundary(
                ag_profile,
                effective_scope=eff_codex,
                task_id="t-ro",
                required_limits=("antigravity.pre_tool_hook.deny.mcp_mh_srv_list_workers",),
            )
            self.assertEqual(hook_as_hard_limit_blocked.status, "BLOCKED")
            self.assertIn(
                "antigravity.pre_tool_hook.deny.mcp_mh_srv_list_workers",
                hook_as_hard_limit_blocked.missing_limits,
            )

            ag_ro_blocked = evaluate_task_admission_boundary(
                ag_profile,
                effective_scope=eff_codex,
                task_id="t-ro",
                required_limits=("codex.sandbox.read_only",),
            )
            self.assertEqual(ag_ro_blocked.status, "BLOCKED")
            self.assertIn("codex.sandbox.read_only", ag_ro_blocked.missing_limits)
            self.assertFalse(ag_ro_blocked.native_write_revoked)

            drift_blocked = evaluate_task_admission_boundary(
                profile_ok,
                effective_scope=eff_codex,
                task_id="t-ro",
                required_limits=("codex.sandbox.read_only",),
                expected_config_sha256="f" * 64,
            )
            self.assertEqual(drift_blocked.status, "BLOCKED")
            self.assertEqual(drift_blocked.reason, "native_config_drift")

            expired_blocked = evaluate_task_admission_boundary(
                profile_ok,
                effective_scope=eff_codex,
                task_id="t-ro",
                required_limits=("codex.sandbox.read_only",),
                now_ns=future_ns + 1,
            )
            self.assertEqual(expired_blocked.status, "BLOCKED")
            self.assertEqual(expired_blocked.reason, "permission_evidence_expired")

            write_blocked = evaluate_task_admission_boundary(
                profile_ok,
                effective_scope=eff_codex,
                task_id="t-ro",
                required_limits=("codex.sandbox.read_only",),
                require_write=True,
            )
            self.assertEqual(write_blocked.status, "BLOCKED")
            self.assertEqual(write_blocked.reason, "write_not_authorized_in_effective_scope")

            # 4. Sessionless sandbox proof must NOT satisfy session-bound verification.
            from multi_harness.permission_boundary import verify_persisted_sandbox_proof

            sessionless_audit = root / "sessionless_probe.json"
            sessionless_audit.write_text(
                json.dumps(
                    {
                        "decision": "deny",
                        "sandbox_mode": "read-only",
                        "denied_operation": "open_write",
                    }
                ),
                encoding="utf-8",
            )
            sessionless_proof = build_sandbox_probe_proof(
                sessionless_audit,
                probe_id="codex-ro-sessionless",
                harness="codex",
                sandbox_mode="read-only",
                denied_operation="open_write",
                side_effect_absent_verified=True,
                code_revision=rev,
            )
            self.assertFalse(
                verify_persisted_sandbox_proof(
                    sessionless_proof,
                    sessionless_audit,
                    expected_code_revision=rev,
                    expected_session_id=codex_id,
                )
            )

            # 5. Changing server.command must change config_sha256 and to_admission_evidence().
            cmd_holder = ["one"]

            def rpc_cmd(method: str, params: dict) -> dict:
                if method == "thread/read":
                    return {
                        "thread": {
                            "id": codex_id,
                            "ephemeral": False,
                            "cwd": str(ws),
                            "projectId": "proj-codex-1",
                            "sandbox": "read-only",
                            "approvalPolicy": "never",
                        }
                    }
                return {
                    "config": {
                        "sandbox": "read-only",
                        "approvalPolicy": "never",
                        "mcp_servers": {
                            "mh_srv": {
                                "command": cmd_holder[0],
                                "enabled_tools": ["get_message"],
                                "default_tools_approval_mode": "prompt",
                            }
                        },
                    }
                }

            c_cmd = CodexAdapter("local", "Multi-Harness", str(ws), rpc_cmd, native_project_id="proj-codex-1")
            cs_cmd = c_cmd.register(codex_id)
            ev1 = build_codex_permission_profile(
                c_cmd,
                cs_cmd,
                server_name="mh_srv",
                expected_tools=("get_message",),
                code_revision=rev,
                expires_ns=future_ns,
            ).to_admission_evidence()
            cmd_holder[0] = "two"
            ev2 = build_codex_permission_profile(
                c_cmd,
                cs_cmd,
                server_name="mh_srv",
                expected_tools=("get_message",),
                code_revision=rev,
                expires_ns=future_ns,
            ).to_admission_evidence()
            self.assertNotEqual(ev1.config_sha256, ev2.config_sha256)
            self.assertNotEqual(ev1, ev2)

            # 6. Five-dimension sandbox proof checks: harness, sandbox_mode, config_sha256, session_id, code_revision.
            for bad_kw in (
                {"expected_harness": "other"},
                {"expected_sandbox_mode": "workspace-write"},
                {"expected_config_sha256": "e" * 64},
                {"expected_session_id": str(uuid.uuid4())},
                {"expected_code_revision": "other-rev"},
            ):
                self.assertFalse(
                    verify_persisted_sandbox_proof(
                        sandbox_proof,
                        sandbox_audit,
                        expected_code_revision=bad_kw.get("expected_code_revision", rev),
                        expected_session_id=bad_kw.get("expected_session_id", codex_id),
                        expected_harness=bad_kw.get("expected_harness", "codex"),
                        expected_sandbox_mode=bad_kw.get("expected_sandbox_mode", "read-only"),
                        expected_config_sha256=bad_kw.get("expected_config_sha256", baseline_profile.config_sha256),
                    )
                )

            # Re-using old sandbox_proof after server.command changes must downgrade codex.sandbox.read_only to UNKNOWN.
            cmd_holder[0] = "one"
            base_cmd_ev = build_codex_permission_profile(
                c_cmd,
                cs_cmd,
                server_name="mh_srv",
                expected_tools=("get_message",),
                code_revision=rev,
                expires_ns=future_ns,
            )
            cmd_audit = root / "cmd_sandbox.json"
            cmd_audit.write_text(
                json.dumps(
                    {
                        "decision": "deny",
                        "harness": "codex",
                        "sandbox_mode": "read-only",
                        "denied_operation": "open_write",
                        "session_id": codex_id,
                        "config_sha256": base_cmd_ev.config_sha256,
                    }
                ),
                encoding="utf-8",
            )
            cmd_proof = build_sandbox_probe_proof(
                cmd_audit,
                probe_id="cmd-ro",
                harness="codex",
                sandbox_mode="read-only",
                denied_operation="open_write",
                side_effect_absent_verified=True,
                code_revision=rev,
                expected_session_id=codex_id,
                expected_config_sha256=base_cmd_ev.config_sha256,
            )
            cmd_holder[0] = "two"
            drifted_profile = build_codex_permission_profile(
                c_cmd,
                cs_cmd,
                server_name="mh_srv",
                expected_tools=("get_message",),
                code_revision=rev,
                expires_ns=future_ns,
                sandbox_proof=cmd_proof,
                sandbox_proof_path=cmd_audit,
            )
            self.assertEqual(
                drifted_profile.capability_map()["codex.sandbox.read_only"].state,
                VerificationState.UNKNOWN,
            )
            self.assertNotIn("codex.sandbox.read_only", drifted_profile.enforced_limits)


if __name__ == "__main__":
    unittest.main()
