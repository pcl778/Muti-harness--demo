"""C05 managed permission, real MCP stdio negative tests, and ADR-009 admission boundary tests."""
from __future__ import annotations

import asyncio
import importlib.util
import json
from pathlib import Path
import sys
import tempfile
import time
import unittest
import uuid

from multi_harness.adapter import CodexAdapter, Outcome, Receipt, SessionRef
from multi_harness.antigravity import AntigravityAdapter, FileBridge
from multi_harness.coordination import Coordination
from multi_harness.message_store import Principal
from multi_harness.permission_boundary import (
    PermissionScope,
    build_sandbox_probe_proof,
    evaluate_task_admission_boundary,
    observe_native_permissions,
)
from multi_harness.session_guard import SessionGuard, TerminalEvidence
from multi_harness.shared_memory import SharedMemoryStore
from multi_harness.team_workspace import RoleSpec, TeamWorkspace


@unittest.skipUnless(importlib.util.find_spec("mcp"), "official MCP SDK required")
class RealManagedMcpNegativesTests(unittest.TestCase):
    def test_real_stdio_mcp_server_rejects_forged_token_peer_takeover_and_frozen_replay(self):
        from mcp import ClientSession, StdioServerParameters
        from mcp.client.stdio import stdio_client

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp).resolve()
            db = root / "coord.sqlite"
            c = Coordination(db)
            try:
                project = "c05-mcp"
                host = Principal(project, "host")
                a = Principal(project, "a")
                b = Principal(project, "b")
                sa = SessionRef("codex", "local", project, str(uuid.uuid4()))
                sb = SessionRef("antigravity", "local", project, str(uuid.uuid4()))
                sh = SessionRef("operator", "local", project, str(uuid.uuid4()))
                c.configure(project, parallel=2, budget=5, delegates=1, hops=2)
                c.register(host, sh, peers=["a", "b"])
                c.register(a, sa, peers=["b"])
                c.register(b, sb, peers=["a"])

                class _OkAdapter:
                    def send(self, session, prompt, *, request_id=None):
                        return Receipt(request_id, Outcome.ACCEPTED, "turn-" + request_id)

                ga = SessionGuard(_OkAdapter(), sa)
                ga.activate(native_idle=True, history_reconciled=True)
                c.seed(host, "t-root", "a", "initial payload")
                c.seed(host, "t-other", "b", "other payload")
                lease = c.claim(a, ga)
                c.submit(lease, ga)

                manifest = root / "a.json"
                manifest.write_text(
                    json.dumps(
                        {
                            "database": str(db),
                            "project": project,
                            "worker": a.worker,
                            "harness": sa.harness,
                            "runner": sa.runner,
                            "native_id": sa.native_id,
                        }
                    ),
                    encoding="utf-8",
                )
                params = StdioServerParameters(
                    command=sys.executable,
                    args=["-m", "multi_harness.coordinated_mailbox", "--manifest", str(manifest)],
                    cwd=str(Path(__file__).resolve().parents[1]),
                )

                async def run_negatives():
                    async with stdio_client(params) as (rd, wr):
                        async with ClientSession(rd, wr) as cli:
                            await cli.initialize()

                            # 1. Forged delivery_token rejected.
                            r1 = await cli.call_tool(
                                "get_message",
                                {"message_id": "t-root", "delivery_token": uuid.uuid4().hex},
                            )
                            self.assertTrue(r1.isError)

                            # 2. Cross-task message_id rejected even with valid delivery_token.
                            r2 = await cli.call_tool(
                                "get_message",
                                {"message_id": "t-other", "delivery_token": lease.request_id},
                            )
                            self.assertTrue(r2.isError)

                            # 3. Unauthorized recipient rejected.
                            r3 = await cli.call_tool(
                                "send_message",
                                {
                                    "recipient": "host",
                                    "message_id": "unauth-1",
                                    "body": "hi host",
                                    "delivery_token": lease.request_id,
                                },
                            )
                            self.assertTrue(r3.isError)

                            # Verify 0 mailbox events or extra messages created by rejections.
                            self.assertEqual(
                                c.db.execute("SELECT count(*) FROM messages").fetchone()[0], 2
                            )
                            self.assertEqual(
                                c.db.execute("SELECT count(*) FROM coord_mailbox_events").fetchone()[0], 0
                            )

                            # 4. Human takeover freezes active delivery on server.
                            c.takeover(a, ga)
                            r4 = await cli.call_tool(
                                "get_message",
                                {"message_id": "t-root", "delivery_token": lease.request_id},
                            )
                            self.assertTrue(r4.isError)
                            r5 = await cli.call_tool(
                                "send_message",
                                {
                                    "recipient": "b",
                                    "message_id": "while-human",
                                    "body": "should fail",
                                    "delivery_token": lease.request_id,
                                },
                            )
                            self.assertTrue(r5.isError)

                            # 5. Frozen unknown state rejects replay with old token.
                            c.restart(project, prior_executor_fenced=True)
                            r6 = await cli.call_tool(
                                "get_message",
                                {"message_id": "t-root", "delivery_token": lease.request_id},
                            )
                            self.assertTrue(r6.isError)

                            self.assertEqual(
                                c.db.execute("SELECT count(*) FROM messages").fetchone()[0], 2
                            )
                            self.assertEqual(
                                c.db.execute("SELECT count(*) FROM coord_mailbox_events").fetchone()[0], 0
                            )

                asyncio.run(run_negatives())
            finally:
                c.close()


class Adr009EndToEndBoundaryTests(unittest.TestCase):
    def test_cross_harness_admission_blocks_unsupported_hard_limit_before_dispatch(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp).resolve()
            ws = root / "ws"
            ws.mkdir()
            db = root / "team.sqlite"
            sm = SharedMemoryStore(db)
            tw = TeamWorkspace(db, sm)
            try:
                project = "Multi-Harness"
                codex = Principal(project, "codex")
                ag = Principal(project, "antigravity")
                codex_id = str(uuid.uuid4())
                ag_id = str(uuid.uuid4())
                codex_session = SessionRef("codex", "local", project, codex_id)
                ag_session = SessionRef("antigravity", "local", project, ag_id)
                sm.register_project(project, ws)
                sm.register_member(codex, codex_session)
                sm.register_member(ag, ag_session)

                tw.define_role(
                    RoleSpec(
                        project=project,
                        role_id="ro-auditor",
                        responsibilities="Read-only audit requiring OS read-only sandbox",
                        allowed_tools=frozenset({"get_message", "read_artifact"}),
                        allowed_paths=frozenset({"docs/spec.md"}),
                        allow_write=False,
                        requires_independent_review=False,
                    )
                )
                tw.assign_role(
                    project=project,
                    task_id="t-audit",
                    role_id="ro-auditor",
                    target=ag,
                    target_session=ag_session,
                )

                mcp_cfg = root / "mcp_config.json"
                mcp_cfg.write_text(
                    json.dumps(
                        {
                            "mcpServers": {
                                "mh_srv": {
                                    "enabledTools": ["get_message"],
                                    "tools": {"get_message": {"eager": True}},
                                }
                            }
                        }
                    ),
                    encoding="utf-8",
                )
                bridge_dir = root / "bridge"
                for part in ("inbox", "processing", "results"):
                    (bridge_dir / part).mkdir(parents=True)

                send_calls = []

                class _CountingBridge(FileBridge):
                    def __call__(self, request: dict) -> dict:
                        if request.get("op") == "metadata":
                            return {
                                "response": {
                                    "conversationMetadata": {
                                        "metadata": {
                                            "projectId": "ag-proj",
                                            "workspaceUris": [ws.as_uri()],
                                        }
                                    }
                                }
                            }
                        send_calls.append(request)
                        return {}

                ag_adapter = AntigravityAdapter("local", project, root, _CountingBridge(bridge_dir))
                ag_adapter.register(ag_id)
                future_ns = time.time_ns() + 60 * 10**9
                ag_profile = observe_native_permissions(
                    ag_adapter,
                    ag_session,
                    ag_config={
                        "project_id": "ag-proj",
                        "workspaces": [ws],
                        "mcp_config_path": mcp_cfg,
                        "server_name": "mh_srv",
                        "expected_tools": ("get_message",),
                        "allowed_rel_paths": ("docs/spec.md",),
                        "allow_write": False,
                        "code_revision": "rev-1",
                        "expires_ns": future_ns,
                    },
                )
                proj_scope = PermissionScope(
                    project=project,
                    allowed_tools=frozenset({"get_message", "read_artifact", "write_artifact"}),
                    allowed_rel_paths=frozenset({"docs/spec.md"}),
                    allow_write=True,
                )
                task_scope = PermissionScope(
                    project=project,
                    allowed_tools=frozenset({"get_message", "read_artifact"}),
                    allowed_rel_paths=frozenset({"docs/spec.md"}),
                    allow_write=False,
                    role="ro-auditor",
                    task_id="t-audit",
                )
                eff = tw.effective_permissions(
                    project,
                    "t-audit",
                    project_scope=proj_scope,
                    task_scope=task_scope,
                    native_scope=ag_profile.scope,
                )
                decision = evaluate_task_admission_boundary(
                    ag_profile,
                    effective_scope=eff,
                    task_id="t-audit",
                    required_limits=("codex.sandbox.read_only",),
                    required_tools=("get_message",),
                )
                self.assertEqual(decision.status, "BLOCKED")
                self.assertEqual(send_calls, [])

                # Reassign same task to Codex with verified read-only sandbox proof -> PASS.
                tw.handoff_assignment(
                    project=project,
                    task_id="t-audit",
                    from_worker=ag,
                    from_session=ag_session,
                    to_worker=codex,
                    to_session=codex_session,
                    prior_exited_verified=True,
                    prior_exit_evidence="no turn started",
                )
                def rpc(method, params):
                    if method == "thread/read":
                        return {
                            "thread": {
                                "id": codex_id,
                                "ephemeral": False,
                                "cwd": str(ws),
                                "projectId": "codex-proj",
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
                                    "enabled_tools": ["get_message"],
                                    "default_tools_approval_mode": "prompt",
                                }
                            },
                        }
                    }

                codex_adapter = CodexAdapter("local", project, str(ws), rpc, native_project_id="codex-proj")
                codex_adapter.register(codex_id)
                base_codex_profile = observe_native_permissions(
                    codex_adapter,
                    codex_session,
                    codex_config={
                        "server_name": "mh_srv",
                        "expected_tools": ("get_message",),
                        "allowed_rel_paths": ("docs/spec.md",),
                        "allow_write": False,
                        "code_revision": "rev-1",
                        "expires_ns": future_ns,
                    },
                )
                sandbox_audit = root / "sandbox.json"
                sandbox_audit.write_text(
                    json.dumps(
                        {
                            "decision": "deny",
                            "harness": "codex",
                            "sandbox_mode": "read-only",
                            "denied_operation": "open_write",
                            "session_id": codex_id,
                            "config_sha256": base_codex_profile.config_sha256,
                        }
                    ),
                    encoding="utf-8",
                )
                sproof = build_sandbox_probe_proof(
                    sandbox_audit,
                    probe_id="ro-probe",
                    harness="codex",
                    sandbox_mode="read-only",
                    denied_operation="open_write",
                    side_effect_absent_verified=True,
                    code_revision="rev-1",
                    expected_session_id=codex_id,
                    expected_config_sha256=base_codex_profile.config_sha256,
                )
                codex_profile = observe_native_permissions(
                    codex_adapter,
                    codex_session,
                    codex_config={
                        "server_name": "mh_srv",
                        "expected_tools": ("get_message",),
                        "allowed_rel_paths": ("docs/spec.md",),
                        "allow_write": False,
                        "code_revision": "rev-1",
                        "expires_ns": future_ns,
                        "sandbox_proof": sproof,
                        "sandbox_proof_path": sandbox_audit,
                    },
                )
                eff_codex = tw.effective_permissions(
                    project,
                    "t-audit",
                    project_scope=proj_scope,
                    task_scope=task_scope,
                    native_scope=codex_profile.scope,
                )
                pass_dec = evaluate_task_admission_boundary(
                    codex_profile,
                    effective_scope=eff_codex,
                    task_id="t-audit",
                    required_limits=("codex.sandbox.read_only",),
                    required_tools=("get_message",),
                )
                self.assertEqual(pass_dec.status, "PASS")
                self.assertFalse(pass_dec.native_write_revoked)
            finally:
                tw.close()
                sm.close()


if __name__ == "__main__":
    unittest.main()