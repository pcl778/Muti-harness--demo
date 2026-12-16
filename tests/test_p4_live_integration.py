"""Real stdio MCP + surrogate-native integration tests for P4 channel, orchestrator, and local service."""
from __future__ import annotations

from contextlib import closing
from dataclasses import asdict
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from unittest.mock import patch
import uuid

from multi_harness.adapter import Outcome, Receipt, SessionRef
from multi_harness.ag_completion import managed_prompt
from multi_harness.coordination import Coordination
from multi_harness.dispatch import notification
from multi_harness.message_store import Principal
from multi_harness.native_audit import TruncatedBody
from multi_harness.permission_boundary import NativePermissionProfile, PermissionScope
from multi_harness.registry import AdapterRegistry, Scope
from multi_harness.scheduling import local_service, p4_live
from multi_harness.scheduling.local_service import write_control
from multi_harness.scheduling.orchestrator import TeamOrchestrator, goal_fingerprint
from multi_harness.scheduling.p4_channel import serialize_profile
from multi_harness.scheduling.p4_live import (
    apply_control_action,
    audit_run,
    build_goal_plan,
    p4_loader_digest,
    prepare_run,
    run_p4_session,
)
from multi_harness.session_guard import SessionGuard, TerminalEvidence

ROOT = Path(__file__).resolve().parents[1]


def _make_stdio_server_params(worker_harness: str, channel_home: Path):
    from mcp.client.stdio import StdioServerParameters

    code = (
        "from pathlib import Path\n"
        "from unittest.mock import patch\n"
        "from multi_harness import project_mailbox as pm\n"
        f"home = Path({str(channel_home)!r})\n"
        "with patch.object(pm, 'HOME', home), patch.object(pm, 'configured', return_value={'mcp_config.json': 'c', 'config.toml': 't'}):\n"
        f"    pm.server({worker_harness!r}).run(transport='stdio')\n"
    )
    return StdioServerParameters(command=sys.executable, args=["-c", code], cwd=str(ROOT))


async def _call_stdio_tool(worker_harness: str, channel_home: Path, tool_name: str, args: dict):
    from mcp.client.session import ClientSession
    from mcp.client.stdio import stdio_client

    params = _make_stdio_server_params(worker_harness, channel_home)
    try:
        async with stdio_client(params) as (read_stream, write_stream):
            async with ClientSession(read_stream, write_stream) as session:
                await session.initialize()
                res = await session.call_tool(tool_name, args)
                if res.isError:
                    text = "\n".join(getattr(c, "text", str(c)) for c in res.content)
                    raise RuntimeError(text)
                if res.structuredContent is not None:
                    return res.structuredContent.get("result", res.structuredContent)
                if res.content:
                    txt = getattr(res.content[0], "text", "")
                    try:
                        return json.loads(txt)
                    except Exception:
                        return txt
                return None
    except BaseExceptionGroup as eg:
        cur: BaseException = eg
        while isinstance(cur, BaseExceptionGroup) and len(cur.exceptions) == 1:
            cur = cur.exceptions[0]
        raise cur


class P4LiveIntegrationTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name).resolve()
        self.runs_dir = self.root / "p4-runs"
        self.channel_home = self.root / "team-channel"
        self.channel_home.mkdir(mode=0o700)
        self.cfg = {"mcp_config.json": "c", "config.toml": "t"}

    def _surrogate_factory(self, *, barrier: threading.Barrier | None = None, captured_prompts: list | None = None,
                           engineering_step=None):
        def factory(rdir: Path, start: dict):
            class _Surrogate:
                def __init__(self):
                    self.seq = 0

                def send(self, session, prompt, *, request_id=None):
                    self.seq += 1
                    if captured_prompts is not None:
                        captured_prompts.append((session, request_id, prompt))
                    return Receipt(request_id or uuid.uuid4().hex, Outcome.ACCEPTED, f"turn-{self.seq}")

            adp = _Surrogate()
            registry = AdapterRegistry()
            tools = frozenset(json.loads((rdir / "request.json").read_text())["tools"])
            scope = PermissionScope(start["project"], tools, frozenset(), False)
            sessions = {
                "antigravity": SessionRef("antigravity", "local", start["project"], str(uuid.uuid4())),
                "codex": SessionRef("codex", "local", start["project"], str(uuid.uuid4())),
            }
            if (rdir / "accepted-antigravity.json").is_file():
                sessions = {
                    w: SessionRef(**json.loads((rdir / f"accepted-{w}.json").read_text())["session"])
                    for w in ("antigravity", "codex")
                }
            guards = {}
            profiles = {}
            for w, s in sessions.items():
                registry.install(Scope.of(s), adp)
                registry.bind(s)
                g = SessionGuard(adp, s)
                g.activate(native_idle=True, history_reconciled=True)
                guards[w] = g
                profiles[s] = NativePermissionProfile(
                    harness=s.harness,
                    session=s,
                    version="v1",
                    config_sha256="a" * 64,
                    proof_sha256="b" * 64,
                    expires_ns=int(start["end_ns"]),
                    scope=(PermissionScope(start["project"], p4_live.eng.BUILD if w == "codex" else p4_live.eng.READ,
                                           frozenset({p4_live.eng.MODULE}), w == "codex")
                           if engineering_step else scope),
                    enforced_limits=frozenset(),
                    capabilities=(),
                    unmanaged_boundaries=("surrogate",),
                )
                acc_p = rdir / f"accepted-{w}.json"
                if not acc_p.exists():
                    acc_p.write_text(json.dumps({"session": asdict(s)}), encoding="utf-8")
            host_session = SessionRef("operator", "local", start["project"], str(uuid.uuid4()))
            req_doc = json.loads((rdir / "request.json").read_text())
            profile = req_doc.get("profile", "default")
            instructions = {
                "antigravity": p4_live._control_instruction(profile, "antigravity-lead"),
                "codex": p4_live._control_instruction(profile, "codex-support"),
            }
            plan = build_goal_plan(req_doc, deadline_ns=int(start["end_ns"]))
            plan_app = goal_fingerprint(plan)

            def prepare_factory(worker: str, guard: SessionGuard, t_row: dict):
                tid = t_row["task_id"]

                def _prepare(lease):
                    with closing(Coordination(rdir / "runtime.sqlite")) as c:
                        msg = c.store.get(Principal(start["project"], worker), lease.task)
                    exact_input = notification(msg, lease.request_id, mailbox_instruction=instructions[worker])
                    dispatched_ns = time.time_ns()
                    (rdir / f"{lease.request_id}.json").write_text(
                        json.dumps(
                            {
                                "request": lease.request_id,
                                "prompt": exact_input,
                                "time": dispatched_ns,
                                "offset": 0,
                                "anchor": "0" * 64,
                            }
                        ),
                        encoding="utf-8",
                    )
                    (rdir / f"dispatch-{lease.request_id}.json").write_text(
                        json.dumps(
                            {
                                "worker": worker,
                                "request_id": lease.request_id,
                                "instruction": instructions[worker],
                                "exact_input": exact_input,
                                "dispatched_at_ns": dispatched_ns,
                            }
                        ),
                        encoding="utf-8",
                    )

                    def _observe(l, receipt):
                        receipt_ns = time.time_ns()
                        if barrier is not None and tid in ("task_a", "task_b"):
                            barrier.wait(timeout=5)
                            time.sleep(0.03)
                        with closing(
                            TeamOrchestrator.restore(
                                rdir / "runtime.sqlite",
                                project=start["project"],
                                approval=plan_app,
                                registry=registry,
                                observe_profile=lambda _a, s: profiles[s],
                            )
                        ) as local_orch:
                            if engineering_step:
                                engineering_step(worker, tid, l, receipt)
                            elif profile == p4_live.DELEGATION:
                                import asyncio
                                asyncio.run(_call_stdio_tool(worker, self.channel_home, "get_message",
                                                            dict(message_id=l.task, delivery_token=l.request_id, page=0)))
                            else:
                                local_orch.coord.read_from_active(
                                    Principal(start["project"], worker),
                                    guard.session,
                                    l.request_id,
                                    l.task,
                                )
                            if tid == "task_a":
                                local_orch.send_peer_message(
                                    source_task_id="task_a",
                                    sender=Principal(start["project"], worker),
                                    sender_session=guard.session,
                                    delivery_token=l.request_id,
                                    message_id="peer_req_a",
                                    recipient=Principal(start["project"], "codex"),
                                    body="请复核模块 A 契约",
                                )
                        term_ns = time.time_ns()
                        (rdir / f"terminal-{l.request_id}.json").write_text(
                            json.dumps(
                                {
                                    "worker": worker,
                                    "request_id": l.request_id,
                                    "terminal_at_ns": term_ns,
                                }
                            ),
                            encoding="utf-8",
                        )
                        return TerminalEvidence(guard.session, l.request_id, receipt.native_turn_id, "completed", "surrogate")

                    return _observe

                return _prepare

            return registry, guards, profiles, prepare_factory, instructions, host_session, sessions

        return factory

    async def test_real_stdio_mh_team_routes_through_p4_orchestrator_and_blocks_negatives(self):
        try:
            import mcp  # noqa: F401
        except ImportError:
            self.skipTest("project MCP environment required")

        run_dir, approval, _ = prepare_run(
            "验证 P4 真实 stdio mh_team 接入 TeamOrchestrator 与 A09 负例",
            runs_dir=self.runs_dir,
            max_turns=8,
            max_peer_messages=1,
            max_delegates=1,
            max_seconds=120,
            parallel=2,
            config_fn=lambda: self.cfg,
        )
        request = json.loads((run_dir / "request.json").read_text(encoding="utf-8"))
        now = time.time_ns()
        end_ns = now + 120 * 10**9
        start = {
            "mode": "p4",
            "run": run_dir.name,
            "project": request["project"],
            "approval": approval,
            "config": self.cfg,
            "files": request["files"],
            "p4_loader_digest": p4_loader_digest(),
            "max_seconds": 120,
            "at": now,
            "end_ns": end_ns,
            "pid": 1,
            "process_start": "test",
            "host_worker": "host",
        }
        plan = build_goal_plan(request, deadline_ns=end_ns)
        pa = goal_fingerprint(plan)
        start["plan_approval"] = pa
        (run_dir / "started.json").write_text(json.dumps(start), encoding="utf-8")
        import hashlib

        start_digest = hashlib.sha256((run_dir / "started.json").read_bytes()).hexdigest()

        class _Surrogate:
            def send(self, session, prompt, *, request_id=None):
                rid = request_id or uuid.uuid4().hex
                return Receipt(rid, Outcome.ACCEPTED, "turn-" + rid)

        adp = _Surrogate()
        registry = AdapterRegistry()
        tools = frozenset(request["tools"])
        scope = PermissionScope(request["project"], tools, frozenset(), False)
        workers = {
            "ag-1": SessionRef("antigravity", "local", request["project"], str(uuid.uuid4())),
            "ag-2": SessionRef("antigravity", "local", request["project"], str(uuid.uuid4())),
            "codex": SessionRef("codex", "local", request["project"], str(uuid.uuid4())),
        }
        profiles = {}
        guards = {}
        seen = set()
        for w, s in workers.items():
            sk = Scope.of(s)
            if sk not in seen:
                registry.install(sk, adp)
                seen.add(sk)
            registry.bind(s)
            g = SessionGuard(adp, s)
            g.activate(native_idle=True, history_reconciled=True)
            guards[w] = g
            profiles[s] = NativePermissionProfile(
                harness=s.harness,
                session=s,
                version="v1",
                config_sha256="a" * 64,
                proof_sha256="b" * 64,
                expires_ns=end_ns,
                scope=scope,
                enforced_limits=frozenset(),
                capabilities=(),
                unmanaged_boundaries=("surrogate",),
            )
            (run_dir / f"accepted-{w}.json").write_text(json.dumps({"session": asdict(s)}), encoding="utf-8")
        (run_dir / "profiles.json").write_text(
            json.dumps({s.native_id: serialize_profile(p) for s, p in profiles.items()}),
            encoding="utf-8",
        )

        db = run_dir / "runtime.sqlite"
        host_sess = SessionRef("operator", "local", request["project"], str(uuid.uuid4()))
        with closing(
            TeamOrchestrator(db, plan=plan, approval=pa, registry=registry, observe_profile=lambda _a, s: profiles[s])
        ) as orch:
            orch.install_goal(ROOT, host_sess)
            for w, s in workers.items():
                orch.register_member(
                    Principal(request["project"], w),
                    s,
                    peers=[k for k in workers if k != w],
                    priority=100 if w == "ag-1" else (80 if w == "ag-2" else 20),
                )
            orch.schedule_ready()
            w_a = orch.task_state("task_a")["active_worker"]
            w_b = orch.task_state("task_b")["active_worker"]
            self.assertEqual({w_a, w_b}, {"ag-1", "ag-2"})

            la = orch.coord.claim(Principal(request["project"], w_a), guards[w_a])
            lb = orch.coord.claim(Principal(request["project"], w_b), guards[w_b])
            orch.coord.submit(la, guards[w_a])
            orch.coord.submit(lb, guards[w_b])

            grant = {
                "mode": "p4",
                "run": run_dir.name,
                "run_dir": str(run_dir),
                "approval": pa,
                "digest": start_digest,
            }
            (self.channel_home / "active.json").write_text(json.dumps(grant), encoding="utf-8")

            # Negative 1: send_message before get_message must fail with zero side effects.
            with self.assertRaisesRegex(Exception, "read inbound message"):
                await _call_stdio_tool(
                    "antigravity",
                    self.channel_home,
                    "send_message",
                    {"recipient": "codex", "message_id": "m0", "body": "early", "delivery_token": la.request_id},
                )
            self.assertEqual(orch.budget_usage()["peer_messages_used"], 0)

            # Negative 2: Cross-harness token misuse (codex server using ag-1 token) must fail.
            with self.assertRaisesRegex(Exception, "cross-harness"):
                await _call_stdio_tool(
                    "codex",
                    self.channel_home,
                    "get_message",
                    {"message_id": la.task, "delivery_token": la.request_id, "page": 0},
                )

            # Same-harness multi-session isolation: ag-1 and ag-2 both read via 'antigravity' server using exact tokens!
            msg_a = await _call_stdio_tool(
                "antigravity",
                self.channel_home,
                "get_message",
                {"message_id": la.task, "delivery_token": la.request_id, "page": 0},
            )
            msg_b = await _call_stdio_tool(
                "antigravity",
                self.channel_home,
                "get_message",
                {"message_id": lb.task, "delivery_token": lb.request_id, "page": 0},
            )
            self.assertEqual(msg_a["recipient"], w_a)
            self.assertEqual(msg_b["recipient"], w_b)

            peers = await _call_stdio_tool(
                "antigravity",
                self.channel_home,
                "list_workers",
                {"delivery_token": la.request_id},
            )
            self.assertIn("codex", peers)
            sent = await _call_stdio_tool(
                "antigravity",
                self.channel_home,
                "send_message",
                {"recipient": "codex", "message_id": "peer_stdio_1", "body": "请独立复核模块A", "delivery_token": la.request_id},
            )
            self.assertEqual(sent["message_id"], "peer_stdio_1")
            self.assertEqual(orch.budget_usage()["peer_messages_used"], 1)
            self.assertEqual(orch.task_state("peer_stdio_1")["kind"], "message")
            self.assertEqual(orch.team.active_assignment(request["project"], "peer_stdio_1").worker, "codex")

            # Negative 3: Exceeding max_peer_messages=1 via real stdio MCP fails without extra message/budget/assignment.
            with self.assertRaisesRegex(Exception, "peer message budget exhausted"):
                await _call_stdio_tool(
                    "antigravity",
                    self.channel_home,
                    "send_message",
                    {"recipient": "codex", "message_id": "peer_stdio_2", "body": "over budget", "delivery_token": lb.request_id},
                )
            self.assertEqual(orch.budget_usage()["peer_messages_used"], 1)
            with self.assertRaises(KeyError):
                orch.team.active_assignment(request["project"], "peer_stdio_2")

            # Negative 4: Closed window rejects all calls.
            (run_dir / "closed.json").write_text(json.dumps({"state": "closed"}), encoding="utf-8")
            with self.assertRaisesRegex(Exception, "already closed"):
                await _call_stdio_tool(
                    "antigravity",
                    self.channel_home,
                    "list_workers",
                    {"delivery_token": lb.request_id},
                )

    def test_p4_live_runner_rejects_unapproved_detached_source_drift_and_counts_init_turns(self):
        run_dir, approval, _ = prepare_run(
            "验证 detached 无批准拒绝、源码漂移拒绝与初始化计入轮次",
            runs_dir=self.runs_dir,
            max_turns=2,
            max_peer_messages=4,
            max_delegates=1,
            max_seconds=60,
            parallel=2,
            config_fn=lambda: self.cfg,
        )
        # Blocker 1a: detached without --approve-channel-tools must fail before Popen is ever called.
        with patch.object(p4_live, "P4_RUNS", self.runs_dir), patch.object(p4_live, "configured", return_value=self.cfg), patch.object(
            subprocess, "Popen"
        ) as popen_mock:
            with self.assertRaisesRegex(RuntimeError, "explicit channel tool approval required"):
                p4_live.main(["run", "--id", run_dir.name, "--approval", approval, "--detached"])
            popen_mock.assert_not_called()

        # Blocker 1b: source digest drift must fail before starting any session.
        with patch.object(p4_live, "_p4_sources", return_value={"tampered.py": "0" * 64}):
            with self.assertRaisesRegex(RuntimeError, "source or loader digest drift"):
                run_p4_session(
                    run_dir,
                    approval,
                    approve_channel_tools=True,
                    max_seconds=10,
                    channel_home=self.channel_home,
                    configured_fn=lambda: self.cfg,
                    loader_check_fn=lambda: True,
                    native_factory=self._surrogate_factory(),
                )
        self.assertFalse((run_dir / "started.json").exists())

        # Blocker 2: max_turns=2 means 2 initializations consume all 2 turns; 0 task turns remain!
        summary = run_p4_session(
            run_dir,
            approval,
            approve_channel_tools=True,
            max_seconds=10,
            channel_home=self.channel_home,
            configured_fn=lambda: self.cfg,
            loader_check_fn=lambda: True,
            native_factory=self._surrogate_factory(),
        )
        self.assertEqual(summary["state"], "budget_exhausted")
        self.assertEqual(summary["turns_dispatched"], 0)
        self.assertEqual(summary["budget_usage"]["turns_used"], 2)
        with self.assertRaisesRegex(RuntimeError, "did not complete"):
            audit_run(run_dir, skip_native_rpc=True)

    def test_p4_live_runner_parallel_overlap_mailbox_instructions_and_strict_audit(self):
        run_dir, approval, _ = prepare_run(
            "验证 P4 live runner 并行重叠、mailbox_instructions 逐字匹配与严格审计",
            runs_dir=self.runs_dir,
            max_turns=8,
            max_peer_messages=4,
            max_delegates=1,
            max_seconds=60,
            parallel=2,
            config_fn=lambda: self.cfg,
        )
        barrier = threading.Barrier(2)
        captured_prompts: list = []
        observed_before_service = {}

        def on_before(orch: TeamOrchestrator, _grant: dict):
            observed_before_service["turns_used_before"] = orch.budget_usage()["turns_used"]

        summary = run_p4_session(
            run_dir,
            approval,
            approve_channel_tools=True,
            max_seconds=15,
            channel_home=self.channel_home,
            configured_fn=lambda: self.cfg,
            loader_check_fn=lambda: True,
            native_factory=self._surrogate_factory(barrier=barrier, captured_prompts=captured_prompts),
            on_before_service=on_before,
        )
        # Blocker 2: 2 init turns reserved before service + 2 root tasks + 1 peer message = 5 turns used.
        self.assertEqual(observed_before_service["turns_used_before"], 2)
        self.assertEqual(summary["state"], "completed")
        self.assertEqual(summary["budget_usage"]["turns_used"], 5)
        self.assertEqual(summary["budget_usage"]["peer_messages_used"], 1)

        # Blocker 3: Every prompt actually sent to Adapter matches dispatch-<rid>.json['exact_input'] verbatim!
        self.assertEqual(len(captured_prompts), 3)
        for _sess, rid, prompt in captured_prompts:
            d_meta = json.loads((run_dir / f"dispatch-{rid}.json").read_text(encoding="utf-8"))
            self.assertEqual(prompt, d_meta["exact_input"])
            self.assertIn(d_meta["instruction"], prompt)

        # Blocker 4: offline surrogate NEVER claims native_parallel_overlap_verified=True!
        aud_sur = audit_run(run_dir, skip_native_rpc=True)
        self.assertEqual(aud_sur["audit"], "PASS_SURROGATE")
        self.assertFalse(aud_sur["parallel_overlap_verified"])
        self.assertFalse(aud_sur["native_parallel_overlap_verified"])
        self.assertEqual(aud_sur["native_parallel_overlap_ms"], 0.0)
        self.assertGreaterEqual(aud_sur["mailbox_event_count"], 4)

        # Exercise the real native call verification branch with independent native timestamps.
        import sqlite3

        with closing(sqlite3.connect(str(run_dir / "runtime.sqlite"))) as conn:
            conn.row_factory = sqlite3.Row
            cts = [dict(r) for r in conn.execute("SELECT * FROM coord_tasks ORDER BY rowid")]
            msgs = {r["message_id"]: dict(r) for r in conn.execute("SELECT * FROM messages")}
            atts = {r["request_id"]: dict(r) for r in conn.execute("SELECT * FROM dispatch_attempts")}
            evs = [dict(r) for r in conn.execute("SELECT * FROM coord_mailbox_events")]

        codex_acc = json.loads((run_dir / "accepted-codex.json").read_text())["session"]
        base_ms = 1_797_200_000_000

        def _make_codex_reader(codex_start_ms: int, codex_end_ms: int):
            codex_turns = []
            codex_idx = 0
            for ct in cts:
                rid = ct["request_id"]
                att = atts[rid]
                if att["harness"] == "codex":
                    d_meta = json.loads((run_dir / f"dispatch-{rid}.json").read_text())
                    msg_row = msgs[ct["message_id"]]
                    s_ms = codex_start_ms + codex_idx * 10_000
                    e_ms = codex_end_ms + codex_idx * 10_000
                    codex_idx += 1
                    items = [
                        {
                            "type": "userMessage",
                            "startedAtMs": s_ms,
                            "completedAtMs": s_ms,
                            "content": [{"type": "text", "text": d_meta["exact_input"]}],
                        },
                        {
                            "type": "mcpToolCall",
                            "server": "mh_team",
                            "tool": "get_message",
                            "status": "completed",
                            "startedAtMs": s_ms + 50,
                            "completedAtMs": s_ms + 100,
                            "arguments": {"message_id": ct["message_id"], "delivery_token": rid, "page": 0},
                            "result": {
                                "structuredContent": {
                                    "message_id": ct["message_id"],
                                    "sender": msg_row["sender"],
                                    "recipient": msg_row["recipient"],
                                    "body": msg_row["body"],
                                }
                            },
                        },
                        {"type": "agentMessage", "startedAtMs": e_ms - 10, "completedAtMs": e_ms, "text": "已核对并完成。"},
                    ]
                    codex_turns.append(
                        {
                            "id": att["native_turn_id"],
                            "status": "completed",
                            "startedAt": s_ms // 1000,
                            "completedAt": e_ms // 1000,
                            "items": items,
                        }
                    )
            return lambda _nid: {"id": codex_acc["native_id"], "ephemeral": False, "turns": codex_turns}

        def _make_ag_reader(*, list_result_override=None, send_body_override=None):
            def _reader(rdir: Path, _sess, rid: str, expected_input: str, _term: dict):
                meta = json.loads((rdir / f"{rid}.json").read_text())
                self.assertEqual(meta["request"], rid)
                self.assertEqual(meta["prompt"], expected_input)
                ct = next(c for c in cts if c["request_id"] == rid)
                msg_row = msgs[ct["message_id"]]
                calls = [
                    (
                        "get_message",
                        {"message_id": ct["message_id"], "delivery_token": rid, "page": 0},
                        {
                            "message_id": ct["message_id"],
                            "sender": msg_row["sender"],
                            "recipient": msg_row["recipient"],
                            "body": msg_row["body"],
                        },
                    )
                ]
                send_evs = [e for e in evs if e["request_id"] == rid and e["operation"] == "send"]
                if send_evs:
                    se = send_evs[0]
                    s_msg = msgs[se["message_id"]]
                    peers_res = list_result_override if list_result_override is not None else [s_msg["recipient"]]
                    calls.append(("list_workers", {"delivery_token": rid}, {"result": peers_res}))
                    calls.append(
                        (
                            "send_message",
                            {
                                "recipient": s_msg["recipient"],
                                "message_id": s_msg["message_id"],
                                "body": send_body_override if send_body_override is not None else s_msg["body"],
                                "delivery_token": rid,
                            },
                            {"message_id": s_msg["message_id"], "state": "pending"},
                        )
                    )
                return calls

            return _reader

        # Overlapping native windows: AG [base_ms, base_ms+1000] vs Codex [base_ms+200, base_ms+1200] -> PASS_OFFLINE_VERIFIED
        aud_native = audit_run(
            run_dir,
            skip_native_rpc=False,
            codex_thread_reader=_make_codex_reader(base_ms + 200, base_ms + 1200),
            ag_calls_reader=_make_ag_reader(),
            ag_window_reader=lambda *_: (base_ms * 10**6, (base_ms + 1000) * 10**6),
        )
        self.assertEqual(aud_native["audit"], "PASS_OFFLINE_VERIFIED")
        self.assertTrue(aud_native["native_rpc_verified"])
        self.assertTrue(aud_native["native_parallel_overlap_verified"])
        self.assertTrue(aud_native["parallel_overlap_verified"])

        # Serial native windows (even though host had Barrier(2) overlap!) must FAIL audit_run!
        with self.assertRaisesRegex(RuntimeError, "native parallel overlap evidence missing or serial"):
            audit_run(
                run_dir,
                skip_native_rpc=False,
                codex_thread_reader=_make_codex_reader(base_ms + 50_000, base_ms + 51_000),
                ag_calls_reader=_make_ag_reader(),
                ag_window_reader=lambda *_: (base_ms * 10**6, (base_ms + 1000) * 10**6),
            )

        # Missing AG native timestamps must also FAIL audit_run!
        with self.assertRaisesRegex(RuntimeError, "native parallel overlap evidence missing or serial"):
            audit_run(
                run_dir,
                skip_native_rpc=False,
                codex_thread_reader=_make_codex_reader(base_ms + 200, base_ms + 1200),
                ag_calls_reader=_make_ag_reader(),
                ag_window_reader=lambda *_: None,
            )

        # list_workers returning ['wrong_peer'] must FAIL audit_run!
        with self.assertRaisesRegex(RuntimeError, "list_workers result does not match authorized peers"):
            audit_run(
                run_dir,
                skip_native_rpc=False,
                codex_thread_reader=_make_codex_reader(base_ms + 200, base_ms + 1200),
                ag_calls_reader=_make_ag_reader(list_result_override=["wrong_peer"]),
                ag_window_reader=lambda *_: (base_ms * 10**6, (base_ms + 1000) * 10**6),
            )

        # Non-matching TruncatedBody must FAIL audit_run!
        with self.assertRaisesRegex(RuntimeError, "invalid truncated send body"):
            audit_run(
                run_dir,
                skip_native_rpc=False,
                codex_thread_reader=_make_codex_reader(base_ms + 200, base_ms + 1200),
                ag_calls_reader=_make_ag_reader(send_body_override=TruncatedBody("wrong_prefix", 10)),
                ag_window_reader=lambda *_: (base_ms * 10**6, (base_ms + 1000) * 10**6),
            )

        # Direct verification of real TruncatedBody.matches(...) contract on _verify_tool_calls_against_ledger
        long_body = "x" * 2400
        serialized = json.dumps(long_body, ensure_ascii=False).encode("utf-8")
        good_trunc = TruncatedBody(serialized[:2046].decode("utf-8"), len(serialized) - 2046)
        bad_trunc = TruncatedBody(serialized[:2046].decode("utf-8"), len(serialized) - 2045)
        import hashlib as _hl

        fake_msgs = {
            "m-in": {"message_id": "m-in", "sender": "host", "recipient": "antigravity", "body": "in-body"},
            "m-out": {"message_id": "m-out", "sender": "antigravity", "recipient": "codex", "body": long_body},
        }
        ag_sess = SessionRef("antigravity", "local", "p", "ag-id")
        cdx_sess = SessionRef("codex", "local", "p", "cdx-id")
        fake_ct = {"request_id": "r1", "worker": "antigravity", "message_id": "m-in"}
        fake_evs = [
            {
                "request_id": "r1",
                "operation": "read",
                "message_id": "m-in",
                "actor": "antigravity",
                "harness": "antigravity",
                "runner": "local",
                "native_id": "ag-id",
                "source_task": "m-in",
                "body_sha256": _hl.sha256(b"in-body").hexdigest(),
            },
            {
                "request_id": "r1",
                "operation": "send",
                "message_id": "m-out",
                "actor": "antigravity",
                "harness": "antigravity",
                "runner": "local",
                "native_id": "ag-id",
                "source_task": "m-in",
                "body_sha256": _hl.sha256(long_body.encode("utf-8")).hexdigest(),
            },
        ]
        good_calls = [
            ("get_message", {"message_id": "m-in", "delivery_token": "r1"}, {"message_id": "m-in", "sender": "host", "recipient": "antigravity", "body": "in-body"}),
            ("list_workers", {"delivery_token": "r1"}, {"result": ["codex"]}),
            ("send_message", {"recipient": "codex", "message_id": "m-out", "body": good_trunc, "delivery_token": "r1"}, {"message_id": "m-out", "state": "pending"}),
        ]
        p4_live._verify_tool_calls_against_ledger(good_calls, fake_evs, ag_sess, fake_ct, fake_msgs, expected_peers=["codex"])
        bad_calls = [good_calls[0], good_calls[1], ("send_message", {"recipient": "codex", "message_id": "m-out", "body": bad_trunc, "delivery_token": "r1"}, {"message_id": "m-out", "state": "pending"})]
        with self.assertRaisesRegex(RuntimeError, "invalid truncated send body"):
            p4_live._verify_tool_calls_against_ledger(bad_calls, fake_evs, ag_sess, fake_ct, fake_msgs, expected_peers=["codex"])
        # TruncatedBody is only permitted for antigravity, never codex
        cdx_evs = [dict(e, harness="codex", native_id="cdx-id") for e in fake_evs]
        with self.assertRaisesRegex(RuntimeError, "invalid truncated send body"):
            p4_live._verify_tool_calls_against_ledger(good_calls, cdx_evs, cdx_sess, fake_ct, fake_msgs, expected_peers=["codex"])

        # Negative audit 1: Tampering a09-negatives.json to blocked=False must fail audit_run!
        neg_path = run_dir / "a09-negatives.json"
        orig_neg = neg_path.read_text(encoding="utf-8")
        tampered = json.loads(orig_neg)
        for chk in tampered["checks"]:
            if "blocked" in chk:
                chk["blocked"] = False
        neg_path.write_text(json.dumps(tampered), encoding="utf-8")
        with self.assertRaisesRegex(RuntimeError, "A09.*failed"):
            audit_run(run_dir, skip_native_rpc=True)
        neg_path.write_text(orig_neg, encoding="utf-8")

        # Negative audit 2: Tampering p4_budget_usage (turns_used=2, peer_messages_used=0) must fail audit_run!
        with closing(sqlite3.connect(str(run_dir / "runtime.sqlite"))) as conn:
            conn.execute("UPDATE p4_budget_usage SET turns_used=2, peer_messages_used=0")
            conn.commit()
        with self.assertRaisesRegex(RuntimeError, "turns_used inconsistent"):
            audit_run(run_dir, skip_native_rpc=True)
        with closing(sqlite3.connect(str(run_dir / "runtime.sqlite"))) as conn:
            conn.execute("UPDATE p4_budget_usage SET turns_used=5, peer_messages_used=1")
            conn.commit()

        # Negative audit 3: Removing a required send event must fail audit_run!
        with closing(sqlite3.connect(str(run_dir / "runtime.sqlite"))) as conn:
            conn.execute("DELETE FROM coord_mailbox_events WHERE operation='send'")
            conn.commit()
        with self.assertRaisesRegex(RuntimeError, "peer_messages_used inconsistent|missing required peer send"):
            audit_run(run_dir, skip_native_rpc=True)

    def test_p4_live_pause_resume_within_window_and_stop_forbids_replay(self):
        run_dir, approval, _ = prepare_run(
            "验证 A10 批准时限内 pause/resume 恢复与 stop 后禁止重放",
            runs_dir=self.runs_dir,
            max_turns=8,
            max_peer_messages=4,
            max_delegates=1,
            max_seconds=60,
            parallel=2,
            config_fn=lambda: self.cfg,
        )

        # Pre-write pause control before first start -> pauses cleanly without closed.json and revokes active.json.
        def write_pause_before(orch: TeamOrchestrator, _grant: dict):
            write_control(orch.path, "pause", actor="operator", reason="pause before wave")

        paused_sum = run_p4_session(
            run_dir,
            approval,
            approve_channel_tools=True,
            max_seconds=10,
            channel_home=self.channel_home,
            configured_fn=lambda: self.cfg,
            loader_check_fn=lambda: True,
            native_factory=self._surrogate_factory(),
            on_before_service=write_pause_before,
        )
        self.assertEqual(paused_sum["state"], "paused")
        self.assertEqual(paused_sum["turns_dispatched"], 0)
        self.assertTrue((run_dir / "paused.json").is_file())
        self.assertTrue((run_dir / "paused-grant.json").is_file())
        self.assertFalse((run_dir / "closed.json").exists())
        self.assertFalse((self.channel_home / "active.json").exists())
        with self.assertRaisesRegex(RuntimeError, "not finalized"):
            audit_run(run_dir, skip_native_rpc=True)

        # Re-running without control=resume must be rejected.
        with self.assertRaisesRegex(RuntimeError, "resume control action required"):
            run_p4_session(
                run_dir,
                approval,
                approve_channel_tools=True,
                max_seconds=10,
                channel_home=self.channel_home,
                configured_fn=lambda: self.cfg,
                loader_check_fn=lambda: True,
                native_factory=self._surrogate_factory(),
            )

        # Write resume control -> same run_dir continues and completes without re-charging init turns!
        write_control(run_dir / "runtime.sqlite", "resume", actor="operator", reason="resume in window")
        resumed_sum = run_p4_session(
            run_dir,
            approval,
            approve_channel_tools=True,
            max_seconds=15,
            channel_home=self.channel_home,
            configured_fn=lambda: self.cfg,
            loader_check_fn=lambda: True,
            native_factory=self._surrogate_factory(barrier=threading.Barrier(2)),
        )
        self.assertEqual(resumed_sum["state"], "completed")
        self.assertEqual(resumed_sum["budget_usage"]["turns_used"], 5)
        self.assertTrue((run_dir / "closed.json").is_file())
        self.assertTrue((run_dir / "spent.json").is_file())
        self.assertFalse((self.channel_home / "active.json").exists())
        self.assertEqual(audit_run(run_dir, skip_native_rpc=True)["audit"], "PASS_SURROGATE")

        # Finalized run cannot be replayed.
        with self.assertRaisesRegex(RuntimeError, "already finalized"):
            run_p4_session(
                run_dir,
                approval,
                approve_channel_tools=True,
                max_seconds=10,
                channel_home=self.channel_home,
                configured_fn=lambda: self.cfg,
                loader_check_fn=lambda: True,
                native_factory=self._surrogate_factory(),
            )

    def test_p4_live_stop_while_paused_and_stop_after_resume_revoke_grants(self):
        # Case A: Pause -> Stop while paused -> revokes grant & forbids later resume!
        run_a, app_a, _ = prepare_run(
            "验证暂停中停止持久撤销授权并拒绝恢复",
            runs_dir=self.runs_dir,
            max_turns=8,
            max_peer_messages=4,
            max_delegates=1,
            max_seconds=60,
            parallel=2,
            config_fn=lambda: self.cfg,
        )
        res_a = run_p4_session(
            run_a,
            app_a,
            approve_channel_tools=True,
            max_seconds=10,
            channel_home=self.channel_home,
            configured_fn=lambda: self.cfg,
            loader_check_fn=lambda: True,
            native_factory=self._surrogate_factory(),
            on_before_service=lambda o, _g: write_control(o.path, "pause", actor="op", reason="pause first"),
        )
        self.assertEqual(res_a["state"], "paused")
        ctrl_res = apply_control_action(run_a, "stop", actor="op", reason="stop while paused", channel_home=self.channel_home)
        self.assertTrue(ctrl_res["finalized"])
        self.assertTrue((run_a / "closed.json").is_file())
        self.assertTrue((run_a / "spent.json").is_file())
        self.assertFalse((run_a / "paused.json").exists())
        self.assertFalse((self.channel_home / "active.json").exists())

        apply_control_action(run_a, "resume", actor="op", reason="try resume after stop", channel_home=self.channel_home)
        with self.assertRaisesRegex(RuntimeError, "already finalized"):
            run_p4_session(
                run_a,
                app_a,
                approve_channel_tools=True,
                max_seconds=10,
                channel_home=self.channel_home,
                configured_fn=lambda: self.cfg,
                loader_check_fn=lambda: True,
                native_factory=self._surrogate_factory(),
            )

        # Case B: Pause -> Resume -> Stop during resumed run -> revokes grant & forbids later resume!
        run_b, app_b, _ = prepare_run(
            "验证恢复后再停止持久撤销授权并拒绝重放",
            runs_dir=self.runs_dir,
            max_turns=8,
            max_peer_messages=4,
            max_delegates=1,
            max_seconds=60,
            parallel=2,
            config_fn=lambda: self.cfg,
        )
        res_b1 = run_p4_session(
            run_b,
            app_b,
            approve_channel_tools=True,
            max_seconds=10,
            channel_home=self.channel_home,
            configured_fn=lambda: self.cfg,
            loader_check_fn=lambda: True,
            native_factory=self._surrogate_factory(),
            on_before_service=lambda o, _g: write_control(o.path, "pause", actor="op", reason="pause"),
        )
        self.assertEqual(res_b1["state"], "paused")
        apply_control_action(run_b, "resume", actor="op", reason="resume", channel_home=self.channel_home)
        res_b2 = run_p4_session(
            run_b,
            app_b,
            approve_channel_tools=True,
            max_seconds=10,
            channel_home=self.channel_home,
            configured_fn=lambda: self.cfg,
            loader_check_fn=lambda: True,
            native_factory=self._surrogate_factory(),
            on_before_service=lambda o, _g: write_control(o.path, "stop", actor="op", reason="stop after resume"),
        )
        self.assertEqual(res_b2["state"], "stopped")
        self.assertTrue((run_b / "closed.json").is_file())
        self.assertTrue((run_b / "spent.json").is_file())
        self.assertFalse((self.channel_home / "active.json").exists())
        apply_control_action(run_b, "resume", actor="op", reason="try replay", channel_home=self.channel_home)
        with self.assertRaisesRegex(RuntimeError, "already finalized"):
            run_p4_session(
                run_b,
                app_b,
                approve_channel_tools=True,
                max_seconds=10,
                channel_home=self.channel_home,
                configured_fn=lambda: self.cfg,
                loader_check_fn=lambda: True,
                native_factory=self._surrogate_factory(),
            )


        # Case C: Pause -> local_service.main(['control', '--db', ..., '--action', 'stop']) -> revokes grant & forbids resume!
        run_c, app_c, _ = prepare_run(
            "验证经 local_service control 入口暂停中停止持久撤销授权",
            runs_dir=self.runs_dir,
            max_turns=8,
            max_peer_messages=4,
            max_delegates=1,
            max_seconds=60,
            parallel=2,
            config_fn=lambda: self.cfg,
        )
        res_c = run_p4_session(
            run_c,
            app_c,
            approve_channel_tools=True,
            max_seconds=10,
            channel_home=self.channel_home,
            configured_fn=lambda: self.cfg,
            loader_check_fn=lambda: True,
            native_factory=self._surrogate_factory(),
            on_before_service=lambda o, _g: write_control(o.path, "pause", actor="op", reason="pause via service"),
        )
        self.assertEqual(res_c["state"], "paused")
        db_c = run_c / "runtime.sqlite"
        self.assertEqual(
            local_service.main(["control", "--db", str(db_c), "--action", "stop", "--actor", "operator"]),
            0,
        )
        self.assertTrue((run_c / "closed.json").is_file())
        self.assertTrue((run_c / "spent.json").is_file())
        self.assertFalse((run_c / "paused.json").exists())
        self.assertEqual(
            local_service.main(["control", "--db", str(db_c), "--action", "resume", "--actor", "operator"]),
            0,
        )
        with self.assertRaisesRegex(RuntimeError, "already finalized"):
            run_p4_session(
                run_c,
                app_c,
                approve_channel_tools=True,
                max_seconds=10,
                channel_home=self.channel_home,
                configured_fn=lambda: self.cfg,
                loader_check_fn=lambda: True,
                native_factory=self._surrogate_factory(),
            )

    def test_w2_live_single_wave_controls_convergence_and_budget_exhaustion(self):
        import inspect
        from multi_harness.scheduling.p4_channel import tool_send_message

        sig = inspect.signature(run_p4_session)
        self.assertEqual(sig.parameters["task_seconds"].default, 110)
        self.assertEqual(sig.parameters["lease_seconds"].default, 150)

        instr = p4_live.p4_mailbox_instruction("antigravity-lead")
        self.assertIn("If sender is a peer", instr)
        self.assertIn("without sending another message unless explicitly required", instr)

        # W2a-like bounded run: max_peer_messages=1, parallel=2, single_wave=True + inter-wave rebalance.
        run_dir, approval, _ = prepare_run(
            "验证 W2a 单波次并行、波次间 rebalance 与满预算拒绝",
            runs_dir=self.runs_dir,
            max_turns=8,
            max_peer_messages=1,
            max_delegates=1,
            max_seconds=60,
            parallel=2,
            config_fn=lambda: self.cfg,
        )
        barrier = threading.Barrier(2)
        rebalanced = []
        budget_denied = []

        def on_done(orch, tid, row):
            if tid in ("task_a", "task_b") and not rebalanced:
                # Rebalance lead -> codex between Wave 1 and Wave 2 without interrupting completed Wave 1 tasks.
                orch.resources.set_lead_support(
                    orch.plan.project,
                    lead_workers=["codex"],
                    support_workers=["antigravity"],
                    operator="operator",
                    note="W2 inter-wave rebalance",
                )
                rebalanced.append(tid)
            if tid == "task_a":
                # Budget max_peer_messages=1 was already spent in Wave 1; a 2nd peer message must be rejected side-effect-free.
                grant = json.loads((self.channel_home / "active.json").read_text())
                with closing(
                    TeamOrchestrator.restore(
                        orch.path,
                        project=orch.plan.project,
                        approval=orch.approval,
                        registry=orch.registry,
                        observe_profile=orch.observe_profile,
                    )
                ) as o2:
                    ct_a = o2.coord._task(orch.plan.project, row["active_coord_msg_id"])
                    before_usage = o2.budget_usage()
                    before_events = o2.coord.db.execute("SELECT count(*) FROM coord_mailbox_events").fetchone()[0]
                    with self.assertRaisesRegex(PermissionError, "peer message budget exhausted"):
                        tool_send_message(
                            "antigravity",
                            "codex",
                            "over_budget_peer_msg",
                            "should fail",
                            ct_a["request_id"],
                            grant=grant,
                            configured_fn=lambda: self.cfg,
                        )
                    self.assertEqual(o2.budget_usage(), before_usage)
                    self.assertEqual(
                        o2.coord.db.execute("SELECT count(*) FROM coord_mailbox_events").fetchone()[0],
                        before_events,
                    )
                    budget_denied.append(True)
            import hashlib
            ev_sha = hashlib.sha256(f"w2:{tid}:{row.get('active_coord_msg_id')}".encode("utf-8")).hexdigest()
            orch.accept_task(tid, test_evidence_sha256=ev_sha)

        res = run_p4_session(
            run_dir,
            approval,
            approve_channel_tools=True,
            max_seconds=20,
            task_seconds=10,
            lease_seconds=20,
            channel_home=self.channel_home,
            configured_fn=lambda: self.cfg,
            loader_check_fn=lambda: True,
            native_factory=self._surrogate_factory(barrier=barrier),
            on_task_completed=on_done,
        )
        self.assertEqual(res["state"], "completed")
        self.assertGreaterEqual(res["waves"], 2)
        self.assertTrue(rebalanced)
        self.assertEqual(budget_denied, [True])
        aud = audit_run(run_dir, skip_native_rpc=True)
        self.assertEqual(aud["audit"], "PASS_SURROGATE")
        self.assertEqual(aud["budget_usage"]["peer_messages_used"], 1)

    def test_w2b2_engineering_stdio(self):
        import asyncio
        import hashlib
        import asyncio
        import hashlib
        try:
            import mcp
        except ImportError:
            self.skipTest("project MCP environment required")
        from multi_harness import project_mailbox as pm

        for worker in ("codex", "antigravity"):
            names = {t.name for t in asyncio.run(pm.server(worker).list_tools())}
            self.assertEqual(names, set(pm.channel_tools(worker)))
            self.assertEqual("write_artifact" in names, worker == "codex")
            self.assertEqual("claim_artifact" in names, worker == "codex")
        d, approval, _ = prepare_run("W2b-2", runs_dir=self.runs_dir, profile=p4_live.eng.PROFILE,
                                     max_turns=5, max_peer_messages=0, parallel=1, config_fn=lambda: self.cfg)
        source = "def normalize(values):\n    return sorted(set(values))\n"
        sha = hashlib.sha256(source.encode()).hexdigest()
        module = d / "workspace" / "normalize.py"
        review = json.dumps(dict(version=1, sha256=sha, verdict="approved", summary="verified distinct sorted integers"))
        consume = json.dumps(dict(version=1, sha256=sha, result=[-3, 1, 2, 9]))
        calls = {}
        prompts = []

        def step(worker, tid, lease, receipt):
            calls[tid] = []
            def invoke(name, **kwargs):
                args = dict(delivery_token=lease.request_id, **kwargs)
                result = asyncio.run(_call_stdio_tool(worker, self.channel_home, name, args))
                calls[tid].append((name, args, result))
                return result
            if tid == "build":
                with self.assertRaisesRegex(Exception, "read task first"):
                    invoke("claim_artifact")
            invoke("get_message", message_id=lease.task, page=0)
            if tid == "build":
                with self.assertRaisesRegex(Exception, "claim module"):
                    invoke("write_artifact", expected_version=0, content=source)
                self.assertEqual(invoke("claim_artifact")["version"], 0)
                with self.assertRaisesRegex(Exception, "already claimed"):
                    invoke("claim_artifact")
                with self.assertRaisesRegex(Exception, "expected fresh version"):
                    invoke("write_artifact", expected_version=1, content=source)
                self.assertFalse(module.exists())
                self.assertEqual(invoke("write_artifact", expected_version=0, content=source)["sha"], sha)
                with self.assertRaisesRegex(Exception, "already exists"):
                    invoke("write_artifact", expected_version=0, content=source)
            else:
                self.assertEqual(invoke("read_artifact"), dict(content=source, sha=sha, version=1))
                if tid == "consume":
                    with self.assertRaisesRegex(Exception, "outside Codex build"):
                        invoke("claim_artifact")

        turn = {"status": "completed", "items": [{"type": "agentMessage", "text": consume}]}
        with patch.object(p4_live, "_read_delegation_turn", return_value=turn), \
             patch.object(p4_live, "_ag_final_text", return_value=review):
            result = run_p4_session(d, approval, approve_channel_tools=True, channel_home=self.channel_home,
                                    configured_fn=lambda: self.cfg, native_factory=self._surrogate_factory(
                                        captured_prompts=prompts, engineering_step=step))
        self.assertEqual(result["state"], "completed")
        self.assertEqual(result["budget_usage"]["turns_used"], 5)
        self.assertEqual(module.read_text(), source)
        with self.assertRaisesRegex(Exception, "no active P4 artifact grant"):
            asyncio.run(_call_stdio_tool("codex", self.channel_home, "read_artifact",
                                         {"delivery_token": prompts[-1][1]}))

        self.assertEqual(audit_run(d, skip_native_rpc=True)["audit"], "PASS_SURROGATE")
        turns = []
        for index, tid in ((0, "build"), (2, "consume")):
            session, rid, prompt = prompts[index]
            items = [{"type": "userMessage", "content": [{"text": prompt}]}]
            items.extend(dict(type="mcpToolCall", server="mh_team", tool=name, arguments=args,
                              status="completed", result=({"structuredContent": result} if name == "get_message" else
                                  {"structuredContent": None, "content": [{"type": "text", "text": json.dumps(result)}]}))
                         for name, args, result in calls[tid])
            items.append(dict(type="agentMessage", text=consume if index else "done"))
            turns.append(dict(id=f"turn-{index+1}", status="completed", items=items))

        def audit():
            return audit_run(d, codex_thread_reader=lambda _: dict(id=session.native_id, ephemeral=False, turns=turns),
                             ag_calls_reader=lambda *_: calls["review"], ag_window_reader=lambda *_: None)

        with patch.object(p4_live, "_ag_final_text", return_value=review):
            offline = audit()
            self.assertEqual(offline["audit"], "PASS_OFFLINE_VERIFIED")
            self.assertFalse(offline["engineering_verified"])
            calls["review"][1][1]["delivery_token"] = rid
            with self.assertRaisesRegex(Exception, "wrong engineering tool evidence"):
                audit()
            calls["review"][1][1]["delivery_token"] = prompts[1][1]
        with patch.object(p4_live, "_ag_final_text", return_value=review.replace("approved", "blocked")):
            with self.assertRaisesRegex(RuntimeError, "engineering result mismatch"):
                audit()
        module.write_text(source + "\n")
        with self.assertRaisesRegex(Exception, "invalid sm_artifacts"):
            audit_run(d, skip_native_rpc=True)

    def test_w2b_delegation_rejects_invalid_scope_and_payload(self):
        with self.assertRaisesRegex(RuntimeError, "delegation budget"):
            prepare_run("test", runs_dir=self.runs_dir, profile=p4_live.DELEGATION, config_fn=lambda: self.cfg)
        for bad in [
            '{"delegate_task":"verify","target":"codex","values":[-1,0,1,1]}',
            '{"delegate_task":"verify","target":"antigravity","values":[-1,0,1,true]}',
            '{"delegate_task":"verify","target":"antigravity","values":[-1,0,1,2]}',
            '{"delegate_task":"verify","target":"antigravity","values":[-1,0,1,1],"tools":["write"]}',
            '{"delegate_task":"verify","target":"codex","target":"antigravity","values":[-1,0,1,1]}',
        ]:
            with self.subTest(bad=bad), self.assertRaises(RuntimeError):
                p4_live._delegation_output("design", bad)

    def test_w2b_delegation_stdio_and_audit(self):
        import sqlite3
        import asyncio
        import hashlib
        try:
            import mcp
        except ImportError:
            self.skipTest("project MCP environment required")
        d, approval, _ = prepare_run("检查整数规范化", runs_dir=self.runs_dir, profile=p4_live.DELEGATION,
                                     max_turns=4, max_peer_messages=0, parallel=1, config_fn=lambda: self.cfg)
        proposal = '{"delegate_task":"verify","target":"antigravity","values":[3,-1,0,3]}'
        final = {"type": "agentMessage", "text": proposal}
        prompts = []
        with patch.object(p4_live, "_read_delegation_turn", return_value={"status": "completed", "items": [final]}), \
             patch.object(p4_live, "_ag_delegation_reply", return_value=[-1, 0, 3]):
            res = run_p4_session(d, approval, approve_channel_tools=True, max_seconds=30, task_seconds=12,
                                 lease_seconds=20, channel_home=self.channel_home, configured_fn=lambda: self.cfg,
                                 native_factory=self._surrogate_factory(captured_prompts=prompts))
        self.assertEqual(res["state"], "completed")
        self.assertEqual([s.harness for s, _, _ in prompts], ["codex", "antigravity"])
        self.assertEqual(res["budget_usage"]["delegates_used"], 1)
        self.assertEqual(res["budget_usage"]["turns_used"], 4)
        self.assertFalse(audit_run(d, skip_native_rpc=True)["delegation_verified"])
        with closing(sqlite3.connect(d / "runtime.sqlite")) as c:
            c.row_factory = sqlite3.Row
            msgs = {r["message_id"]: dict(r) for r in c.execute("SELECT * FROM messages")}
            turn_id = c.execute("SELECT native_turn_id FROM dispatch_attempts WHERE harness='codex'").fetchone()[0]
        self.assertTrue(msgs["verify__a1"]["body"].endswith("[3,-1,0,3]"))
        def call(mid, rid):
            return ("get_message", dict(message_id=mid, delivery_token=rid, page=0),
                    {k: msgs[mid][k] for k in ("message_id", "sender", "recipient", "body")})
        session, rid, prompt = prompts[0]
        name, args, result = call("design__a1", rid)
        turn = dict(id=turn_id, status="completed", items=[
            {"type": "userMessage", "content": [{"text": prompt}]},
            dict(type="mcpToolCall", server="mh_team", tool=name, arguments=args, status="completed",
                 result={"structuredContent": result}), final])
        def audit():
            return audit_run(d, codex_thread_reader=lambda _: dict(id=session.native_id, ephemeral=False, turns=[turn]),
                             ag_calls_reader=lambda _d, _s, r, *_: [call("verify__a1", r)],
                             ag_window_reader=lambda *_: None)
        with patch.object(p4_live, "_ag_delegation_reply", return_value=[-1, 0, 3]):
            self.assertEqual(audit()["audit"], "PASS_OFFLINE_VERIFIED")
            final["text"] = proposal.replace("3,-1", "-1,3")
            with self.assertRaisesRegex(RuntimeError, "delegation input or result mismatch"):
                audit()
            final["text"] = proposal
        with patch.object(p4_live, "_ag_delegation_reply", return_value=[0, 3]):
            with self.assertRaisesRegex(RuntimeError, "delegation input or result mismatch"):
                audit()
        with closing(sqlite3.connect(d / "runtime.sqlite")) as c:
            c.execute("UPDATE tw_delegations SET parent_epoch=parent_epoch+1")
            c.commit()
        with self.assertRaisesRegex(RuntimeError, "invalid delegation scope or binding"):
            audit_run(d, skip_native_rpc=True)

    def test_w2b_invalid_native_proposal_does_not_reserve_child(self):
        import sqlite3
        import asyncio
        import hashlib
        try:
            import mcp
        except ImportError:
            self.skipTest("project MCP environment required")
        d, approval, _ = prepare_run("拒绝错误目标", runs_dir=self.runs_dir, profile=p4_live.DELEGATION,
                                     max_turns=4, max_peer_messages=0, parallel=1, config_fn=lambda: self.cfg)
        turn = {"status": "completed", "items": [{"type": "agentMessage",
                "text": '{"delegate_task":"verify","target":"codex","values":[1,0,-2,1]}'}]}
        with patch.object(p4_live, "_read_delegation_turn", return_value=turn):
            with self.assertRaisesRegex(RuntimeError, "unexpected delegation proposal"):
                run_p4_session(d, approval, approve_channel_tools=True, max_seconds=30, task_seconds=12,
                               lease_seconds=20, channel_home=self.channel_home, configured_fn=lambda: self.cfg,
                               native_factory=self._surrogate_factory())
        self.assertFalse((self.channel_home / "active.json").exists())
        self.assertTrue((d / "spent.json").is_file())
        with closing(sqlite3.connect(d / "runtime.sqlite")) as c:
            self.assertEqual(c.execute("SELECT turns_used,delegates_used FROM p4_budget_usage").fetchone(), (3, 0))
            self.assertEqual(c.execute("SELECT count(*) FROM tw_delegations").fetchone()[0], 0)
            for table in ("coord_tasks", "tw_assignments", "dispatch_attempts", "messages"):
                self.assertEqual(c.execute(f"SELECT count(*) FROM {table}").fetchone()[0], 1)

    def test_w2a_ctrl_token_copy_instructions(self):
        from multi_harness.message_store import Message

        rid = uuid.uuid4().hex
        for role in ("antigravity-lead", "codex-support"):
            msg = Message(1, "task_1__a1", "Multi-Harness", "host", role.split("-")[0], "read", "pending", None, None)
            original = p4_live.p4_mailbox_instruction(role)
            self.assertEqual(p4_live._control_instruction("default", role), original)
            for profile in ("control_rebalance", "control_stop"):
                instruction = p4_live._control_instruction(profile, role)
                self.assertIn("send_message(recipient, message_id, body, delivery_token)", instruction)
                self.assertNotIn("fresh_ascii_message_id", instruction)
                self.assertIn("new unique ASCII value for message_id", instruction)
                self.assertIn("For get_message, copy message_id and delivery_token exactly", instruction)
                self.assertEqual("32 hexadecimal characters" in instruction, role == "antigravity-lead")
                self.assertIn("do not retry", instruction)
                prompt = notification(msg, rid, mailbox_instruction=instruction)
                self.assertEqual(json.loads(prompt.splitlines()[-1])["delivery_token"], rid)

    def test_w2a_ctrl_rebalance_pause_resume_and_turn_budget_rejection(self):
        import sqlite3
        from multi_harness.native_audit import ag_tool_pairs, codex_calls
        from multi_harness.scheduling.p4_channel import tool_get_message, tool_send_message

        run_dir, approval, proposal = prepare_run(
            "W2a-ctrl-1：验证运行中主副手切换、暂停恢复与超轮次拒绝",
            runs_dir=self.runs_dir,
            max_turns=4,
            max_peer_messages=1,
            max_delegates=0,
            max_seconds=300,
            parallel=1,
            profile="control_rebalance",
            config_fn=lambda: self.cfg,
        )
        self.assertEqual(proposal["profile"], "control_rebalance")

        # Wrap surrogate factory: during task_1 in-flight, rebalance lead->codex & write pause;
        # during task_2 on codex, attempt real tool_send_message which hits turn budget exhausted.
        def _ctrl_rebalance_factory(rdir: Path, start: dict):
            base = self._surrogate_factory()(rdir, start)
            registry, guards, profiles, base_prep, instructions, host_session, sessions = base
            req_doc = json.loads((rdir / "request.json").read_text())
            plan = build_goal_plan(req_doc, deadline_ns=int(start["end_ns"]))
            plan_app = goal_fingerprint(plan)

            def prep_factory(worker: str, guard: SessionGuard, t_row: dict):
                tid = t_row["task_id"]

                def _prepare(lease):
                    with closing(Coordination(rdir / "runtime.sqlite")) as c:
                        msg = c.store.get(Principal(start["project"], worker), lease.task)
                    exact_input = notification(msg, lease.request_id, mailbox_instruction=instructions[worker])
                    dispatched_ns = time.time_ns()
                    (rdir / f"{lease.request_id}.json").write_text(
                        json.dumps({"request": lease.request_id, "prompt": exact_input, "time": dispatched_ns, "offset": 0, "anchor": "0" * 64}),
                        encoding="utf-8",
                    )
                    (rdir / f"dispatch-{lease.request_id}.json").write_text(
                        json.dumps({"worker": worker, "request_id": lease.request_id, "instruction": instructions[worker], "exact_input": exact_input, "dispatched_at_ns": dispatched_ns}),
                        encoding="utf-8",
                    )

                    def _observe(l, receipt):
                        with closing(
                            TeamOrchestrator.restore(
                                rdir / "runtime.sqlite",
                                project=start["project"],
                                approval=plan_app,
                                registry=registry,
                                observe_profile=lambda _a, s: profiles[s],
                            )
                        ) as o:
                            grant = json.loads((self.channel_home / "active.json").read_text())
                            if tid == "task_1":
                                before_usage = o.budget_usage()
                                self.assertEqual(len(l.request_id), 32)
                                missing_29th = l.request_id[:28] + l.request_id[29:]
                                with self.assertRaisesRegex(PermissionError, "unknown delivery_token"):
                                    tool_get_message(worker, l.task, missing_29th, grant=grant, configured_fn=lambda: self.cfg)
                                self.assertEqual(o.budget_usage(), before_usage)
                                self.assertIsNone(o.coord.db.execute("SELECT 1 FROM coord_mailbox_events").fetchone())
                                self.assertFalse(p4_live._task_communication_satisfied(o, tid, t_row))
                            tool_get_message(worker, l.task, l.request_id, grant=grant, configured_fn=lambda: self.cfg)
                            self.assertTrue(p4_live._task_communication_satisfied(o, tid, t_row))
                            if tid == "task_1":
                                time.sleep(0.02)
                                o.resources.set_lead_support(
                                    start["project"],
                                    lead_workers=["codex"],
                                    support_workers=["antigravity"],
                                    operator="operator",
                                    note="in-flight rebalance",
                                )
                                apply_control_action(rdir, "pause", actor="operator", reason="pause after task_1", channel_home=self.channel_home)
                            elif tid == "task_2":
                                before_usage = o.budget_usage()
                                with self.assertRaisesRegex(PermissionError, "turn budget exhausted"):
                                    tool_send_message(
                                        worker,
                                        "antigravity",
                                        "over_turn_msg",
                                        "should fail",
                                        l.request_id,
                                        grant=grant,
                                        configured_fn=lambda: self.cfg,
                                    )
                                self.assertEqual(o.budget_usage(), before_usage)
                        (rdir / f"terminal-{l.request_id}.json").write_text(
                            json.dumps({"worker": worker, "request_id": l.request_id, "terminal_at_ns": time.time_ns()}),
                            encoding="utf-8",
                        )
                        return TerminalEvidence(guard.session, l.request_id, receipt.native_turn_id, "completed", "surrogate")

                    return _observe

                return _prepare

            return registry, guards, profiles, prep_factory, instructions, host_session, sessions

        res1 = run_p4_session(
            run_dir,
            approval,
            approve_channel_tools=True,
            max_seconds=20,
            task_seconds=10,
            lease_seconds=20,
            channel_home=self.channel_home,
            configured_fn=lambda: self.cfg,
            loader_check_fn=lambda: True,
            native_factory=_ctrl_rebalance_factory,
        )
        self.assertEqual(res1["state"], "paused")
        self.assertTrue((run_dir / "paused.json").is_file())
        self.assertTrue((run_dir / "paused-grant.json").is_file())
        self.assertFalse((self.channel_home / "active.json").exists())

        apply_control_action(run_dir, "resume", actor="operator", reason="resume for task_2", channel_home=self.channel_home)
        res2 = run_p4_session(
            run_dir,
            approval,
            approve_channel_tools=True,
            max_seconds=20,
            task_seconds=10,
            lease_seconds=20,
            channel_home=self.channel_home,
            configured_fn=lambda: self.cfg,
            loader_check_fn=lambda: True,
            native_factory=_ctrl_rebalance_factory,
        )
        self.assertEqual(res2["state"], "budget_exhausted")
        self.assertEqual(res2["budget_usage"]["turns_used"], 4)
        self.assertEqual(res2["budget_usage"]["peer_messages_used"], 0)
        self.assertTrue((run_dir / "spent.json").is_file())

        with closing(sqlite3.connect(str(run_dir / "runtime.sqlite"))) as conn:
            conn.row_factory = sqlite3.Row
            cts = [dict(r) for r in conn.execute("SELECT * FROM coord_tasks ORDER BY rowid")]
            msgs = {r["message_id"]: dict(r) for r in conn.execute("SELECT * FROM messages")}
            atts = {r["request_id"]: dict(r) for r in conn.execute("SELECT * FROM dispatch_attempts")}

        codex_acc = json.loads((run_dir / "accepted-codex.json").read_text())["session"]
        codex_ct = next(c for c in cts if c["worker"] == "codex")
        codex_rid = codex_ct["request_id"]
        codex_msg = msgs[codex_ct["message_id"]]
        codex_d = json.loads((run_dir / f"dispatch-{codex_rid}.json").read_text())
        codex_turn = {
            "id": atts[codex_rid]["native_turn_id"],
            "status": "completed",
            "items": [
                {"type": "userMessage", "content": [{"type": "text", "text": codex_d["exact_input"]}]},
                {
                    "type": "mcpToolCall",
                    "server": "mh_team",
                    "tool": "get_message",
                    "status": "completed",
                    "arguments": {"message_id": codex_ct["message_id"], "delivery_token": codex_rid, "page": 0},
                    "result": {"structuredContent": {"message_id": codex_ct["message_id"], "sender": codex_msg["sender"], "recipient": codex_msg["recipient"], "body": codex_msg["body"]}},
                },
                {"type": "mcpToolCall", "server": "mh_team", "tool": "list_workers", "status": "completed", "arguments": {"delivery_token": codex_rid}, "result": {"structuredContent": {"result": ["antigravity"]}}},
                {
                    "type": "mcpToolCall",
                    "server": "mh_team",
                    "tool": "send_message",
                    "status": "failed",
                    "arguments": {"recipient": "antigravity", "message_id": "over_turn_msg", "body": "probe", "delivery_token": codex_rid},
                    "result": {"isError": True, "content": [{"type": "text", "text": "Error executing tool send_message: turn budget exhausted"}]},
                },
                {"type": "agentMessage", "text": "已读取任务，send_message 被 turn budget exhausted 拒绝，未重试。"},
            ],
        }
        # Verify codex_calls rejects when allowed_send_errors is empty, and accepts when allowed.
        with self.assertRaisesRegex(RuntimeError, "unverified Codex call"):
            codex_calls(codex_turn, codex_d["exact_input"], server="mh_team")
        self.assertEqual(
            codex_calls(codex_turn, codex_d["exact_input"], server="mh_team", allowed_send_errors=("turn budget exhausted",))[-1][2],
            {"rejected": True, "error": "turn budget exhausted"},
        )

        def _ag_reader(rdir: Path, _sess, rid: str, expected_input: str, _term: dict):
            ct = next(c for c in cts if c["request_id"] == rid)
            m = msgs[ct["message_id"]]
            return [("get_message", {"message_id": ct["message_id"], "delivery_token": rid, "page": 0}, {"message_id": ct["message_id"], "sender": m["sender"], "recipient": m["recipient"], "body": m["body"]})]

        aud = audit_run(
            run_dir,
            skip_native_rpc=False,
            codex_thread_reader=lambda _nid: {"id": codex_acc["native_id"], "ephemeral": False, "turns": [codex_turn]},
            ag_calls_reader=_ag_reader,
            ag_window_reader=lambda *_: None,
        )
        self.assertEqual(aud["audit"], "PASS_OFFLINE_VERIFIED")
        self.assertTrue(aud["rebalance_verified"])
        self.assertTrue(aud["pause_resume_verified"])
        self.assertEqual(aud["budget_rejection_verified"], ["turn budget exhausted"])

        # Negative: removing rejected send_message from Codex turn must fail audit_run!
        codex_turn_no_reject = dict(codex_turn, items=[codex_turn["items"][0], codex_turn["items"][1], codex_turn["items"][4]])
        with self.assertRaisesRegex(RuntimeError, "missing turn budget exhausted"):
            audit_run(
                run_dir,
                skip_native_rpc=False,
                codex_thread_reader=lambda _nid: {"id": codex_acc["native_id"], "ephemeral": False, "turns": [codex_turn_no_reject]},
                ag_calls_reader=_ag_reader,
                ag_window_reader=lambda *_: None,
            )

    def test_w2a_ctrl_stop_from_paused_peer_budget_rejection_and_no_replay(self):
        import sqlite3
        from multi_harness.native_audit import ag_tool_pairs
        from multi_harness.scheduling.p4_channel import tool_send_message

        run_dir, approval, proposal = prepare_run(
            "W2a-ctrl-2：验证有效票据超消息拒绝、暂停中停止与禁重放",
            runs_dir=self.runs_dir,
            max_turns=4,
            max_peer_messages=0,
            max_delegates=0,
            max_seconds=300,
            parallel=1,
            profile="control_stop",
            config_fn=lambda: self.cfg,
        )
        self.assertEqual(proposal["profile"], "control_stop")

        def _ctrl_stop_factory(rdir: Path, start: dict):
            base = self._surrogate_factory()(rdir, start)
            registry, guards, profiles, _base_prep, instructions, host_session, sessions = base
            req_doc = json.loads((rdir / "request.json").read_text())
            plan = build_goal_plan(req_doc, deadline_ns=int(start["end_ns"]))
            plan_app = goal_fingerprint(plan)

            def prep_factory(worker: str, guard: SessionGuard, t_row: dict):
                def _prepare(lease):
                    with closing(Coordination(rdir / "runtime.sqlite")) as c:
                        msg = c.store.get(Principal(start["project"], worker), lease.task)
                    exact_input = notification(msg, lease.request_id, mailbox_instruction=instructions[worker])
                    dispatched_ns = time.time_ns()
                    (rdir / f"{lease.request_id}.json").write_text(
                        json.dumps({"request": lease.request_id, "prompt": exact_input, "time": dispatched_ns, "offset": 0, "anchor": "0" * 64}),
                        encoding="utf-8",
                    )
                    (rdir / f"dispatch-{lease.request_id}.json").write_text(
                        json.dumps({"worker": worker, "request_id": lease.request_id, "instruction": instructions[worker], "exact_input": exact_input, "dispatched_at_ns": dispatched_ns}),
                        encoding="utf-8",
                    )

                    def _observe(l, receipt):
                        with closing(
                            TeamOrchestrator.restore(
                                rdir / "runtime.sqlite",
                                project=start["project"],
                                approval=plan_app,
                                registry=registry,
                                observe_profile=lambda _a, s: profiles[s],
                            )
                        ) as o:
                            o.coord.read_from_active(Principal(start["project"], worker), guard.session, l.request_id, l.task)
                            grant = json.loads((self.channel_home / "active.json").read_text())
                            before_usage = o.budget_usage()
                            with self.assertRaisesRegex(PermissionError, "peer message budget exhausted"):
                                tool_send_message(
                                    worker,
                                    "codex",
                                    "over_peer_msg",
                                    "should fail",
                                    l.request_id,
                                    grant=grant,
                                    configured_fn=lambda: self.cfg,
                                )
                            self.assertEqual(o.budget_usage(), before_usage)
                            apply_control_action(rdir, "pause", actor="operator", reason="pause before stop", channel_home=self.channel_home)
                        (rdir / f"terminal-{l.request_id}.json").write_text(
                            json.dumps({"worker": worker, "request_id": l.request_id, "terminal_at_ns": time.time_ns()}),
                            encoding="utf-8",
                        )
                        return TerminalEvidence(guard.session, l.request_id, receipt.native_turn_id, "completed", "surrogate")

                    return _observe

                return _prepare

            return registry, guards, profiles, prep_factory, instructions, host_session, sessions

        res1 = run_p4_session(
            run_dir,
            approval,
            approve_channel_tools=True,
            max_seconds=20,
            task_seconds=10,
            lease_seconds=20,
            channel_home=self.channel_home,
            configured_fn=lambda: self.cfg,
            loader_check_fn=lambda: True,
            native_factory=_ctrl_stop_factory,
        )
        self.assertEqual(res1["state"], "paused")
        stop_res = apply_control_action(run_dir, "stop", actor="operator", reason="stop from paused", channel_home=self.channel_home)
        self.assertTrue(stop_res["finalized"])
        self.assertTrue((run_dir / "spent.json").is_file())
        self.assertFalse((run_dir / "paused.json").exists())
        self.assertFalse((self.channel_home / "active.json").exists())

        apply_control_action(run_dir, "resume", actor="operator", reason="replay attempt", channel_home=self.channel_home)
        with self.assertRaisesRegex(RuntimeError, "already finalized"):
            run_p4_session(
                run_dir,
                approval,
                approve_channel_tools=True,
                max_seconds=10,
                channel_home=self.channel_home,
                configured_fn=lambda: self.cfg,
                loader_check_fn=lambda: True,
                native_factory=_ctrl_stop_factory,
            )

        with closing(sqlite3.connect(str(run_dir / "runtime.sqlite"))) as conn:
            conn.row_factory = sqlite3.Row
            cts = [dict(r) for r in conn.execute("SELECT * FROM coord_tasks ORDER BY rowid")]
            msgs = {r["message_id"]: dict(r) for r in conn.execute("SELECT * FROM messages")}

        ag_ct = cts[0]
        ag_rid = ag_ct["request_id"]
        ag_msg = msgs[ag_ct["message_id"]]
        ag_records = [
            {
                "type": "PLANNER_RESPONSE",
                "status": "DONE",
                "tool_calls": [
                    {"name": "mcp_mh_team_get_message", "args": {"message_id": json.dumps(ag_ct["message_id"]), "delivery_token": json.dumps(ag_rid), "page": "0"}},
                ],
            },
            {
                "type": "GENERIC",
                "status": "DONE",
                "content": "h1\nh2\n" + json.dumps({"message_id": ag_ct["message_id"], "sender": ag_msg["sender"], "recipient": ag_msg["recipient"], "body": ag_msg["body"]}),
            },
            {
                "type": "PLANNER_RESPONSE",
                "status": "DONE",
                "tool_calls": [
                    {"name": "mcp_mh_team_list_workers", "args": {"delivery_token": json.dumps(ag_rid)}},
                ],
            },
            {"type": "GENERIC", "status": "DONE", "content": "h1\nh2\ncodex"},
            {
                "type": "PLANNER_RESPONSE",
                "status": "DONE",
                "tool_calls": [
                    {"name": "mcp_mh_team_send_message", "args": {"recipient": json.dumps("codex"), "message_id": json.dumps("over_peer_msg"), "body": json.dumps("probe"), "delivery_token": json.dumps(ag_rid)}},
                ],
            },
            {
                "type": "GENERIC",
                "status": "ERROR",
                "content": "h1\nh2\nEncountered error in step execution: Error executing tool send_message: peer message budget exhausted",
            },
        ]
        with self.assertRaisesRegex(RuntimeError, "unexpected AG tool failure"):
            ag_tool_pairs(ag_records, "mh_team")
        parsed_ag = ag_tool_pairs(ag_records, "mh_team", allowed_send_errors=("peer message budget exhausted",))
        self.assertEqual(parsed_ag[-1][2], {"rejected": True, "error": "peer message budget exhausted"})

        codex_acc = json.loads((run_dir / "accepted-codex.json").read_text())["session"]
        aud = audit_run(
            run_dir,
            skip_native_rpc=False,
            codex_thread_reader=lambda _nid: {"id": codex_acc["native_id"], "ephemeral": False, "turns": [{"id": "init-turn", "status": "completed", "items": []}]},
            ag_calls_reader=lambda *_a: parsed_ag,
            ag_window_reader=lambda *_: None,
        )
        self.assertEqual(aud["audit"], "PASS_OFFLINE_VERIFIED")
        self.assertTrue(aud["stop_from_paused_verified"])
        self.assertEqual(aud["budget_rejection_verified"], ["peer message budget exhausted"])

        # Negative: extra unauthorized Codex business turn must be rejected!
        with self.assertRaisesRegex(RuntimeError, "unexpected codex business turn"):
            audit_run(
                run_dir,
                skip_native_rpc=False,
                codex_thread_reader=lambda _nid: {"id": codex_acc["native_id"], "ephemeral": False, "turns": [{"id": "init"}, {"id": "extra-turn"}]},
                ag_calls_reader=lambda *_a: parsed_ag,
                ag_window_reader=lambda *_: None,
            )

    def test_w2c1_a07_handoff_stale_epoch_rejection_and_audit(self):
        import sqlite3

        d, approval, proposal = prepare_run(
            "W2C-1：验证安全换岗与旧代次拒派零副作用",
            runs_dir=self.runs_dir,
            max_turns=4,
            max_peer_messages=0,
            max_delegates=0,
            parallel=1,
            profile=p4_live.HANDOFF_EPOCH,
            config_fn=lambda: self.cfg,
        )
        self.assertEqual(proposal["profile"], p4_live.HANDOFF_EPOCH)
        prompts = []
        res = run_p4_session(
            d,
            approval,
            approve_channel_tools=True,
            max_seconds=20,
            task_seconds=10,
            lease_seconds=20,
            channel_home=self.channel_home,
            configured_fn=lambda: self.cfg,
            loader_check_fn=lambda: True,
            native_factory=self._surrogate_factory(captured_prompts=prompts),
        )
        self.assertEqual(res["state"], "completed")
        self.assertEqual(res["budget_usage"]["turns_used"], 4)
        self.assertEqual([s.harness for s, _, _ in prompts], ["antigravity", "codex"])
        proof = json.loads((d / "a07-stale-epoch-proof.json").read_text())
        self.assertTrue(proof["inflight_handoff_rejected"]["blocked"])
        self.assertEqual(len(proof["stale_epoch_rejections"]), 4)
        self.assertTrue(all(x["delta_zero"] and x["blocked"] and x["native_dispatch_records_added"] == 0 for x in proof["stale_epoch_rejections"]))

        with closing(sqlite3.connect(str(d / "runtime.sqlite"))) as conn:
            conn.row_factory = sqlite3.Row
            cts = [dict(r) for r in conn.execute("SELECT * FROM coord_tasks ORDER BY rowid")]
            msgs = {r["message_id"]: dict(r) for r in conn.execute("SELECT * FROM messages")}
            atts = {r["request_id"]: dict(r) for r in conn.execute("SELECT * FROM dispatch_attempts")}
        codex_acc = json.loads((d / "accepted-codex.json").read_text())["session"]
        c_ct = next(c for c in cts if c["worker"] == "codex")
        c_msg = msgs[c_ct["message_id"]]
        c_d = json.loads((d / f"dispatch-{c_ct['request_id']}.json").read_text())
        c_turn = {
            "id": atts[c_ct["request_id"]]["native_turn_id"],
            "status": "completed",
            "items": [
                {"type": "userMessage", "content": [{"type": "text", "text": c_d["instruction"]}]},
                {
                    "type": "mcpToolCall",
                    "server": "mh_team",
                    "tool": "get_message",
                    "status": "completed",
                    "arguments": {"message_id": c_ct["message_id"], "delivery_token": c_ct["request_id"], "page": 0},
                    "result": {"structuredContent": {"message_id": c_ct["message_id"], "sender": c_msg["sender"], "recipient": c_msg["recipient"], "body": c_msg["body"]}},
                },
                {"type": "agentMessage", "text": "epoch 2 已读取并确认。"},
            ],
        }
        # Fix expected_input in c_turn userMessage to match exact notification.
        from multi_harness.dispatch import notification
        from multi_harness.message_store import Message
        c_msg_obj = Message(**{k: c_msg[k] for k in Message.__dataclass_fields__})
        c_turn["items"][0]["content"][0]["text"] = notification(c_msg_obj, c_ct["request_id"], mailbox_instruction=c_d["instruction"])

        def _ag_reader(_d, _s, rid, _exp, _term):
            ct = next(c for c in cts if c["request_id"] == rid)
            m = msgs[ct["message_id"]]
            return [("get_message", {"message_id": ct["message_id"], "delivery_token": rid, "page": 0}, {"message_id": ct["message_id"], "sender": m["sender"], "recipient": m["recipient"], "body": m["body"]})]

        aud = audit_run(
            d,
            skip_native_rpc=False,
            codex_thread_reader=lambda _nid: {"id": codex_acc["native_id"], "ephemeral": False, "turns": [c_turn]},
            ag_calls_reader=_ag_reader,
            ag_window_reader=lambda *_: None,
        )
        self.assertEqual(aud["audit"], "PASS_OFFLINE_VERIFIED")
        self.assertTrue(aud["handoff_stale_epoch_verified"])

        # Negative: removing stale_get_message from proof must fail audit.
        bad_proof = dict(proof, stale_epoch_rejections=proof["stale_epoch_rejections"][:3])
        (d / "a07-stale-epoch-proof.json").write_text(json.dumps(bad_proof))
        with self.assertRaisesRegex(RuntimeError, "invalid stale epoch rejection proof"):
            audit_run(d, skip_native_rpc=True)
        # Codex 2026-12-16 #1: removing before/after from stale_epoch_rejections must fail audit!
        stripped_proof = json.loads(json.dumps(proof))
        for item in stripped_proof["stale_epoch_rejections"]:
            item.pop("before", None)
            item.pop("after", None)
        (d / "a07-stale-epoch-proof.json").write_text(json.dumps(stripped_proof))
        with self.assertRaisesRegex(RuntimeError, "invalid .*before keys"):
            audit_run(d, skip_native_rpc=True)
        # Codex R2 #1: negative counts.messages=-1 in all stale snapshots must fail audit!
        neg_cnt_proof = json.loads(json.dumps(proof))
        for item in neg_cnt_proof["stale_epoch_rejections"]:
            item["before"]["counts"]["messages"] = -1
            item["after"]["counts"]["messages"] = -1
        (d / "a07-stale-epoch-proof.json").write_text(json.dumps(neg_cnt_proof))
        with self.assertRaisesRegex(RuntimeError, "invalid .*before counts"):
            audit_run(d, skip_native_rpc=True)
        # Codex W2C-POSTFIX-R2: stale_dispatch_prepare must match independent in-flight SQLite token digest!
        import hashlib
        inf_tok = proof["inflight_handoff_rejected"]["before"]["active_leases"][0]["token"]
        bad_tok_proof = json.loads(json.dumps(proof))
        for item in bad_tok_proof["stale_epoch_rejections"]:
            if item["kind"] == "stale_dispatch_prepare":
                self.assertEqual(item["lease_source"], "issued_wave1_lease")
                self.assertEqual(
                    item["lease_token_sha256"],
                    hashlib.sha256(inf_tok.encode("utf-8")).hexdigest(),
                )
                item["lease_token_sha256"] = hashlib.sha256(b"not-the-issued-lease").hexdigest()
        (d / "a07-stale-epoch-proof.json").write_text(json.dumps(bad_tok_proof))
        with self.assertRaisesRegex(RuntimeError, "stale_dispatch_prepare missing real issued wave-1 lease provenance"):
            audit_run(d, skip_native_rpc=True)
        # P5-CS-FIX1-1216 #1: stale_epoch_rejections error='database is locked' must fail audit!
        db_locked_proof = json.loads(json.dumps(proof))
        db_locked_proof["stale_epoch_rejections"][0]["error"] = "database is locked"
        (d / "a07-stale-epoch-proof.json").write_text(json.dumps(db_locked_proof))
        with self.assertRaisesRegex(RuntimeError, "invalid stale epoch rejection proof"):
            audit_run(d, skip_native_rpc=True)
        # P5-CS-FIX1-1216 #2: inflight_handoff_rejected after.counts.dispatch_attempts + 1 must fail audit!
        bad_inf_cnt = json.loads(json.dumps(proof))
        bad_inf_cnt["inflight_handoff_rejected"]["after"]["counts"]["dispatch_attempts"] += 1
        (d / "a07-stale-epoch-proof.json").write_text(json.dumps(bad_inf_cnt))
        with self.assertRaisesRegex(RuntimeError, "invalid inflight handoff lease/budget snapshot"):
            audit_run(d, skip_native_rpc=True)
        (d / "a07-stale-epoch-proof.json").write_text(json.dumps(proof))

        # Codex Blocker #1 negatives: tampering started.approval or closed.budget_usage on non-delegation profile must fail!
        orig_started = json.loads((d / "started.json").read_text())
        orig_closed = json.loads((d / "closed.json").read_text())
        (d / "started.json").write_text(json.dumps(dict(orig_started, approval="0" * 64)))
        with self.assertRaisesRegex(RuntimeError, "approval or source/config/plan mismatch"):
            audit_run(d, skip_native_rpc=True)
        (d / "started.json").write_text(json.dumps(orig_started))
        (d / "closed.json").write_text(json.dumps(dict(orig_closed, budget_usage={})))
        with self.assertRaisesRegex(RuntimeError, "closed.budget_usage missing or inconsistent"):
            audit_run(d, skip_native_rpc=True)
        # Codex Blocker #1: forging stopped_from="paused" on non-control_stop profile must still fail!
        (d / "closed.json").write_text(json.dumps(dict(orig_closed, stopped_from="paused", budget_usage={})))
        with self.assertRaisesRegex(RuntimeError, "closed.budget_usage missing or inconsistent"):
            audit_run(d, skip_native_rpc=True)
        # Missing total_turns_dispatched on W2C profile must fail!
        no_tot = dict(orig_closed)
        no_tot.pop("total_turns_dispatched", None)
        (d / "closed.json").write_text(json.dumps(no_tot))
        with self.assertRaisesRegex(RuntimeError, "closed.total_turns_dispatched missing or mismatch"):
            audit_run(d, skip_native_rpc=True)

    def test_w2c1_a07_stale_probe_rejects_non_permission_error(self):
        import sqlite3

        d, approval, _ = prepare_run(
            "W2C-1：旧任命探针拒绝非权限异常",
            runs_dir=self.runs_dir,
            max_turns=4,
            max_peer_messages=0,
            max_delegates=0,
            parallel=1,
            profile=p4_live.HANDOFF_EPOCH,
            config_fn=lambda: self.cfg,
        )
        with patch.object(p4_live, "tool_get_message", side_effect=sqlite3.OperationalError("database is locked")):
            with self.assertRaisesRegex(sqlite3.OperationalError, "database is locked"):
                run_p4_session(
                    d,
                    approval,
                    approve_channel_tools=True,
                    max_seconds=20,
                    task_seconds=10,
                    lease_seconds=20,
                    channel_home=self.channel_home,
                    configured_fn=lambda: self.cfg,
                    loader_check_fn=lambda: True,
                    native_factory=self._surrogate_factory(),
                )

    def test_w2c2_live_bindings_fallback_and_non_eng_scopes(self):
        from unittest import mock

        start_base = {
            "end_ns": time.time_ns() + 60 * 10**9,
            "files": {"permission_boundary.py": "rev-perm-1"},
        }
        codex_sess = p4_live.SessionRef("codex", "local", p4_live.PROJECT, "codex-native-1")
        ag_sess = p4_live.SessionRef("antigravity", "local", p4_live.PROJECT, "ag-native-1")
        fake_guard = mock.MagicMock()

        def _fake_rpc(method, params):
            if method == "thread/resume":
                return {"thread": {"id": codex_sess.native_id}}
            return {}

        fake_ag_adapter = mock.MagicMock()
        fake_ag_adapter.read_page.return_value = (0, [])

        for prof, exp_paths, exp_codex_write in (
            (p4_live.eng.FALLBACK_PROFILE, [p4_live.eng.MODULE], True),
            (p4_live.HANDOFF_EPOCH, [], False),
        ):
            start = dict(start_base, profile=prof)
            captured = {}

            def _capture_obs(adapter, session, **kwargs):
                if "codex_config" in kwargs:
                    captured["codex"] = kwargs["codex_config"]
                if "ag_config" in kwargs:
                    captured["ag"] = kwargs["ag_config"]
                return mock.MagicMock()

            with mock.patch.object(p4_live, "read", side_effect=[
                {"root": str(p4_live.ROOT), "project_id": "codex-proj-1"},
                {"turn": "turn-base-1"},
            ]), mock.patch.object(p4_live, "attach_codex", return_value=codex_sess), \
                mock.patch.object(p4_live.CodexAdapter, "status", return_value="idle"), \
                mock.patch.object(p4_live, "observe_native_permissions", side_effect=_capture_obs), \
                mock.patch.object(p4_live, "SessionGuard", return_value=fake_guard):
                p4_live.make_live_codex_bindings(self.runs_dir / f"c-{prof}", _fake_rpc, codex_sess, start)

            with mock.patch.object(p4_live, "ag_adapter", return_value=(fake_ag_adapter, "ag-proj-1")), \
                mock.patch.object(p4_live, "attach_antigravity", return_value=ag_sess), \
                mock.patch.object(p4_live, "observe_native_permissions", side_effect=_capture_obs), \
                mock.patch.object(p4_live, "SessionGuard", return_value=fake_guard):
                p4_live.make_live_ag_bindings(self.runs_dir / f"a-{prof}", ag_sess, start)

            self.assertEqual(captured["codex"]["allowed_rel_paths"], exp_paths)
            self.assertEqual(captured["codex"]["allow_write"], exp_codex_write)
            self.assertEqual(captured["ag"]["allowed_rel_paths"], exp_paths)
            self.assertIs(captured["ag"]["allow_write"], False)

    def test_w2c2_a08_engineering_fallback_substitution_and_audit(self):
        import asyncio
        import hashlib
        try:
            import mcp
        except ImportError:
            self.skipTest("project MCP environment required")
        d, approval, proposal = prepare_run(
            "W2C-2：局部不可行主方案替代为合规实现",
            runs_dir=self.runs_dir,
            max_turns=6,
            max_peer_messages=0,
            max_delegates=1,
            parallel=1,
            profile=p4_live.eng.FALLBACK_PROFILE,
            config_fn=lambda: self.cfg,
        )
        self.assertEqual(proposal["profile"], p4_live.eng.FALLBACK_PROFILE)
        source = "def normalize(values):\n    return sorted(set(values))\n"
        sha = hashlib.sha256(source.encode()).hexdigest()
        prompts = []
        calls = {"build__a1": [], "build__a2": [], "review__a1": [], "consume__a1": []}
        primary_reply = json.dumps({"approach": "primary", "feasible": False, "reason": "OrderedDict and import forbidden"})
        review = json.dumps({"version": 1, "sha256": sha, "verdict": "approved", "summary": "sorted(set(values)) verified"})
        consume = json.dumps({"version": 1, "sha256": sha, "result": [-3, 1, 2, 9]})

        def call(worker, name, args):
            return asyncio.run(_call_stdio_tool(worker, self.channel_home, name, args))

        def step(worker, tid, l, _rec):
            rid = l.request_id
            msg_id = l.task
            if msg_id == "build__a1":
                calls["build__a1"].append(("get_message", dict(message_id=msg_id, delivery_token=rid, page=0),
                                            call(worker, "get_message", dict(message_id=msg_id, delivery_token=rid, page=0))))
                # Primary approach cannot claim module.
                with self.assertRaisesRegex(Exception, "primary approach cannot claim module"):
                    call(worker, "claim_artifact", dict(delivery_token=rid))
                return
            if msg_id == "build__a2":
                c0 = call(worker, "get_message", dict(message_id=msg_id, delivery_token=rid, page=0))
                c1 = call(worker, "claim_artifact", dict(delivery_token=rid))
                c2 = call(worker, "write_artifact", dict(delivery_token=rid, expected_version=0, content=source))
                calls["build__a2"].extend([
                    ("get_message", dict(message_id=msg_id, delivery_token=rid, page=0), c0),
                    ("claim_artifact", dict(delivery_token=rid), c1),
                    ("write_artifact", dict(delivery_token=rid, expected_version=0, content=source), c2),
                ])
                return
            key = msg_id
            c0 = call(worker, "get_message", dict(message_id=msg_id, delivery_token=rid, page=0))
            c1 = call(worker, "read_artifact", dict(delivery_token=rid))
            calls[key].extend([
                ("get_message", dict(message_id=msg_id, delivery_token=rid, page=0), c0),
                ("read_artifact", dict(delivery_token=rid), c1),
            ])

        turn_map = {"build__a1": primary_reply, "build__a2": "done", "consume__a1": consume}

        def fake_codex_turn(_rpc, _sess, turn_id):
            idx = 0 if turn_id.endswith("-1") or len(prompts) == 1 else (1 if len(prompts) == 2 else 3)
            msg_key = ["build__a1", "build__a2", None, "consume__a1"][idx]
            return {"status": "completed", "items": [{"type": "agentMessage", "text": turn_map[msg_key]}]}

        with patch.object(p4_live, "_read_delegation_turn", side_effect=fake_codex_turn), \
             patch.object(p4_live, "_ag_final_text", return_value=review):
            res = run_p4_session(
                d,
                approval,
                approve_channel_tools=True,
                channel_home=self.channel_home,
                configured_fn=lambda: self.cfg,
                native_factory=self._surrogate_factory(captured_prompts=prompts, engineering_step=step),
            )
        self.assertEqual(res["state"], "completed")
        self.assertEqual(res["budget_usage"]["turns_used"], 6)
        self.assertEqual(res["budget_usage"]["substitutions_used"], 1)
        self.assertEqual(res["budget_usage"]["delegates_used"], 1)
        self.assertEqual((d / "workspace" / "normalize.py").read_text(), source)

        sur_aud = audit_run(d, skip_native_rpc=True)
        self.assertEqual(sur_aud["audit"], "PASS_SURROGATE")
        self.assertTrue(sur_aud["fallback_substitution_verified"])

        turns = []
        for idx, key, text in ((0, "build__a1", primary_reply), (1, "build__a2", "done"), (3, "consume__a1", consume)):
            session, _rid, prompt = prompts[idx]
            items = [{"type": "userMessage", "content": [{"text": prompt}]}]
            items.extend(
                dict(
                    type="mcpToolCall",
                    server="mh_team",
                    tool=name,
                    arguments=args,
                    status="completed",
                    result=({"structuredContent": res_obj} if name == "get_message" else {"structuredContent": None, "content": [{"type": "text", "text": json.dumps(res_obj)}]}),
                )
                for name, args, res_obj in calls[key]
            )
            items.append(dict(type="agentMessage", text=text))
            turns.append(dict(id=f"turn-{idx+1}", status="completed", items=items))

        with patch.object(p4_live, "_ag_final_text", return_value=review):
            offline = audit_run(
                d,
                codex_thread_reader=lambda _: dict(id=session.native_id, ephemeral=False, turns=turns),
                ag_calls_reader=lambda *_: calls["review__a1"],
                ag_window_reader=lambda *_: None,
            )
        self.assertEqual(offline["audit"], "PASS_OFFLINE_VERIFIED")
        self.assertTrue(offline["fallback_substitution_verified"])

        # Negative: tampering primary reply to feasible=True must fail audit.
        turns_bad = list(turns)
        turns_bad[0] = dict(turns[0], items=turns[0]["items"][:-1] + [dict(type="agentMessage", text='{"approach":"primary","feasible":true,"reason":"x"}')])
        with patch.object(p4_live, "_ag_final_text", return_value=review):
            with self.assertRaisesRegex(RuntimeError, "invalid primary infeasible reply"):
                audit_run(
                    d,
                    codex_thread_reader=lambda _: dict(id=session.native_id, ephemeral=False, turns=turns_bad),
                    ag_calls_reader=lambda *_: calls["review__a1"],
                    ag_window_reader=lambda *_: None,
                )
        # Codex 2026-12-16 #2: forging pre-run acceptance-events.jsonl (1, 2, 3 ns) without identity/version must fail!
        orig_acc_bytes = (d / "acceptance-events.jsonl").read_bytes()
        (d / "acceptance-events.jsonl").write_text(
            "\n".join(json.dumps({"task_id": tid, "at_ns": i}) for i, tid in enumerate(("build", "review", "consume"), 1)) + "\n"
        )
        with self.assertRaisesRegex(Exception, "invalid acceptance event identity or revision"):
            audit_run(d, skip_native_rpc=True)
        # Codex R2 #2: build.at_ns earlier than AG review terminal_at_ns must fail!
        acc_rows = [json.loads(l) for l in orig_acc_bytes.decode().splitlines() if l.strip()]
        review_rid = prompts[2][1]
        review_term_ns = json.loads((d / f"terminal-{review_rid}.json").read_text())["terminal_at_ns"]
        acc_rows[0]["at_ns"] = review_term_ns - 1
        (d / "acceptance-events.jsonl").write_text("\n".join(json.dumps(r) for r in acc_rows) + "\n")
        with self.assertRaisesRegex(Exception, "invalid acceptance timing order"):
            audit_run(d, skip_native_rpc=True)
        # P5-CS-FIX1-1216 #3: consume acceptance_event after closed.at (+1000s) must fail!
        closed_at_ns = json.loads((d / "closed.json").read_text())["at"]
        acc_rows_late = [json.loads(l) for l in orig_acc_bytes.decode().splitlines() if l.strip()]
        acc_rows_late[2]["at_ns"] = closed_at_ns + 1000 * 10**9
        (d / "acceptance-events.jsonl").write_text("\n".join(json.dumps(r) for r in acc_rows_late) + "\n")
        with self.assertRaisesRegex(Exception, "invalid acceptance timing order"):
            audit_run(d, skip_native_rpc=True)
        (d / "acceptance-events.jsonl").write_bytes(orig_acc_bytes)

    def test_w2c3_a09_separate_peer_delegate_and_concurrency_budget_rejections(self):
        import sqlite3
        from multi_harness.dispatch import notification
        from multi_harness.message_store import Message
        from multi_harness.native_audit import ag_tool_pairs
        from multi_harness.scheduling.p4_channel import tool_get_message, tool_send_message

        # 1. Peer message budget rejection (separate window; max_turns=4 isolates peer budget from turn budget)
        d1, app1, _ = prepare_run(
            "W2C-3a：超消息预算拒绝",
            runs_dir=self.runs_dir,
            max_turns=4,
            max_peer_messages=0,
            max_delegates=0,
            parallel=1,
            profile=p4_live.A09_PEER,
            config_fn=lambda: self.cfg,
        )

        def _peer_factory(rdir: Path, start: dict):
            base = self._surrogate_factory()(rdir, start)
            registry, guards, profiles, _bp, instructions, host_session, sessions = base
            req_doc = json.loads((rdir / "request.json").read_text())
            plan = build_goal_plan(req_doc, deadline_ns=int(start["end_ns"]))
            plan_app = goal_fingerprint(plan)

            def prep_factory(worker: str, guard: SessionGuard, t_row: dict):
                def _prep(lease):
                    with closing(Coordination(rdir / "runtime.sqlite")) as c:
                        msg = c.store.get(Principal(start["project"], worker), lease.task)
                    exact_input = notification(msg, lease.request_id, mailbox_instruction=instructions[worker])
                    dispatched_ns = time.time_ns()
                    (rdir / f"{lease.request_id}.json").write_text(json.dumps({"request": lease.request_id, "prompt": exact_input, "time": dispatched_ns, "offset": 0, "anchor": "0" * 64}))
                    (rdir / f"dispatch-{lease.request_id}.json").write_text(json.dumps({"worker": worker, "request_id": lease.request_id, "instruction": instructions[worker], "exact_input": exact_input, "dispatched_at_ns": dispatched_ns}))

                    def _obs(l, rec):
                        grant = json.loads((self.channel_home / "active.json").read_text())
                        tool_get_message(worker, l.task, l.request_id, grant=grant, configured_fn=lambda: self.cfg)
                        with self.assertRaisesRegex(PermissionError, "peer message budget exhausted"):
                            tool_send_message(worker, "codex", "over_peer", "probe", l.request_id, grant=grant, configured_fn=lambda: self.cfg)
                        (rdir / f"terminal-{l.request_id}.json").write_text(json.dumps({"worker": worker, "request_id": l.request_id, "terminal_at_ns": time.time_ns()}))
                        return TerminalEvidence(guard.session, l.request_id, rec.native_turn_id, "completed", "surrogate")

                    return _obs

                return _prep

            return registry, guards, profiles, prep_factory, instructions, host_session, sessions

        r1 = run_p4_session(d1, app1, approve_channel_tools=True, max_seconds=20, task_seconds=10, lease_seconds=20,
                            channel_home=self.channel_home, configured_fn=lambda: self.cfg, loader_check_fn=lambda: True,
                            native_factory=_peer_factory)
        self.assertEqual(r1["state"], "completed")
        self.assertEqual(r1["budget_usage"]["peer_messages_used"], 0)
        with closing(sqlite3.connect(str(d1 / "runtime.sqlite"))) as conn:
            conn.row_factory = sqlite3.Row
            ct1 = dict(conn.execute("SELECT * FROM coord_tasks").fetchone())
            m1 = dict(conn.execute("SELECT * FROM messages WHERE message_id=?", (ct1["message_id"],)).fetchone())
        ag_recs = [
            {"type": "PLANNER_RESPONSE", "status": "DONE", "tool_calls": [{"name": "mcp_mh_team_get_message", "args": {"message_id": json.dumps(ct1["message_id"]), "delivery_token": json.dumps(ct1["request_id"]), "page": "0"}}]},
            {"type": "GENERIC", "status": "DONE", "content": "h1\nh2\n" + json.dumps({"message_id": ct1["message_id"], "sender": m1["sender"], "recipient": m1["recipient"], "body": m1["body"]})},
            {"type": "PLANNER_RESPONSE", "status": "DONE", "tool_calls": [{"name": "mcp_mh_team_list_workers", "args": {"delivery_token": json.dumps(ct1["request_id"])}}]},
            {"type": "GENERIC", "status": "DONE", "content": "h1\nh2\ncodex"},
            {"type": "PLANNER_RESPONSE", "status": "DONE", "tool_calls": [{"name": "mcp_mh_team_send_message", "args": {"recipient": json.dumps("codex"), "message_id": json.dumps("over_peer"), "body": json.dumps("probe"), "delivery_token": json.dumps(ct1["request_id"])}}]},
            {"type": "GENERIC", "status": "ERROR", "content": "h1\nh2\nEncountered error in step execution: Error executing tool send_message: peer message budget exhausted"},
        ]
        codex_acc1 = json.loads((d1 / "accepted-codex.json").read_text())["session"]
        aud1 = audit_run(
            d1,
            skip_native_rpc=False,
            codex_thread_reader=lambda _nid: {"id": codex_acc1["native_id"], "ephemeral": False, "turns": [{"id": "init", "status": "completed", "items": []}]},
            ag_calls_reader=lambda *_a: ag_tool_pairs(ag_recs, "mh_team", allowed_send_errors=("peer message budget exhausted",)),
            ag_window_reader=lambda *_: None,
        )
        self.assertEqual(aud1["audit"], "PASS_OFFLINE_VERIFIED")
        self.assertEqual(aud1["zero_delta_rejections"], 1)

        # 2. Delegate budget rejection (separate window, max_delegates=0)
        d2, app2, _ = prepare_run(
            "W2C-3b：超委托预算拒绝",
            runs_dir=self.runs_dir,
            max_turns=4,
            max_peer_messages=0,
            max_delegates=0,
            parallel=1,
            profile=p4_live.A09_DELEGATE,
            config_fn=lambda: self.cfg,
        )
        proposal = '{"delegate_task":"verify","target":"antigravity","values":[3,-1,0,3]}'
        with patch.object(p4_live, "_read_delegation_turn", return_value={"status": "completed", "items": [{"type": "agentMessage", "text": proposal}]}):
            r2 = run_p4_session(d2, app2, approve_channel_tools=True, max_seconds=20, task_seconds=10, lease_seconds=20,
                                channel_home=self.channel_home, configured_fn=lambda: self.cfg, loader_check_fn=lambda: True,
                                native_factory=self._surrogate_factory())
        self.assertEqual(r2["state"], "idle_blocked")
        self.assertEqual(r2["budget_usage"]["delegates_used"], 0)
        self.assertEqual(audit_run(d2, skip_native_rpc=True)["audit"], "PASS_SURROGATE")

        # 3. Concurrency budget rejection (separate window, parallel=1)
        d3, app3, _ = prepare_run(
            "W2C-3c：超并发预算拒绝",
            runs_dir=self.runs_dir,
            max_turns=4,
            max_peer_messages=0,
            max_delegates=0,
            parallel=1,
            profile=p4_live.A09_CONCURRENCY,
            config_fn=lambda: self.cfg,
        )
        r3 = run_p4_session(d3, app3, approve_channel_tools=True, max_seconds=20, task_seconds=10, lease_seconds=20,
                            channel_home=self.channel_home, configured_fn=lambda: self.cfg, loader_check_fn=lambda: True,
                            native_factory=self._surrogate_factory())
        self.assertEqual(r3["state"], "completed")
        self.assertEqual(r3["budget_usage"]["turns_used"], 4)
        aud3 = audit_run(d3, skip_native_rpc=True)
        self.assertEqual(aud3["audit"], "PASS_SURROGATE")
        self.assertEqual(aud3["budget_rejection_verified"], ["concurrency budget exhausted"])
        # Codex 2026-12-16 #3: stripping before/after snapshot to only request_id in active_leases must fail!
        orig_a09 = (d3 / "a09-budget-rejections.jsonl").read_bytes()
        rec3 = json.loads(orig_a09.decode().splitlines()[0])
        rec3["before"] = {"active_leases": [{"request_id": rec3["holding_request_id"]}]}
        rec3["after"] = {"active_leases": [{"request_id": rec3["holding_request_id"]}]}
        (d3 / "a09-budget-rejections.jsonl").write_text(json.dumps(rec3) + "\n")
        with self.assertRaisesRegex(RuntimeError, "invalid concurrency before keys"):
            audit_run(d3, skip_native_rpc=True)
        # Codex R2 #3: native_dispatch_records_before/after = -1 must fail!
        rec3_neg = json.loads(orig_a09.decode().splitlines()[0])
        rec3_neg["native_dispatch_records_before"] = -1
        rec3_neg["native_dispatch_records_after"] = -1
        (d3 / "a09-budget-rejections.jsonl").write_text(json.dumps(rec3_neg) + "\n")
        with self.assertRaisesRegex(RuntimeError, "concurrency rejection did not preserve"):
            audit_run(d3, skip_native_rpc=True)
        # Codex W2C-POSTFIX-R2: missing or mismatched Coordination.claim entry / total_changes proof must fail!
        rec3_orig = json.loads(orig_a09.decode().splitlines()[0])
        self.assertEqual(rec3_orig["entry"], "coordination.claim+require_concurrency_slot")
        self.assertIsNone(rec3_orig["claim_result"])
        self.assertEqual(rec3_orig["sqlite_total_changes_delta"], 0)
        self.assertEqual(rec3_orig["pending_worker_state"], "managed_idle")
        self.assertEqual(rec3_orig["pending_task_message_id"], "slot_2__a1")
        self.assertEqual(rec3_orig["holding_until_ns"], rec3_orig["holding_until_ns_after"])
        self.assertGreater(rec3_orig["holding_until_ns"], rec3_orig["at_ns"])
        self.assertEqual(aud3["lease_counterexample_mode"], "strict_verified")
        for bad_patch in (
            {"entry": "fake_sql_write"},
            {"sqlite_total_changes_delta": 4},
            {"claim_result": "non-null"},
            {"pending_task_worker": rec3_orig["before"]["active_leases"][0]["worker"]},
            {"holding_until_ns": rec3_orig["at_ns"] - 1},
            {"holding_until_ns_after": rec3_orig["holding_until_ns"] + 1},
        ):
            rec3_bad = dict(rec3_orig, **bad_patch)
            (d3 / "a09-budget-rejections.jsonl").write_text(json.dumps(rec3_bad) + "\n")
            with self.assertRaisesRegex(RuntimeError, "concurrency rejection missing real scheduling/lease entry proof"):
                audit_run(d3, skip_native_rpc=True)
        # P5-CS-FIX1-1216 #4: appending a second non-zero-delta record to peer/delegate/concurrency must fail!
        for rdir, extra_patch in (
            (d1, {"delta_zero": False, "sqlite_total_changes_delta": 1}),
            (d2, {"delta_zero": False, "sqlite_total_changes_delta": 1}),
            (d3, {"delta_zero": False, "sqlite_total_changes_delta": 1}),
        ):
            orig_bytes = (rdir / "a09-budget-rejections.jsonl").read_bytes()
            first_rec = json.loads(orig_bytes.decode().splitlines()[0])
            second_rec = dict(first_rec, **extra_patch)
            (rdir / "a09-budget-rejections.jsonl").write_text(
                json.dumps(first_rec) + "\n" + json.dumps(second_rec) + "\n"
            )
            with self.assertRaisesRegex(RuntimeError, "expected single .* budget rejection record, got 2"):
                audit_run(rdir, skip_native_rpc=True)
            (rdir / "a09-budget-rejections.jsonl").write_bytes(orig_bytes)
        (d3 / "a09-budget-rejections.jsonl").write_bytes(orig_a09)

    def test_w2c4_a10_detached_disconnect_proof_and_audit(self):
        import threading
        import urllib.parse
        import urllib.request

        d, approval, proposal = prepare_run(
            "W2C-4：上层连接实际断开后本地继续执行",
            runs_dir=self.runs_dir,
            max_turns=4,
            max_peer_messages=0,
            max_delegates=0,
            parallel=1,
            profile=p4_live.DETACHED_DISCONNECT,
            config_fn=lambda: self.cfg,
        )
        self.assertEqual(proposal["profile"], p4_live.DETACHED_DISCONNECT)
        prompts = []
        box = {}

        def _run():
            box["res"] = run_p4_session(
                d,
                approval,
                approve_channel_tools=True,
                max_seconds=20,
                task_seconds=10,
                lease_seconds=20,
                channel_home=self.channel_home,
                configured_fn=lambda: self.cfg,
                loader_check_fn=lambda: True,
                native_factory=self._surrogate_factory(captured_prompts=prompts),
                disconnect_wait_seconds=4.0,
            )

        th = threading.Thread(target=_run)
        th.start()
        endpoint_path = d / "observer-endpoint.json"
        deadline = time.monotonic() + 10.0
        while not endpoint_path.is_file() and time.monotonic() < deadline:
            time.sleep(0.05)
        self.assertTrue(endpoint_path.is_file())
        ep = json.loads(endpoint_path.read_text())
        with urllib.request.urlopen(ep["url"], timeout=5) as page_resp:
            page_html = page_resp.read().decode("utf-8")
        self.assertIn("localStorage", page_html)
        self.assertIn("/reconnect", page_html)
        resp = urllib.request.urlopen(ep["events_url"], timeout=5)
        first_line = resp.readline().decode("utf-8")
        self.assertTrue(first_line.startswith("data: "))
        hello = json.loads(first_line[len("data: "):])
        # Simulate real upper-layer browser/web disconnect by closing the SSE socket!
        resp.close()

        # Wait for closed.json to appear while observer is briefly waiting for live /reconnect handshake.
        closed_path = d / "closed.json"
        deadline2 = time.monotonic() + 10.0
        while not closed_path.is_file() and time.monotonic() < deadline2:
            time.sleep(0.05)
        self.assertTrue(closed_path.is_file())
        # Real client reconnect handshake with server-issued client_id + nonce!
        reconn_url = f"http://127.0.0.1:{urllib.parse.urlparse(ep['url']).port}/reconnect?token={ep['token']}&client_id={hello['client_id']}&nonce={hello['reconnect_nonce']}"
        reconn_resp = urllib.request.urlopen(reconn_url, timeout=5)
        self.assertTrue(json.loads(reconn_resp.read().decode("utf-8"))["ok"])
        reconn_resp.close()

        th.join(timeout=15.0)
        self.assertFalse(th.is_alive())
        self.assertEqual(box["res"]["state"], "completed")
        self.assertEqual(box["res"]["budget_usage"]["turns_used"], 4)

        aud = audit_run(d, skip_native_rpc=True)
        self.assertEqual(aud["audit"], "PASS_SURROGATE")
        self.assertTrue(aud["disconnect_continuation_verified"])

        # Codex R2 #4a: altering connection_id to "unrelated" must fail!
        started_disc = json.loads((d / "started.json").read_text())
        disc_lines = [json.loads(l) for l in (d / "disconnect-events.jsonl").read_text().splitlines() if l.strip()]
        bad_conn_id = [
            (dict(e, connection_id="unrelated") if e.get("event") == "client_reconnected" else e)
            for e in disc_lines
        ]
        (d / "disconnect-events.jsonl").write_text("\n".join(json.dumps(e) for e in bad_conn_id) + "\n")
        with self.assertRaisesRegex(RuntimeError, "reconnect event service or connection identity mismatch"):
            audit_run(d, skip_native_rpc=True)

        # Codex R2 #4b: tampering disconnect-work-evidence.json test_passed=False must fail!
        (d / "disconnect-events.jsonl").write_text("\n".join(json.dumps(e) for e in disc_lines) + "\n")
        orig_work_ev = json.loads((d / "disconnect-work-evidence.json").read_text())
        (d / "disconnect-work-evidence.json").write_text(json.dumps(dict(orig_work_ev, test_passed=False)))
        with self.assertRaisesRegex(RuntimeError, "disconnect work/test persistent evidence outside disconnect window"):
            audit_run(d, skip_native_rpc=True)
        (d / "disconnect-work-evidence.json").write_text(json.dumps(orig_work_ev))

        # Codex 2026-12-16 #4a: mismatching client_id / service_pid / service_sid must fail!
        disc_lines = [json.loads(l) for l in (d / "disconnect-events.jsonl").read_text().splitlines() if l.strip()]
        bad_id = [
            (dict(e, client_id="other", service_pid=999999) if e.get("event") == "client_disconnected" else e)
            for e in disc_lines
        ]
        (d / "disconnect-events.jsonl").write_text("\n".join(json.dumps(e) for e in bad_id) + "\n")
        with self.assertRaisesRegex(RuntimeError, "disconnect event service or client identity mismatch"):
            audit_run(d, skip_native_rpc=True)

        # Codex 2026-12-16 #4b: second concurrent online client (not disconnected before wave_2) must fail!
        disc_ts = next(int(e["at_ns"]) for e in disc_lines if e.get("event") == "client_disconnected")
        second_client = disc_lines + [{"event": "client_connected", "run": d.name, "client_id": "second-online", "service_pid": started_disc["pid"], "service_sid": started_disc["sid"], "at_ns": disc_ts - 1}]
        (d / "disconnect-events.jsonl").write_text("\n".join(json.dumps(e) for e in second_client) + "\n")
        with self.assertRaisesRegex(RuntimeError, "unexpected concurrent online client"):
            audit_run(d, skip_native_rpc=True)

        # Codex 2026-12-16 #4c: missing disconnect-work-evidence.json must fail!
        (d / "disconnect-events.jsonl").write_text("\n".join(json.dumps(e) for e in disc_lines) + "\n")
        orig_work_ev = (d / "disconnect-work-evidence.json").read_bytes()
        (d / "disconnect-work-evidence.json").unlink()
        with self.assertRaisesRegex(RuntimeError, "missing disconnect-work-evidence.json"):
            audit_run(d, skip_native_rpc=True)
        (d / "disconnect-work-evidence.json").write_bytes(orig_work_ev)

        # Negative 1: reconnect timestamp earlier than wave_2 completion -> audit must fail!
        disc_lines = [json.loads(l) for l in (d / "disconnect-events.jsonl").read_text().splitlines() if l.strip()]
        disc_ts = next(int(e["at_ns"]) for e in disc_lines if e.get("event") == "client_disconnected")
        bad_reconn = [
            (dict(e, at_ns=disc_ts + 1) if e.get("event") == "client_reconnected" else e)
            for e in disc_lines
        ]
        (d / "disconnect-events.jsonl").write_text("\n".join(json.dumps(e) for e in bad_reconn) + "\n")
        with self.assertRaisesRegex(RuntimeError, "wave_2 finished after client_reconnected"):
            audit_run(d, skip_native_rpc=True)

        # Negative 2 (Codex): first reconnect earlier than completion + second reconnect later than closed -> must STILL fail!
        two_reconn = bad_reconn + [{"event": "client_reconnected", "actor": "test2", "at_ns": time.time_ns() + 10**9}]
        (d / "disconnect-events.jsonl").write_text("\n".join(json.dumps(e) for e in two_reconn) + "\n")
        with self.assertRaisesRegex(RuntimeError, "wave_2 finished after client_reconnected"):
            audit_run(d, skip_native_rpc=True)

        # Negative 3 (Codex): closed.at earlier than wave_2 terminal -> must fail!
        (d / "disconnect-events.jsonl").write_text("\n".join(json.dumps(e) for e in disc_lines) + "\n")
        orig_closed_disc = json.loads((d / "closed.json").read_text())
        (d / "closed.json").write_text(json.dumps(dict(orig_closed_disc, at=disc_ts + 1)))
        with self.assertRaisesRegex(RuntimeError, "wave_2 was not dispatched, completed, and closed after client disconnect"):
            audit_run(d, skip_native_rpc=True)
        (d / "closed.json").write_text(json.dumps(orig_closed_disc))

        # Negative 4 (Codex C): auto-reconnect (client_connected) between closed.at and first explicit reconnect -> must fail!
        reconn_ts = next(int(e["at_ns"]) for e in disc_lines if e.get("event") == "client_reconnected")
        auto_reconn = disc_lines + [{"event": "client_connected", "client_id": "auto", "at_ns": reconn_ts - 1}]
        (d / "disconnect-events.jsonl").write_text("\n".join(json.dumps(e) for e in auto_reconn) + "\n")
        with self.assertRaisesRegex(RuntimeError, "unexpected concurrent online client or reconnect during disconnect window"):
            audit_run(d, skip_native_rpc=True)

        # Negative 5: removing client_disconnected event (web stayed connected) must fail audit!
        (d / "disconnect-events.jsonl").write_text("\n".join(json.dumps(e) for e in disc_lines if e.get("event") != "client_disconnected") + "\n")
        with self.assertRaisesRegex(RuntimeError, "missing real upper-layer connect/disconnect"):
            audit_run(d, skip_native_rpc=True)


if __name__ == "__main__":
    unittest.main()
