"""Tests for Antigravity HT-01..HT-05 takeover, manual turn verification, and resume."""
from __future__ import annotations

import asyncio
import hashlib
import importlib.util
import json
from pathlib import Path
import sys
import tempfile
import time
import unittest
import uuid

from multi_harness.adapter import SessionRef
from multi_harness.ag_closeout import AntigravityCloseoutOperator, SERVER
from multi_harness.ag_completion import (
    AntigravityActivity,
    CorrelatedStop,
    build_antigravity_lane,
    classify_turn_state,
    manual_takeover_prompt,
    release_antigravity_takeover,
    verify_antigravity_idle_baseline,
    verify_manual_takeover_turn,
)
from multi_harness.antigravity import AntigravityAdapter, FileBridge
from multi_harness.coordination import Coordination
from multi_harness.message_store import Principal
from multi_harness.runtime import Runtime
from multi_harness.session_guard import SessionGuard, SessionState
from multi_harness.stop_hook import observation, persist


class _SimulatedAgSidecar:
    """Deterministic Antigravity Sidecar + transcript + Stop hook simulator."""

    def __init__(
        self,
        *,
        project_id: str,
        workspace: Path,
        brain: Path,
        bridge_dir: Path,
        events_dir: Path,
        cid: str,
        on_send=None,
    ):
        self.project_id = project_id
        self.workspace = workspace.resolve()
        self.brain = brain
        self.bridge_dir = bridge_dir
        self.events_dir = events_dir
        self.cid = cid
        self.on_send = on_send
        self.emit_stop = True
        self.step = 0
        self.send_calls = []
        self.transcript = brain / cid / ".system_generated/logs/transcript.jsonl"
        self.transcript.parent.mkdir(parents=True, exist_ok=True)
        self.transcript.write_text("", encoding="utf-8")

    def append_row(self, row: dict) -> None:
        with self.transcript.open("a", encoding="utf-8") as f:
            f.write(json.dumps(row, ensure_ascii=False) + "\n")

    def emit_human_turn(self, exact_prompt: str, reply_text: str, *, tool_calls=(), emit_stop=True) -> None:
        wrapped = (
            "<USER_REQUEST>\n"
            + exact_prompt
            + "\n</USER_REQUEST>\n<ADDITIONAL_METADATA>\n"
            + "The current local time is: 2026-12-14T15:30:00+08:00.\n"
            + "</ADDITIONAL_METADATA>"
        )
        self.append_row({"step_index": self.step, "type": "USER_INPUT", "status": "DONE", "content": wrapped})
        self.step += 1
        for tc in tool_calls:
            self.append_row({"step_index": self.step, "type": "PLANNER_RESPONSE", "status": "DONE", "tool_calls": [tc]})
            self.step += 1
        self.append_row({"step_index": self.step, "type": "PLANNER_RESPONSE", "status": "DONE", "content": reply_text})
        self.step += 1
        if emit_stop:
            ev = observation(
                {
                    "hookEventName": "Stop",
                    "workspacePaths": [str(self.workspace)],
                    "conversationId": self.cid,
                    "fullyIdle": True,
                    "executionNum": self.step,
                    "terminationReason": "NO_TOOL_CALL",
                    "lastUserInput": exact_prompt,
                },
                self.workspace,
            )
            persist(ev, self.events_dir)

    def __call__(self, request: dict) -> dict:
        op = request.get("op")
        if op == "metadata":
            return {
                "response": {
                    "conversationMetadata": {
                        "metadata": {
                            "projectId": self.project_id,
                            "workspaceUris": [self.workspace.as_uri()],
                        }
                    }
                }
            }
        if op == "create":
            rid = request["request_id"]
            prompt = request["prompt"]
            self.emit_human_turn(prompt, "INIT_OK", emit_stop=True)
            (self.bridge_dir / "client_intents").mkdir(mode=0o700, exist_ok=True)
            (self.bridge_dir / "client_intents" / (rid + ".json")).write_text(
                json.dumps({"sha256": hashlib.sha256(prompt.encode()).hexdigest()}), encoding="utf-8"
            )
            (self.bridge_dir / "results" / (rid + ".json")).write_text(
                json.dumps({"status": "completed", "exit_code": 0, "result": {"conversationId": self.cid}}),
                encoding="utf-8",
            )
            return {"response": {"newConversation": {"conversationId": self.cid}}}
        if op == "send":
            rid = request["request_id"]
            prompt = request["prompt"]
            self.send_calls.append((rid, prompt))
            tool_calls, reply = ([], "OK") if self.on_send is None else self.on_send(rid, prompt)
            self.emit_human_turn(prompt, reply, tool_calls=tool_calls, emit_stop=self.emit_stop)
            (self.bridge_dir / "client_intents").mkdir(mode=0o700, exist_ok=True)
            (self.bridge_dir / "client_intents" / (rid + ".json")).write_text(
                json.dumps({"sha256": hashlib.sha256(prompt.encode()).hexdigest()}), encoding="utf-8"
            )
            (self.bridge_dir / "results" / (rid + ".json")).write_text(
                json.dumps({"status": "completed", "exit_code": 0, "result": {"ok": True}}),
                encoding="utf-8",
            )
            return {"ok": True}
        raise ValueError(f"unexpected op {op}")


class AgCloseoutTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name).resolve()
        self.ws = self.root / "ws"
        self.ws.mkdir()
        self.brain = self.root / "brain"
        self.bridge_dir = self.root / "bridge"
        for part in ("inbox", "processing", "results"):
            (self.bridge_dir / part).mkdir(parents=True)
        self.events_dir = self.root / "events"
        self.run_dir = self.root / "run-ag-test01"
        self.project_id = "proj-ag-closeout-test"
        self.cid = str(uuid.uuid4())

    def tearDown(self):
        self.tmp.cleanup()

    @unittest.skipUnless(importlib.util.find_spec("mcp"), "official MCP SDK required")
    def test_full_ht01_to_ht05_with_real_stdio_mcp(self):
        from mcp import ClientSession, StdioServerParameters
        from mcp.client.stdio import stdio_client

        repo_root = str(Path(__file__).resolve().parents[1])

        def call_mcp(manifest: Path, tool: str, arguments: dict):
            async def run():
                params = StdioServerParameters(
                    command=sys.executable,
                    args=["-m", "multi_harness.coordinated_mailbox", "--manifest", str(manifest)],
                    cwd=repo_root,
                )
                async with stdio_client(params) as (rd, wr):
                    async with ClientSession(rd, wr) as cli:
                        await cli.initialize()
                        res = await cli.call_tool(tool, arguments)
                        if res.isError:
                            raise AssertionError(str(res.content))
                        return res.structuredContent

            return asyncio.run(run())

        def on_send(rid: str, prompt: str):
            env = json.loads(prompt.splitlines()[-1])
            mid = env["message_id"]
            manifest = self.run_dir / "antigravity.json"
            got = call_mcp(manifest, "get_message", {"message_id": mid, "delivery_token": rid})
            self.assertEqual(got["message_id"], mid)
            tc = {
                "name": f"mcp_{SERVER}_get_message",
                "args": {"message_id": json.dumps(mid), "delivery_token": json.dumps(rid)},
            }
            return [tc], "OK"

        sidecar = _SimulatedAgSidecar(
            project_id=self.project_id,
            workspace=self.ws,
            brain=self.brain,
            bridge_dir=self.bridge_dir,
            events_dir=self.events_dir,
            cid=self.cid,
            on_send=on_send,
        )
        bridge = FileBridge(self.bridge_dir, timeout=2.0)
        adapter = AntigravityAdapter("local", "Multi-Harness", self.brain, sidecar)
        op = AntigravityCloseoutOperator(
            self.run_dir,
            project_id=self.project_id,
            workspaces=[self.ws],
            events_dir=self.events_dir,
            adapter=adapter,
            bridge=bridge,
        )
        session = op.initialize_session()
        self.assertEqual(session.native_id, self.cid)

        ready = op.prepare_takeover(poll_seconds=0.02, observe_cycles=3, challenge="agchal01")
        self.assertEqual(ready["status"], "READY_TO_TAKEOVER")
        self.assertEqual(ready["human"], 1)
        self.assertEqual(ready["ht02"]["phase"], "pending")
        self.assertEqual(ready["ht02"]["dispatch_delta"], 0)
        self.assertEqual(sidecar.send_calls, [])
        self.assertEqual(op.audit()["status"], "TAKEOVER_ACTIVE")
        from contextlib import closing
        with closing(Coordination(op.db)) as c_check:
            rows = c_check.db.execute("SELECT message_id FROM coord_tasks").fetchall()
            self.assertEqual([r[0] for r in rows], ["ht02-takeover-msg"])

        # HT-03: Simulate human typing exact challenge in the same native session.
        sidecar.emit_human_turn(manual_takeover_prompt("agchal01"), "agchal01")

        # Cannot release without explicit human confirmation.
        with self.assertRaises(RuntimeError):
            op.verify_and_resume(confirm_human_release=False)

        result = op.verify_and_resume(
            confirm_human_release=True,
            poll_seconds=0.02,
            task_seconds=5.0,
            max_seconds=10.0,
            require_mcp_server=SERVER,
        )
        self.assertTrue(result["release"]["verified_manual_turn"])
        self.assertEqual(result["release"]["human_after_release"], 0)
        self.assertEqual(result["resume"]["phase"], "completed")
        self.assertEqual(result["resume"]["attempts_for_message"], 1)
        self.assertTrue(result["resume"]["mcp_correlation"]["verified"])
        self.assertEqual(len(sidecar.send_calls), 1)
        self.assertEqual(op.audit()["status"], "PASS")

    def test_busy_takeover_stays_pending_and_blocks_release_until_terminal(self):
        sidecar = _SimulatedAgSidecar(
            project_id=self.project_id,
            workspace=self.ws,
            brain=self.brain,
            bridge_dir=self.bridge_dir,
            events_dir=self.events_dir,
            cid=self.cid,
        )
        bridge = FileBridge(self.bridge_dir, timeout=2.0)
        adapter = AntigravityAdapter("local", "Multi-Harness", self.brain, sidecar)
        session = adapter.register(self.cid)
        db = self.run_dir / "busy.sqlite"
        self.run_dir.mkdir(parents=True, exist_ok=True)
        c = Coordination(db)
        try:
            host = Principal("Multi-Harness", "host")
            ag = Principal("Multi-Harness", "antigravity")
            c.configure("Multi-Harness", parallel=1, budget=4, delegates=0, hops=1)
            c.register(host, SessionRef("op", "local", "Multi-Harness", str(uuid.uuid4())), peers=["antigravity"])
            c.register(ag, session, peers=[])
            c.seed(host, "busy-task", "antigravity", "first")
            guard = SessionGuard(adapter, session)
            guard.activate(native_idle=True, history_reconciled=True)
            lease = c.claim(ag, guard)
            c.submit(lease, guard)
            # Request takeover while busy -> TAKEOVER_PENDING and human=1.
            self.assertEqual(c.takeover(ag, guard), SessionState.TAKEOVER_PENDING)
            self.assertEqual(c._member(ag, session)["human"], 1)
            with self.assertRaises(RuntimeError):
                c.release(ag, guard, native_idle=True, history_reconciled=True)

            baseline = verify_antigravity_idle_baseline(
                adapter,
                bridge,
                session,
                project_id=self.project_id,
                workspaces=[self.ws],
                events_dir=self.events_dir,
                coordination=c,
                principal=ag,
            )
            self.assertFalse(baseline.verified_idle)
            self.assertTrue(any("active_task:busy-task:busy" in r for r in baseline.reasons))
        finally:
            c.close()

    def test_unknown_freeze_and_forged_manual_inputs_block_release(self):
        sidecar = _SimulatedAgSidecar(
            project_id=self.project_id,
            workspace=self.ws,
            brain=self.brain,
            bridge_dir=self.bridge_dir,
            events_dir=self.events_dir,
            cid=self.cid,
        )
        sidecar.emit_stop = False
        bridge = FileBridge(self.bridge_dir, timeout=1.0)
        adapter = AntigravityAdapter("local", "Multi-Harness", self.brain, sidecar)
        session = adapter.register(self.cid)
        self.run_dir.mkdir(parents=True, exist_ok=True)
        db = self.run_dir / "unknown.sqlite"
        c = Coordination(db)
        try:
            host = Principal("Multi-Harness", "host")
            ag = Principal("Multi-Harness", "antigravity")
            c.configure("Multi-Harness", parallel=1, budget=4, delegates=0, hops=1)
            c.register(host, SessionRef("op", "local", "Multi-Harness", str(uuid.uuid4())), peers=["antigravity"])
            c.register(ag, session, peers=[])
            c.seed(host, "u-task", "antigravity", "check")
            guard = SessionGuard(adapter, session)
            guard.activate(native_idle=True, history_reconciled=True)
            lane, _ = build_antigravity_lane(
                ag,
                guard,
                adapter=adapter,
                bridge=bridge,
                project_id=self.project_id,
                workspaces=[self.ws],
                events_dir=self.events_dir,
                database=db,
            )
            rt = Runtime(db, (lane,), parallel=1, poll_seconds=0.02, lease_seconds=2, task_seconds=0.15)
            with self.assertRaisesRegex(RuntimeError, "inspect durable evidence"):
                rt.run(max_seconds=0.4)
            c.restart("Multi-Harness", prior_executor_fenced=True)
            self.assertEqual(c.inspect("Multi-Harness", "u-task")["phase"], "unknown")
            c.takeover(ag, guard)
            with self.assertRaises(RuntimeError):
                c.release(ag, guard, native_idle=True, history_reconciled=True)

            # Manual verification fail-closed checks: wrong reply, tool calls, missing stop.
            start_cur, _, _ = adapter.read_observations(session, None)
            takeover_ns = time.time_ns()
            sidecar.emit_human_turn(
                manual_takeover_prompt("chal99"),
                "wrong-reply",
                tool_calls=[{"name": "some_tool", "args": {}}],
                emit_stop=False,
            )
            ver = verify_manual_takeover_turn(
                adapter,
                session,
                project_id=self.project_id,
                workspaces=[self.ws],
                start_cursor=start_cur,
                baseline_event_ids=frozenset(),
                takeover_at_ns=takeover_ns,
                challenge="chal99",
                events_dir=self.events_dir,
            )
            self.assertFalse(ver.verified)
            self.assertIn("unexpected_tool_calls", ver.reasons)
            self.assertIn("challenge_reply_mismatch", ver.reasons)
            self.assertIn("expected_one_stop_event_got_0", ver.reasons)
            with self.assertRaises(RuntimeError):
                release_antigravity_takeover(
                    c,
                    ag,
                    guard,
                    adapter=adapter,
                    project_id=self.project_id,
                    workspaces=[self.ws],
                    verification=ver,
                    human_confirmed_release=True,
                )
        finally:
            c.close()

    def test_single_trailing_lf_accepted_and_extra_suffixes_rejected(self):
        sidecar = _SimulatedAgSidecar(
            project_id=self.project_id,
            workspace=self.ws,
            brain=self.brain,
            bridge_dir=self.bridge_dir,
            events_dir=self.events_dir,
            cid=self.cid,
        )
        bridge = FileBridge(self.bridge_dir, timeout=1.0)
        adapter = AntigravityAdapter("local", "Multi-Harness", self.brain, sidecar)
        session = adapter.register(self.cid)

        # Single trailing LF is accepted with matching Stop sha256.
        cur0, _, _ = adapter.read_observations(session, None)
        t0 = time.time_ns()
        sidecar.emit_human_turn(manual_takeover_prompt("lf0001") + "\n", "lf0001")
        ok = verify_manual_takeover_turn(
            adapter,
            session,
            project_id=self.project_id,
            workspaces=[self.ws],
            start_cursor=cur0,
            baseline_event_ids=frozenset(),
            takeover_at_ns=t0,
            challenge="lf0001",
            events_dir=self.events_dir,
        )
        self.assertTrue(ok.verified, ok.reasons)

        # Double newline, trailing space, or extra text must fail-closed.
        for bad_suffix in ("\n\n", " ", "\nextra"):
            cur_i, _, _ = adapter.read_observations(session, None)
            ti = time.time_ns()
            sidecar.emit_human_turn(manual_takeover_prompt("lf0002") + bad_suffix, "lf0002")
            bad = verify_manual_takeover_turn(
                adapter,
                session,
                project_id=self.project_id,
                workspaces=[self.ws],
                start_cursor=cur_i,
                baseline_event_ids=frozenset(),
                takeover_at_ns=ti,
                challenge="lf0002",
                events_dir=self.events_dir,
            )
            self.assertFalse(bad.verified)
            self.assertIn("manual_input_mismatch", bad.reasons)

    def test_refuses_legacy_p3_delivery_directory(self):
        legacy = Path(__file__).resolve().parents[1] / ".local" / "p3-delivery"
        self.brain.mkdir(parents=True, exist_ok=True)
        adapter = AntigravityAdapter("local", "Multi-Harness", self.brain, lambda _: {})
        with self.assertRaises(PermissionError):
            AntigravityCloseoutOperator(
                legacy,
                project_id=self.project_id,
                workspaces=[self.ws],
                events_dir=self.events_dir,
                adapter=adapter,
                bridge=FileBridge(self.bridge_dir),
            )


if __name__ == "__main__":
    unittest.main()
