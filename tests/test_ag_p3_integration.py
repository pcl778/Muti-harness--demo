"""P3 Antigravity lane integration, fault injection, and independent audit repros."""
from __future__ import annotations

import asyncio
import hashlib
import importlib.util
import json
from pathlib import Path
import sys
import tempfile
import unittest
import uuid

from multi_harness.adapter import Outcome, Receipt, SessionRef
from multi_harness.ag_completion import (
    AntigravityActivity,
    build_antigravity_lane,
    classify_turn_state,
    correlate_mcp_evidence,
)
from multi_harness.antigravity import AntigravityAdapter, FileBridge
from multi_harness.coordination import Coordination
from multi_harness.message_store import Principal
from multi_harness.runtime import Lane, Runtime
from multi_harness.session_guard import SessionGuard, TerminalEvidence
from multi_harness.stop_hook import observation, persist


class _FakeAgSidecar:
    """Minimal deterministic Antigravity sidecar + transcript + Stop hook simulator."""

    def __init__(
        self,
        *,
        project_id: str,
        workspace: Path,
        brain: Path,
        bridge_dir: Path,
        events_dir: Path,
        cid: str,
        emit_stop: bool = True,
        mcp_params=None,
        on_turn=None,
    ):
        self.project_id = project_id
        self.workspace = workspace.resolve()
        self.brain = brain
        self.bridge_dir = bridge_dir
        self.events_dir = events_dir
        self.cid = cid
        self.emit_stop = emit_stop
        self.mcp_params = mcp_params
        self.on_turn = on_turn
        self.calls = []
        self.step = 0
        self.transcript = brain / cid / ".system_generated/logs/transcript.jsonl"
        self.transcript.parent.mkdir(parents=True, exist_ok=True)
        self.transcript.write_text("", encoding="utf-8")

    def append_row(self, row: dict) -> None:
        with self.transcript.open("a", encoding="utf-8") as f:
            f.write(json.dumps(row, ensure_ascii=False) + "\n")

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
        if op != "send":
            raise ValueError("unexpected op")
        rid = request["request_id"]
        prompt = request["prompt"]
        self.calls.append((rid, prompt))
        wrapped = (
            "<USER_REQUEST>\n"
            + prompt
            + "\n</USER_REQUEST>\n<ADDITIONAL_METADATA>\n"
            + "The current local time is: 2026-12-14T15:00:00+08:00.\n"
            + "</ADDITIONAL_METADATA>"
        )
        self.append_row({"step_index": self.step, "type": "USER_INPUT", "status": "DONE", "content": wrapped})
        self.step += 1

        tool_calls = []
        reply_text = "acknowledged"
        if self.on_turn is not None:
            tool_calls, reply_text = self.on_turn(rid, prompt)
        for tc in tool_calls:
            self.append_row(
                {
                    "step_index": self.step,
                    "type": "PLANNER_RESPONSE",
                    "status": "DONE",
                    "tool_calls": [tc],
                }
            )
            self.step += 1
        self.append_row(
            {
                "step_index": self.step,
                "type": "PLANNER_RESPONSE",
                "status": "DONE",
                "content": reply_text,
            }
        )
        self.step += 1

        if self.emit_stop:
            ev = observation(
                {
                    "hookEventName": "Stop",
                    "workspacePaths": [str(self.workspace)],
                    "conversationId": self.cid,
                    "fullyIdle": True,
                    "executionNum": 0,
                    "terminationReason": "NO_TOOL_CALL",
                    "lastUserInput": prompt,
                },
                self.workspace,
            )
            persist(ev, self.events_dir)

        (self.bridge_dir / "client_intents").mkdir(mode=0o700, exist_ok=True)
        (self.bridge_dir / "client_intents" / (rid + ".json")).write_text(
            json.dumps({"sha256": hashlib.sha256(prompt.encode()).hexdigest()}),
            encoding="utf-8",
        )
        (self.bridge_dir / "results" / (rid + ".json")).write_text(
            json.dumps({"status": "completed", "exit_code": 0, "result": {"ok": True}}),
            encoding="utf-8",
        )
        return {"ok": True}


class AgP3IntegrationTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.ws = self.root / "ws"
        self.ws.mkdir()
        self.brain = self.root / "brain"
        self.bridge_dir = self.root / "bridge"
        for part in ("inbox", "processing", "results"):
            (self.bridge_dir / part).mkdir(parents=True)
        self.events_dir = self.root / "events"
        self.db = self.root / "coord.sqlite"
        self.project = "Multi-Harness"
        self.project_id = "proj-uuid-test"
        self.ag_cid = str(uuid.uuid4())
        self.codex_cid = str(uuid.uuid4())
        self.c = Coordination(self.db)
        self.host = Principal(self.project, "host")
        self.codex = Principal(self.project, "codex")
        self.ag = Principal(self.project, "antigravity")
        self.c.configure(self.project, parallel=2, budget=6, delegates=0, hops=3)
        self.sessions = {
            self.host: SessionRef("controller", "local", self.project, str(uuid.uuid4())),
            self.codex: SessionRef("codex", "local", self.project, self.codex_cid),
            self.ag: SessionRef("antigravity", "local", self.project, self.ag_cid),
        }
        self.c.register(self.host, self.sessions[self.host], peers=["codex", "antigravity"])
        self.c.register(self.codex, self.sessions[self.codex], peers=["antigravity"])
        self.c.register(self.ag, self.sessions[self.ag], peers=["codex"])

    def tearDown(self):
        self.c.close()
        self.tmp.cleanup()

    @unittest.skipUnless(importlib.util.find_spec("mcp"), "official MCP SDK required")
    def test_runtime_antigravity_lane_with_real_stdio_mcp_and_correlation(self):
        from mcp import ClientSession, StdioServerParameters
        from mcp.client.stdio import stdio_client

        ag_manifest = self.root / "ag.json"
        ag_manifest.write_text(
            json.dumps(
                {
                    "database": str(self.db),
                    "project": self.project,
                    "worker": "antigravity",
                    "harness": "antigravity",
                    "runner": "local",
                    "native_id": self.ag_cid,
                }
            ),
            encoding="utf-8",
        )
        codex_manifest = self.root / "codex.json"
        codex_manifest.write_text(
            json.dumps(
                {
                    "database": str(self.db),
                    "project": self.project,
                    "worker": "codex",
                    "harness": "codex",
                    "runner": "local",
                    "native_id": self.codex_cid,
                }
            ),
            encoding="utf-8",
        )
        repo_root = str(Path(__file__).resolve().parents[1])

        def mcp_params(manifest: Path):
            return StdioServerParameters(
                command=sys.executable,
                args=["-m", "multi_harness.coordinated_mailbox", "--manifest", str(manifest)],
                cwd=repo_root,
            )

        def call_mcp(manifest: Path, tool: str, arguments: dict):
            async def run():
                async with stdio_client(mcp_params(manifest)) as (rd, wr):
                    async with ClientSession(rd, wr) as cli:
                        await cli.initialize()
                        res = await cli.call_tool(tool, arguments)
                        if res.isError:
                            raise AssertionError(str(res.content))
                        return res.structuredContent

            return asyncio.run(run())

        def ag_turn(rid: str, prompt: str):
            env = json.loads(prompt.splitlines()[-1])
            mid = env["message_id"]
            got = call_mcp(ag_manifest, "get_message", {"message_id": mid, "delivery_token": rid})
            self.assertEqual(got["body"], "question from codex")
            sent = call_mcp(
                ag_manifest,
                "send_message",
                {
                    "recipient": "codex",
                    "message_id": "ag-reply-1",
                    "body": "answer from antigravity",
                    "delivery_token": rid,
                },
            )
            self.assertEqual(sent["state"], "pending")
            tcs = [
                {
                    "name": "mcp_mh_p3_mailbox_get_message",
                    "args": {"message_id": json.dumps(mid), "delivery_token": json.dumps(rid)},
                },
                {
                    "name": "mcp_mh_p3_mailbox_send_message",
                    "args": {
                        "recipient": json.dumps("codex"),
                        "message_id": json.dumps("ag-reply-1"),
                        "body": json.dumps("answer from antigravity"),
                        "delivery_token": json.dumps(rid),
                    },
                },
            ]
            return tcs, "replied via mh_p3_mailbox"

        sidecar = _FakeAgSidecar(
            project_id=self.project_id,
            workspace=self.ws,
            brain=self.brain,
            bridge_dir=self.bridge_dir,
            events_dir=self.events_dir,
            cid=self.ag_cid,
            on_turn=ag_turn,
        )
        bridge = FileBridge(self.bridge_dir, timeout=2.0)
        ag_adapter = AntigravityAdapter("local", self.project, self.brain, sidecar)
        ag_adapter.register(self.ag_cid)
        ag_guard = SessionGuard(ag_adapter, self.sessions[self.ag])
        ag_guard.activate(native_idle=True, history_reconciled=True)
        ag_lane, ag_observer = build_antigravity_lane(
            self.ag,
            ag_guard,
            adapter=ag_adapter,
            bridge=bridge,
            project_id=self.project_id,
            workspaces=[self.ws],
            events_dir=self.events_dir,
            database=self.db,
        )

        class _FakeCodexAdapter:
            def __init__(self):
                self.calls = []

            def send(self, session, prompt, *, request_id=None):
                env = json.loads(prompt.splitlines()[-1])
                mid = env["message_id"]
                self.calls.append((mid, request_id))
                got = call_mcp(codex_manifest, "get_message", {"message_id": mid, "delivery_token": request_id})
                if mid == "root-task":
                    call_mcp(
                        codex_manifest,
                        "send_message",
                        {
                            "recipient": "antigravity",
                            "message_id": "codex-q-1",
                            "body": "question from codex",
                            "delivery_token": request_id,
                        },
                    )
                elif mid == "ag-reply-1":
                    if got["body"] != "answer from antigravity":
                        raise AssertionError("unexpected reply body")
                return Receipt(request_id, Outcome.ACCEPTED, "turn-" + request_id)

        codex_adapter = _FakeCodexAdapter()
        codex_guard = SessionGuard(codex_adapter, self.sessions[self.codex])
        codex_guard.activate(native_idle=True, history_reconciled=True)
        codex_lane = Lane(
            self.codex,
            codex_guard,
            lambda: True,
            lambda lease: (
                lambda l, r: TerminalEvidence(
                    self.sessions[self.codex], r.request_id, r.native_turn_id, "completed", "sim"
                )
            ),
        )

        self.c.seed(self.host, "root-task", "codex", "start peer check")
        rt = Runtime(self.db, (codex_lane, ag_lane), parallel=2, poll_seconds=0.02, lease_seconds=15, task_seconds=10)
        self.assertEqual(rt.run(max_seconds=5.0), 3)

        ag_req = self.c.inspect(self.project, "codex-q-1")["request_id"]
        ag_attempt = dict(
            self.c.db.execute(
                "SELECT * FROM dispatch_attempts WHERE project=? AND request_id=?",
                (self.project, ag_req),
            ).fetchone()
        )
        read_corr = correlate_mcp_evidence(
            server_name="mh_p3_mailbox",
            operation="read",
            session=self.sessions[self.ag],
            request_id=ag_req,
            message_id="codex-q-1",
            tool_calls=ag_observer.last_turn_tool_calls,
            mailbox_events=self.c.mailbox_events(self.project, "codex-q-1"),
            dispatch_attempt=ag_attempt,
            stop_evidence=ag_observer.last_stop,
        )
        send_corr = correlate_mcp_evidence(
            server_name="mh_p3_mailbox",
            operation="send",
            session=self.sessions[self.ag],
            request_id=ag_req,
            message_id="ag-reply-1",
            tool_calls=ag_observer.last_turn_tool_calls,
            mailbox_events=self.c.mailbox_events(self.project, "ag-reply-1"),
            dispatch_attempt=ag_attempt,
            stop_evidence=ag_observer.last_stop,
        )
        self.assertTrue(read_corr.verified, read_corr.reasons)
        self.assertTrue(send_corr.verified, send_corr.reasons)
        self.assertEqual(
            classify_turn_state(
                "completed",
                human_owned=False,
                stop_evidence=ag_observer.last_stop,
                outbound_peer_phases=(self.c.inspect(self.project, "ag-reply-1")["phase"],),
            ),
            AntigravityActivity.TURN_ENDED_IDLE,
        )

    def test_fault_unexpected_human_input_blocks_ready(self):
        sidecar = _FakeAgSidecar(
            project_id=self.project_id,
            workspace=self.ws,
            brain=self.brain,
            bridge_dir=self.bridge_dir,
            events_dir=self.events_dir,
            cid=self.ag_cid,
        )
        bridge = FileBridge(self.bridge_dir, timeout=1.0)
        ag_adapter = AntigravityAdapter("local", self.project, self.brain, sidecar)
        ag_adapter.register(self.ag_cid)
        ag_guard = SessionGuard(ag_adapter, self.sessions[self.ag])
        ag_guard.activate(native_idle=True, history_reconciled=True)
        lane, _ = build_antigravity_lane(
            self.ag,
            ag_guard,
            adapter=ag_adapter,
            bridge=bridge,
            project_id=self.project_id,
            workspaces=[self.ws],
            events_dir=self.events_dir,
            database=self.db,
        )
        self.assertTrue(lane.ready())
        sidecar.append_row({"step_index": 0, "type": "USER_INPUT", "status": "DONE", "content": "human typed"})
        self.assertFalse(lane.ready())

    def test_fault_missing_stop_freezes_unknown_on_restart_and_blocks_replay(self):
        sidecar = _FakeAgSidecar(
            project_id=self.project_id,
            workspace=self.ws,
            brain=self.brain,
            bridge_dir=self.bridge_dir,
            events_dir=self.events_dir,
            cid=self.ag_cid,
            emit_stop=False,
        )
        bridge = FileBridge(self.bridge_dir, timeout=1.0)
        ag_adapter = AntigravityAdapter("local", self.project, self.brain, sidecar)
        ag_adapter.register(self.ag_cid)
        ag_guard = SessionGuard(ag_adapter, self.sessions[self.ag])
        ag_guard.activate(native_idle=True, history_reconciled=True)
        lane, _ = build_antigravity_lane(
            self.ag,
            ag_guard,
            adapter=ag_adapter,
            bridge=bridge,
            project_id=self.project_id,
            workspaces=[self.ws],
            events_dir=self.events_dir,
            database=self.db,
        )
        self.c.seed(self.host, "ag-msg", "antigravity", "check")
        rt = Runtime(self.db, (lane,), parallel=1, poll_seconds=0.02, lease_seconds=2, task_seconds=0.15)
        with self.assertRaisesRegex(RuntimeError, "inspect durable evidence"):
            rt.run(max_seconds=0.5)
        self.assertEqual(len(sidecar.calls), 1)
        self.assertEqual(self.c.inspect(self.project, "ag-msg")["phase"], "busy")
        # Restart fences prior executor and freezes busy -> unknown without replay.
        frozen = self.c.restart(self.project, prior_executor_fenced=True)
        self.assertEqual(len(frozen), 1)
        self.assertEqual(self.c.inspect(self.project, "ag-msg")["phase"], "unknown")
        self.assertIsNone(self.c.claim(self.ag, ag_guard))

    def test_audit_repro_single_lane_error_stops_healthy_sibling_and_retry_limit_freezes(self):
        # Repro 1: In runtime.py, one lane's failure calls request_stop() globally.
        class _SlowOk:
            def __init__(self):
                self.calls = 0

            def send(self, session, prompt, *, request_id=None):
                self.calls += 1
                return Receipt(request_id, Outcome.ACCEPTED, "turn-" + request_id)

        class _Unknown:
            def send(self, session, prompt, *, request_id=None):
                return Receipt(request_id, Outcome.UNKNOWN)

        g_codex = SessionGuard(_SlowOk(), self.sessions[self.codex])
        g_codex.activate(native_idle=True, history_reconciled=True)
        g_ag = SessionGuard(_Unknown(), self.sessions[self.ag])
        g_ag.activate(native_idle=True, history_reconciled=True)
        lane_codex = Lane(self.codex, g_codex, lambda: True, lambda l: (lambda _l, _r: None))
        lane_ag = Lane(self.ag, g_ag, lambda: True, lambda l: (lambda _l, _r: None))
        self.c.seed(self.host, "t-codex", "codex", "slow healthy")
        self.c.seed(self.host, "t-ag", "antigravity", "fails unknown")
        rt = Runtime(self.db, (lane_codex, lane_ag), parallel=2, poll_seconds=0.02, lease_seconds=3, task_seconds=1)
        with self.assertRaisesRegex(RuntimeError, "inspect durable evidence"):
            rt.run(max_seconds=0.4)
        self.assertEqual(self.c.inspect(self.project, "t-ag")["phase"], "unknown")
        # Healthy sibling was aborted mid-turn before completion.
        self.assertEqual(self.c.inspect(self.project, "t-codex")["phase"], "busy")

    def test_audit_repro_retry_limit_freezes_unknown(self):
        class _Unknown:
            def send(self, session, prompt, *, request_id=None):
                return Receipt(request_id, Outcome.UNKNOWN)

        # Repro 2: In coordination.py, >=2 dispatch_attempts blocks reconcile(not_delivered).
        g2 = SessionGuard(_Unknown(), self.sessions[self.codex])
        g2.activate(native_idle=True, history_reconciled=True)
        self.c.seed(self.host, "t-retry", "codex", "retry test")
        l1 = self.c.claim(self.codex, g2)
        self.c.submit(l1, g2)
        self.c.reconcile(
            self.codex,
            self.sessions[self.codex],
            "t-retry",
            l1.request_id,
            result="not_delivered",
            evidence="verified non-delivery 1",
            authoritative=True,
            prior_executor_fenced=True,
        )
        g3 = SessionGuard(_Unknown(), self.sessions[self.codex])
        g3.activate(native_idle=True, history_reconciled=True)
        l2 = self.c.claim(self.codex, g3)
        self.c.submit(l2, g3)
        with self.assertRaisesRegex(RuntimeError, "retry limit reached"):
            self.c.reconcile(
                self.codex,
                self.sessions[self.codex],
                "t-retry",
                l2.request_id,
                result="not_delivered",
                evidence="verified non-delivery 2",
                authoritative=True,
                prior_executor_fenced=True,
            )
        self.assertEqual(self.c.inspect(self.project, "t-retry")["phase"], "unknown")


if __name__ == "__main__":
    unittest.main()
