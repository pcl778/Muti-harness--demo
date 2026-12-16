"""Tests for C06 Antigravity 3-window real-subprocess fault injection and recovery."""
from __future__ import annotations

import hashlib
import json
from pathlib import Path
import tempfile
import unittest
import uuid

from multi_harness.ag_fault_recovery import AntigravityFaultRecoveryRunner
from multi_harness.antigravity import AntigravityAdapter, FileBridge
from multi_harness.stop_hook import observation, persist


class _FakeSidecar:
    def __init__(self, *, project_id: str, workspace: Path, brain: Path, bridge_dir: Path, events_dir: Path, cid: str):
        self.project_id = project_id
        self.workspace = workspace.resolve()
        self.brain = brain
        self.bridge_dir = bridge_dir
        self.events_dir = events_dir
        self.cid = cid
        self.step = 0
        self.calls = []
        self.transcript = brain / cid / ".system_generated/logs/transcript.jsonl"
        self.transcript.parent.mkdir(parents=True, exist_ok=True)
        self.transcript.write_text("", encoding="utf-8")

    def _emit_turn(self, prompt: str, reply: str) -> None:
        wrapped = (
            "<USER_REQUEST>\n"
            + prompt
            + "\n</USER_REQUEST>\n<ADDITIONAL_METADATA>\n"
            + "The current local time is: 2026-12-14T16:25:00+08:00.\n"
            + "</ADDITIONAL_METADATA>"
        )
        with self.transcript.open("a", encoding="utf-8") as f:
            f.write(json.dumps({"step_index": self.step, "type": "USER_INPUT", "status": "DONE", "content": wrapped}) + "\n")
            self.step += 1
            f.write(json.dumps({"step_index": self.step, "type": "PLANNER_RESPONSE", "status": "DONE", "content": reply}) + "\n")
            self.step += 1
        ev = observation(
            {
                "hookEventName": "Stop",
                "workspacePaths": [str(self.workspace)],
                "conversationId": self.cid,
                "fullyIdle": True,
                "executionNum": self.step,
                "terminationReason": "NO_TOOL_CALL",
                "lastUserInput": prompt,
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
            self._emit_turn(prompt, "INIT_OK")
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
            self.calls.append((rid, prompt))
            self._emit_turn(prompt, "OK")
            (self.bridge_dir / "client_intents").mkdir(mode=0o700, exist_ok=True)
            (self.bridge_dir / "client_intents" / (rid + ".json")).write_text(
                json.dumps({"sha256": hashlib.sha256(prompt.encode()).hexdigest()}), encoding="utf-8"
            )
            (self.bridge_dir / "results" / (rid + ".json")).write_text(
                json.dumps({"status": "completed", "exit_code": 0, "result": {"ok": True}}),
                encoding="utf-8",
            )
            return {"ok": True}
        raise ValueError(op)


class AgFaultRecoveryTests(unittest.TestCase):
    def test_three_window_subprocess_fault_recovery_and_audit(self):
        with tempfile.TemporaryDirectory() as d:
            root = Path(d).resolve()
            ws = root / "ws"
            ws.mkdir()
            brain = root / "brain"
            brain.mkdir()
            bridge_dir = root / "bridge"
            for part in ("inbox", "processing", "results"):
                (bridge_dir / part).mkdir(parents=True)
            events_dir = root / "events"
            run_dir = root / "fault-run"
            cid = str(uuid.uuid4())
            project_id = "proj-fault-test"

            sidecar = _FakeSidecar(
                project_id=project_id,
                workspace=ws,
                brain=brain,
                bridge_dir=bridge_dir,
                events_dir=events_dir,
                cid=cid,
            )
            bridge = FileBridge(bridge_dir, timeout=2.0)

            # Wrap FileBridge + sidecar so bridge.reconcile() sees the intent/result written by sidecar.
            def dispatch_bridge(req: dict) -> dict:
                return sidecar(req)

            # Use FileBridge-compatible wrapper that also delegates reconcile/inspect_request.
            class _BridgeWrapper:
                def __init__(self, fb: FileBridge, sc: _FakeSidecar):
                    self.fb = fb
                    self.sc = sc
                    self.root = fb.root

                def __call__(self, req: dict) -> dict:
                    return self.sc(req)

                def reconcile(self, rid: str):
                    return self.fb.reconcile(rid)

                def inspect_request(self, rid: str) -> dict:
                    return self.fb.inspect_request(rid)

            bw = _BridgeWrapper(bridge, sidecar)
            adapter = AntigravityAdapter("local", "Multi-Harness", brain, bw)
            runner = AntigravityFaultRecoveryRunner(
                run_dir,
                project_id=project_id,
                workspaces=[ws],
                events_dir=events_dir,
                brain=brain,
                adapter=adapter,
                bridge=bw,
            )
            res = runner.run(per_turn_seconds=15.0)
            self.assertEqual(res["status"], "PASS")
            self.assertEqual(res["windows"]["unknown"]["process"]["exit_code"], 71)
            self.assertEqual(res["windows"]["accepted"]["process"]["exit_code"], 72)
            self.assertEqual(res["windows"]["pending"]["process"]["exit_code"], 70)
            self.assertEqual(len(sidecar.calls), 2)
            audited = runner.audit()
            self.assertEqual(audited["status"], "PASS")
            self.assertEqual(audited["attempts"], 2)

    def test_refuses_protected_directories(self):
        with tempfile.TemporaryDirectory() as d:
            root = Path(d).resolve()
            ws = root / "ws"
            ws.mkdir()
            brain = root / "brain"
            brain.mkdir()
            bridge_dir = root / "bridge"
            for part in ("inbox", "processing", "results"):
                (bridge_dir / part).mkdir(parents=True)
            b = FileBridge(bridge_dir)
            a = AntigravityAdapter("local", "Multi-Harness", brain, lambda _: {})
            for name in ("p3-delivery", "closeout-ag-52d1ae"):
                with self.assertRaises(PermissionError):
                    AntigravityFaultRecoveryRunner(
                        Path(__file__).resolve().parents[1] / ".local" / name,
                        project_id="p",
                        workspaces=[ws],
                        events_dir=root / "events",
                        brain=brain,
                        adapter=a,
                        bridge=b,
                    )


if __name__ == "__main__":
    unittest.main()
