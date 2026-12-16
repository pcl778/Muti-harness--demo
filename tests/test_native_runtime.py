import tempfile
import unittest
from pathlib import Path

from multi_harness.adapter import Outcome, Receipt, SessionRef
from multi_harness.coordination import Coordination
from multi_harness.message_store import Principal
from multi_harness.native_audit import codex_calls
from multi_harness.native_runtime import PROJECT, SERVER, resume_pending
from multi_harness.session_guard import SessionGuard, TerminalEvidence


class NativeRuntimeTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.c = Coordination(Path(tmp.name) / "runtime.sqlite")
        self.addCleanup(self.c.close)
        self.c.configure(PROJECT, parallel=2, budget=3, delegates=0, hops=2)
        self.host, self.cod, self.ag = (Principal(PROJECT, w) for w in ("host", "codex", "antigravity"))
        for member, peer in ((self.host, self.cod), (self.cod, self.ag), (self.ag, self.cod)):
            session = SessionRef(member.worker, "local", PROJECT, member.worker)
            self.c.register(member, session, peers=[peer.worker])
            if member == self.cod:
                self.guard = SessionGuard(self, session)
                self.guard.activate(native_idle=True, history_reconciled=True)
        self.c.seed(self.host, "root", "codex", "question")

    def send(self, session, prompt, *, request_id):
        return Receipt(request_id, Outcome.ACCEPTED, "turn")

    def test_only_previously_unsent_tail_can_resume(self):
        lease = self.c.claim(self.cod, self.guard)
        with self.assertRaises(RuntimeError):
            resume_pending(self.c)
        self.c.restart(PROJECT, prior_executor_fenced=True)
        self.assertEqual(resume_pending(self.c), 0)
        lease = self.c.claim(self.cod, self.guard)
        self.c.submit(lease, self.guard)
        self.c.send_from_active(self.cod, self.guard.session, lease.request_id, "question",
                                "antigravity", "payload")
        with self.assertRaises(RuntimeError):
            resume_pending(self.c)
        self.c.finish(lease, self.guard, TerminalEvidence(self.guard.session, lease.request_id,
                                                        "turn", "completed", "test"))
        self.assertEqual(resume_pending(self.c), 1)
        self.c.takeover(self.cod, self.guard)
        with self.assertRaises(RuntimeError):
            resume_pending(self.c)

    def test_restart_does_not_resume_unknown_or_completed_only(self):
        lease = self.c.claim(self.cod, self.guard)
        self.c.submit(lease, self.guard)
        self.c.restart(PROJECT, prior_executor_fenced=True)
        with self.assertRaises(RuntimeError):
            resume_pending(self.c)
        self.c.reconcile(self.cod, self.guard.session, "root", lease.request_id,
                         result="completed", evidence="verified", authoritative=True,
                         prior_executor_fenced=True)
        with self.assertRaises(RuntimeError):
            resume_pending(self.c)

    def test_audit_rejects_other_server_and_changed_input(self):
        call = {"type": "mcpToolCall", "tool": "get_message", "status": "completed",
                "server": SERVER, "arguments": {}, "result": {"structuredContent": {}}}
        turn = {"status": "completed", "items": [
            {"type": "userMessage", "content": [{"text": "expected"}]},
            call, {"type": "agentMessage", "text": "done"}]}
        self.assertEqual(codex_calls(turn, "expected")[0][0], "get_message")
        with self.assertRaises(RuntimeError):
            codex_calls(turn, "other")
        call["server"] = "other"
        with self.assertRaises(RuntimeError):
            codex_calls(turn, "expected")
