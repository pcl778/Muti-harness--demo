import json
from pathlib import Path
import tempfile
import unittest
import uuid
from multi_harness.adapter import CodexAdapter, Outcome, RpcRejected, SessionRef, Unsupported
from multi_harness.antigravity import AntigravityAdapter, FileBridge


class AdapterTests(unittest.TestCase):
    def setUp(self):
        self.cid = str(uuid.uuid4())
        self.calls = []

    def rpc(self, method, params):
        self.calls.append((method, params))
        if method == "thread/start":
            return {"thread": {"id": self.cid}}
        if method == "turn/start":
            return {"turn": {"id": "turn-1"}}
        if method == "thread/read":
            return {"thread": {"id": self.cid, "status": {"type": "idle"},
                "turns": [{"status": "completed", "items": [
                    {"type": "userMessage", "id": "u", "content": [{"type": "text", "text": "hello"}]},
                    {"type": "agentMessage", "id": "a", "text": "world"}]}]}}
        raise AssertionError(method)

    def test_codex_create_and_send_are_receipts_not_completion(self):
        a = CodexAdapter("runner", "p", "/test", self.rpc)
        c = a.create("p", "hello")
        self.assertEqual(c.receipt.outcome, Outcome.ACCEPTED)
        self.assertEqual(c.session.native_id, self.cid)
        self.assertEqual(self.calls[0][1]["sandbox"], "read-only")
        self.assertEqual(a.send(c.session, "second").outcome, Outcome.ACCEPTED)
        self.assertEqual(self.calls[-1][1]["threadId"], self.cid)

    def test_history_and_status(self):
        a = CodexAdapter("r", "p", "/test", self.rpc)
        ref = a.register(self.cid)
        self.assertEqual([(x.role, x.text) for x in a.history(ref)], [("user", "hello"), ("assistant", "world")])
        self.assertEqual(a.status(ref), "idle")

    def test_scope_rejects_before_native_call(self):
        a = CodexAdapter("r", "p", "/test", self.rpc)
        with self.assertRaises(PermissionError):
            a.send(SessionRef("codex", "r", "other", self.cid), "hello")
        with self.assertRaises(PermissionError):
            a.create("other", "hello")
        self.assertEqual(self.calls, [])

    def test_timeout_no_retry(self):
        def rpc(m, p):
            self.calls.append(m)
            raise TimeoutError()
        a = CodexAdapter("r", "p", "/test", rpc)
        result = a.send(a.register(self.cid), "hello")
        self.assertEqual(result.outcome, Outcome.UNKNOWN)
        self.assertEqual(self.calls, ["turn/start"])

    def test_explicit_rejection(self):
        def rpc(m, p):
            raise RpcRejected()
        a = CodexAdapter("r", "p", "/test", rpc)
        self.assertEqual(a.send(a.register(self.cid), "x").outcome, Outcome.REJECTED)

    def test_unknown_extension(self):
        a = CodexAdapter("r", "p", "/test", self.rpc)
        with self.assertRaises(Unsupported):
            a.extension("not-supported")

    def test_antigravity_create_send_and_read(self):
        with tempfile.TemporaryDirectory() as root:
            p = Path(root) / self.cid / ".system_generated/logs"
            p.mkdir(parents=True)
            rows = [{"type":"USER_INPUT","content":"hello","status":"DONE"},
                    {"type":"PLANNER_RESPONSE","content":"world","status":"DONE"}]
            (p/"transcript.jsonl").write_text("\n".join(map(json.dumps, rows))+"\n{")
            def bridge(req):
                self.calls.append(req)
                return {"conversation_id": self.cid}
            a = AntigravityAdapter("r", "p", Path(root), bridge)
            c = a.create("p", "hello")
            self.assertEqual(c.receipt.outcome, Outcome.ACCEPTED)
            self.assertEqual(a.send(c.session, "second").outcome, Outcome.ACCEPTED)
            self.assertEqual(self.calls[-1]["conversation_id"], self.cid)
            self.assertEqual([m.text for m in a.history(c.session)], ["hello", "world"])
            self.assertEqual(a.status(c.session), "unknown")

    def test_bridge_timeout_leaves_single_request(self):
        with tempfile.TemporaryDirectory() as root:
            p=Path(root)
            for sub in ("inbox","processing","results"):
                (p/sub).mkdir()
            b=FileBridge(p, timeout=0.01)
            with self.assertRaises(TimeoutError):
                b({"op":"metadata","conversation_id":self.cid})
            self.assertEqual(len(list((p/"inbox").glob("*.json"))), 1)

    def test_antigravity_unrecognized_creation_is_unknown(self):
        with tempfile.TemporaryDirectory() as root:
            a=AntigravityAdapter("r","p",Path(root),lambda _: {"unexpected":True})
            c=a.create("p","hello")
            self.assertIsNone(c.session)
            self.assertEqual(c.receipt.outcome,Outcome.UNKNOWN)


if __name__ == "__main__":
    unittest.main()
