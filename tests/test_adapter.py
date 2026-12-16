import json
from pathlib import Path
import tempfile
import unittest
import uuid
from multi_harness.adapter import CodexAdapter, Outcome, RpcRejected, SessionRef, Unsupported
from multi_harness.antigravity import AntigravityAdapter, FileBridge, TranscriptGap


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

    def test_bridge_late_receipt_reconciles_same_id_without_republication(self):
        with tempfile.TemporaryDirectory() as root:
            p=Path(root)
            for sub in ("inbox","processing","results"):
                (p/sub).mkdir()
            rid=uuid.uuid4().hex
            request={"op":"create","prompt":"hello","request_id":rid}
            b=FileBridge(p, timeout=0.01)
            with self.assertRaises(TimeoutError):
                b(request)
            req=p/"inbox"/(rid+".json")
            self.assertTrue(req.exists())
            req.rename(p/"processing"/req.name)
            self.assertIsNone(b.reconcile(rid))
            payload={"response":{"newConversation":{"conversationId":self.cid}}}
            (p/"results"/req.name).write_text(json.dumps({"status":"completed","exit_code":0,"result":payload}))
            self.assertEqual(FileBridge(p, timeout=1)(request),payload)
            self.assertFalse(req.exists())
            with self.assertRaises(ValueError):
                b({**request,"prompt":"different"})

    def test_nested_create_receipt_and_send_id(self):
        with tempfile.TemporaryDirectory() as root:
            def bridge(req):
                self.calls.append(req)
                return {"response":{"newConversation":{"conversationId":self.cid}}}
            a=AntigravityAdapter("r","p",Path(root),bridge)
            rid=uuid.uuid4().hex
            c=a.create("p","hello",request_id=rid)
            self.assertEqual(c.session.native_id,self.cid)
            self.assertEqual(c.receipt.request_id,rid)
            self.assertEqual(self.calls[0]["request_id"],rid)
            rid2=uuid.uuid4().hex
            self.assertEqual(a.send(c.session,"second",request_id=rid2).request_id,rid2)
            self.assertEqual(self.calls[-1]["request_id"],rid2)

    def test_incremental_pages_partial_line_and_rotation(self):
        with tempfile.TemporaryDirectory() as root:
            p=Path(root)/self.cid/".system_generated/logs"
            p.mkdir(parents=True)
            f=p/"transcript.jsonl"
            row1=json.dumps({"type":"USER_INPUT","content":"one"})
            row2=json.dumps({"type":"PLANNER_RESPONSE","content":"two"})
            f.write_text(row1+"\n"+row2[:15])
            a=AntigravityAdapter("r","p",Path(root),lambda _: {})
            s=a.register(self.cid)
            cur,batch=a.read_page(s)
            self.assertEqual([m.text for m in batch],["one"])
            cur2,batch=a.read_page(s,cur)
            self.assertEqual(cur2,cur)
            self.assertEqual(batch,())
            with f.open("a") as out:
                out.write(row2[15:]+"\n")
            cur,batch=a.read_page(s,cur)
            self.assertEqual([m.text for m in batch],["two"])
            f.rename(p/"old.jsonl")
            f.write_text(row1+"\n")
            with self.assertRaises(TranscriptGap):
                a.read_page(s,cur)

    def test_paged_read_can_reach_beyond_old_eight_mib_limit(self):
        with tempfile.TemporaryDirectory() as root:
            p=Path(root)/self.cid/".system_generated/logs"
            p.mkdir(parents=True)
            f=p/"transcript.jsonl"
            filler=(json.dumps({"type":"ignored","content":"x"*8192})+"\n")
            with f.open("w") as out:
                for _ in range(1100):
                    out.write(filler)
                out.write(json.dumps({"type":"PLANNER_RESPONSE","content":"end"})+"\n")
            a=AntigravityAdapter("r","p",Path(root),lambda _: {})
            s=a.register(self.cid)
            cur=None
            observed=[]
            for _ in range(32):
                next_cur,batch=a.read_page(s,cur)
                observed.extend(m.text for m in batch)
                if next_cur==cur:break
                cur=next_cur
            self.assertEqual(observed,["end"])
            self.assertGreater(cur.offset,8*1024*1024)

    def test_read_observations_decodes_mcp_tool_calls_and_inspect_request(self):
        with tempfile.TemporaryDirectory() as root:
            root_path=Path(root)
            p=root_path/self.cid/".system_generated/logs"
            p.mkdir(parents=True)
            f=p/"transcript.jsonl"
            rid=uuid.uuid4().hex
            row1=json.dumps({
                "step_index":1,"type":"PLANNER_RESPONSE","status":"DONE",
                "created_at":"2026-12-14T06:00:00Z",
                "tool_calls":[{"name":"mcp_mh_p3_mailbox_get_message",
                               "args":{"message_id":json.dumps("m1"),
                                       "delivery_token":json.dumps(rid)}}],
            })
            row2=json.dumps({
                "step_index":2,"type":"PLANNER_RESPONSE","status":"DONE",
                "content":"final answer",
                "tool_calls":[{"name":"mcp_mh_p3_mailbox_send_message",
                               "args":{"recipient":json.dumps("codex"),
                                       "message_id":json.dumps("m2"),
                                       "body":json.dumps("reply"),
                                       "delivery_token":json.dumps(rid)}}],
            })
            f.write_text(row1+"\n"+row2+"\n")
            a=AntigravityAdapter("r","p",root_path,lambda _: {})
            s=a.register(self.cid)
            cur,msgs,tools=a.read_observations(s)
            self.assertEqual([m.text for m in msgs],["final answer"])
            self.assertEqual(len(tools),2)
            self.assertEqual(tools[0].name,"mcp_mh_p3_mailbox_get_message")
            self.assertEqual(tools[0].args,{"message_id":"m1","delivery_token":rid})
            self.assertEqual(tools[1].args["recipient"],"codex")

            bridge_dir=root_path/"bridge"
            for part in ("inbox","processing","results"):
                (bridge_dir/part).mkdir(parents=True)
            b=FileBridge(bridge_dir,timeout=0.5)
            self.assertEqual(b.inspect_request(rid)["state"],"unknown_request")
            (bridge_dir/"client_intents").mkdir(mode=0o700,exist_ok=True)
            (bridge_dir/"client_intents"/(rid+".json")).write_text(json.dumps({"sha256":"0"*64}))
            self.assertEqual(b.inspect_request(rid)["state"],"intent_only")
            (bridge_dir/"inbox"/(rid+".json")).write_text("{}")
            self.assertEqual(b.inspect_request(rid)["state"],"in_flight_inbox")
            (bridge_dir/"inbox"/(rid+".json")).unlink()
            (bridge_dir/"processing"/(rid+".json")).write_text("{}")
            self.assertEqual(b.inspect_request(rid)["state"],"in_flight_processing")
            (bridge_dir/"processing"/(rid+".json")).unlink()
            (bridge_dir/"results"/(rid+".json")).write_text(json.dumps({"status":"completed","exit_code":0,"result":{}}))
            self.assertEqual(b.inspect_request(rid)["state"],"completed")


if __name__ == "__main__":
    unittest.main()
