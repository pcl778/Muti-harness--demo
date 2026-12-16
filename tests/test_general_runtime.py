import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch
import uuid

from multi_harness import general_mailbox as gm


class ProjectMailboxTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        root = Path(tmp.name).resolve()
        config = root/"config.json"
        config.write_bytes(b'{"mcpServers":{"existing":{"command":"old"}}}\n')
        self.original = config.read_bytes()
        changes = patch.multiple(gm, LOCAL=root, CONFIG=config)
        changes.start()
        self.addCleanup(changes.stop)
        self.run = gm.directory(uuid.uuid4())
        self.spec = gm.policy(self.run,"review","codex",2,300)

    def test_restore_exact_and_reject_unbound(self):
        approval = gm.stage(self.run,self.spec)
        self.assertEqual(gm.validate(self.run,approval),self.spec)
        self.assertEqual(gm.installed(self.run),self.spec)
        self.assertEqual(gm.read(gm.CONFIG)["mcpServers"]["existing"]["command"],"old")
        with self.assertRaises(FileNotFoundError):
            gm.resolve(self.run)
        gm.restore(self.run)
        self.assertEqual(gm.CONFIG.read_bytes(),self.original)
        with self.assertRaises(RuntimeError):
            gm.installed(self.run)

    def test_project_hooks_restore_and_untouched_stop(self):
        hooks = gm.CONFIG.with_name("hooks.json")
        original = b'{"existing":{"Stop":[]}}'
        hooks.write_bytes(original)
        spec = gm.policy(self.run,"file exchange","codex",2,300,True)
        gm.stage(self.run,spec)
        self.assertEqual(gm.read(hooks)["existing"],{"Stop":[]})
        self.assertIn("PreToolUse",gm.read(hooks)[spec["server"]])
        self.assertEqual(len(gm.installed(self.run)["tools"]),5)
        gm.restore(self.run)
        self.assertEqual(hooks.read_bytes(),original)
        self.assertEqual(gm.CONFIG.read_bytes(),self.original)

    def test_reject_policy_and_config_drift(self):
        approval = gm.stage(self.run,self.spec)
        (self.run/"policy.json").write_text(json.dumps(dict(self.spec,goal="another")))
        with self.assertRaises(RuntimeError):
            gm.validate(self.run,approval)
        gm.CONFIG.write_bytes(b"changed")
        with self.assertRaises(RuntimeError):
            gm.restore(self.run)
        self.assertEqual(gm.CONFIG.read_bytes(),b"changed")

    def test_budget_and_replay(self):
        for messages, seconds in [(True,10),(-1,5),(3,10),(1,301),(1,0)]:
            with self.assertRaises(RuntimeError):
                gm.policy(self.run,"x","codex",messages,seconds)
        gm.stage(self.run,self.spec)
        with self.assertRaises(FileExistsError):
            gm.stage(self.run,self.spec)
        other = gm.directory(uuid.uuid4())
        with self.assertRaises(RuntimeError):
            gm.stage(other,gm.policy(other,"x","antigravity",0,60))

    def test_symlink(self):
        self.run.symlink_to(gm.LOCAL)
        with self.assertRaises(RuntimeError):
            gm.directory(self.run.name[5:])


class LedgerTests(unittest.TestCase):
    def setUp(self):
        from dataclasses import asdict
        from multi_harness import general_runtime as gr
        self.gr = gr
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.run = Path(tmp.name).resolve()
        self.sessions = {w:gr.SessionRef(w,"local",gr.PROJECT,str(uuid.uuid4())) for w in gm.WORKERS}
        for w,s in self.sessions.items():
            gm.record(self.run/("accepted-"+w+".json"),dict(session=asdict(s)))
        self.c = gr.Coordination(self.run/"runtime.sqlite")
        self.addCleanup(self.c.close)

    def register(self,n=2,target="antigravity"):
        spec = gm.policy(self.run,"goal",target,n,60)
        self.gr.register(self.c,self.run,spec,self.sessions)
        return spec

    def test_exact_session(self):
        self.sessions["codex"] = self.sessions["antigravity"]
        with self.assertRaises(RuntimeError):
            self.register()

    def test_zero_peer_budget(self):
        self.register(0)
        for w,s in self.sessions.items():
            self.assertEqual(self.c.discover(self.gr.Principal(gm.PROJECT,w),s),())
        self.assertEqual(self.gr.status(self.c.db)["phases"],{"pending":1})

    def test_read_before_send_and_restart(self):
        import sqlite3
        from multi_harness.adapter import Receipt, Outcome
        from multi_harness.session_guard import SessionGuard
        from unittest.mock import Mock
        self.register()
        p = self.gr.Principal(gm.PROJECT,"antigravity")
        session = self.sessions[p.worker]
        native = Mock()
        guard = SessionGuard(native,session)
        guard.activate(native_idle=True,history_reconciled=True)
        lease = self.c.claim(p,guard)
        native.send.return_value = Receipt(lease.request_id,Outcome.ACCEPTED)
        self.c.submit(lease,guard)
        def send(mid):
            self.c.send_from_active(p,session,lease.request_id,mid,"codex","question")
        with self.assertRaises(sqlite3.IntegrityError):
            send("early")
        self.c.read_from_active(p,session,lease.request_id,lease.task)
        send("first")
        with self.assertRaises(sqlite3.IntegrityError):
            send("second")
        self.c.restart(gm.PROJECT,prior_executor_fenced=True)
        self.assertEqual(self.gr.status(self.c.db)["unresolved"],1)
        with self.assertRaises(PermissionError):
            send("late")
        self.assertEqual(native.send.call_count,1)
        self.assertEqual(self.gr.status(self.c.db)["acceptance"],"NOT_RUN")

    def test_native_event_pairing(self):
        s = self.sessions["codex"]
        task = {"message_id":"m","worker":"codex","request_id":"rid"}
        args = {"delivery_token":"rid","message_id":"m"}
        msg = dict(message_id="m",sender="host",recipient="codex",body="goal")
        event = dict(operation="read",message_id="m",request_id="rid",source_task="m",
                     native_id=s.native_id,actor="codex",harness="codex",runner="local",
                     project=s.project,body_sha256=gm.digest(b"goal"))
        def verify(data):
            self.gr.audit_calls([("get_message",args,msg)],[data],s,task,{"m":msg},"antigravity")
        verify(event)
        for key in ("request_id","body_sha256","native_id","runner","actor"):
            with self.assertRaises(RuntimeError):
                verify(dict(event,**{key:"invalid"}))

    def test_real_file_and_handoff_fencing(self):
        from multi_harness import artifact_mailbox as am
        from multi_harness.adapter import Outcome, Receipt
        from multi_harness.session_guard import SessionGuard, TerminalEvidence
        from unittest.mock import Mock
        spec = gm.policy(self.run,"goal","codex",2,300,True)
        self.gr.register(self.c,self.run,spec,self.sessions)
        am.initialize(self.run,spec,self.sessions)
        for i,w in enumerate(("codex","antigravity","codex")):
            p = self.gr.Principal(gm.PROJECT,w)
            session = self.sessions[w]
            bound = self.run/"runtime.sqlite",p,session
            adapter = Mock()
            g = SessionGuard(adapter,session)
            g.activate(native_idle=True,history_reconciled=True)
            lease = self.c.claim(p,g)
            rid = lease.request_id
            if i == 1:
                am.transfer(self.run,spec,lease)
            adapter.send.return_value = Receipt(rid,Outcome.ACCEPTED,"t"+str(i))
            self.c.submit(lease,g)
            with self.assertRaises(RuntimeError):
                am.access(self.run,bound,rid,i,"x")
            self.c.read_from_active(p,session,rid,lease.task)
            if i:
                self.assertEqual(am.access(self.run,bound,rid,i)["content"],"v"+str(i))
            if i < 2:
                self.assertEqual(am.access(self.run,bound,rid,i,"v"+str(i+1))["version"],i+1)
                self.c.send_from_active(p,session,rid,"msg"+str(i),
                                        "antigravity" if not i else "codex","note")
            else:
                with self.assertRaises(RuntimeError):
                    am.access(self.run,bound,rid,i,"stale owner")
            self.c.finish(lease,g,TerminalEvidence(session,rid,"t"+str(i),"completed","test"))
            with self.assertRaises(PermissionError):
                am.access(self.run,bound,rid,i)
        self.assertEqual((self.run/"workspace/review.txt").read_text(),"v2")


class ToolPairTests(unittest.TestCase):
    def test_parallel_with_intervening_record(self):
        from multi_harness.native_audit import ag_tool_pairs
        batch = dict(type="PLANNER_RESPONSE",status="DONE",tool_calls=[
            dict(name="mcp_srv_list_workers",args={}),
            dict(name="mcp_srv_send_message",args={"message_id":'"m"'})])
        reply = dict(type="GENERIC",status="DONE",content='a\nb\n{"message_id":"m","state":"pending"}')
        roster = dict(type="GENERIC",status="DONE",content="a\nb\ncodex")
        pairs = ag_tool_pairs([batch,dict(type="THOUGHT"),reply,roster],"srv")
        self.assertEqual(pairs[0][2],{"result":["codex"]})
        with self.assertRaises(RuntimeError):
            ag_tool_pairs([batch,reply,reply],"srv")

    def test_truncated_body_checks_prefix_and_utf8_bytes(self):
        from multi_harness.native_audit import TruncatedBody
        body = "a"*2047 + "中"
        cut = TruncatedBody('"'+body[:2047],4)
        self.assertTrue(cut.matches(body))
        self.assertFalse(cut.matches(body+"x"))
        self.assertFalse(cut.matches("b"+body[1:]))

    def test_reused_pid_and_current_owner(self):
        from multi_harness import general_runtime as gr
        import os
        with patch.object(gr,"process_start",return_value="current"):
            self.assertTrue(gr.fenced(dict(pid=os.getpid(),process_start="old")))
            self.assertFalse(gr.fenced(dict(pid=os.getpid(),process_start="current")))
            self.assertFalse(gr.fenced(dict(pid=os.getpid())))

    def test_expected_denial_is_not_a_generic_success(self):
        from multi_harness.native_audit import ag_tool_pairs
        call = dict(type="PLANNER_RESPONSE",status="DONE",tool_calls=[
            dict(name="mcp_srv_list_workers",args={})])
        error = dict(type="GENERIC",status="ERROR",content=(
            "a\nb\nEncountered error in step execution: tool call denied by pre-tool hook: "
            "Blocked by Multi-Harness PreToolUse policy: tool 'mcp_srv_list_workers' not in session allowlist"))
        with self.assertRaises(RuntimeError):
            ag_tool_pairs([call,error],"srv")
        self.assertEqual(ag_tool_pairs([call,error],"srv",denied_discovery=True)[0][2],{"denied":True})
        with self.assertRaises(RuntimeError):
            ag_tool_pairs([call,dict(error,content="a\nb\nother failure")],"srv",denied_discovery=True)

    def test_artifact_text_result_only_one_json_object(self):
        from multi_harness.native_audit import codex_calls
        part = dict(type="text",text='{"version":2}')
        item = dict(type="mcpToolCall",tool="read_artifact",server="srv",arguments={},
                    status="completed",result=dict(content=[part],structuredContent=None))
        turn = dict(status="completed",items=[dict(type="userMessage",content=[dict(text="x")]),
                                             item,dict(type="agentMessage",text="done")])
        self.assertEqual(codex_calls(turn,"x",server="srv")[0][2],{"version":2})
        item["result"]["content"].append(part)
        with self.assertRaises(ValueError):
            codex_calls(turn,"x",server="srv")
