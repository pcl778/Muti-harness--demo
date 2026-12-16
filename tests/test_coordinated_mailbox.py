"""Integration between the official MCP tools and the existing coordination ledger."""
import asyncio
import importlib.util
import json
from pathlib import Path
import sys
import tempfile
import unittest

from multi_harness.adapter import Outcome, Receipt, SessionRef
from multi_harness.coordination import Coordination
from multi_harness.message_store import Principal
from multi_harness.session_guard import SessionGuard, TerminalEvidence


class Native:
    def __init__(self):
        self.calls = []
    def send(self, session, prompt, *, request_id=None):
        self.calls.append((session, prompt, request_id))
        return Receipt(request_id, Outcome.ACCEPTED, "turn-" + request_id)


class CoordinatedTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.db = self.root / "mailbox.sqlite"
        self.c = Coordination(self.db)
        self.p = "project"
        self.host, self.a, self.b = [Principal(self.p, w) for w in ("host","a","b")]
        self.sessions = {p: SessionRef("test","local",self.p,"native-"+p.worker)
                         for p in (self.host,self.a,self.b)}
        self.c.configure(self.p, parallel=2, budget=4, delegates=0, hops=2)
        for p, peers in ((self.host,["a"]), (self.a,["b"]), (self.b,["a"])):
            self.c.register(p,self.sessions[p],peers=peers)
        self.guards = {p: SessionGuard(Native(),self.sessions[p]) for p in (self.a,self.b)}
        for g in self.guards.values():
            g.activate(native_idle=True,history_reconciled=True)
        self.c.seed(self.host,"root","a","assigned goal")

    def tearDown(self):
        self.c.close()
        self.tmp.cleanup()

    def start(self,p):
        l = self.c.claim(p,self.guards[p])
        self.assertIsNotNone(l)
        r = self.c.submit(l,self.guards[p])
        self.assertEqual(r.outcome,Outcome.ACCEPTED)
        return l,r

    def finish(self,p,l,r):
        self.c.finish(l,self.guards[p],TerminalEvidence(self.sessions[p],r.request_id,
                      r.native_turn_id,"completed","simulated native evidence"))

    def send(self,p,l,mid,target,body="review"):
        return self.c.send_from_active(p,self.sessions[p],l.request_id,mid,target,body)

    def test_active_send_atomically_creates_schedulable_peer_task(self):
        a,ar=self.start(self.a)
        self.assertEqual(self.send(self.a,a,"m1","b"),"m1")
        self.assertEqual(self.send(self.a,a,"m1","b"),"m1")
        with self.assertRaises(ValueError):
            self.send(self.a,a,"m1","b","different")
        self.assertEqual(self.c.inspect(self.p,"m1")["parent"],"root")
        self.assertEqual(self.c.store.get(self.b,"m1").state,"pending")
        b,br=self.start(self.b)
        self.assertEqual(b.task,"m1")
        self.assertEqual(self.send(self.b,b,"reply","a"),"reply")
        self.assertIsNone(self.c.claim(self.a,self.guards[self.a]))
        self.finish(self.a,a,ar)
        self.finish(self.b,b,br)
        reply,rr=self.start(self.a)
        self.assertEqual(reply.task,"reply")
        with self.assertRaises(RuntimeError):
            self.send(self.a,reply,"more","b")
        self.finish(self.a,reply,rr)
        self.assertEqual(self.c.inspect(self.p,"reply")["parent"],"m1")

    def test_origin_and_takeover_fence(self):
        a,ar=self.start(self.a)
        with self.assertRaises(PermissionError):
            self.c.send_from_active(self.a,self.sessions[self.b],a.request_id,"bad","b","x")
        with self.assertRaises(PermissionError):
            self.c.send_from_active(self.b,self.sessions[self.b],a.request_id,"bad","a","x")
        with self.assertRaises(PermissionError):
            self.send(self.a,a,"bad","host")
        self.c.takeover(self.a,self.guards[self.a])
        with self.assertRaises(PermissionError):
            self.send(self.a,a,"bad","b")
        self.assertIsNone(self.c.store._read(self.p,"bad"))
        self.finish(self.a,a,ar)

    def test_expired_or_completed_ticket_cannot_enqueue(self):
        a,ar=self.start(self.a)
        self.finish(self.a,a,ar)
        with self.assertRaises(PermissionError):
            self.send(self.a,a,"late","b")
        self.assertIsNone(self.c.store._read(self.p,"late"))

    def test_early_native_send_during_submitting_is_atomic(self):
        # The actual model may call MCP before the host sees the native receipt.
        original=self.guards[self.a].adapter.send
        def early(session,prompt,*,request_id=None):
            other=Coordination(self.db)
            try:
                self.assertEqual(other.inspect(self.p,"root")["phase"],"submitting")
                self.assertEqual(other.send_from_active(self.a,session,request_id,
                                     "early","b","actual early data"),"early")
            finally:
                other.close()
            return original(session,prompt,request_id=request_id)
        self.guards[self.a].adapter.send=early
        self.start(self.a)
        self.assertEqual(self.c.inspect(self.p,"early")["phase"],"pending")
        self.assertEqual(self.c.store.get(self.b,"early").state,"pending")

    def test_expired_active_ticket_cannot_send(self):
        a,ar=self.start(self.a)
        self.c.db.execute("UPDATE coord_tasks SET until_ns=0 WHERE project=? AND message_id=?",
                          (self.p,"root"))
        with self.assertRaises(PermissionError):
            self.send(self.a,a,"late","b")
        self.assertIsNone(self.c.store._read(self.p,"late"))

    def test_read_evidence_is_bound_to_exact_active_request(self):
        import hashlib
        a,ar=self.start(self.a)
        self.send(self.a,a,"m1","b")
        b,br=self.start(self.b)
        with self.assertRaises(PermissionError):
            self.c.read_from_active(self.b,self.sessions[self.b],a.request_id,"m1")
        with self.assertRaises(PermissionError):
            self.c.read_from_active(self.b,self.sessions[self.b],b.request_id,"root")
        with self.assertRaises(PermissionError):
            self.c.read_from_active(self.b,self.sessions[self.a],b.request_id,"m1")
        self.assertEqual([x["operation"] for x in self.c.mailbox_events(self.p,"m1")],["send"])
        for _ in range(2):
            self.assertEqual(self.c.read_from_active(self.b,self.sessions[self.b],
                                  b.request_id,"m1")["body"],"review")
        events=self.c.mailbox_events(self.p,"m1")
        self.assertEqual(len(events),2)
        send,read=events
        self.assertEqual((send["actor"],send["source_task"],send["request_id"]),
                         ("a","root",a.request_id))
        self.assertEqual((read["actor"],read["source_task"],read["request_id"]),
                         ("b","m1",b.request_id))
        self.assertEqual(send["body_sha256"],read["body_sha256"])
        self.assertEqual(read["body_sha256"],hashlib.sha256(b"review").hexdigest())
        self.c.takeover(self.b,self.guards[self.b])
        with self.assertRaises(PermissionError):
            self.c.read_from_active(self.b,self.sessions[self.b],b.request_id,"m1")
        self.finish(self.b,b,br)
        with self.assertRaises(PermissionError):
            self.c.read_from_active(self.b,self.sessions[self.b],b.request_id,"m1")

    def test_early_read_then_unknown_blocks_nondelivery(self):
        from multi_harness.adapter import Receipt
        original=self.guards[self.a].adapter.send
        def early(session,prompt,*,request_id=None):
            self.assertEqual(self.c.read_from_active(self.a,session,request_id,"root")["body"],
                             "assigned goal")
            return Receipt(request_id,Outcome.UNKNOWN)
        self.guards[self.a].adapter.send=early
        l=self.c.claim(self.a,self.guards[self.a])
        self.assertEqual(self.c.submit(l,self.guards[self.a]).outcome,Outcome.UNKNOWN)
        self.assertEqual(self.c.inspect(self.p,"root")["phase"],"unknown")
        self.assertEqual(len(self.c.mailbox_events(self.p,"root")),1)
        with self.assertRaisesRegex(RuntimeError,"retained mailbox activity"):
            self.c.reconcile(self.a,self.sessions[self.a],"root",l.request_id,
                             result="not_delivered",evidence="contradictory finding",
                             authoritative=True,prior_executor_fenced=True)

    def test_read_event_and_response_fail_closed_on_rollback(self):
        import sqlite3
        a,ar=self.start(self.a)
        self.c.db.execute("""CREATE TRIGGER fail_read BEFORE INSERT ON coord_mailbox_events
            WHEN NEW.operation='read' BEGIN SELECT RAISE(ABORT,'test rollback'); END""")
        with self.assertRaises(sqlite3.IntegrityError):
            self.c.read_from_active(self.a,self.sessions[self.a],a.request_id,"root")
        self.assertEqual(self.c.mailbox_events(self.p,"root"),())

    def test_failed_task_insert_rolls_back_envelope(self):
        a,ar=self.start(self.a)
        self.c.db.execute("""CREATE TRIGGER fail_peer BEFORE INSERT ON coord_tasks
            WHEN NEW.message_id='fail' BEGIN SELECT RAISE(ABORT,'test rollback'); END""")
        import sqlite3
        with self.assertRaises(sqlite3.IntegrityError):
            self.send(self.a,a,"fail","b")
        self.assertIsNone(self.c.store._read(self.p,"fail"))
        self.assertIsNone(self.c._task(self.p,"fail"))
        self.assertEqual(self.c.mailbox_events(self.p,"fail"),())

    @unittest.skipUnless(importlib.util.find_spec("mcp"), "official MCP SDK required")
    def test_official_stdio_client_can_enqueue_and_receive_reply(self):
        from mcp import ClientSession, StdioServerParameters
        from mcp.client.stdio import stdio_client
        a,ar=self.start(self.a)
        def params(p):
            session=self.sessions[p]
            path=self.root/(p.worker+".json")
            path.write_text(json.dumps({"database":str(self.db),"project":self.p,
                "worker":p.worker,"harness":session.harness,"runner":session.runner,
                "native_id":session.native_id}))
            return StdioServerParameters(command=sys.executable,args=[
                "-m","multi_harness.coordinated_mailbox","--manifest",str(path)],
                cwd=str(Path(__file__).resolve().parents[1]))
        async def scenario():
            async with stdio_client(params(self.a)) as (read,write):
                async with ClientSession(read,write) as client:
                    await client.initialize()
                    tools={t.name for t in (await client.list_tools()).tools}
                    self.assertEqual(tools,{"list_workers","send_message","get_message"})
                    denied=await client.call_tool("send_message",{"recipient":"b","message_id":"bad",
                        "body":"x","delivery_token":"wrong"})
                    self.assertTrue(denied.isError)
                    good=await client.call_tool("send_message",{"recipient":"b","message_id":"m1",
                        "body":"request","delivery_token":a.request_id})
                    self.assertFalse(good.isError)
                    self.assertEqual(good.structuredContent["state"],"pending")
                    b,br=self.start(self.b)
                    async with stdio_client(params(self.b)) as (rd,wr):
                        async with ClientSession(rd,wr) as peer:
                            await peer.initialize()
                            received=await peer.call_tool("get_message",{"message_id":"m1","delivery_token":b.request_id})
                            self.assertFalse(received.isError)
                            self.assertEqual(received.structuredContent["body"],"request")
                            response=await peer.call_tool("send_message",{"recipient":"a","message_id":"m2",
                                "body":"answer","delivery_token":b.request_id})
                            self.assertFalse(response.isError)
                    self.finish(self.a,a,ar)
                    self.finish(self.b,b,br)
                    l,r=self.start(self.a)
                    answer=await client.call_tool("get_message",{"message_id":"m2","delivery_token":l.request_id})
                    self.assertFalse(answer.isError)
                    self.assertEqual(answer.structuredContent["body"],"answer")
                    self.finish(self.a,l,r)
        asyncio.run(scenario())
        self.assertEqual(self.c.inspect(self.p,"m2")["phase"],"completed")
        for mid,sender,recipient in (("m1","a","b"),("m2","b","a")):
            events=self.c.mailbox_events(self.p,mid)
            self.assertEqual([(x["operation"],x["actor"]) for x in events],
                             [("send",sender),("read",recipient)])
            self.assertEqual(events[0]["body_sha256"],events[1]["body_sha256"])
        self.assertIsNone(self.c.store._read(self.p,"bad"))


if __name__=="__main__":
    unittest.main()
