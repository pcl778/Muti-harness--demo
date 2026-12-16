"""Runtime + official MCP subprocess integration.

The adapters are deterministic test doubles, not native Harnesses or models.
Only the initial root is seeded by the host. All subsequent messages originate
from MCP tool calls in the simulated recipient; Runtime alone wakes each lane.
"""
from __future__ import annotations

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
from multi_harness.runtime import Lane, Runtime
from multi_harness.session_guard import SessionGuard, TerminalEvidence


@unittest.skipUnless(importlib.util.find_spec("mcp"), "official MCP SDK required")
class RuntimeMcpTests(unittest.TestCase):
    def test_automatic_queue_roundtrip_through_real_stdio_servers(self):
        from mcp import ClientSession, StdioServerParameters
        from mcp.client.stdio import stdio_client
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp)
            db=root/"runtime.sqlite"
            c=Coordination(db)
            try:
                project="runtime-test"
                host,a,b=(Principal(project,w) for w in ("host","a","b"))
                refs={p:SessionRef("simulated","local",project,"session-"+p.worker)
                      for p in (host,a,b)}
                c.configure(project,parallel=2,budget=3,delegates=0,hops=2)
                for p,allowed in ((host,["a"]),(a,["b"]),(b,["a"])):
                    c.register(p,refs[p],peers=allowed)
                # The test controller never sends peer messages or claims them.
                c.seed(host,"root","a","initial task")

                class ClientAdapter:
                    def __init__(self,p):
                        self.p=p
                        self.calls=[]
                        manifest=root/(p.worker+".json")
                        ref=refs[p]
                        manifest.write_text(json.dumps({"database":str(db),
                            "project":p.project,"worker":p.worker,
                            "harness":ref.harness,"runner":ref.runner,
                            "native_id":ref.native_id}))
                        self.params=StdioServerParameters(command=sys.executable,
                            args=["-m","multi_harness.coordinated_mailbox",
                                  "--manifest",str(manifest)],
                            cwd=str(Path(__file__).resolve().parents[1]))

                    def send(self,session,prompt,*,request_id=None):
                        envelope=json.loads(prompt.splitlines()[-1])
                        if (envelope["recipient"]!=self.p.worker
                                or envelope["delivery_token"]!=request_id
                                or "body" in envelope):
                            raise AssertionError("notification must not inject peer body")
                        mid=envelope["message_id"]
                        self.calls.append(mid)
                        async def interact():
                            async with stdio_client(self.params) as (rd,wr):
                                async with ClientSession(rd,wr) as cli:
                                    await cli.initialize()
                                    async def call(tool,arguments):
                                        r=await cli.call_tool(tool,arguments)
                                        if r.isError:
                                            raise AssertionError(str(r.content))
                                        return r.structuredContent
                                    message=await call("get_message",{
                                        "message_id":mid,"delivery_token":request_id})
                                    if self.p==a and mid=="root":
                                        if message["body"]!="initial task":
                                            raise AssertionError("wrong initial task")
                                        result=await call("send_message",{
                                            "recipient":"b","message_id":"question",
                                            "body":"Review 19 + 42","delivery_token":request_id})
                                        if result["state"]!="pending":
                                            raise AssertionError("not enqueued")
                                    elif self.p==b and mid=="question":
                                        if message["body"]!="Review 19 + 42":
                                            raise AssertionError("wrong peer message")
                                        await call("send_message",{"recipient":"a",
                                            "message_id":"answer","body":"61",
                                            "delivery_token":request_id})
                                    elif self.p==a and mid=="answer":
                                        if message["body"]!="61":
                                            raise AssertionError("wrong reply")
                                    else:
                                        raise AssertionError("unexpected delivery")
                        asyncio.run(interact())
                        return Receipt(request_id,Outcome.ACCEPTED,"sim-"+request_id)

                adapters={p:ClientAdapter(p) for p in (a,b)}
                lanes=[]
                for p in (a,b):
                    g=SessionGuard(adapters[p],refs[p])
                    g.activate(native_idle=True,history_reconciled=True)
                    def prepare(lease,session=refs[p]):
                        return lambda l,r:TerminalEvidence(session,r.request_id,
                            r.native_turn_id,"completed","simulated terminal")
                    lanes.append(Lane(p,g,lambda:True,prepare))
                rt=Runtime(db,tuple(lanes),parallel=2,poll_seconds=.03,
                           lease_seconds=20,task_seconds=10)
                self.assertEqual(rt.run(max_seconds=6),3)
                self.assertEqual(adapters[a].calls,["root","answer"])
                self.assertEqual(adapters[b].calls,["question"])
                for mid,sender,recipient in (("question","a","b"),("answer","b","a")):
                    events=c.mailbox_events(project,mid)
                    self.assertEqual([(x["operation"],x["actor"]) for x in events],
                                     [("send",sender),("read",recipient)])
                    self.assertEqual(events[0]["body_sha256"],events[1]["body_sha256"])
                    self.assertEqual(c.inspect(project,mid)["phase"],"completed")
                self.assertEqual(c.inspect(project,"answer")["parent"],"question")
                self.assertEqual(c.db.execute("SELECT count(*) FROM messages").fetchone()[0],3)
                self.assertEqual(c.db.execute("SELECT count(*) FROM dispatch_attempts").fetchone()[0],3)
            finally:
                c.close()


if __name__=="__main__":
    unittest.main()
