import json
import sqlite3
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from multi_harness import closeout as co
from multi_harness.codex_rpc import EventCursor


def turn(text, reply, index):
    return {"id":str(index), "status":"completed", "items":[
        {"type":"userMessage", "content":[{"type":"text","text":text}]},
        {"type":"agentMessage", "text":reply}]}


class ManualTests(unittest.TestCase):
    def test_manual(self):
        self.assertEqual(co.verify_manual([], [turn(co.prompt("abc"),"abc",1)],"abc"),"1")

    def test_single_line_ending(self):
        text = co.prompt("abc")
        self.assertEqual(co.verify_manual([], [turn(text+"\n","abc",1)],"abc"),"1")
        for suffix in ("\n\n"," ","\nextra"):
            with self.assertRaises(RuntimeError):
                co.verify_manual([], [turn(text+suffix,"abc",1)],"abc")

    def test_ambiguous_history(self):
        t = turn(co.prompt("abc"),"abc",1)
        for turns in ([],[t,t],[dict(t,status="inProgress")],[turn("abc","abc",1)],
                      [turn(co.prompt("abc"),"wrong",1)],
                      [dict(t,items=[{"type":"commandExecution"}]+t["items"])]):
            with self.assertRaises(RuntimeError):
                co.verify_manual([],turns,"abc")
        with self.assertRaises(RuntimeError):
            co.verify_manual(co.cursor([turn("old","old",0)]),[turn("new","old",0),t],"abc")

    def test_tool_scope(self):
        cmd = co.command(Path("private"),True)
        self.assertEqual(sum('"approve"' in item for item in cmd),1)
        self.assertFalse(any("send_message" in item for item in cmd))


class Transport:
    event_cursor = EventCursor("test",0)

    def __init__(self, run):
        self.run = run
        self.thread = dict(projectId="p",id="00000000-0000-4000-8000-000000000001",cwd=str(co.ROOT),ephemeral=False,
                           turns=[],status={"type":"idle"})

    def __call__(self,method,params):
        t = self.thread
        if method == "project/read":
            return {"project":{"id":"p","roots":[{"path":str(co.ROOT)}]}}
        if method == "thread/name/set":
            t["name"] = params["name"]
        if method == "config/read":
            settings = dict(command=str(co.LOCAL/"mcp-venv/bin/python"),cwd=str(co.ROOT),
                            enabled_tools=["get_message"],default_tools_approval_mode="prompt",
                            tools={"get_message":{"approval_mode":"approve"}},
                            args=["-m","multi_harness.coordinated_mailbox","--manifest",
                                  str(self.run/"codex.json")])
            return {"config":{"mcp_servers":{co.SERVER:settings}}}
        if method == "mcpServerStatus/list":
            return {"data":[{"name":co.SERVER,"tools":{"get_message":{}}}]}
        if method == "turn/start":
            text = params["input"][0]["text"]
            item = turn(text,"OK",len(t["turns"]))
            if co.FETCH in text:
                env = json.loads(text.splitlines()[-1])
                args = {k:env[k] for k in ("message_id","delivery_token")}
                with co.closing(co.Coordination(self.run/"runtime.sqlite")) as c:
                    data = c.read_from_active(co.WORKER,co.SessionRef("codex","local",co.PROJECT,t["id"]),
                                              args["delivery_token"],args["message_id"])
                item["items"].insert(1,dict(type="mcpToolCall",server=co.SERVER,tool="get_message",
                                           arguments=args,status="completed",result={"structuredContent":data}))
            t["turns"].append(item)
            return {"turn":item}
        return {"thread":t}


class OperatorTests(unittest.TestCase):
    def test_faults_and_release(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(co,"LOCAL",Path(tmp)):
            co.record(Path(tmp)/"codex-project.json",dict(project_id="p",root=str(co.ROOT)))
            run = Path(tmp)/"isolated"
            run.mkdir()
            rpc = Transport(run)
            op = co.Operator(run,rpc)
            op.matrix()
            with co.HostLock(op.db) as lock, co.closing(co.Coordination(op.db)) as c:
                with patch("builtins.print"):
                    op.ready(c)
                challenge = co.read(run/"ready.json")["challenge"]
                with self.assertRaises(RuntimeError):
                    op.release(c,lock,challenge)
                self.assertEqual(c._member(co.WORKER,op.session)["human"],1)
                rpc.thread["turns"].append(turn(co.prompt(challenge),challenge,2))
                with self.assertRaises(RuntimeError):
                    op.release(c,lock,"wrong")
                op.release(c,lock,challenge)
                with self.assertRaisesRegex(sqlite3.IntegrityError,"single read exhausted"):
                    c.db.execute("INSERT OR IGNORE INTO coord_mailbox_events SELECT * FROM coord_mailbox_events")
                with self.assertRaises(RuntimeError):
                    op.release(c,lock,challenge)
                self.assertEqual(len(rpc.thread["turns"]),4)
                rpc.thread["turns"][-1]["items"][1]["result"]["structuredContent"]["body"]="changed"
                with self.assertRaises(RuntimeError):
                    op.audit(c)
