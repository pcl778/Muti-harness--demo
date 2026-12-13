import sys
import tempfile
import unittest
from multi_harness.codex_rpc import StdioRpc, EventGap
from multi_harness.adapter import RpcRejected

SERVER = r'''
import sys,json
def emit(v):
    print(json.dumps(v),flush=True)
for line in sys.stdin:
    v=json.loads(line)
    if v.get("method")=="initialize":
        emit({"id":v["id"],"result":{}})
    elif v.get("method")=="thread/read":
        emit({"method":"test/event","params":{}})
        emit({"id":v["id"],"result":{"thread":{"id":"test"}}})
    elif v.get("method")=="events":
        emit({"id":v["id"],"result":{}})
        for i in range(5): emit({"method":"event","params":{"n":i}})
        emit({"id":"approval","method":"approval/request","params":{}})
    elif v.get("id")=="approval" and "error" in v:
        emit({"method":"approval/rejected","params":{}})
    elif v.get("method")=="reject":
        emit({"id":v["id"],"error":{"code":-32602}})
    elif v.get("method")=="silent":
        pass
'''


class RpcTests(unittest.TestCase):
    def test_request_and_explicit_rejection(self):
        with tempfile.TemporaryDirectory() as d:
            with StdioRpc([sys.executable,"-u","-c",SERVER],d) as rpc:
                self.assertEqual(rpc("thread/read",{})["thread"]["id"],"test")
                self.assertEqual(rpc.events[-1]["method"],"test/event")
                with self.assertRaises(RpcRejected):
                    rpc("reject",{})
                self.assertEqual(rpc("thread/read",{})["thread"]["id"],"test")

    def test_timeout_requires_reconciliation(self):
        with tempfile.TemporaryDirectory() as d:
            with StdioRpc([sys.executable,"-u","-c",SERVER],d,timeout=1) as rpc:
                with self.assertRaises(TimeoutError):
                    rpc("silent",{})
                with self.assertRaises(RuntimeError):
                    rpc("thread/read",{})

    def test_idle_events_and_approval_denial(self):
        with tempfile.TemporaryDirectory() as d:
            with StdioRpc([sys.executable,"-u","-c",SERVER],d) as rpc:
                rpc("events",{})
                cursor=0
                methods=[]
                for _ in range(6):
                    cursor, records=rpc.events_since(cursor,wait=1)
                    methods.extend(e["method"] for _,e in records)
                    if "approval/rejected" in methods: break
                self.assertEqual(methods,["event"]*5+["approval/rejected"])

    def test_overflow_is_explicit(self):
        with tempfile.TemporaryDirectory() as d:
            with StdioRpc([sys.executable,"-u","-c",SERVER],d,event_capacity=2) as rpc:
                rpc("events",{})
                import time
                deadline=time.monotonic()+2
                while time.monotonic()<deadline:
                    if rpc.events and rpc.events[-1]["method"]=="approval/rejected": break
                    time.sleep(.01)
                self.assertEqual(rpc.events[-1]["method"],"approval/rejected")
                with self.assertRaises(EventGap):
                    rpc.events_since(0)
