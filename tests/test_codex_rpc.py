import sys
import tempfile
import unittest
from multi_harness.codex_rpc import StdioRpc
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
