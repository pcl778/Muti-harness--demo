import sys
import threading
import time
import tempfile
import unittest
from multi_harness.codex_rpc import StdioRpc, EventCursor, EventGap
from multi_harness.adapter import RpcRejected

SERVER = r'''
import sys,json
def emit(v):
    print(json.dumps(v),flush=True)
for line in sys.stdin:
    v=json.loads(line)
    if v.get("method")=="initialize":
        emit({"id":v["id"],"result":{}})
    elif v.get("method")=="burst":
        for text in v["params"]["texts"]:
            sys.stdout.buffer.write(('{"method":"'+text+'"}\n').encode("utf-8"))
        emit({"id":v["id"],"result":{"done":True}})
    elif v.get("method")=="oversize":
        emit({"id":v["id"],"result":{}})
        sys.stdout.buffer.write(b"x"*257)
        sys.stdout.buffer.flush()
    elif v.get("method")=="null-event":
        emit({"id":None,"method":"test/null","params":{}})
        emit({"id":v["id"],"result":{}})
    elif v.get("method")=="bad-error":
        emit({"id":v["id"],"error":"invalid"})
    elif v.get("method")=="flood":
        emit({"id":v["id"],"result":{}})
        for i in range(2000): emit({"method":"approval/request","id":"x"*4096+str(i)})
        import time; time.sleep(10)
    elif v.get("method")=="thread/read":
        emit({"method":"test/event","params":{}})
        emit({"id":v["id"],"result":{"thread":{"id":"test"}}})
    elif v.get("method")=="thread/resume":
        emit({"id":v["id"],"error":{"code":-32000,"message":"thread private already has an active writer"}})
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
    def test_cursor_rejected_across_connections_with_same_sequence(self):
        with StdioRpc([sys.executable,"-u","-c",SERVER], ".") as first:
            start = first.event_cursor
            first("thread/read", {})
            cursor, records = first.events_since(start)
            self.assertEqual(cursor, EventCursor(first.epoch, 1))
            self.assertEqual(records[0][0], 1)
        with StdioRpc([sys.executable,"-u","-c",SERVER], ".") as second:
            second("thread/read", {})
            self.assertEqual(second.events_since(second.event_cursor), (second.event_cursor, ()))
            with self.assertRaises(ValueError):
                second.events_since(1)
            with self.assertRaises(EventGap):
                second.events_since(cursor)

    def test_byte_budget_and_oversized_event_preserve_responses(self):
        text = "中" * 8
        size = len(('{"method":"' + text + '"}\n').encode("utf-8"))
        with StdioRpc([sys.executable,"-u","-c",SERVER], ".",
                      event_byte_capacity=2*size) as rpc:
            rpc("burst", {"texts": [text, text]})
            self.assertEqual(len(rpc.events), 2)
            rpc("burst", {"texts": [text]})
            with self.assertRaises(EventGap):
                rpc.events_since(EventCursor(rpc.epoch,0))
            self.assertEqual([n for n, _ in rpc.events_since(EventCursor(rpc.epoch,1))[1]], [2, 3])
            cursor = rpc.event_cursor
            self.assertTrue(rpc("burst", {"texts": ["中"*100]})["done"])
            self.assertEqual(rpc.events, ())
            with self.assertRaises(EventGap):
                rpc.events_since(cursor)
            rpc("thread/read", {})
            with self.assertRaises(EventGap):
                rpc.events_since(cursor)

    def test_oversized_frame_fails_without_waiting_for_newline(self):
        with StdioRpc([sys.executable,"-u","-c",SERVER], ".",
                      max_frame_bytes=256, timeout=2) as rpc:
            rpc("oversize", {})
            with self.assertRaisesRegex(EventGap, "oversized"):
                rpc.events_since(EventCursor(rpc.epoch,0), wait=1)
            with self.assertRaises(RuntimeError):
                rpc("thread/read", {})

    def test_request_and_explicit_rejection(self):
        with tempfile.TemporaryDirectory() as d:
            with StdioRpc([sys.executable,"-u","-c",SERVER],d) as rpc:
                self.assertEqual(rpc("thread/read",{})["thread"]["id"],"test")
                self.assertEqual(rpc.events[-1]["method"],"test/event")
                with self.assertRaises(RpcRejected):
                    rpc("reject",{})
                self.assertEqual(rpc("thread/read",{})["thread"]["id"],"test")

    def test_active_writer_blocks_resume(self):
        with StdioRpc([sys.executable,"-u","-c",SERVER],".") as rpc:
            with self.assertRaisesRegex(RuntimeError,"another native writer") as error:
                rpc("thread/resume",{"threadId":"private"})
            self.assertNotIn("private",str(error.exception))
            with self.assertRaisesRegex(RuntimeError,"transport unavailable"):
                rpc("thread/read",{})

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
                cursor=EventCursor(rpc.epoch,0)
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
                    rpc.events_since(EventCursor(rpc.epoch,0))

    def test_null_id_notification_and_malformed_error(self):
        with StdioRpc([sys.executable,"-u","-c",SERVER],".") as rpc:
            cursor=rpc.event_cursor
            rpc("null-event",{})
            cursor,events=rpc.events_since(cursor)
            self.assertEqual([e["method"] for _,e in events],["test/null"])
            with self.assertRaisesRegex(RuntimeError,"malformed native RPC error"):
                rpc("bad-error",{})
            with self.assertRaises(EventGap):
                rpc.events_since(cursor)
            with self.assertRaises(RuntimeError):
                rpc("thread/read",{})

    def test_backpressure_fails_closed_without_reader_deadlock(self):
        with StdioRpc([sys.executable,"-u","-c",SERVER],".",timeout=2,
                      outbound_capacity=4,outbound_byte_capacity=32768) as rpc:
            cursor=rpc.event_cursor
            try:
                rpc("flood",{})
            except RuntimeError:
                pass  # failure may race the flood response
            with self.assertRaises(EventGap):
                end=time.monotonic()+4
                while time.monotonic()<end:
                    cursor,_=rpc.events_since(cursor,wait=.2)
                self.fail("backpressure did not surface a gap")

    def test_concurrent_close_unblocks_call_and_event_wait(self):
        rpc=StdioRpc([sys.executable,"-u","-c",SERVER],".",timeout=5)
        failures=[]
        def caller():
            try:rpc("silent",{})
            except (RuntimeError,TimeoutError):failures.append("call")
        def observer():
            try:rpc.events_since(rpc.event_cursor,wait=5)
            except EventGap:failures.append("event")
        a=threading.Thread(target=caller);b=threading.Thread(target=observer)
        a.start();b.start()
        time.sleep(.05)
        c=threading.Thread(target=rpc.close)
        c.start();rpc.close()
        for t in (a,b,c):
            t.join(2)
            self.assertFalse(t.is_alive())
        self.assertCountEqual(failures,["call","event"])
        self.assertFalse(rpc._reader.is_alive())
        self.assertFalse(rpc._writer.is_alive())

    def test_nonfinite_parameters_rejected(self):
        with self.assertRaises(ValueError):
            StdioRpc([sys.executable,"-u","-c",SERVER],".",timeout=float("nan"))
        with StdioRpc([sys.executable,"-u","-c",SERVER],".") as rpc:
            with self.assertRaises(ValueError):
                rpc.events_since(rpc.event_cursor,wait=float("inf"))
