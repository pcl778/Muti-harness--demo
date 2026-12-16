"""Runtime core tests; native adapters below are deliberate simulations."""
from pathlib import Path
import subprocess
import sys
import tempfile
import threading
import time
import unittest

from multi_harness.adapter import Outcome, Receipt, SessionRef
from multi_harness.coordination import Coordination
from multi_harness.message_store import Principal
from multi_harness.runtime import HostLock, Lane, Runtime, signal_mailbox
from multi_harness.session_guard import SessionGuard, TerminalEvidence


class Native:
    def __init__(self, outcome=Outcome.ACCEPTED, barrier=None):
        self.outcome=outcome
        self.barrier=barrier
        self.calls=[]
    def send(self,session,prompt,*,request_id=None):
        self.calls.append(request_id)
        if self.barrier:
            self.barrier.wait(2)
        return Receipt(request_id,self.outcome,
                       "turn-"+request_id if self.outcome==Outcome.ACCEPTED else None)


class RuntimeTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory()
        self.db=Path(self.tmp.name)/"state.sqlite"
        self.c=Coordination(self.db)
        self.host=Principal("p","host")
        self.a=Principal("p","a")
        self.b=Principal("p","b")
        self.c.configure("p",parallel=2,budget=8,delegates=0,hops=2)
        self.sessions={p:SessionRef("test","local","p","native-"+p.worker)
                       for p in (self.host,self.a,self.b)}
        for p,peers in ((self.host,["a","b"]),(self.a,["b"]),(self.b,["a"])):
            self.c.register(p,self.sessions[p],peers=peers)
    def tearDown(self):
        self.c.close()
        self.tmp.cleanup()
    def lane(self,p,native,*,observe=True,ready=None):
        g=SessionGuard(native,self.sessions[p])
        g.activate(native_idle=True,history_reconciled=True)
        def prepare(lease):
            def poll(l,r):
                if not observe:return None
                return TerminalEvidence(g.session,r.request_id,r.native_turn_id,
                                        "completed","simulated terminal")
            return poll
        return Lane(p,g,ready or (lambda:True),prepare)
    def runtime(self,lanes,**kwargs):
        return Runtime(self.db,tuple(lanes),poll_seconds=.02,
                       lease_seconds=3,task_seconds=1,**kwargs)

    def test_no_work_never_checks_native_or_sends(self):
        n=Native()
        def forbidden():raise AssertionError("empty queue")
        self.assertEqual(self.runtime([self.lane(self.a,n,ready=forbidden)]).run(max_seconds=.10),0)
        self.assertEqual(n.calls,[])

    def test_two_distinct_workers_submit_in_parallel(self):
        self.c.seed(self.host,"ra","a","one")
        self.c.seed(self.host,"rb","b","two")
        barrier=threading.Barrier(2)
        a,b=Native(barrier=barrier),Native(barrier=barrier)
        r=self.runtime([self.lane(self.a,a),self.lane(self.b,b)])
        self.assertEqual(r.run(max_seconds=.6),2)
        self.assertEqual(len(a.calls),1)
        self.assertEqual(len(b.calls),1)
        self.assertEqual(self.c.inspect("p","ra")["phase"],"completed")
        self.assertEqual(self.c.inspect("p","rb")["phase"],"completed")

    def test_periodic_compensation_without_event_hint(self):
        native=Native()
        r=self.runtime([self.lane(self.a,native)])
        errors=[]
        def later():
            try:
                time.sleep(.10)
                c=Coordination(self.db)
                try:c.seed(self.host,"new","a","persisted work")
                finally:c.close()
            except Exception as exc:errors.append(exc)
        t=threading.Thread(target=later)
        t.start()
        try:self.assertEqual(r.run(max_seconds=.6),1)
        finally:t.join()
        self.assertEqual(errors,[])
        self.assertEqual(len(native.calls),1)

    def test_os_lock_competing_process_fails_closed(self):
        code=("from multi_harness.runtime import HostLock;import sys;\n"
              "try:\n with HostLock(sys.argv[1]):sys.exit(0)\n"
              "except BlockingIOError:sys.exit(41)\n")
        with HostLock(self.db):
            r=subprocess.run([sys.executable,"-c",code,str(self.db)],
                             cwd=Path(__file__).resolve().parents[1],timeout=5)
            self.assertEqual(r.returncode,41)
        r=subprocess.run([sys.executable,"-c",code,str(self.db)],
                         cwd=Path(__file__).resolve().parents[1],timeout=5)
        self.assertEqual(r.returncode,0)

    def test_unknown_stops_runtime_and_restart_does_not_replay(self):
        self.c.seed(self.host,"ra","a","one")
        self.c.seed(self.host,"rb","a","later")
        n=Native(Outcome.UNKNOWN)
        with self.assertRaisesRegex(RuntimeError,"inspect durable evidence"):
            self.runtime([self.lane(self.a,n)]).run(max_seconds=.5)
        self.assertEqual(self.c.inspect("p","ra")["phase"],"unknown")
        self.assertEqual(len(n.calls),1)
        other=Native()
        self.assertEqual(self.runtime([self.lane(self.a,other)]).run(
            max_seconds=.1,recover_fenced_host=True),0)
        self.assertEqual(other.calls,[])
        self.assertEqual(self.c.inspect("p","rb")["phase"],"pending")

    def test_stop_without_terminal_does_not_release_busy_task(self):
        self.c.seed(self.host,"ra","a","one")
        n=Native()
        r=self.runtime([self.lane(self.a,n,observe=False)])
        with self.assertRaisesRegex(RuntimeError,"inspect durable evidence"):
            r.run(max_seconds=.2)
        self.assertEqual(len(n.calls),1)
        self.assertEqual(self.c.inspect("p","ra")["phase"],"busy")
        other=Native()
        self.assertEqual(self.runtime([self.lane(self.a,other)]).run(
            max_seconds=.1,recover_fenced_host=True),0)
        self.assertEqual(self.c.inspect("p","ra")["phase"],"unknown")
        self.assertEqual(other.calls,[])

    def test_observation_timeout_revokes_mailbox_ticket(self):
        self.c.seed(self.host,"first","a","one")
        n=Native()
        with self.assertRaises(RuntimeError):
            self.runtime([self.lane(self.a,n,observe=False)]).run(max_seconds=.15)
        with self.assertRaises(PermissionError):
            self.c.send_from_active(self.a,self.sessions[self.a],n.calls[0],"late","b","too late")

    def test_failure_preserves_sibling_terminal(self):
        self.c.seed(self.host,"first","a","one")
        self.c.seed(self.host,"second","b","two")
        barrier=threading.Barrier(2)
        a=self.lane(self.a,Native(Outcome.UNKNOWN,barrier))
        b=self.lane(self.b,Native(barrier=barrier))
        def prepare(lease):
            ready_at=time.monotonic()+.15
            observe=b.prepare(lease)
            return lambda l,r: observe(l,r) if time.monotonic()>=ready_at else None
        with self.assertRaises(RuntimeError):
            self.runtime([a,Lane(self.b,b.guard,b.ready,prepare)]).run(max_seconds=.8)
        self.assertEqual(self.c.inspect("p","first")["phase"],"unknown")
        self.assertEqual(self.c.inspect("p","second")["phase"],"completed")
        with self.assertRaises(RuntimeError):
            self.runtime([self.lane(self.a,Native())]).run(max_seconds=.2,drain=True)

    def test_busy_queue_fair_with_one_slot_and_drain(self):
        self.c.seed(self.host,"first","a","one")
        self.c.seed(self.host,"second","b","two")
        a,b=Native(),Native()
        r=self.runtime([self.lane(self.a,a,ready=lambda:False),self.lane(self.b,b)],parallel=1)
        self.assertEqual(r.run(max_seconds=.3),1)
        self.assertEqual(self.c.inspect("p","first")["phase"],"pending")
        self.assertEqual(len(b.calls),1)
        with HostLock(self.db) as lock:
            self.assertEqual(self.runtime([self.lane(self.a,a)]).run(
                max_seconds=1,drain=True,held_lock=lock),1)
        with self.assertRaises(RuntimeError):
            self.runtime([self.lane(self.a,a)]).run(max_seconds=.1,held_lock=lock)

    def test_process_hint_precedes_periodic_poll(self):
        lane=self.lane(self.a,Native())
        rt=Runtime(self.db,(lane,),poll_seconds=4,lease_seconds=5,task_seconds=2)
        with rt.lock,rt._hints():
            subprocess.run([sys.executable,"-c",
                "from multi_harness.runtime import signal_mailbox;import sys;signal_mailbox(sys.argv[1])",
                str(self.db)],check=True,timeout=5)
            self.assertTrue(rt.wake.wait(1))
        signal_mailbox(self.db)

    def test_deadline_during_readiness_never_submits(self):
        self.c.seed(self.host,"first","a","one")
        n=Native()
        def slow():
            time.sleep(.2)
            return True
        self.runtime([self.lane(self.a,n,ready=slow)]).run(max_seconds=.1)
        self.assertEqual(n.calls,[])
        self.assertEqual(self.c.inspect("p","first")["phase"],"pending")

if __name__=="__main__":
    unittest.main()
