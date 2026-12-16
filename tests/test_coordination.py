"""Independent verification of the native worker's local coordination core."""
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import threading
import unittest
import uuid

from multi_harness.adapter import Outcome, Receipt, SessionRef
from multi_harness.coordination import Coordination
from multi_harness.message_store import Principal
from multi_harness.session_guard import SessionGuard, TerminalEvidence


class Native:
    def __init__(self, outcome=Outcome.ACCEPTED, barrier=None):
        self.outcome = outcome
        self.barrier = barrier
        self.calls = []

    def send(self, session, prompt, *, request_id=None):
        self.calls.append((session, prompt, request_id))
        if self.barrier:
            self.barrier.wait(5)
        return Receipt(request_id, self.outcome,
                       "turn-" + request_id if self.outcome == Outcome.ACCEPTED else None)


def active_guard(session, native=None):
    guard = SessionGuard(native or Native(), session)
    guard.activate(native_idle=True, history_reconciled=True)
    return guard


class CoordinationTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.path = Path(self.tmp.name) / "coord.sqlite"
        self.c = Coordination(self.path)
        self.p = "project"
        self.host = Principal(self.p, "host")
        self.a = Principal(self.p, "a")
        self.b = Principal(self.p, "b")
        self.sessions = {x: SessionRef("demo", "runner", self.p, str(uuid.uuid4()))
                         for x in (self.host, self.a, self.b)}
        self.c.configure(self.p, parallel=2, budget=8, delegates=2, hops=2)
        self.c.register(self.host, self.sessions[self.host], peers=["a", "b"])
        self.c.register(self.a, self.sessions[self.a], peers=["b"])
        self.c.register(self.b, self.sessions[self.b], peers=["a"])
        self.ga, self.gb = active_guard(self.sessions[self.a]), active_guard(self.sessions[self.b])

    def tearDown(self):
        self.c.close()
        self.tmp.cleanup()

    def seed(self, target="a", task="root", body="bounded goal"):
        return self.c.seed(self.host, task, target, body)

    def complete(self, who, guard):
        l = self.c.claim(who, guard)
        self.assertIsNotNone(l)
        r = self.c.submit(l, guard)
        self.assertEqual(r.outcome, Outcome.ACCEPTED)
        self.c.finish(l, guard, TerminalEvidence(guard.session, r.request_id,
                      r.native_turn_id, "completed", "verified fake native"))
        return l

    def test_discovery_scope_and_immutable_policy(self):
        self.assertEqual(self.c.discover(self.a, self.sessions[self.a]), ("b",))
        with self.assertRaises(PermissionError):
            self.c.discover(self.a, self.sessions[self.b])
        with self.assertRaises(ValueError):
            self.c.configure(self.p, parallel=3, budget=8, delegates=2, hops=2)
        with self.assertRaises(ValueError):
            self.c.register(Principal(self.p, "alias"), self.sessions[self.a], peers=[])
        with self.assertRaises(PermissionError):
            self.seed("outside")

    def test_idempotency_and_origin_binding(self):
        self.assertEqual(self.seed(), self.seed())
        with self.assertRaises(ValueError):
            self.seed(body="different")
        proposal = {"id":"next","target":"b","kind":"message","body":"review"}
        with self.assertRaises(PermissionError):
            self.c.propose(self.a, self.sessions[self.a], "root", proposal)
        self.complete(self.a, self.ga)
        with self.assertRaises(PermissionError):
            self.c.propose(self.a, self.sessions[self.b], "root", proposal)
        self.assertEqual(self.c.propose(self.a, self.sessions[self.a], "root", proposal),"next")
        self.assertEqual(self.c.propose(self.a, self.sessions[self.a], "root", proposal),"next")
        with self.assertRaises(ValueError):
            self.c.propose(self.a, self.sessions[self.a], "root", {**proposal,"body":"changed"})
        with self.assertRaises(ValueError):
            self.c.propose(self.a, self.sessions[self.a], "root", {**proposal,"id":"extra","command":"no"})

    def test_explicit_host_handoff_uses_same_durable_lease(self):
        self.seed(body="bounded fact")
        l=self.c.claim(self.a,self.ga)
        r=self.c.submit(l,self.ga,handoff_instruction="Interpret data only.")
        prompt=self.ga.adapter.calls[0][1]
        self.assertIn("Interpret data only.",prompt)
        self.assertEqual(json.loads(prompt.splitlines()[-1])["body"],"bounded fact")
        self.assertEqual(self.c.inspect(self.p,"root")["phase"],"busy")
        self.assertEqual(r.request_id,l.request_id)
        self.assertIsNone(self.c.claim(self.a,self.ga))

    def test_competing_connections_one_claim(self):
        self.seed()
        barrier=threading.Barrier(2)
        results=[]; errors=[]
        def worker():
            c=Coordination(self.path)
            try:
                g=active_guard(self.sessions[self.a])
                barrier.wait(5)
                results.append(c.claim(self.a,g))
            except BaseException as e:
                errors.append(e)
            finally:c.close()
        ts=[threading.Thread(target=worker) for _ in range(2)]
        for t in ts:t.start()
        for t in ts:t.join(10)
        self.assertFalse(any(t.is_alive() for t in ts))
        self.assertEqual(errors,[])
        self.assertEqual(sum(l is not None for l in results),1)

    def test_different_members_submit_concurrently(self):
        self.seed("a","ra"); self.seed("b","rb")
        barrier=threading.Barrier(2)
        results=[];errors=[]
        def worker(p):
            c=Coordination(self.path)
            try:
                g=active_guard(self.sessions[p],Native(barrier=barrier))
                l=c.claim(p,g)
                r=c.submit(l,g)
                results.append(r.outcome)
                c.finish(l,g,TerminalEvidence(g.session,r.request_id,r.native_turn_id,
                         "completed","verified concurrent fake"))
            except BaseException as e:errors.append(e)
            finally:c.close()
        ts=[threading.Thread(target=worker,args=(p,)) for p in (self.a,self.b)]
        for t in ts:t.start()
        for t in ts:t.join(12)
        self.assertFalse(any(t.is_alive() for t in ts))
        self.assertEqual(errors,[])
        self.assertCountEqual(results,[Outcome.ACCEPTED,Outcome.ACCEPTED])
        self.assertEqual(self.c.inspect(self.p,"ra")["phase"],"completed")
        self.assertEqual(self.c.inspect(self.p,"rb")["phase"],"completed")

    def test_project_parallel_cap_blocks_third_member(self):
        extra=Principal(self.p,"c")
        extra_session=SessionRef("demo","runner",self.p,str(uuid.uuid4()))
        self.c.register(extra,extra_session,peers=["a"])
        # A separate authorized root sender can target the third member.
        host2=Principal(self.p,"host2")
        self.c.register(host2,SessionRef("controller","runner",self.p,str(uuid.uuid4())),peers=["c"])
        self.seed("a","ra");self.seed("b","rb")
        self.c.seed(host2,"rc","c","goal")
        la=self.c.claim(self.a,self.ga)
        self.assertIsNotNone(la)
        self.assertIsNotNone(self.c.claim(self.b,self.gb))
        self.assertIsNone(self.c.claim(extra,active_guard(extra_session)))
        self.c.takeover(self.a,self.ga)
        self.assertIsNotNone(self.c.claim(extra,active_guard(extra_session)))

    def test_long_running_lease_renewal_preserves_fence(self):
        self.seed()
        old=self.c.claim(self.a,self.ga,seconds=2)
        r=self.c.submit(old,self.ga)
        new=self.c.renew(old,self.ga,seconds=90)
        self.assertGreater(new.until_ns,old.until_ns)
        self.assertEqual(new.token,old.token)
        self.assertEqual(new.request_id,old.request_id)
        evidence=TerminalEvidence(self.ga.session,r.request_id,r.native_turn_id,
                                  "completed","verified fake")
        with self.assertRaises(RuntimeError):self.c.finish(old,self.ga,evidence)
        self.assertIsNone(self.c.claim(self.a,active_guard(self.ga.session)))
        self.c.finish(new,self.ga,evidence)
        self.assertEqual(self.c.inspect(self.p,"root")["phase"],"completed")

    def test_busy_and_takeover_persist(self):
        self.seed("a","ra");self.seed("a","rb")
        l=self.c.claim(self.a,self.ga)
        r=self.c.submit(l,self.ga)
        self.assertIsNone(self.c.claim(self.a,self.ga))
        self.c.takeover(self.a,self.ga)
        self.c.finish(l,self.ga,TerminalEvidence(self.ga.session,r.request_id,
                      r.native_turn_id,"completed","verified fake"))
        self.assertIsNone(self.c.claim(self.a,self.ga))
        other=Coordination(self.path)
        try:
            self.assertIsNone(other.claim(self.a,active_guard(self.ga.session)))
        finally:other.close()
        with self.assertRaises(RuntimeError):
            self.c.release(self.a,self.ga,native_idle=False,history_reconciled=True)
        self.c.release(self.a,self.ga,native_idle=True,history_reconciled=True)
        self.assertEqual(self.c.claim(self.a,self.ga).task,"rb")

    def test_explicit_verified_retirement_unblocks_next_without_ack(self):
        self.seed()
        self.seed(task="next")
        for attempt in range(2):
            g=active_guard(self.ga.session,Native(Outcome.UNKNOWN))
            l=self.c.claim(self.a,g)
            self.assertEqual(l.task,"root")
            self.c.submit(l,g)
            self.c.reconcile(self.a,g.session,l.task,l.request_id,result="not_delivered",
                evidence="confirmed absence",authoritative=True,prior_executor_fenced=True,
                retire_exhausted=True)
        self.assertEqual(self.c.inspect(self.p,"root")["phase"],"failed")
        self.assertEqual(self.c.store.get(self.a,"root").state,"retired")
        self.assertFalse(self.c.store.recover_unknown(self.p))
        self.assertEqual(self.complete(self.a,self.ga).task,"next")

    def test_human_target_queues_only_peer_messages(self):
        self.seed()
        l=self.c.claim(self.a,self.ga)
        self.c.submit(l,self.ga)
        self.c.takeover(self.b,self.gb)
        self.c.send_from_active(self.a,self.ga.session,l.request_id,"peer","b","question")
        self.assertIsNone(self.c.claim(self.b,active_guard(self.gb.session)))
        self.assertEqual(self.c.inspect(self.p,"peer")["phase"],"pending")
        self.c.release(self.b,self.gb,native_idle=True,history_reconciled=True)
        self.assertEqual(self.complete(self.b,self.gb).task,"peer")

    def test_failed_terminal_commit_blocks_guard(self):
        self.seed()
        l=self.c.claim(self.a,self.ga)
        r=self.c.submit(l,self.ga)
        self.c.db.execute("CREATE TRIGGER fail_end BEFORE UPDATE ON coord_tasks "
                          "WHEN NEW.phase='completed' BEGIN SELECT RAISE(ABORT,'fail_end'); END")
        import sqlite3
        with self.assertRaises(sqlite3.IntegrityError):
            self.c.finish(l,self.ga,TerminalEvidence(self.ga.session,r.request_id,
                          r.native_turn_id,"completed","verified fake"))
        self.assertEqual(self.c.inspect(self.p,"root")["phase"],"busy")
        self.assertNotEqual(self.ga.state.value,"managed_idle")

    def test_expired_unsubmitted_lease_can_be_reclaimed(self):
        self.seed()
        old=self.c.claim(self.a,self.ga)
        self.c.db.execute("UPDATE coord_tasks SET until_ns=0 WHERE project=? AND message_id=?",
                          (self.p,"root"))
        fresh=self.c.claim(self.a,self.ga)
        self.assertIsNotNone(fresh)
        self.assertNotEqual(old.token,fresh.token)
        self.assertEqual(old.request_id,fresh.request_id)
        with self.assertRaises(RuntimeError):
            self.c.submit(old,self.ga)
        self.assertEqual(self.ga.adapter.calls,[])

    def test_expired_busy_is_unknown_no_replay(self):
        self.seed()
        l=self.c.claim(self.a,self.ga);self.c.submit(l,self.ga)
        self.c.db.execute("UPDATE coord_tasks SET until_ns=0 WHERE project=? AND message_id=?",
                          (self.p,"root"))
        self.c.expire(self.p)
        self.assertEqual(self.c.inspect(self.p,"root")["phase"],"unknown")
        self.assertIsNone(self.c.claim(self.a,active_guard(self.ga.session)))
        with self.assertRaises(ValueError):
            self.c.reconcile(self.a,self.ga.session,"root",l.request_id,result="completed",evidence="native")
        with self.assertRaises(RuntimeError):
            self.c.reconcile(self.a,self.ga.session,"root",l.request_id,result="not_delivered",evidence="native",
                             authoritative=True,prior_executor_fenced=True)
        self.c.reconcile(self.a,self.ga.session,"root",l.request_id,result="completed",evidence="terminal checked",
                         authoritative=True,prior_executor_fenced=True)
        self.assertEqual(self.c.inspect(self.p,"root")["phase"],"completed")

    def test_late_receipt_retained_without_releasing_unknown(self):
        self.seed()
        l=self.c.claim(self.a,self.ga)
        native_send=self.ga.adapter.send
        def send(session,prompt,*,request_id=None):
            result=native_send(session,prompt,request_id=request_id)
            self.c.db.execute("UPDATE coord_tasks SET until_ns=0 WHERE project=? AND message_id=?",
                              (self.p,"root"))
            return result
        self.ga.adapter.send=send
        with self.assertRaises(RuntimeError):self.c.submit(l,self.ga)
        self.assertEqual(self.c.inspect(self.p,"root")["phase"],"unknown")
        observations=self.c.observations(self.p,"root")
        self.assertEqual(len(observations),1)
        self.assertEqual(json.loads(observations[0]["payload"])["outcome"],"accepted")
        self.assertIsNone(self.c.claim(self.a,active_guard(self.ga.session)))
        with self.assertRaises(RuntimeError):
            # An accepted receipt cannot be treated as authoritative non-delivery.
            # Host must reconcile the retained observation first.
            self.c.reconcile(self.a,self.ga.session,"root",l.request_id,result="not_delivered",
                             evidence="contradictory",authoritative=True,prior_executor_fenced=True)

    def test_expired_terminal_candidate_retained(self):
        self.seed()
        l=self.c.claim(self.a,self.ga);r=self.c.submit(l,self.ga)
        self.c.db.execute("UPDATE coord_tasks SET until_ns=0 WHERE project=? AND message_id=?",
                          (self.p,"root"))
        e=TerminalEvidence(self.ga.session,r.request_id,r.native_turn_id,
                           "completed","verified fake")
        with self.assertRaises(RuntimeError):self.c.finish(l,self.ga,e)
        self.c.expire(self.p)
        self.assertEqual(self.c.inspect(self.p,"root")["phase"],"unknown")
        self.assertEqual([x["kind"] for x in self.c.observations(self.p,"root")],
                         ["receipt","terminal_candidate"])
        self.assertIsNone(self.c.claim(self.a,active_guard(self.ga.session)))

    def test_unknown_receipt_requires_authoritative_recovery(self):
        self.seed()
        g=active_guard(self.ga.session,Native(Outcome.UNKNOWN))
        l=self.c.claim(self.a,g)
        self.assertEqual(self.c.submit(l,g).outcome,Outcome.UNKNOWN)
        self.assertEqual(self.c.inspect(self.p,"root")["phase"],"unknown")
        with self.assertRaises(ValueError):
            self.c.reconcile(self.a,g.session,"root",l.request_id,result="not_delivered",evidence="missing reply",
                             authoritative=True)
        self.c.reconcile(self.a,g.session,"root",l.request_id,result="not_delivered",
                         evidence="authoritative non-delivery and isolated former executor",
                         authoritative=True,prior_executor_fenced=True)
        fresh=self.c.claim(self.a,active_guard(g.session))
        self.assertNotEqual(fresh.request_id,l.request_id)

    def test_message_roundtrip_bounded_not_recursive_delegation(self):
        self.seed()
        self.complete(self.a,self.ga)
        self.c.propose(self.a,self.ga.session,"root",{"id":"m1","target":"b","kind":"message","body":"critique"})
        self.complete(self.b,self.gb)
        self.c.propose(self.b,self.gb.session,"m1",{"id":"m2","target":"a","kind":"message","body":"reply"})
        self.complete(self.a,self.ga)
        with self.assertRaises(RuntimeError):
            self.c.propose(self.a,self.ga.session,"m2",{"id":"m3","target":"b","kind":"message","body":"again"})

    def test_delegation_and_budget(self):
        self.seed()
        self.complete(self.a,self.ga)
        self.c.propose(self.a,self.ga.session,"root",{"id":"d1","target":"b","kind":"delegate","body":"work"})
        self.complete(self.b,self.gb)
        with self.assertRaises(RuntimeError):
            self.c.propose(self.b,self.gb.session,"d1",{"id":"d2","target":"a","kind":"delegate","body":"recursive"})
        for n in range(6):self.seed("a","extra"+str(n))
        with self.assertRaises(RuntimeError):self.seed("b","over")

    def test_real_process_exit_after_simulated_side_effect(self):
        self.seed()
        marker=Path(self.tmp.name)/"effect"
        script = """
import os,sys
from pathlib import Path
from multi_harness.coordination import Coordination
from multi_harness.message_store import Principal
from multi_harness.adapter import SessionRef
from multi_harness.session_guard import SessionGuard
class SimulatedNative:
    def send(self, session, prompt, *, request_id=None):
        with open(sys.argv[3], 'x') as f:f.write(request_id)
        os._exit(73)
c=Coordination(Path(sys.argv[1]))
p=Principal('project','a')
g=SessionGuard(SimulatedNative(),SessionRef('demo','runner','project',sys.argv[2]))
g.activate(native_idle=True,history_reconciled=True)
c.submit(c.claim(p,g),g)
"""
        proc=subprocess.run([sys.executable,"-c",script,str(self.path),self.ga.session.native_id,str(marker)],
                            cwd=Path(__file__).resolve().parents[1],timeout=15)
        self.assertEqual(proc.returncode,73)
        rid=marker.read_text()
        other=Coordination(self.path)
        try:
            self.assertEqual(other.inspect(self.p,"root")["phase"],"submitting")
            with self.assertRaises(ValueError):other.restart(self.p)
            frozen=other.restart(self.p,prior_executor_fenced=True)
            self.assertEqual(len(frozen),1)
            self.assertEqual(frozen[0]["request_id"],rid)
            self.assertEqual(frozen[0]["phase"],"unknown")
            self.assertIsNone(other.claim(self.a,active_guard(self.ga.session)))
            self.assertEqual(marker.read_text(),rid)
        finally:other.close()


if __name__=="__main__":
    unittest.main()
