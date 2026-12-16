import hashlib
import tempfile
import time
import unittest
from contextlib import closing
from dataclasses import replace
from pathlib import Path

from multi_harness.adapter import SessionRef, Outcome, Receipt
from multi_harness.admission import Admission, Evidence, Plan, Task, fingerprint
from multi_harness.coordination import Coordination
from multi_harness.message_store import Principal
from multi_harness.permission_boundary import PermissionScope
from multi_harness.registry import AdapterRegistry, Scope
from multi_harness.runtime import Lane, Runtime
from multi_harness.session_guard import SessionGuard, TerminalEvidence
from multi_harness.team_workspace import RoleSpec, TeamWorkspace


class Native:
    def __init__(self):
        self.calls = []

    def send(self, session, prompt, *, request_id):
        self.calls.append(request_id)
        return Receipt(request_id, Outcome.ACCEPTED, "turn-" + request_id)


class AdmissionTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.path = Path(tmp.name).resolve()/"ledger.sqlite"
        self.host, self.a, self.b = [Principal("p", name) for name in ("host", "a", "b")]
        self.s, self.other = [SessionRef("demo", "local", "p", name) for name in ("one", "two")]
        self.native = Native()
        self.registry = AdapterRegistry()
        self.registry.install(Scope.of(self.s), self.native)
        tools = frozenset({"get_message", "send_message"})
        self.scope = PermissionScope("p", tools, frozenset({"result.txt"}), False)
        self.end = time.time_ns() + 60*10**9
        self.live = {}
        self.tasks = []
        with TeamWorkspace(self.path) as team:
            team.sm.register_project("p", self.path.parent)
            team.define_role(RoleSpec("p", "role", "review", tools, frozenset({"result.txt"}), False, True))
            for who, session in ((self.a, self.s), (self.b, self.other)):
                self.registry.bind(session)
                team.sm.register_member(who, session)
                assignment = team.assign_role(project="p", task_id=who.worker, role_id="role",
                                              target=who, target_session=session)
                self.live[session] = Evidence(session, "v1", "1"*64, "2"*64, self.end,
                                              self.scope, frozenset({"read-only"}))
                self.tasks.append(Task(assignment, "goal", replace(self.scope, role="role",
                                       task_id=who.worker), self.live[session], frozenset({"read-only"})))
        self.guard = self.make_guard(self.s)

    def make_guard(self, session):
        guard = SessionGuard(self.native, session)
        guard.activate(native_idle=True, history_reconciled=True)
        return guard

    def start(self, **options):
        self.plan = replace(Plan(self.host, self.scope, self.end, 2, 2, 1, 2, tuple(self.tasks)), **options)
        self.policy = Admission(self.plan, fingerprint(self.plan), self.registry,
                                lambda adapter, session: self.live[session])
        self.c = Coordination(self.path, admission=self.policy)
        self.addCleanup(self.c.close)
        self.policy.install(self.c)
        self.c.register(self.host, SessionRef("operator","local","p","host"), peers=["a","b"])
        self.c.register(self.a, self.s, peers=["b"])
        self.c.register(self.b, self.other, peers=["a"])

    def seed(self, key="a"):
        self.c.seed(self.host, key, key, "goal")

    def count(self, table):
        return self.c.db.execute("SELECT count(*) FROM "+table).fetchone()[0]

    def assert_clean(self):
        self.assertEqual(self.count("dispatch_attempts"), 0)
        self.assertEqual(self.native.calls, [])
        self.assertGreater(self.count("managed_audit"), 0)

    def test_identity_and_legacy_connection(self):
        self.start()
        for p, target, body in [(self.b,"a","goal"), (self.host,"b","goal"),
                                (self.host,"a","other"), (Principal("q","host"),"a","goal")]:
            with self.assertRaises(PermissionError):
                self.c.seed(p, "a", target, body)
        with closing(Coordination(self.path)) as legacy, self.assertRaises(PermissionError):
            legacy.seed(self.host, "a", "a", "goal")
        self.assertEqual(self.count("messages"), 0)
        self.assert_clean()

    def test_missing_hard_limit(self):
        self.live[self.s] = replace(self.live[self.s], enforced=frozenset())
        self.tasks[0] = replace(self.tasks[0], evidence=self.live[self.s])
        self.start()
        with self.assertRaisesRegex(PermissionError, "unverified"):
            self.seed()
        self.assertEqual(self.count("messages"), 0)
        self.assert_clean()

    def test_role_and_expiry(self):
        self.tasks[0] = replace(self.tasks[0], scope=replace(self.tasks[0].scope, allow_write=True))
        self.live[self.other] = replace(self.live[self.other], expires_ns=1)
        self.tasks[1] = replace(self.tasks[1], evidence=self.live[self.other])
        self.start()
        for task in ("a","b"):
            with self.assertRaises(PermissionError):
                self.seed(task)
        self.assertEqual(self.count("messages"), 0)
        self.assert_clean()

    def test_budget_and_duplicates(self):
        self.start(budget=1)
        self.seed()
        with self.assertRaises(PermissionError):
            self.seed()
        with self.assertRaisesRegex(RuntimeError, "budget"):
            self.seed("b")
        self.assertEqual(self.count("messages"), 1)
        self.assert_clean()

    def test_dispatch_rechecks_live_scope_and_guard(self):
        self.start()
        self.seed()
        lease = self.c.claim(self.a, self.guard)
        original = self.live[self.s]
        for change in (dict(session=self.other),dict(version="v2"),dict(config_sha256="3"*64),
                       dict(proof_sha256="4"*64),dict(expires_ns=1),dict(enforced=frozenset())):
            self.live[self.s] = replace(original, **change)
            with self.assertRaises(PermissionError):
                self.c.submit(lease, self.guard)
        self.live[self.s] = original
        with closing(Coordination(self.path)) as legacy, self.assertRaises(PermissionError):
            legacy.submit(lease, self.guard)
        with self.assertRaises(PermissionError):
            self.c.submit(lease, self.make_guard(self.other))
        self.c.db.execute("UPDATE tw_assignments SET epoch=epoch+1 WHERE task_id='a'")
        with self.assertRaisesRegex(PermissionError, "stale"):
            self.c.submit(lease, self.guard)
        self.assert_clean()

    def test_last_fence_and_restart(self):
        self.start()
        self.seed()
        lease = self.c.claim(self.a, self.guard)
        observations = iter([self.live[self.s], self.live[self.other]])
        self.policy.observe = lambda *_: next(observations)
        with self.assertRaises(PermissionError):
            self.c.submit(lease, self.guard)
        self.assertEqual(self.native.calls, [])
        self.assertEqual(self.count("dispatch_attempts"), 1)
        with closing(Coordination(self.path, admission=self.policy)) as c:
            self.assertEqual(len(c.restart("p", prior_executor_fenced=True)), 1)
            self.assertIsNone(c.claim(self.a, self.guard))

    def test_accepted_dependency_and_runtime(self):
        first = hashlib.sha256(b"one").hexdigest()
        self.tasks[1] = replace(self.tasks[1], dependencies=(("a", first),))
        self.start()
        self.seed()
        def prepare(lease):
            return lambda l,r: TerminalEvidence(self.s, l.request_id, r.native_turn_id,
                                                 "completed", "test")
        lane = Lane(self.a, self.guard, lambda: True, prepare)
        runtime = Runtime(self.path, (lane,), poll_seconds=.02, admission=self.policy)
        self.assertEqual(runtime.run(max_seconds=3, drain=True), 1)
        self.assertEqual(self.count("managed_reviews"), 0)
        with self.assertRaisesRegex(PermissionError,"dependency"):
            self.seed("b")
        team = self.c.team
        team.sm.claim_artifact(self.a,self.s,"output","result.txt",task_id="a")
        team.sm.write_artifact(self.a,self.s,"output","one",expected_version=0,
                               expected_epoch=1,task_id="a")
        with self.assertRaisesRegex(PermissionError,"independent"):
            self.policy.accept_version(self.c,"a",first,"b"*64)
        def review(n):
            team.record_independent_review(self.b,self.other,task_id="a",artifact_id="output",
                                           expected_version=n,verdict="approved",summary="verified")
        review(1)
        self.policy.accept_version(self.c,"a",first,"b"*64)
        self.assertEqual(self.policy.submit_ready(self.c),("b",))
        lease = self.c.claim(self.b,self.make_guard(self.other))
        team.sm.write_artifact(self.a,self.s,"output","two",expected_version=1,
                               expected_epoch=1,task_id="a")
        review(2)
        second = hashlib.sha256(b"two").hexdigest()
        self.policy.accept_version(self.c,"a",second,"c"*64)
        self.assertEqual(self.count("managed_reviews"),2)
        self.assertFalse(self.policy.accepted(self.c,"a",first))
        with self.assertRaisesRegex(PermissionError,"dependency"):
            self.c.submit(lease,self.make_guard(self.other))
        self.assertEqual(len(self.native.calls),1)

        team.sm.write_artifact(self.a,self.s,"output","one",expected_version=2,
                               expected_epoch=1,task_id="a")
        self.assertFalse(self.policy.accepted(self.c,"a",first))
        review(3)
        self.policy.accept_version(self.c,"a",first,"d"*64)
        self.assertTrue(self.policy.accepted(self.c,"a",first))
        self.assertEqual(self.count("managed_reviews"),3)

    def test_reject_unmanaged_transaction(self):
        self.start()
        self.c.db.execute("BEGIN")
        with self.assertRaisesRegex(PermissionError,"unmanaged transaction"):
            self.seed()
        self.c.db.rollback()
        self.assertEqual(self.count("messages"),0)

    def test_live_calls_do_not_hold_ledger_writer(self):
        self.start()
        calls = []
        with closing(Coordination(self.path)) as other:
            other.db.execute("PRAGMA busy_timeout=10")
            def probe(adapter,session):
                self.assertFalse(self.c.db.in_transaction)
                with other.store._tx():
                    self.c.expire("p")
                calls.append(session)
                return self.live[session]
            self.policy.check_live = probe
            self.seed()
            lease = self.c.claim(self.a,self.guard)
            self.c.submit(lease,self.guard)
        self.assertEqual(calls,[self.s]*3)
        self.assertEqual(len(self.native.calls),1)

    def test_live_probe_drift_denies_before_intent(self):
        self.start()
        self.seed()
        lease = self.c.claim(self.a,self.guard)
        def revoke(adapter,session):
            self.c.team.revoke_assignment("p","a",actor="host",reason="changed",
                prior_exited_verified=True,prior_exit_evidence="fixture")
            return self.live[session]
        self.policy.check_live = revoke
        with self.assertRaisesRegex(PermissionError,"stale appointment"):
            self.c.submit(lease,self.guard)
        self.assert_clean()

    def test_revoke_and_rollback_keeps_rejection(self):
        self.start()
        self.c.team.revoke_assignment("p","a",actor="host",reason="reassign",
            prior_exited_verified=True,prior_exit_evidence="test")
        with self.assertRaisesRegex(PermissionError,"stale appointment"):
            with self.c.store._tx():
                self.seed()
        self.assertEqual(tuple(self.c._one("SELECT decision,reason FROM managed_audit")),
                         ("BLOCKED","stale appointment"))
        self.assertEqual(self.count("messages"),0)

    def test_no_native_dispatch_with_uncommitted_intent(self):
        self.start()
        self.seed()
        lease = self.c.claim(self.a,self.guard)
        with self.c.store._tx(), self.assertRaisesRegex(PermissionError,"standalone"):
            self.c.submit(lease,self.guard)
        self.assert_clean()

    def test_active_mailbox_token_and_scope(self):
        self.tasks[1] = replace(self.tasks[1], kind="message", parent="a")
        self.start()
        self.seed()
        lease = self.c.claim(self.a, self.guard)
        self.c.submit(lease, self.guard)
        probes = []
        def live(adapter,session):
            self.assertFalse(self.c.db.in_transaction)
            probes.append(session)
            return self.live[session]
        self.policy.check_live = live
        def send(rid):
            self.c.send_from_active(self.a,self.s,rid,"b","b","goal")
        with self.assertRaises(PermissionError):
            send("old")
        self.c.read_from_active(self.a,self.s,lease.request_id,"a")
        self.live[self.s] = replace(self.live[self.s], version="drift")
        with self.assertRaises(PermissionError):
            send(lease.request_id)
        self.assertEqual(self.count("messages"), 1)
        self.live[self.s] = self.tasks[0].evidence
        probes.clear()
        send(lease.request_id)
        self.assertEqual(probes,[self.other])
        self.assertEqual(self.count("messages"), 2)
        self.assertEqual(len(self.c.mailbox_events("p","b")),1)

    def test_restore_requires_unique_project_approval(self):
        self.start()
        with self.assertRaisesRegex(PermissionError,"approval"):
            Admission.restore(self.c,"wrong",self.registry,self.policy.observe)
        self.c.db.execute("UPDATE managed_plan SET project='other'")
        with self.assertRaisesRegex(PermissionError,"project"):
            Admission.restore(self.c,self.policy.approval,self.registry,self.policy.observe)


    def test_restored_project_rejects_foreign_request(self):
        self.start()
        restored = Admission.restore(self.c,self.policy.approval,self.registry,self.policy.observe)
        with closing(Coordination(self.path,admission=restored)) as host:
            host.configure("foreign",parallel=2,budget=2,delegates=1,hops=2)
            for worker in ("host","a"):
                host.register(Principal("foreign",worker),
                              SessionRef("demo","local","foreign","foreign-"+worker),
                              peers=["a"] if worker == "host" else [])
            with self.assertRaisesRegex(PermissionError,"wrong host approval"):
                host.seed(Principal("foreign","host"),"a","a","goal")
            self.assertEqual(self.count("messages"),0)
            self.assert_clean()
            self.assertEqual(restored.submit_ready(host),("a","b"))

    def test_concurrent_live_send_has_one_committed_delivery(self):
        import threading
        from concurrent.futures import ThreadPoolExecutor
        self.tasks[1] = replace(self.tasks[1],kind="message",parent="a")
        self.start()
        self.seed()
        lease = self.c.claim(self.a,self.guard)
        self.c.submit(lease,self.guard)
        self.c.read_from_active(self.a,self.s,lease.request_id,"a")
        barrier = threading.Barrier(2)
        def probe(adapter,session):
            barrier.wait(timeout=3)
            return self.live[session]
        self.policy.check_live = probe
        def send():
            with closing(Coordination(self.path,admission=self.policy)) as conn:
                try:
                    return conn.send_from_active(self.a,self.s,lease.request_id,"b","b","goal")
                except PermissionError as exc:
                    return str(exc)
        with ThreadPoolExecutor(max_workers=2) as pool:
            futures = [pool.submit(send) for _ in range(2)]
            self.assertCountEqual([f.result(timeout=5) for f in futures],["b","duplicate managed task"])
        self.assertEqual(self.count("messages"),2)
        self.assertEqual(len(self.c.mailbox_events("p","b")),1)
        self.assertEqual(self.count("dispatch_attempts"),1)

    def test_parallel_restart_and_persisted_graph(self):
        import threading
        self.start()
        self.assertEqual(self.policy.submit_ready(self.c), ("a","b"))
        self.assertEqual(self.count("managed_tasks"),2)
        barrier = threading.Barrier(2)
        def lane(p,g):
            def prepare(lease):
                barrier.wait(timeout=3)
                return lambda l,r: TerminalEvidence(g.session,l.request_id,r.native_turn_id,
                                                     "completed","fixture")
            return Lane(p,g,lambda: True,prepare)
        lanes = (lane(self.a,self.guard),lane(self.b,self.make_guard(self.other)))
        with closing(Coordination(self.path,admission=self.policy)) as restored:
            self.assertEqual(self.policy.submit_ready(restored), ())
        rt = Runtime(self.path,lanes,admission=self.policy,parallel=2,poll_seconds=.02)
        self.assertEqual(rt.run(max_seconds=5,drain=True,recover_fenced_host=True),2)
        self.assertEqual(len(set(self.native.calls)),2)
        self.assertEqual(self.count("managed_reviews"),0)

    def foreground(self, **options):
        from multi_harness.scheduling import TeamHost
        def lane(p, guard):
            def prepare(lease):
                return lambda l,r: TerminalEvidence(guard.session,l.request_id,r.native_turn_id,
                                                     "completed","fixture")
            return Lane(p,guard,lambda: True,prepare)
        args = dict(project="p",approval=self.policy.approval,registry=self.registry,
                    observe=self.policy.observe,check_live=self.policy.observe,
                    lanes=(lane(self.a,self.guard),lane(self.b,self.make_guard(self.other))))
        return TeamHost(self.path, **(args | options))

    def test_foreground_resume_after_independent_acceptance(self):
        version = hashlib.sha256(b"one").hexdigest()
        self.tasks[1] = replace(self.tasks[1], dependencies=(("a",version),))
        self.start()
        state = self.foreground().run(max_seconds=2,poll_seconds=.01)
        self.assertEqual((state.turns,state.waiting,state.accepted_versions),(1,("b",),{}))
        team = self.c.team
        team.sm.claim_artifact(self.a,self.s,"output","result.txt",task_id="a")
        team.sm.write_artifact(self.a,self.s,"output","one",expected_version=0,
                               expected_epoch=1,task_id="a")
        team.record_independent_review(self.b,self.other,task_id="a",artifact_id="output",
                                       expected_version=1,verdict="approved",summary="verified")
        self.policy.accept_version(self.c,"a",version,"b"*64)
        state = self.foreground().run(max_seconds=2,poll_seconds=.01)
        self.assertEqual((state.turns,state.accepted_versions,state.remaining_messages),(1,{"a":version},0))
        self.assertEqual(self.foreground().run(max_seconds=1).turns,0)
        self.assertEqual(len(self.native.calls),2)

    def test_foreground_refuses_wrong_binding_and_live_drift(self):
        self.start()
        for change in (dict(project="other"),dict(approval="0"*64),dict(lanes=()),
                       dict(check_live=None),dict(check_live=lambda a,s: None)):
            with self.assertRaises(PermissionError):
                self.foreground(**change).run(max_seconds=1)
        self.assertEqual(self.count("messages"),0)
        self.assert_clean()

    def test_foreground_pause_takeover_and_resume(self):
        self.start()
        host = self.foreground()
        host.pause()
        self.assertEqual(host.run(max_seconds=1).turns,0)
        self.c.takeover(self.a,self.guard)
        self.assertEqual(self.foreground().run(max_seconds=1).turns,0)
        self.c.release(self.a,self.guard,native_idle=True,history_reconciled=True)
        self.assertEqual(self.foreground().run(max_seconds=2,poll_seconds=.01).turns,2)

    def test_foreground_no_resend_after_interruption(self):
        self.start()
        self.seed()
        lease = self.c.claim(self.a,self.guard)
        self.c.submit(lease,self.guard)
        for fenced in (False,True):
            with self.assertRaisesRegex(PermissionError,"unresolved"):
                self.foreground().run(max_seconds=1,recover_fenced_host=fenced)
        self.assertEqual(self.c.inspect("p","a")["phase"],"unknown")
        self.assertEqual(len(self.native.calls),1)
        self.assertEqual(self.count("messages"),1)

    def test_foreground_waits_for_peer_without_new_root(self):
        from concurrent.futures import ThreadPoolExecutor
        self.tasks[1] = replace(self.tasks[1],kind="delegate",parent="a")
        self.start()
        host = self.foreground()
        with ThreadPoolExecutor(max_workers=1) as pool:
            future = pool.submit(host.run,max_seconds=3,poll_seconds=.01,wait_for_work=True)
            cutoff = time.monotonic()+2
            while time.monotonic()<cutoff:
                row = self.c._task("p","a")
                if row and row["phase"]=="completed":
                    break
                time.sleep(.01)
            self.c.propose(self.a,self.s,"a",dict(id="b",target="b",kind="delegate",body="goal"))
            result = future.result(timeout=4)
        self.assertEqual(result.phases,{"a":"completed","b":"completed"})
        self.assertEqual((result.remaining_messages,result.remaining_delegates,result.turns),(0,0,2))
        self.assertEqual(result.accepted_versions,{})

    def test_foreground_bounded_wait_and_exclusive_owner(self):
        from multi_harness.runtime import HostLock
        self.tasks[1] = replace(self.tasks[1],kind="delegate",parent="a")
        self.start()
        host = self.foreground()
        with HostLock(self.path), self.assertRaises(BlockingIOError):
            host.run(max_seconds=2)
        self.assertEqual(self.count("messages"),0)
        self.assertEqual(host.run(max_seconds=2,poll_seconds=.01).turns,1)
        started = time.monotonic()
        state = host.run(max_seconds=.1,wait_for_work=True)
        self.assertLess(time.monotonic()-started,1)
        self.assertEqual((state.turns,state.waiting),(0,("b",)))
        self.assertEqual(len(self.native.calls),1)

    def test_delegate_inheritance_and_shared_cap(self):
        self.tasks[1] = replace(self.tasks[1],kind="delegate",parent="a",required=frozenset())
        with self.assertRaisesRegex(PermissionError,"delegation"):
            self.start()
        self.tasks[1] = replace(self.tasks[1],required=self.tasks[0].required)
        self.start(delegates=0)
        self.seed()
        lease = self.c.claim(self.a,self.guard)
        receipt = self.c.submit(lease,self.guard)
        self.c.finish(lease,self.guard,TerminalEvidence(self.s,lease.request_id,
                      receipt.native_turn_id,"completed","test"))
        with self.assertRaisesRegex(RuntimeError,"budget"):
            self.c.propose(self.a,self.s,"a",dict(id="b",target="b",kind="delegate",body="goal"))
        self.assertEqual(self.count("messages"),1)

    def test_lease_time_and_definition_drift(self):
        self.start()
        self.seed()
        lease = self.c.claim(self.a,self.guard)
        self.c.db.execute("UPDATE managed_tasks SET spec='{}' WHERE task='a'")
        with self.assertRaisesRegex(PermissionError,"definition"):
            self.c.submit(lease,self.guard)
        self.assert_clean()

    def test_real_workspace_handoff_rejects_old_assignment(self):
        self.start()
        self.seed()
        lease = self.c.claim(self.a,self.guard)
        self.c.team.handoff_assignment(project="p",task_id="a",from_worker=self.a,
                from_session=self.s,to_worker=self.b,to_session=self.other,
                prior_exited_verified=True,prior_exit_evidence="fixture")
        with self.assertRaisesRegex(PermissionError,"stale"):
            self.c.submit(lease,self.guard)
        self.assert_clean()


class ProjectChannelTests(unittest.IsolatedAsyncioTestCase):
    async def test_grant_routes_expiry_and_replay(self):
        import sys
        import uuid
        from dataclasses import asdict
        from unittest.mock import patch
        try:
            import mcp
        except ImportError:
            self.skipTest("project MCP environment required")
        from multi_harness import project_mailbox as pm, team_review as tr
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        home = Path(tmp.name).resolve()
        run = home/uuid.uuid4().hex
        run.mkdir()
        db = run/"runtime.sqlite"
        sessions = {w:SessionRef(w,"local",pm.PROJECT,str(uuid.uuid4())) for w in pm.WORKERS}
        for w,s in sessions.items():
            pm.record(run/("accepted-"+w+".json"),dict(session=asdict(s)))
        tr.register(run,sessions)
        exe = Path(sys.executable)
        pm.record(run/"review.json",{"file":"review packet 测试\n"*900})
        now = time.time_ns()
        start = dict(goal="review",at=now,end_ns=now+60*10**9,config={},run=run.name,
                     project=pm.PROJECT,codex_version="fixture",codex_executable=str(exe),
                     codex_identity=[exe.stat().st_ino,exe.stat().st_mtime_ns],
                     packet=pm.digest((run/"review.json").read_bytes()))
        pm.record(run/"started.json",start)
        with patch.multiple(pm, HOME=home,configured=lambda: {}), patch.object(
                pm,"channel_evidence",side_effect=lambda run,start,s: Evidence(s,"v1","a"*64,
                "b"*64,start["end_ns"],PermissionScope(pm.PROJECT,frozenset(pm.TOOLS),frozenset(),
                False),frozenset())):
            policy = pm.discussion(run,start)
            c = Coordination(db,admission=policy)
            self.addCleanup(c.close)
            policy.install(c)
            c.seed(tr.HOST,"request","antigravity","review")
            pm.record(home/"active.json",dict(run=run.name,plan=policy.approval,
                      digest=pm.digest((run/"started.json").read_bytes())))
            servers = {w:pm.server(w) for w in pm.WORKERS}
            for key,who,target,next_id in (("request","antigravity","codex","review"),
                                           ("review","codex","antigravity","feedback"),
                                           ("feedback","antigravity","codex",None)):
                s = sessions[who]
                native = Native()
                guard = SessionGuard(native,s)
                guard.activate(native_idle=True,history_reconciled=True)
                lease = c.claim(Principal(pm.PROJECT,who),guard)
                self.assertEqual(lease.task,key)
                with patch.object(policy.registry,"resolve",return_value=native):
                    receipt = c.submit(lease,guard,mailbox_instruction=pm.discussion_instruction(who))
                args = dict(message_id=key,delivery_token=lease.request_id)
                with self.assertRaises(Exception):
                    await servers[target].call_tool("get_message",args)
                with self.assertRaises(Exception):
                    await servers[who].call_tool("get_message",dict(args,delivery_token="old"))
                with self.assertRaisesRegex(Exception,"valid integer|invalid page"):
                    await servers[who].call_tool("get_message",dict(args,page=False))
                _,result = await servers[who].call_tool("get_message",args)
                self.assertEqual(result["message_id"],key)
                self.assertEqual("review_source" in result,key=="request")
                if key == "request":
                    with self.assertRaisesRegex(Exception,"incomplete"):
                        await servers[who].call_tool("send_message",dict(delivery_token=lease.request_id,
                            message_id=next_id,recipient=target,body="early"))
                    with self.assertRaisesRegex(Exception,"wrong review page"):
                        await servers[who].call_tool("get_message",dict(args,page=2))
                    content = result["review_source"]
                    while result["next_page"]:
                        _,result = await servers[who].call_tool("get_message",
                            dict(args,page=int(result["next_page"])))
                        self.assertLess(len(pm.encode(result)),3400)
                        content += result["review_source"]
                    self.assertEqual(pm.digest(content.encode()),start["packet"])
                    with self.assertRaisesRegex(Exception,"wrong review page"):
                        await servers[who].call_tool("get_message",args)
                if next_id:
                    await servers[who].call_tool("list_workers",dict(delivery_token=lease.request_id))
                    send = dict(delivery_token=lease.request_id,message_id=next_id,
                                recipient=target,body="proposal")
                    await servers[who].call_tool("send_message",send)
                    with self.assertRaises(Exception):
                        await servers[who].call_tool("send_message",send)
                c.finish(lease,guard,TerminalEvidence(s,lease.request_id,receipt.native_turn_id,
                                                      "completed","test"))
            self.assertEqual(tr.status(c.db)["peer_messages"],2)
            self.assertEqual(tr.status(c.db)["acceptance"],"NOT_RUN")
            pm.record(run/"closed.json",{})
            with self.assertRaises(RuntimeError):
                pm.resolve("codex")

    def test_cold_start_requires_fresh_bridge_and_no_old_loader(self):
        from types import SimpleNamespace
        from unittest.mock import patch
        from multi_harness import team_review as tr
        with tempfile.TemporaryDirectory() as d:
            root = Path(d)
            (root/".agents").mkdir()
            config = root/".agents/mcp_config.json"
            config.touch()
            ready = root/"ready.json"
            tr.record(ready,dict(ready=True,agentapi_available=True,native_address_present=True,
                                 native_project_present=True))
            adapter = SimpleNamespace(bridge=SimpleNamespace(root=root))
            import os
            with patch.multiple(tr,HOME=root,ROOT=root,ag_adapter=lambda:(adapter,None)):
                os.utime(ready,(1,1))
                self.assertFalse(tr.cold_start_ready())
                os.utime(config,(0,0))
                self.assertTrue(tr.cold_start_ready())
                tr.record(root/"loader-old.json",dict(worker="antigravity",pid=1,parent=2))
                with patch.object(tr,"process_start",return_value="live"):
                    self.assertFalse(tr.cold_start_ready())
