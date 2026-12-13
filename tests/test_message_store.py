import tempfile
import threading
import unittest
from pathlib import Path

from multi_harness.message_store import MessageStore, Principal


class StoreTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory()
        self.path=Path(self.tmp.name)/"messages.sqlite"
        self.store=MessageStore(self.path)
        self.a=Principal("project","codex")
        self.b=Principal("project","antigravity")
        self.c=Principal("other","reviewer")
        self.d=Principal("project","reviewer")
        for p in (self.a,self.b,self.c,self.d):self.store.register(p)

    def tearDown(self):
        self.store.close()
        self.tmp.cleanup()

    def send(self,mid="m1",body="ready"):
        return self.store.enqueue(self.a,self.b,mid,body)

    def test_identity_and_scope(self):
        with self.assertRaises(PermissionError):
            self.store.enqueue(self.a,self.c,"x","cross")
        with self.assertRaises(PermissionError):
            self.store.enqueue(Principal("project","unknown"),self.b,"x","fake")
        m=self.send()
        with self.assertRaises(PermissionError):self.store.get(self.d,m.message_id)
        with self.assertRaises(PermissionError):self.store.get(self.c,m.message_id)
        self.assertEqual(self.store.get(self.a,m.message_id),m)

    def test_idempotency_payload_conflict_and_sender_fence(self):
        m=self.send()
        self.assertEqual(self.send(),m)
        with self.assertRaises(ValueError):self.send(body="changed")
        with self.assertRaises(PermissionError):
            self.store.enqueue(self.d,self.b,m.message_id,"ready")
        other=self.store.enqueue(self.c,self.c,m.message_id,"independent")
        self.assertEqual(other.project,"other")
        self.assertEqual(self.store.get(self.a,m.message_id).body,"ready")
        self.assertEqual(self.store.get(self.c,m.message_id).body,"independent")

    def test_two_connections_claim_once(self):
        self.send()
        barrier=threading.Barrier(2)
        results=[];errors=[]
        def claim():
            try:
                with MessageStore(self.path) as s:
                    barrier.wait(3)
                    results.append(s.claim(self.b))
            except BaseException as e:errors.append(e)
        threads=[threading.Thread(target=claim) for _ in range(2)]
        for t in threads:t.start()
        for t in threads:t.join(8)
        self.assertFalse(any(t.is_alive() for t in threads))
        self.assertEqual(errors,[])
        self.assertEqual(len(results),2)
        self.assertEqual(sum(r is not None for r in results),1)

    def test_ack_fenced_and_persistent(self):
        self.send(); c=self.store.claim(self.b)
        with self.assertRaises(PermissionError):
            self.store.acknowledge(self.d,c.message_id,c.claim_id)
        with self.assertRaises(PermissionError):
            self.store.acknowledge(self.b,c.message_id,"wrong")
        a=self.store.acknowledge(self.b,c.message_id,c.claim_id)
        self.assertEqual(a.state,"acknowledged")
        self.assertEqual(self.store.acknowledge(self.b,c.message_id,c.claim_id),a)
        with MessageStore(self.path) as reopened:
            self.assertEqual(reopened.get(self.a,c.message_id).state,"acknowledged")
            self.assertIsNone(reopened.claim(self.b))
            self.assertEqual(reopened.enqueue(self.a,self.b,c.message_id,"ready").state,"acknowledged")

    def test_expired_claim_is_unknown_and_blocks_fifo(self):
        self.send();self.send("m2","next")
        c=self.store.claim(self.b,1)
        self.assertIsNone(self.store.claim(self.b))
        with MessageStore(self.path) as reopened:
            self.assertEqual(reopened.expire_claims("project",now_ns=c.deadline_ns+1),1)
            self.assertEqual(reopened.get(self.a,c.message_id).state,"unknown")
            self.assertIsNone(reopened.claim(self.b))
            with self.assertRaises(RuntimeError):
                reopened.acknowledge(self.b,c.message_id,c.claim_id)
            r=reopened.reconcile(self.b,c.message_id,c.claim_id,delivered=True,evidence="native receipt verified")
            self.assertEqual(r.state,"acknowledged")
            self.assertEqual(reopened.claim(self.b).message_id,"m2")

    def test_authoritative_non_delivery_releases_with_new_fence(self):
        self.send();c=self.store.claim(self.b)
        self.store.mark_unknown(self.b,c.message_id,c.claim_id)
        self.assertIsNone(self.store.claim(self.b))
        with self.assertRaises(ValueError):
            self.store.reconcile(self.b,c.message_id,c.claim_id,delivered=False,evidence="")
        self.store.reconcile(self.b,c.message_id,c.claim_id,delivered=False,evidence="verified native non-delivery",prior_sender_fenced=True)
        new=self.store.claim(self.b)
        self.assertNotEqual(new.claim_id,c.claim_id)
        with self.assertRaises(PermissionError):
            self.store.acknowledge(self.b,c.message_id,c.claim_id)
        self.assertEqual(self.store.acknowledge(self.b,new.message_id,new.claim_id).state,"acknowledged")

    def test_recipient_fifo_independent_of_other_recipient(self):
        self.send("first");self.send("second")
        self.store.enqueue(self.a,self.d,"third","review")
        c=self.store.claim(self.b)
        self.assertEqual(c.message_id,"first")
        self.assertIsNone(self.store.claim(self.b))
        self.assertEqual(self.store.claim(self.d).message_id,"third")
        self.store.acknowledge(self.b,c.message_id,c.claim_id)
        self.assertEqual(self.store.claim(self.b).message_id,"second")

    def test_audit_transitions_are_persistent(self):
        self.send();c=self.store.claim(self.b)
        self.store.mark_unknown(self.b,c.message_id,c.claim_id)
        self.store.reconcile(self.b,c.message_id,c.claim_id,delivered=True,evidence="native receipt verified")
        with MessageStore(self.path) as reopened:
            states=[r[0] for r in reopened.db.execute("SELECT state FROM transitions WHERE project=? AND message_id=? ORDER BY seq",("project","m1",))]
            self.assertEqual(states,["pending","claimed","unknown","acknowledged"])

    def test_recovery_recovers_claim_after_restart_and_scope_isolation(self):
        self.send();c=self.store.claim(self.b)
        self.store.enqueue(self.c,self.c,c.message_id,"independent")
        other=self.store.claim(self.c)
        self.store.mark_unknown(self.b,c.message_id,c.claim_id)
        self.assertEqual(self.store.get(self.c,c.message_id).state,"claimed")
        with MessageStore(self.path) as reopened:
            recovered=reopened.recover_unknown("project")
            self.assertEqual(len(recovered),1)
            self.assertEqual(recovered[0].claim_id,c.claim_id)
            self.assertEqual(reopened.recover_unknown("other"),())
            with self.assertRaises(RuntimeError):
                reopened.reconcile(self.b,c.message_id,c.claim_id,delivered=False,evidence="non-delivery")
            with self.assertRaises(RuntimeError):
                reopened.fence_before_delivery(self.b,c.message_id,c.claim_id)
            self.assertEqual(reopened.fence_before_delivery(self.c,other.message_id,other.claim_id),other)

    def test_polling_expired_claim_never_redelivers(self):
        self.send();c=self.store.claim(self.b)
        self.store.db.execute("UPDATE messages SET deadline_ns=0 WHERE project=? AND message_id=?",("project",c.message_id))
        self.assertIsNone(self.store.claim(self.b))
        self.assertEqual(self.store.get(self.a,c.message_id).state,"unknown")

    def test_unversioned_old_database_fails_closed(self):
        import sqlite3
        path=Path(self.tmp.name)/"legacy.sqlite"
        con=sqlite3.connect(str(path))
        con.execute("CREATE TABLE messages(id TEXT)")
        con.close()
        with self.assertRaisesRegex(RuntimeError,"explicit migration"):
            MessageStore(path)


if __name__=="__main__":
    unittest.main()
