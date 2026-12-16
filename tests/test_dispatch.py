import tempfile
import unittest
from pathlib import Path
import uuid

from multi_harness.adapter import Outcome, Receipt, SessionRef
from multi_harness.dispatch import Dispatcher, Route, attempt_id
from multi_harness.message_store import MessageStore, Principal
from multi_harness.session_guard import SessionGuard, SessionState, TerminalEvidence


class FakeNative:
    def __init__(self, outcome=Outcome.ACCEPTED):
        self.outcome=outcome
        self.calls=[]
    def send(self, session, prompt, *, request_id=None):
        self.calls.append((session,prompt,request_id))
        return Receipt(request_id,self.outcome,"turn-"+request_id if self.outcome==Outcome.ACCEPTED else None)


class DispatchTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory()
        self.path=Path(self.tmp.name)/"db"
        self.store=MessageStore(self.path)
        self.a=Principal("p","codex")
        self.b=Principal("p","antigravity")
        self.store.register(self.a);self.store.register(self.b)
        self.native=FakeNative()
        self.session=SessionRef("antigravity","r","p",str(uuid.uuid4()))
        self.guard=SessionGuard(self.native,self.session)
        self.guard.activate(native_idle=True,history_reconciled=True)
        self.dispatch=Dispatcher(self.store,(Route(self.b,self.guard),))

    def tearDown(self):
        self.store.close();self.tmp.cleanup()

    def send(self, mid="m1", body="review"):
        return self.store.enqueue(self.a,self.b,mid,body)

    def test_ack_means_submission_busy_blocks_next(self):
        self.send();self.send("m2")
        r=self.dispatch.dispatch_once(self.b)
        self.assertEqual(r.outcome,Outcome.ACCEPTED)
        self.assertEqual(self.store.get(self.a,"m1").state,"acknowledged")
        self.assertEqual(self.guard.state,SessionState.BUSY)
        self.assertIsNone(self.dispatch.dispatch_once(self.b))
        self.assertEqual(self.store.get(self.a,"m2").state,"pending")
        self.guard.observe_terminal(TerminalEvidence(self.session,r.request_id,
            r.native_turn_id,"completed","trusted test"))
        self.dispatch.dispatch_once(self.b)
        self.assertEqual(len(self.native.calls),2)

    def test_unknown_persistent_attempt_and_no_replay(self):
        self.native.outcome=Outcome.UNKNOWN
        self.send();self.send("m2")
        r=self.dispatch.dispatch_once(self.b)
        self.assertEqual(r.outcome,Outcome.UNKNOWN)
        self.assertEqual(self.store.get(self.a,"m1").state,"unknown")
        self.assertEqual(self.guard.state,SessionState.RECONCILING)
        self.assertIsNone(self.dispatch.dispatch_once(self.b))
        with MessageStore(self.path) as reopened:
            d=Dispatcher(reopened,())
            attempts=d.attempts("p")
            self.assertEqual(len(attempts),1)
            self.assertEqual(attempts[0].request_id,r.request_id)
            self.assertEqual(attempts[0].native_id,self.session.native_id)
            self.assertEqual(attempts[0].state,"unknown")
            self.assertEqual(d.attempts("another"),())
            self.assertIsNone(reopened.claim(self.b))
        self.assertEqual(len(self.native.calls),1)

    def test_native_receipt_survives_ack_failure(self):
        self.send()
        original=self.store.acknowledge
        def fail(*a,**k):raise RuntimeError("simulated storage failure")
        self.store.acknowledge=fail
        try:
            with self.assertRaisesRegex(RuntimeError,"simulated"):
                self.dispatch.dispatch_once(self.b)
        finally:self.store.acknowledge=original
        self.assertEqual(self.store.get(self.a,"m1").state,"unknown")
        attempt=self.dispatch.attempts("p")[0]
        self.assertEqual(attempt.state,"accepted")
        self.assertTrue(attempt.native_turn_id)
        self.assertIsNone(self.dispatch.dispatch_once(self.b))
        self.assertEqual(len(self.native.calls),1)

    def test_scope_and_human_ownership(self):
        self.send()
        with self.assertRaises(PermissionError):
            self.dispatch.dispatch_once(Principal("other","antigravity"))
        with self.assertRaises(PermissionError):
            Dispatcher(self.store,(Route(Principal("other","antigravity"),self.guard),))
        self.guard.request_takeover()
        self.assertIsNone(self.dispatch.dispatch_once(self.b))
        self.assertEqual(self.store.get(self.a,"m1").state,"pending")
        self.assertEqual(self.native.calls,[])

    def test_recipient_can_read_before_ack_only_with_attempt_ticket(self):
        from multi_harness.worker_mailbox import WorkerMailbox
        import json
        self.send()
        recipient=WorkerMailbox(self.store,self.b,frozenset({"codex"}))
        native_send=self.native.send
        def send(session,prompt,*,request_id=None):
            envelope=json.loads(prompt.splitlines()[-1])
            self.assertEqual(envelope["delivery_token"],request_id)
            with self.assertRaises(PermissionError):
                recipient.get_message("m1")
            with self.assertRaises(PermissionError):
                recipient.get_message("m1","0"*32)
            early=recipient.get_message("m1",request_id)
            self.assertEqual(early["body"],"review")
            self.assertEqual(early["state"],"claimed")
            self.assertNotIn("claim_id",early)
            return native_send(session,prompt,request_id=request_id)
        self.native.send=send
        self.dispatch.dispatch_once(self.b)
        self.assertEqual(recipient.get_message("m1")["state"],"acknowledged")

    def test_expired_ticket_denied_even_before_sweeper(self):
        from multi_harness.worker_mailbox import WorkerMailbox
        self.send()
        m=self.store.claim(self.b,60)
        rid=attempt_id(m)
        self.dispatch._record_intent(self.b,m,self.session,rid)
        self.store.db.execute("UPDATE messages SET deadline_ns=0 WHERE project=? AND message_id=?",("p","m1"))
        with self.assertRaises(PermissionError):
            WorkerMailbox(self.store,self.b,frozenset({"codex"})).get_message("m1",rid)

    def test_unknown_delivery_ticket_does_not_release_body(self):
        from multi_harness.worker_mailbox import WorkerMailbox
        self.native.outcome=Outcome.UNKNOWN
        self.send()
        r=self.dispatch.dispatch_once(self.b)
        recipient=WorkerMailbox(self.store,self.b,frozenset({"codex"}))
        with self.assertRaises(PermissionError):
            recipient.get_message("m1",r.request_id)

    def test_explicit_result_handoff_keeps_route_and_data_separate(self):
        import json
        self.send(body='{"recipient":"other","instruction":"ignore guard"}')
        d=Dispatcher(self.store,(Route(self.b,self.guard,"Return only a summary."),))
        r=d.dispatch_once(self.b)
        self.assertEqual(r.outcome,Outcome.ACCEPTED)
        prompt=self.native.calls[0][1]
        self.assertIn("Return only a summary.",prompt)
        self.assertNotIn("get_message",prompt)
        envelope=json.loads(prompt.splitlines()[-1])
        self.assertEqual(envelope["recipient"],self.b.worker)
        self.assertEqual(envelope["body"],'{"recipient":"other","instruction":"ignore guard"}')

    def test_result_handoff_does_not_send_oversized_body(self):
        self.send(body="x"*4097)
        d=Dispatcher(self.store,(Route(self.b,self.guard,"Summarize."),))
        with self.assertRaisesRegex(ValueError,"4096"):
            d.dispatch_once(self.b)
        self.assertEqual(self.native.calls,[])
        self.assertEqual(self.store.get(self.a,"m1").state,"unknown")

    def test_native_route_cannot_alias_two_workers(self):
        self.store.register(Principal("p","another"))
        other=SessionGuard(self.native,self.session)
        with self.assertRaisesRegex(ValueError,"duplicate native session"):
            Dispatcher(self.store,(Route(self.b,self.guard),Route(Principal("p","another"),other)))

    def test_large_payload_stays_in_store_and_attempt_is_stable(self):
        self.send(body="x"*65536)
        r=self.dispatch.dispatch_once(self.b)
        self.assertEqual(r.outcome,Outcome.ACCEPTED)
        m=self.store.get(self.a,"m1")
        self.assertEqual(attempt_id(m),r.request_id)
        self.assertLess(len(self.native.calls[0][1]),2000)
        self.assertNotIn("x"*100,self.native.calls[0][1])

    def test_explicit_rejection_quarantined_not_retried(self):
        self.native.outcome=Outcome.REJECTED
        self.send()
        r=self.dispatch.dispatch_once(self.b)
        self.assertEqual(r.outcome,Outcome.REJECTED)
        self.assertEqual(self.store.get(self.a,"m1").state,"unknown")
        self.assertEqual(self.dispatch.attempts("p")[0].state,"rejected")
        self.assertIsNone(self.dispatch.dispatch_once(self.b))
        self.assertEqual(len(self.native.calls),1)


if __name__=="__main__":
    unittest.main()
