import threading
import unittest
import uuid
from multi_harness.adapter import Outcome, Receipt, SessionRef
from multi_harness.session_guard import SessionGuard, SessionState, TerminalEvidence


class FakeAdapter:
    def __init__(self, outcome=Outcome.ACCEPTED):
        self.calls=[]
        self.outcome=outcome
        self.enter=None
        self.resume=None

    def send(self, session, prompt, *, request_id=None):
        self.calls.append((session,prompt,request_id))
        if self.enter:
            self.enter.set()
            if not self.resume.wait(3):
                raise TimeoutError("test wait")
        return Receipt(request_id,self.outcome,"turn-1" if self.outcome==Outcome.ACCEPTED else None)


class SessionGuardTests(unittest.TestCase):
    def setUp(self):
        self.adapter=FakeAdapter()
        self.session=SessionRef("codex","r","p",str(uuid.uuid4()))
        self.guard=SessionGuard(self.adapter,self.session)
        self.rid=uuid.uuid4().hex

    def activate(self):
        self.guard.activate(native_idle=True,history_reconciled=True)

    def test_unreconciled_attachment_blocks_sends(self):
        with self.assertRaises(RuntimeError):
            self.guard.submit(self.rid,"one")
        self.assertFalse(self.adapter.calls)
        with self.assertRaises(RuntimeError):
            self.guard.activate(native_idle=False,history_reconciled=True)

    def test_duplicate_same_id_observes_only_conflict_rejected(self):
        self.activate()
        first=self.guard.submit(self.rid,"one")
        self.assertEqual(first,self.guard.submit(self.rid,"one"))
        with self.assertRaises(ValueError):
            self.guard.submit(self.rid,"different")
        self.assertEqual(len(self.adapter.calls),1)
        with self.assertRaises(RuntimeError):
            self.guard.submit(uuid.uuid4().hex,"second")

    def test_unknown_freezes_until_reconciled(self):
        self.activate()
        self.adapter.outcome=Outcome.UNKNOWN
        self.guard.submit(self.rid,"one")
        self.assertEqual(self.guard.state,SessionState.RECONCILING)
        with self.assertRaises(RuntimeError):
            self.guard.submit(uuid.uuid4().hex,"two")
        self.guard.reconcile_receipt(Receipt(self.rid,Outcome.REJECTED))
        self.assertEqual(self.guard.state,SessionState.IDLE)

    def test_terminal_identity_fenced_and_takeover_release(self):
        self.activate()
        self.guard.submit(self.rid,"one")
        self.assertEqual(self.guard.request_takeover(),SessionState.TAKEOVER_PENDING)
        with self.assertRaises(RuntimeError):
            self.guard.observe_terminal(TerminalEvidence(self.session,self.rid,"wrong","completed","native"))
        self.guard.observe_terminal(TerminalEvidence(self.session,self.rid,"turn-1","completed","native"))
        self.assertEqual(self.guard.state,SessionState.HUMAN)
        with self.assertRaises(RuntimeError):
            self.guard.submit(uuid.uuid4().hex,"two")
        self.activate()
        self.assertEqual(self.guard.state,SessionState.IDLE)

    def test_takeover_during_submission_blocks_new_dispatch(self):
        self.activate()
        self.adapter.enter=threading.Event()
        self.adapter.resume=threading.Event()
        t=threading.Thread(target=lambda:self.guard.submit(self.rid,"one"))
        t.start()
        try:
            self.assertTrue(self.adapter.enter.wait(2))
            self.assertEqual(self.guard.request_takeover(),SessionState.TAKEOVER_PENDING)
            with self.assertRaises(RuntimeError):
                self.guard.submit(uuid.uuid4().hex,"two")
        finally:
            self.adapter.resume.set()
            t.join(3)
        self.assertFalse(t.is_alive())
        self.assertEqual(len(self.adapter.calls),1)
        self.assertEqual(self.guard.state,SessionState.TAKEOVER_PENDING)


class AgStopGuardTests(unittest.TestCase):
    def test_correlated_stop_without_fabricated_turn_id(self):
        import hashlib
        from multi_harness.adapter import Message
        from multi_harness.ag_completion import PendingTurn, managed_prompt, correlated_stop
        from dataclasses import replace
        class AgAdapter(FakeAdapter):
            def send(self, session, prompt, *, request_id=None):
                self.calls.append((session,prompt,request_id))
                return Receipt(request_id,Outcome.ACCEPTED)
        session=SessionRef("antigravity","r","p",str(uuid.uuid4()))
        guard=SessionGuard(AgAdapter(),session)
        guard.activate(native_idle=True,history_reconciled=True)
        rid=uuid.uuid4().hex
        prompt=managed_prompt("hello",rid)
        receipt=guard.submit(rid,prompt)
        self.assertIsNone(receipt.native_turn_id)
        self.assertEqual(guard.request_takeover(),SessionState.TAKEOVER_PENDING)
        pending=PendingTurn(session,rid,prompt,100,frozenset())
        rows=(Message("user",prompt,"u","DONE"),Message("assistant","world","a","DONE"))
        event={"event_id":"stop","session_id":session.native_id,"observed_ns":101,
               "input_sha256":hashlib.sha256(prompt.encode()).hexdigest(),
               "fully_idle":True,"continuation_active":False,"termination_reason":"NO_TOOL_CALL"}
        evidence=correlated_stop(pending,rows,(event,),owned=True,scope_verified=True,receipt_confirmed=True)
        self.assertIsNotNone(evidence)
        with self.assertRaises(RuntimeError):
            guard.observe_ag_stop(replace(evidence,input_sha256="wrong"))
        guard.observe_ag_stop(evidence)
        self.assertEqual(guard.state,SessionState.HUMAN)
        with self.assertRaises(RuntimeError):
            guard.observe_ag_stop(evidence)
        guard.activate(native_idle=True,history_reconciled=True)
        self.assertEqual(guard.state,SessionState.IDLE)


if __name__=="__main__":
    unittest.main()
