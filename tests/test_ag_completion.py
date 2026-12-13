import hashlib
from pathlib import Path
import tempfile
import unittest
import uuid

from multi_harness.adapter import Message, SessionRef
from multi_harness.ag_completion import PendingTurn, managed_prompt, terminal_candidate
from multi_harness.hook_workspace import prepare


class CompletionTests(unittest.TestCase):
    def setUp(self):
        rid=uuid.uuid4().hex
        self.session=SessionRef("antigravity","r","p",str(uuid.uuid4()))
        prompt=managed_prompt("reply",rid)
        self.pending=PendingTurn(self.session,rid,prompt,100,frozenset({"old"}))
        self.rows=(Message("user",prompt,"u","DONE"),Message("assistant","reply","a","DONE"))
        self.event={"event_id":"new","session_id":self.session.native_id,
                    "observed_ns":101,"fully_idle":True,"continuation_active":False,
                    "termination_reason":"NO_TOOL_CALL",
                    "input_sha256":hashlib.sha256(prompt.encode()).hexdigest()}

    def check(self, rows=None, events=None, **kwargs):
        options={"owned":True,"scope_verified":True,"receipt_confirmed":True,**kwargs}
        return terminal_candidate(self.pending,self.rows if rows is None else rows,
                                  (self.event,) if events is None else events,**options)

    def test_candidate_requires_all_evidence(self):
        self.assertEqual(self.check(),"completed")
        for k in ("owned","scope_verified","receipt_confirmed"):
            self.assertIsNone(self.check(**{k:False}))
        self.assertIsNone(self.check(rows=self.rows[:1]))
        self.assertIsNone(self.check(events=()))

    def test_stale_wrong_input_and_competing_input_rejected(self):
        for changes in ({"event_id":"old"},{"observed_ns":99},
                        {"session_id":str(uuid.uuid4())},{"input_sha256":"other"}):
            self.assertIsNone(self.check(events=({**self.event,**changes},)))
        self.assertIsNone(self.check(rows=self.rows+(Message("user","human","u2","DONE"),)))

    def test_nonidle_continuation_ambiguous_and_unknown_reason(self):
        for changes in ({"fully_idle":False},{"continuation_active":True},
                        {"termination_reason":"UNVERIFIED"}):
            self.assertIsNone(self.check(events=({**self.event,**changes},)))
        self.assertIsNone(self.check(events=(self.event,{**self.event,"event_id":"new2"})))
        self.assertEqual(self.check(events=(self.event,self.event)),"completed")

    def test_error_and_cancel_not_success(self):
        self.assertEqual(self.check(events=({**self.event,"termination_reason":"ERROR"},)),"failed")
        self.assertEqual(self.check(events=({**self.event,"termination_reason":"USER_CANCELED"},)),"interrupted")


class WorkspaceTests(unittest.TestCase):
    def test_only_new_workspace(self):
        with tempfile.TemporaryDirectory() as d:
            path=Path(d)/"isolated"
            self.assertEqual(prepare(path),path.resolve())
            self.assertTrue((path/".agents/hooks.json").is_file())
            with self.assertRaises(FileExistsError):
                prepare(path)
            other=Path(d)/"repo"
            other.mkdir()
            (other/".git").mkdir()
            with self.assertRaises(ValueError):
                prepare(other/"not-isolated")


if __name__=="__main__":
    unittest.main()
