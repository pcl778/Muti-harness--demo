import hashlib
from pathlib import Path
import tempfile
import unittest
import uuid

from multi_harness.adapter import Message, SessionRef
from multi_harness.ag_completion import (
    AntigravityActivity,
    CorrelatedStop,
    PendingTurn,
    classify_turn_state,
    correlate_mcp_evidence,
    managed_prompt,
    terminal_candidate,
)
from multi_harness.antigravity import ToolCallObservation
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

    def test_observed_app_user_request_wrapper(self):
        wrapped = "<USER_REQUEST>\n"+self.pending.exact_input+"\n</USER_REQUEST>\n<ADDITIONAL_METADATA>\nThe current local time is: 2026-12-13T23:37:05+08:00.\n</ADDITIONAL_METADATA>"
        rows = (Message("user", wrapped, "u", "DONE"), self.rows[1])
        self.assertEqual(self.check(rows=rows),"completed")
        for text in ("prefix"+wrapped, wrapped+" extra", wrapped.replace("reply", "changed"),
                     wrapped.replace("The current local time is:", "arbitrary instructions:")):
            self.assertIsNone(self.check(rows=(Message("user",text,"u","DONE"),self.rows[1])))
        self.assertIsNone(self.check(rows=rows,events=({**self.event,"input_sha256":"wrong"},)))

        settings_wrapped = (
            wrapped
            + "\n<USER_SETTINGS_CHANGE>\n"
            + "The user changed setting `Model Selection` from None to Gemini 4 Neon (High). "
            + "No need to comment on this change if the user doesn't ask about it. "
            + "If reporting what model you are, please use a human readable name instead of the exact string.\n"
            + "</USER_SETTINGS_CHANGE>"
        )
        self.assertEqual(
            self.check(rows=(Message("user", settings_wrapped, "u", "DONE"), self.rows[1])),
            "completed",
        )
        for bad_settings in (
            settings_wrapped + "\nextra",
            settings_wrapped.replace("Model Selection", "arbitrary instructions"),
            settings_wrapped.replace("Gemini 4 Neon (High)", "a\nb"),
            settings_wrapped.replace("Gemini 4 Neon (High)", "<tag>"),
        ):
            self.assertIsNone(self.check(rows=(Message("user", bad_settings, "u", "DONE"), self.rows[1])))

    def test_error_and_cancel_not_success(self):
        self.assertEqual(self.check(events=({**self.event,"termination_reason":"ERROR"},)),"failed")
        self.assertEqual(self.check(events=({**self.event,"termination_reason":"USER_CANCELED"},)),"interrupted")

    def test_classify_turn_state_separates_peer_wait_and_takeover(self):
        rid=self.pending.request_id
        done=CorrelatedStop(self.session,rid,"completed","ev1","h"*64)
        self.assertEqual(classify_turn_state("leased",human_owned=True),AntigravityActivity.HUMAN_TAKEOVER)
        self.assertEqual(classify_turn_state("unknown",human_owned=False),AntigravityActivity.UNKNOWN_FROZEN)
        self.assertEqual(classify_turn_state("busy",human_owned=False),AntigravityActivity.BUSY)
        self.assertEqual(classify_turn_state("failed",human_owned=False),AntigravityActivity.TURN_FAILED)
        self.assertEqual(classify_turn_state("interrupted",human_owned=False),AntigravityActivity.TURN_INTERRUPTED)
        self.assertEqual(classify_turn_state("completed",human_owned=False,stop_evidence=done,
                                             outbound_peer_phases=("pending",)),
                         AntigravityActivity.TURN_ENDED_WAITING_PEER)
        self.assertEqual(classify_turn_state("completed",human_owned=False,stop_evidence=done,
                                             outbound_peer_phases=("completed",)),
                         AntigravityActivity.TURN_ENDED_IDLE)
        self.assertEqual(classify_turn_state("completed",human_owned=False,stop_evidence=None),
                         AntigravityActivity.UNKNOWN_FROZEN)

    def test_correlate_mcp_evidence_fail_closed(self):
        rid=self.pending.request_id
        stop=CorrelatedStop(self.session,rid,"completed","ev1","h"*64)
        tools=(ToolCallObservation("1","DONE","mcp_mh_p3_mailbox_get_message",
                                   {"message_id":"m1","delivery_token":rid}),)
        events=({"operation":"read","message_id":"m1","request_id":rid,
                 "harness":"antigravity","runner":"r","native_id":self.session.native_id,
                 "body_sha256":"a"*64},)
        attempt={"request_id":rid,"state":"accepted","harness":"antigravity",
                 "runner":"r","native_id":self.session.native_id}
        ok=correlate_mcp_evidence(server_name="mh_p3_mailbox",operation="read",
                                  session=self.session,request_id=rid,message_id="m1",
                                  tool_calls=tools,mailbox_events=events,
                                  dispatch_attempt=attempt,stop_evidence=stop)
        self.assertTrue(ok.verified)
        self.assertEqual(ok.reasons,())
        bad=correlate_mcp_evidence(server_name="mh_p3_mailbox",operation="read",
                                   session=self.session,request_id=rid,message_id="m1",
                                   tool_calls=(),mailbox_events=(),
                                   dispatch_attempt=None,stop_evidence=None)
        self.assertFalse(bad.verified)
        self.assertEqual(bad.reasons,("missing_native_tool_call","missing_mailbox_event",
                                      "missing_accepted_dispatch","missing_completed_stop"))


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
