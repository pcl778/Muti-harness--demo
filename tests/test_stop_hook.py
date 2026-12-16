import hashlib
import json
from pathlib import Path
import tempfile
import unittest
import uuid
from multi_harness.stop_hook import load_events, observation, persist


class StopHookTests(unittest.TestCase):
    def test_only_scoped_minimal_metadata(self):
        with tempfile.TemporaryDirectory() as d:
            p=Path(d)
            cid=str(uuid.uuid4())
            raw={"hookEventName":"Stop","workspacePaths":[d],
                 "conversationId":cid,"fullyIdle":True,"executionNum":0,
                 "terminationReason":"NO_TOOL_CALL","lastUserInput":"private input",
                 "transcriptPath":"/private/test","error":"private error"}
            e=observation(raw,p)
            self.assertEqual(e["session_id"],cid)
            self.assertEqual(e["input_sha256"],hashlib.sha256(b"private input").hexdigest())
            persist(e,p/"events")
            files=list((p/"events").glob("*.json"))
            self.assertEqual(len(files),1)
            text=files[0].read_text()
            self.assertNotIn("private input",text)
            self.assertNotIn("/private/test",text)
            self.assertNotIn("private error",text)
            self.assertTrue(json.loads(text)["fully_idle"])
            self.assertIsNone(observation({**raw,"workspacePaths":["/"]},p))
            self.assertIsNone(observation({**raw,"rootConversationId":str(uuid.uuid4())},p))

    def test_nonidle_and_unknown_reason_are_observations_not_completion(self):
        with tempfile.TemporaryDirectory() as d:
            p=Path(d)
            raw={"hookEventName":"Stop","workspacePaths":[d],
                 "conversationId":str(uuid.uuid4()),"fullyIdle":False,
                 "executionNum":1,"terminationReason":"UNKNOWN_FUTURE_REASON"}
            e=observation(raw,p)
            self.assertFalse(e["fully_idle"])
            self.assertNotIn("completed",e)
            self.assertIsNone(observation({**raw,"fullyIdle":"true"},p))

    def test_load_events_and_root_id_validation(self):
        with tempfile.TemporaryDirectory() as d:
            p=Path(d)
            ev_dir=p/"events"
            self.assertEqual(load_events(ev_dir),())
            cid=str(uuid.uuid4())
            self.assertIsNone(observation({"hookEventName":"Stop","workspacePaths":[d],
                "conversationId":cid,"rootConversationId":"not-a-uuid","fullyIdle":True,
                "executionNum":0,"terminationReason":"NO_TOOL_CALL"},p))
            e1=observation({"hookEventName":"Stop","workspacePaths":[d],
                "conversationId":cid,"rootConversationId":cid,"fullyIdle":True,
                "executionNum":0,"terminationReason":"NO_TOOL_CALL"},p)
            self.assertIsNotNone(e1)
            persist(e1,ev_dir)
            (ev_dir/"not-uuid.json").write_text("{}")
            (ev_dir/(uuid.uuid4().hex+".tmp")).write_text("{}")
            loaded=load_events(ev_dir)
            self.assertEqual(len(loaded),1)
            self.assertEqual(loaded[0]["event_id"],e1["event_id"])
            link=p/"link_events"
            link.symlink_to(ev_dir)
            with self.assertRaises(ValueError):
                load_events(link)


if __name__=="__main__":
    unittest.main()
