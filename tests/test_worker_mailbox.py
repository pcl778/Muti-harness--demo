import tempfile
import unittest
from pathlib import Path
from multi_harness.message_store import MessageStore, Principal
from multi_harness.worker_mailbox import WorkerMailbox


class MailboxTests(unittest.TestCase):
    def test_bound_identity_and_minimal_receipt(self):
        with tempfile.TemporaryDirectory() as d, MessageStore(Path(d)/"db") as s:
            a=Principal("p","a");b=Principal("p","b");c=Principal("other","b")
            for p in (a,b,c):s.register(p)
            ma=WorkerMailbox(s,a,frozenset({"b"}))
            mb=WorkerMailbox(s,b,frozenset({"a"}))
            mc=WorkerMailbox(s,c,frozenset())
            self.assertEqual(ma.list_workers(),("b",))
            self.assertEqual(ma.send_message("b","id","hello"),{"message_id":"id","state":"pending"})
            with self.assertRaises(PermissionError):ma.send_message("c","x","no")
            with self.assertRaises(TypeError):ma.send_message("b","x","no",sender="b")
            with self.assertRaises(PermissionError):mb.get_message("id")
            with self.assertRaises(PermissionError):mc.get_message("id")
            self.assertEqual(ma.get_message("id")["sender"],"a")
            claim=s.claim(b)
            s.acknowledge(b,claim.message_id,claim.claim_id)
            result=mb.get_message("id")
            self.assertEqual(result["body"],"hello")
            self.assertNotIn("claim_id",result)
            self.assertNotIn("seq",result)
            self.assertNotIn("project",result)


if __name__=="__main__":
    unittest.main()
