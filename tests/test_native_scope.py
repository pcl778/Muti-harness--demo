import tempfile
from pathlib import Path
import unittest
import uuid

from multi_harness.adapter import CodexAdapter, SessionRef
from multi_harness.antigravity import AntigravityAdapter
from multi_harness.native_scope import attach_codex, attach_antigravity


class NativeScopeTests(unittest.TestCase):
    def test_codex_requires_exact_persistent_workspace(self):
        with tempfile.TemporaryDirectory() as d:
            p=Path(d)
            allowed=p/"allowed";allowed.mkdir()
            other=p/"other";other.mkdir()
            cid=str(uuid.uuid4())
            thread={"id":cid,"cwd":str(other),"ephemeral":False}
            a=CodexAdapter("r","p",str(allowed),lambda *_:{"thread":thread})
            with self.assertRaises(PermissionError):
                attach_codex(a,cid)
            with self.assertRaises(PermissionError):
                a.history(SessionRef("codex","r","p",cid))
            thread["cwd"]=str(allowed)
            thread["ephemeral"]=True
            with self.assertRaises(PermissionError):
                attach_codex(a,cid)
            thread["ephemeral"]=False
            self.assertEqual(attach_codex(a,cid).native_id,cid)

    def test_antigravity_rejects_extra_workspaces_and_wrong_project(self):
        with tempfile.TemporaryDirectory() as d:
            p=Path(d)
            scope=p/"test workspace";scope.mkdir()
            other=p/"other";other.mkdir()
            cid=str(uuid.uuid4())
            md={"projectId":"native-project","workspaceUris":[scope.as_uri(),other.as_uri()]}
            def bridge(req):
                self.assertEqual(req["conversation_id"],cid)
                return {"response":{"conversationMetadata":{"metadata":md}}}
            a=AntigravityAdapter("r","p",p,bridge)
            with self.assertRaises(PermissionError):
                attach_antigravity(a,cid,project_id="native-project",workspaces=[scope])
            md["workspaceUris"]=[scope.as_uri()]
            with self.assertRaises(PermissionError):
                attach_antigravity(a,cid,project_id="wrong",workspaces=[scope])
            md["workspaceUris"]=["file://external/tmp/test"]
            with self.assertRaises(PermissionError):
                attach_antigravity(a,cid,project_id="native-project",workspaces=[scope])
            md["workspaceUris"]=[scope.as_uri()]
            self.assertEqual(attach_antigravity(a,cid,project_id="native-project",workspaces=[scope]).native_id,cid)


if __name__=="__main__":
    unittest.main()
