import tempfile
from pathlib import Path
import unittest
import uuid

from multi_harness.adapter import CodexAdapter, SessionRef, Outcome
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

    def test_codex_project_binding_and_mismatch(self):
        with tempfile.TemporaryDirectory() as d:
            p=Path(d);cid=str(uuid.uuid4());calls=[]
            native={"id":cid,"cwd":str(p),"ephemeral":False,"projectId":"native-project","turns":[]}
            def rpc(method,params):
                calls.append((method,params))
                if method=="thread/start" or method=="thread/read":
                    return {"thread":native}
                if method=="turn/start":return {"turn":{"id":"turn"}}
                raise AssertionError(method)
            a=CodexAdapter("r","p",str(p),rpc,native_project_id="native-project")
            result=a.create("p","hello")
            self.assertEqual(result.receipt.outcome,Outcome.ACCEPTED)
            self.assertEqual(calls[0][1]["projectId"],"native-project")
            self.assertEqual(attach_codex(a,cid),result.session)
            native["projectId"]="other"
            with self.assertRaises(PermissionError):attach_codex(a,cid)
            with self.assertRaises(PermissionError):a.history(result.session)
            calls.clear()
            creation=a.create("p","hello")
            self.assertIsNone(creation.session)
            self.assertEqual(creation.receipt.outcome,Outcome.UNKNOWN)
            self.assertEqual([m for m,_ in calls],["thread/start"])


class InitialNativeProjectTests(unittest.TestCase):
    def test_first_turn_allows_only_verified_empty_unpersisted_project(self):
        with tempfile.TemporaryDirectory() as tmp:
            p=Path(tmp);cid=str(uuid.uuid4());calls=[]
            start={"id":cid,"cwd":str(p),"ephemeral":False,"projectId":"native-project"}
            empty={**start,"projectId":None,"turns":[]}
            def rpc(method,params):
                calls.append(method)
                if method=="thread/start":return {"thread":start}
                if method=="thread/read":return {"thread":empty}
                if method=="turn/start":return {"turn":{"id":"t"}}
                raise AssertionError(method)
            a=CodexAdapter("r","p",str(p),rpc,native_project_id="native-project")
            self.assertEqual(a.create("p","hello").receipt.outcome,Outcome.ACCEPTED)
            self.assertEqual(calls,["thread/start","thread/read","turn/start"])
            # Ordinary operations still require the persisted project identity.
            with self.assertRaises(PermissionError):
                a.send(a.register(cid),"later")
            for patch in ({"projectId":"other"},{"cwd":"/other"},{"ephemeral":True},
                          {"turns":[{"id":"old"}]},{"id":str(uuid.uuid4())}):
                calls.clear()
                empty.clear();empty.update({**start,"projectId":None,"turns":[],**patch})
                result=a.create("p","hello")
                self.assertEqual(result.receipt.outcome,Outcome.UNKNOWN)
                self.assertEqual(calls,["thread/start","thread/read"])


if __name__=="__main__":
    unittest.main()
