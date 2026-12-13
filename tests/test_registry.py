import unittest
import uuid

from multi_harness.adapter import CodexAdapter, SessionRef, Unsupported
from multi_harness.registry import AdapterRegistry, ExtensionBudget, Scope


class ThirdAdapter:
    def __init__(self):
        self.calls=[]
    def capabilities(self):
        return {"demo.inspect":"verified","demo.experimental":"candidate"}
    def extension(self,name,**kwargs):
        self.calls.append((name,kwargs))
        if kwargs.get("timeout"):
            raise TimeoutError("native result unknown")
        return {"result":"ok"}


class RegistryTests(unittest.TestCase):
    def setUp(self):
        self.registry=AdapterRegistry()
        self.adapter=ThirdAdapter()
        self.session=SessionRef("demo","r","p",str(uuid.uuid4()))
        self.registry.install(Scope.of(self.session),self.adapter)
        self.registry.bind(self.session)
        self.budget=ExtensionBudget(1)

    def invoke(self,name="demo.inspect",session=None,allowed=None,arguments=None):
        return self.registry.invoke_extension(
            session or self.session,name,
            allowed=allowed if allowed is not None else frozenset({"demo.inspect","demo.experimental"}),
            budget=self.budget,arguments=arguments or {})

    def test_third_adapter_no_core_change(self):
        self.assertEqual(self.invoke(),{"result":"ok"})
        self.assertEqual(self.adapter.calls[0][1]["session"],self.session)
        self.assertEqual(self.budget.remaining,0)
        with self.assertRaises(PermissionError):
            self.invoke()
        self.assertEqual(len(self.adapter.calls),1)

    def test_unauthorized_session_or_extension_no_native_call(self):
        other=SessionRef("demo","r","other",self.session.native_id)
        with self.assertRaises(PermissionError):
            self.invoke(session=other)
        with self.assertRaises(PermissionError):
            self.invoke(allowed=frozenset())
        with self.assertRaises(PermissionError):
            self.invoke("other.inspect",allowed=frozenset({"other.inspect"}))
        self.assertEqual(self.adapter.calls,[])
        self.assertEqual(self.budget.remaining,1)

    def test_unverified_capability_no_native_call(self):
        with self.assertRaises(Unsupported):
            self.invoke("demo.experimental")
        self.assertEqual(self.adapter.calls,[])
        self.assertEqual(self.budget.remaining,1)

    def test_unknown_result_consumes_budget_no_retry(self):
        with self.assertRaises(TimeoutError):
            self.invoke(arguments={"timeout":True})
        self.assertEqual(len(self.adapter.calls),1)
        self.assertEqual(self.budget.remaining,0)
        with self.assertRaises(PermissionError):
            self.invoke()
        self.assertEqual(len(self.adapter.calls),1)

    def test_real_adapter_capability_probe_and_policy(self):
        calls=[]
        cid=str(uuid.uuid4())
        def rpc(method,params):
            calls.append(method)
            return {"thread":{"id":cid,"model":"test-model",
                              "modelProvider":"test-provider","reasoningEffort":"low"}}
        a=CodexAdapter("r","p","/test",rpc)
        s=a.register(cid)
        registry=AdapterRegistry()
        registry.install(Scope.of(s),a)
        registry.bind(s)
        budget=ExtensionBudget(1)
        args={"allowed":frozenset({"codex.model_config"}),"budget":budget,"arguments":{}}
        with self.assertRaises(Unsupported):
            registry.invoke_extension(s,"codex.model_config",**args)
        self.assertEqual(calls,[])
        a.verify_extension("codex.model_config",s)
        self.assertEqual(registry.invoke_extension(s,"codex.model_config",**args)["reasoning_effort"],"low")
        self.assertEqual(calls,["thread/read","thread/read"])
        self.assertEqual(budget.remaining,0)


if __name__=="__main__":
    unittest.main()
