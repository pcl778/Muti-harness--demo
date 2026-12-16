"""Real official SDK client/server subprocess integration, no model calls."""
import asyncio
import importlib.util
import json
from pathlib import Path
import sys
import tempfile
import unittest

from multi_harness.message_store import MessageStore, Principal

HAS_MCP = importlib.util.find_spec("mcp") is not None


@unittest.skipUnless(HAS_MCP, "official MCP SDK not installed in this interpreter")
class McpMailboxTests(unittest.TestCase):
    def test_two_bound_clients_and_durable_exchange(self):
        from mcp import ClientSession, StdioServerParameters
        from mcp.client.stdio import stdio_client

        async def scenario(root):
            db = root / "messages.sqlite"
            a, b = Principal("p", "codex"), Principal("p", "antigravity")
            with MessageStore(db) as store:
                store.register(a)
                store.register(b)
            def params(worker, recipient):
                manifest = root / (worker + ".json")
                manifest.write_text(json.dumps({"database": str(db), "project": "p",
                    "worker": worker, "allowed_recipients": [recipient]}))
                return StdioServerParameters(command=sys.executable, args=[
                    "-m", "multi_harness.mcp_mailbox", "--manifest", str(manifest)],
                    cwd=str(Path(__file__).resolve().parents[1]))
            def data(result):
                self.assertFalse(result.isError, str(result.content))
                return result.structuredContent
            async with stdio_client(params("codex", "antigravity")) as (ar, aw):
                async with ClientSession(ar, aw) as ac:
                    await ac.initialize()
                    tools = {t.name: t for t in (await ac.list_tools()).tools}
                    self.assertEqual(set(tools), {"list_workers", "send_message", "get_message"})
                    schema = tools["send_message"].inputSchema
                    self.assertEqual(set(schema["properties"]), {"recipient", "message_id", "body"})
                    result = await ac.call_tool("send_message", {"recipient":"antigravity",
                        "message_id":"m1", "body":"review ready"})
                    self.assertEqual(data(result)["state"], "pending")
                    bad = await ac.call_tool("send_message", {"recipient":"other",
                        "message_id":"bad", "body":"denied"})
                    self.assertTrue(bad.isError)
                    async with stdio_client(params("antigravity", "codex")) as (br, bw):
                        async with ClientSession(br, bw) as bc:
                            await bc.initialize()
                            early = await bc.call_tool("get_message", {"message_id":"m1"})
                            self.assertTrue(early.isError)
                            with MessageStore(db) as store:
                                c = store.claim(b)
                                store.acknowledge(b, c.message_id, c.claim_id)
                            received = data(await bc.call_tool("get_message", {"message_id":"m1"}))
                            self.assertEqual(received["sender"], "codex")
                            self.assertEqual(received["body"], "review ready")
                            data(await bc.call_tool("send_message", {"recipient":"codex",
                                "message_id":"m2", "body":"review returned"}))
                            with MessageStore(db) as store:
                                c = store.claim(a)
                                store.acknowledge(a, c.message_id, c.claim_id)
                            reply = data(await ac.call_tool("get_message", {"message_id":"m2"}))
                            self.assertEqual(reply["sender"], "antigravity")
                            self.assertEqual(reply["body"], "review returned")
            with MessageStore(db) as store:
                self.assertEqual(store.get(a, "m2").state, "acknowledged")

        with tempfile.TemporaryDirectory() as d:
            asyncio.run(scenario(Path(d)))


if __name__ == "__main__":
    unittest.main()
