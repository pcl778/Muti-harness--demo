"""P3 stdio MCP mailbox. Host pins identity at launch; no administrative tools.

This process is not an OS security boundary. The trusted launcher must control
the manifest, environment and filesystem access. Do not expose a shared
manifest or a writable database to untrusted workers.
"""
from __future__ import annotations
import argparse
import json
import os
from pathlib import Path
from typing import Optional
from .message_store import MessageStore, Principal
from .worker_mailbox import WorkerMailbox


def build_server(manifest: Path):
    from mcp.server.fastmcp import FastMCP
    config = json.loads(manifest.read_text(encoding="utf-8"))
    if set(config) != {"database", "project", "worker", "allowed_recipients"}:
        raise ValueError("unexpected worker manifest fields")
    db = Path(config["database"])
    if not db.is_absolute() or not db.is_file() or db.is_symlink():
        raise ValueError("existing host-managed database required")
    allowed = config["allowed_recipients"]
    if not isinstance(allowed, list) or not all(isinstance(x, str) and x for x in allowed):
        raise ValueError("invalid recipient allowlist")
    principal = Principal(config["project"], config["worker"])
    with MessageStore(db) as store:
        store._require(principal)
    server = FastMCP("Multi-Harness Mailbox")

    # A new SQLite connection per tool call avoids crossing thread ownership.
    @server.tool()
    def list_workers() -> list[str]:
        """List workers this authenticated launch is authorized to contact."""
        with MessageStore(db) as store:
            return list(WorkerMailbox(store, principal, frozenset(allowed)).list_workers())

    @server.tool()
    def send_message(recipient: str, message_id: str, body: str) -> dict[str, str]:
        """Enqueue a message. A pending receipt is not proof of native delivery."""
        with MessageStore(db) as store:
            return WorkerMailbox(store, principal, frozenset(allowed)).send_message(recipient, message_id, body)

    @server.tool()
    def get_message(message_id: str, delivery_token: Optional[str] = None) -> dict[str, str]:
        """Read your outgoing message, confirmed incoming message, or one with its delivery ticket."""
        with MessageStore(db) as store:
            return WorkerMailbox(store, principal, frozenset(allowed)).get_message(message_id, delivery_token)

    return server


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--manifest", required=True, type=Path)
    args = parser.parse_args()
    os.umask(0o077)
    build_server(args.manifest).run(transport="stdio")


if __name__ == "__main__":
    main()
