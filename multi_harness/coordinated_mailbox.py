"""Explicit P3 integration MCP endpoint, separate from the legacy test mailbox.

Host-bound native session and delivery token are required. This is not OS-level
identity authentication. Use only dedicated manifests with cooperating native
sessions. No admin, approval, or executor controls are exposed.
"""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path

from .adapter import SessionRef
from .coordination import Coordination
from .message_store import Principal


def binding(manifest: Path):
    if manifest.is_symlink() or not manifest.is_file():
        raise ValueError("regular manifest required")
    config = json.loads(manifest.read_text(encoding="utf-8"))
    required = {"database", "project", "worker", "harness", "runner", "native_id"}
    if set(config) != required:
        raise ValueError("unexpected coordinated manifest fields")
    db = Path(config["database"])
    if not db.is_absolute() or not db.is_file() or db.is_symlink():
        raise ValueError("existing host-managed database required")
    principal = Principal(config["project"], config["worker"])
    session = SessionRef(config["harness"], config["runner"], principal.project,
                         config["native_id"])
    def peers(c):
        return c.discover(principal, session)
    c = Coordination(db)
    try:
        peers(c)
    finally:
        c.close()
    return db, principal, session


def build_server(manifest: Path):
    bound = binding(manifest)
    return mailbox_tools(lambda: bound)


def mailbox_tools(resolve, *, on_list=None):
    from mcp.server.fastmcp import FastMCP
    from .runtime import signal_mailbox
    server = FastMCP("Multi-Harness Coordinated Mailbox")

    @server.tool()
    def list_workers() -> list[str]:
        """Discover registered and authorized peers."""
        if on_list:
            on_list()
        db, principal, session = resolve()
        c = Coordination(db)
        try:
            return list(c.discover(principal, session))
        finally:
            c.close()

    @server.tool()
    def send_message(recipient: str, message_id: str, body: str,
                     delivery_token: str) -> dict[str, str]:
        """Send a message linked to the active delivery token from the host."""
        db, principal, session = resolve()
        c = Coordination(db)
        try:
            task = c.send_from_active(principal, session, delivery_token, message_id,
                                      recipient, body)
            signal_mailbox(db)
            return {"message_id": task, "state": c.store.get(principal, task).state}
        finally:
            c.close()

    @server.tool()
    def get_message(message_id: str, delivery_token: str) -> dict[str, str]:
        """Read the active inbound message using its exact delivery token."""
        db, principal, session = resolve()
        c = Coordination(db)
        try:
            return c.read_from_active(principal, session, delivery_token, message_id)
        finally:
            c.close()

    return server


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--manifest", required=True, type=Path)
    args = parser.parse_args()
    os.umask(0o077)
    build_server(args.manifest).run(transport="stdio")


if __name__ == "__main__":
    main()
