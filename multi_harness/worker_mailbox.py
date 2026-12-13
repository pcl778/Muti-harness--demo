"""Protocol-independent worker tool surface, before binding to official MCP SDK.

Principal and allowlist are provided by the trusted host, never tool arguments.
This is not OS isolation; the host must not give workers raw DB access.
"""
from __future__ import annotations

from typing import FrozenSet
from .message_store import MessageStore, Principal


class WorkerMailbox:
    def __init__(self, store: MessageStore, principal: Principal,
                 allowed_recipients: FrozenSet[str]):
        self._store = store
        self._principal = principal
        self._allowed = frozenset(allowed_recipients)
        store._require(principal)

    def list_workers(self):
        # The allowed list is not a global directory.
        return tuple(sorted(self._allowed))

    def send_message(self, recipient: str, message_id: str, body: str):
        if recipient not in self._allowed:
            raise PermissionError("recipient not authorized")
        message = self._store.enqueue(self._principal,
                Principal(self._principal.project,recipient),message_id,body)
        # Enqueue is not native delivery or completion.
        return {"message_id": message.message_id, "state": message.state}

    def get_message(self, message_id: str):
        message=self._store.get(self._principal,message_id)
        # Keep pending inbound data out of the worker inbox until a trusted
        # delivery route acknowledges it. Sender can inspect its own status.
        if message.sender!=self._principal.worker and message.state!="acknowledged":
            raise PermissionError("inbound delivery not acknowledged")
        return {"message_id":message.message_id,"sender":message.sender,
                "recipient":message.recipient,"body":message.body,"state":message.state}
