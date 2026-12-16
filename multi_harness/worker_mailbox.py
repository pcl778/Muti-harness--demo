"""Protocol-independent worker tool surface, before binding to official MCP SDK.

Principal and allowlist are provided by the trusted host, never tool arguments.
This is not OS isolation; the host must not give workers raw DB access.
"""
from __future__ import annotations

from typing import FrozenSet, Optional
import time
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

    def get_message(self, message_id: str, delivery_token: Optional[str] = None):
        """Read an incoming claimed message only with its exact delivery ticket.

        The ticket is not an administrative claim fence or a native receipt.
        A trusted per-worker launch is still required; this is not OS isolation.
        Unknown messages remain quarantined until explicit reconciliation.
        """
        with self._store._tx():
            message = self._store.get(self._principal, message_id)
            if message.sender != self._principal.worker and message.state != "acknowledged":
                allowed = False
                if (message.state == "claimed" and message.deadline_ns is not None
                        and message.deadline_ns > time.time_ns() and isinstance(delivery_token, str)
                        and len(delivery_token) == 32):
                    # Dispatcher adds its table when enabled; an ordinary
                    # mailbox without a dispatcher has no early-read path.
                    present = self._store.db.execute(
                        "SELECT 1 FROM sqlite_master WHERE type='table' AND name='dispatch_attempts'").fetchone()
                    if present:
                        row = self._store.db.execute(
                            "SELECT 1 FROM dispatch_attempts WHERE project=? AND message_id=? "
                            "AND claim_id=? AND request_id=? AND state IN ('intent','accepted')",
                            (message.project,message.message_id,message.claim_id,delivery_token)).fetchone()
                        allowed = row is not None
                if not allowed:
                    raise PermissionError("inbound delivery not acknowledged or ticket unverified")
            return {"message_id":message.message_id,"sender":message.sender,
                    "recipient":message.recipient,"body":message.body,"state":message.state}
