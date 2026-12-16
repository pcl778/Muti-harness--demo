"""P2 managed-send reference guard.

Only trusted control-plane code may register observations or release ownership.
This is process-local; P3 must persist its ledger and fence across processes.
It cannot prevent native clients or users from sending independently.
"""
from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
import hashlib
import threading
from typing import Optional

from .adapter import Adapter, Outcome, Receipt, SessionRef, _prompt, _request_id


class SessionState(str, Enum):
    IDLE = "managed_idle"
    SUBMITTING = "submitting"
    BUSY = "managed_busy"
    RECONCILING = "reconciling"
    TAKEOVER_PENDING = "takeover_pending"
    HUMAN = "human_owned"


@dataclass
class _Record:
    digest: str
    receipt: Optional[Receipt] = None
    terminal: Optional[str] = None


@dataclass(frozen=True)
class TerminalEvidence:
    session: SessionRef
    request_id: str
    native_turn_id: str
    status: str
    source: str


class SessionGuard:
    def __init__(self, adapter: Adapter, session: SessionRef):
        self.adapter, self.session = adapter, session
        self._lock = threading.RLock()
        self._state = SessionState.RECONCILING
        self._records = {}
        self._active = None
        self._takeover = False

    @property
    def state(self) -> SessionState:
        with self._lock:
            return self._state

    def activate(self, *, native_idle: bool, history_reconciled: bool) -> None:
        """Trusted attachment/release only, after independently checking native history."""
        with self._lock:
            if self._active is not None or not native_idle or not history_reconciled:
                raise RuntimeError("native idle and reconciled history required")
            if self._state not in (SessionState.RECONCILING, SessionState.HUMAN):
                raise RuntimeError("invalid ownership transition")
            self._takeover = False
            self._state = SessionState.IDLE

    def submit(self, request_id: str, prompt: str) -> Receipt:
        rid = _request_id(request_id)
        _prompt(prompt)
        digest = hashlib.sha256(prompt.encode("utf-8")).hexdigest()
        with self._lock:
            existing = self._records.get(rid)
            if existing:
                if existing.digest != digest:
                    raise ValueError("request ID bound to different prompt")
                return existing.receipt or Receipt(rid, Outcome.UNKNOWN,
                                                    reason="submission in progress")
            if self._state != SessionState.IDLE or self._active is not None:
                raise RuntimeError("session does not allow another submission")
            self._records[rid] = _Record(digest)
            self._active = rid
            self._state = SessionState.SUBMITTING
        # Do not hold the state lock during transport I/O: takeover can
        # immediately prevent subsequent dispatch while submission is pending.
        try:
            receipt = self.adapter.send(self.session, prompt, request_id=rid)
            if receipt.request_id != rid:
                raise RuntimeError("native receipt identity mismatch")
        except Exception as exc:
            receipt = Receipt(rid, Outcome.UNKNOWN, reason=type(exc).__name__)
        with self._lock:
            self._records[rid].receipt = receipt
            self._apply_receipt(receipt)
            return receipt

    def _apply_receipt(self, receipt: Receipt) -> None:
        if receipt.outcome == Outcome.REJECTED:
            self._active = None
            self._state = SessionState.HUMAN if self._takeover else SessionState.IDLE
        elif self._takeover:
            self._state = SessionState.TAKEOVER_PENDING
        elif receipt.outcome == Outcome.ACCEPTED:
            self._state = SessionState.BUSY
        else:
            self._state = SessionState.RECONCILING

    def reconcile_receipt(self, receipt: Receipt) -> None:
        """Trusted native evidence only; never invokes the adapter again."""
        with self._lock:
            rid = receipt.request_id
            if self._active != rid:
                raise RuntimeError("no matching unresolved request")
            record = self._records[rid]
            if record.receipt is None or record.receipt.outcome != Outcome.UNKNOWN:
                raise RuntimeError("request is not unknown")
            record.receipt = receipt
            self._apply_receipt(receipt)

    def observe_terminal(self, evidence: TerminalEvidence) -> None:
        """Caller must independently verify native terminal evidence/mapping."""
        with self._lock:
            if (evidence.session != self.session or evidence.request_id != self._active
                    or evidence.status not in ("completed", "failed", "interrupted")
                    or not evidence.native_turn_id or not evidence.source):
                raise RuntimeError("terminal evidence does not match active request")
            record = self._records[evidence.request_id]
            receipt = record.receipt
            if receipt is None or receipt.outcome != Outcome.ACCEPTED:
                raise RuntimeError("reconcile submission before applying terminal evidence")
            if receipt.native_turn_id is None:
                raise RuntimeError("native turn identity not established")
            if receipt.native_turn_id != evidence.native_turn_id:
                raise RuntimeError("native turn identity mismatch")
            record.terminal = evidence.status
            self._active = None
            self._state = SessionState.HUMAN if self._takeover else SessionState.IDLE

    def observe_ag_stop(self, evidence) -> None:
        """Trusted correlated native Stop evidence for a harness without turn IDs.

        The source is the validated Stop/transcript/receipt correlation, not a
        synthetic native turn ID. Same-user filesystem integrity is a separate
        trust assumption; never expose this method as an agent tool.
        """
        from .ag_completion import CorrelatedStop
        with self._lock:
            if (not isinstance(evidence, CorrelatedStop)
                    or self.session.harness != "antigravity"
                    or evidence.session != self.session
                    or evidence.request_id != self._active
                    or evidence.status not in ("completed", "failed", "interrupted")
                    or not evidence.event_id):
                raise RuntimeError("Stop evidence does not match active Antigravity request")
            record = self._records[evidence.request_id]
            receipt = record.receipt
            if (receipt is None or receipt.outcome != Outcome.ACCEPTED
                    or receipt.native_turn_id is not None
                    or record.digest != evidence.input_sha256):
                raise RuntimeError("Stop correlation or native receipt mismatch")
            record.terminal = evidence.status
            self._active = None
            self._state = SessionState.HUMAN if self._takeover else SessionState.IDLE

    def request_takeover(self) -> SessionState:
        """Block all new automatic sends; no assumption of native cancellation."""
        with self._lock:
            self._takeover = True
            self._state = (SessionState.TAKEOVER_PENDING if self._active
                           else SessionState.HUMAN)
            return self._state
