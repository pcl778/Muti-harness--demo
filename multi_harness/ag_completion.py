"""Fail-closed correlation of candidate Antigravity completion evidence.

This is a P2 reference validator for synthetic observations, not an assertion
that the installed App has a verified terminal event/turn-ID mapping.
"""
from __future__ import annotations

from dataclasses import dataclass
import hashlib
from typing import Optional, Tuple

from .adapter import Message, SessionRef, _request_id


@dataclass(frozen=True)
class PendingTurn:
    session: SessionRef
    request_id: str
    exact_input: str
    submitted_ns: int
    baseline_event_ids: frozenset[str]


def managed_prompt(text: str, request_id: str) -> str:
    """Explicit request marker in managed inputs; never rewrite human inputs."""
    rid = _request_id(request_id)
    return "[Multi-Harness request " + rid + "]\n" + text


def terminal_candidate(pending: PendingTurn, observed_after_cursor: Tuple[Message, ...],
                       events: Tuple[dict, ...], *, owned: bool,
                       scope_verified: bool, receipt_confirmed: bool) -> Optional[str]:
    """Return candidate terminal status or None; never auto-send or accept work.

    Requires a fresh input marker, no second user input, a matching Stop
    fingerprint and verified scope, plus native receipt. The caller must
    still verify hook continuation/idle semantics before granting new sends.
    """
    if not (owned and scope_verified and receipt_confirmed):
        return None
    rid = _request_id(pending.request_id)
    if not pending.exact_input.startswith("[Multi-Harness request "+rid+"]\n"):
        return None
    inputs = [m for m in observed_after_cursor if m.role == "user"]
    if len(inputs) != 1 or inputs[0].text != pending.exact_input:
        return None
    expected = hashlib.sha256(pending.exact_input.encode("utf-8")).hexdigest()
    candidates = {}
    for e in events:
        eid = e.get("event_id")
        when = e.get("observed_ns")
        if (not isinstance(eid,str) or not eid or eid in pending.baseline_event_ids
                or e.get("session_id") != pending.session.native_id
                or type(when) is not int or when < pending.submitted_ns
                or e.get("input_sha256") != expected):
            continue
        # Duplicate ID with inconsistent payload is ambiguous.
        if eid in candidates and candidates[eid] != e:
            return None
        candidates[eid] = e
    if len(candidates) != 1:
        return None
    e = next(iter(candidates.values()))
    if e.get("fully_idle") is not True or e.get("continuation_active") is not False:
        return None
    reason = e.get("termination_reason")
    if reason == "USER_CANCELED":
        return "interrupted"
    if reason in ("ERROR","MAX_INVOCATIONS","MAX_FORCED_INVOCATIONS","MAX_TOKEN_BUDGET_EXCEEDED"):
        return "failed"
    if reason != "NO_TOOL_CALL":
        return None
    idx = observed_after_cursor.index(inputs[0])
    if not any(m.role == "assistant" and m.status == "DONE" and m.text
               for m in observed_after_cursor[idx+1:]):
        return None
    return "completed"
